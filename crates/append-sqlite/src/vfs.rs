//! The SQLite interface. Connections of a process to one database share a [`Hub`].
//!
//! SQLite writes a transaction's pages when it commits and then syncs the file once,
//! which publishes them all together. So its rollback journal only has to undo changes
//! in memory, and is itself kept in memory, whatever the journal mode.
//!
//! No lock is taken unless writers have been in each other's way just before. A
//! transaction keeps the state it began with, and its commit is refused if someone else
//! has changed since then what it has read.
use crate::{
    hlc,
    hub::{compare, Hub, Outcome, Snapshot, Turn},
    journal::{unique, BLOCK},
    upkeep,
    view::View,
    AppendClient,
};
use anyhow::{bail, ensure, Context as _, Result};
use rusqlite::ffi;
use std::{
    collections::{BTreeMap, HashMap},
    ffi::{c_char, c_int, c_void, CStr, CString},
    net::IpAddr,
    ptr, slice,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, PoisonError, Weak,
    },
    time::{Duration, Instant},
};
use tokio::runtime::Handle;

pub type Find = unsafe extern "C" fn(*const c_char) -> *mut ffi::sqlite3_vfs;
pub type Register = unsafe extern "C" fn(*mut ffi::sqlite3_vfs, c_int) -> c_int;
pub type UriParameter = unsafe extern "C" fn(*const c_char, *const c_char) -> *const c_char;
pub type Print = unsafe extern "C" fn(*const c_char, ...) -> *mut c_char;

/// A writer that has got its turn and has to start again must do so within this time.
const AGAIN: Duration = Duration::from_millis(50);

/// Who puts the transactions of several processes in order.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Coordination {
    /// The append service alone. This process asks no coordinator, and makes one that is a
    /// client stop. It cannot write while `append-sqlite serve` runs.
    None,
    /// One of the processes that write, whenever there are several. While `append-sqlite
    /// serve` runs, they use that.
    #[default]
    InProcess,
    /// `append-sqlite serve` or another client. This process never does it itself.
    Standalone,
}

impl std::str::FromStr for Coordination {
    type Err = anyhow::Error;

    fn from_str(text: &str) -> Result<Self> {
        Ok(match text {
            "none" => Self::None,
            "in-process" => Self::InProcess,
            "standalone" => Self::Standalone,
            _ => bail!("the coordination is none, in-process or standalone, not {text}"),
        })
    }
}

#[derive(Clone, Debug)]
pub struct Options {
    /// Memory for pages of each database, shared by all connections of the process.
    pub cache: usize,
    /// A transaction may begin with a state that was replaced up to this long ago. With
    /// zero, it asks for the latest state.
    pub staleness: Duration,
    /// How long replaced data stays available for `branch` and for transactions that
    /// are still reading it. `None` disables maintenance by connections.
    pub keep: Option<Duration>,
    pub coordination: Coordination,
    /// Where to listen as the coordinator, so that other hosts can reach this process.
    /// Without it, only processes of one host coordinate among themselves.
    pub listen: Option<IpAddr>,
}

impl Default for Options {
    fn default() -> Self {
        let keep = Some(Duration::from_secs(24 * 60 * 60));
        Self {
            cache: 64 << 20,
            staleness: Duration::ZERO,
            keep,
            coordination: Coordination::default(),
            listen: None,
        }
    }
}

impl Options {
    /// Read `S3_APPEND_SQLITE_CACHE`, in MiB, and `S3_APPEND_SQLITE_KEEP`, such as
    /// `7d`, or `forever` for no maintenance, `S3_APPEND_SQLITE_STALENESS`,
    /// `S3_APPEND_SQLITE_COORDINATION`, and `S3_APPEND_SQLITE_HOST`, an IP address.
    pub fn from_env() -> Result<Self> {
        let mut options = Self::default();
        if let Ok(cache) = std::env::var("S3_APPEND_SQLITE_CACHE") {
            let cache: usize = cache.parse().context("S3_APPEND_SQLITE_CACHE")?;
            options.cache = cache << 20;
        }
        if let Ok(staleness) = std::env::var("S3_APPEND_SQLITE_STALENESS") {
            let staleness = duration(&staleness).context("S3_APPEND_SQLITE_STALENESS")?;
            options.staleness = staleness;
        }
        if let Ok(coordination) = std::env::var("S3_APPEND_SQLITE_COORDINATION") {
            let coordination = coordination.parse();
            options.coordination = coordination.context("S3_APPEND_SQLITE_COORDINATION")?;
        }
        if let Ok(host) = std::env::var("S3_APPEND_SQLITE_HOST") {
            let host: IpAddr = host.parse().context("S3_APPEND_SQLITE_HOST")?;
            ensure!(
                !host.is_unspecified(),
                "S3_APPEND_SQLITE_HOST must be an address that other hosts reach"
            );
            options.listen = Some(host).filter(|host| !host.is_loopback());
        }
        match std::env::var("S3_APPEND_SQLITE_KEEP") {
            Ok(keep) if keep == "forever" => options.keep = None,
            Ok(keep) => {
                let keep = duration(&keep).context("S3_APPEND_SQLITE_KEEP")?;
                ensure!(
                    keep.as_secs() >= 60,
                    "S3_APPEND_SQLITE_KEEP must be at least 60s"
                );
                options.keep = Some(keep);
            }
            Err(_) => {}
        }
        Ok(options)
    }
}

/// Parse a duration such as `500ms`, `90s`, `10m`, `24h` or `7d`.
pub fn duration(text: &str) -> Result<Duration> {
    if let Some(number) = text.strip_suffix("ms") {
        return Ok(Duration::from_millis(number.parse()?));
    }
    let unit = match text.chars().last() {
        Some('s') => 1,
        Some('m') => 60,
        Some('h') => 60 * 60,
        Some('d') => 24 * 60 * 60,
        _ => bail!("expected a number with ms, s, m, h or d"),
    };
    let number: u64 = text[..text.len() - 1].parse()?;
    let seconds = number.checked_mul(unit).context("too long")?;
    Ok(Duration::from_secs(seconds))
}

/// The hub of a database while a connection uses it. The lock is for opening it.
type Slot = Arc<tokio::sync::Mutex<Weak<Hub>>>;

struct Context {
    runtime: Handle,
    client: AppendClient,
    options: Options,
    /// Makes strings that SQLite can free.
    print: Print,
    parameter: Option<UriParameter>,
    hubs: Mutex<HashMap<(String, Coordination), Slot>>,
    /// Open databases, by the address of their names.
    names: Mutex<BTreeMap<usize, Arc<AtomicBool>>>,
}

struct Database {
    context: &'static Context,
    hub: Arc<Hub>,
    view: View,
    lock: c_int,
    /// The last commit failed. What SQLite writes to undo it must not be stored.
    refused: bool,
    turn: Option<Turn>,
    /// A turn for the next transaction, because this one began too early for it.
    kept: Arc<Mutex<Option<Turn>>>,
    /// The position up to which SQLite knows the contents. It keeps pages in memory from
    /// one transaction to the next.
    known: u64,
    /// SQLite has to forget those pages.
    forget: bool,
    /// The last own commit, or a request to see everything until some time.
    after: u64,
    since: Option<Instant>,
    /// The timestamp of the last own commit.
    stamp: hlc::Timestamp,
    /// What the transaction has seen is stored by now, or was from the beginning.
    certain: bool,
    /// SQLite has opened or written its journal, so the transaction changes something.
    changes: Arc<AtomicBool>,
    /// Where SQLite keeps the name of the file.
    name: usize,
}

enum Contents {
    Database(Box<Database>),
    /// A journal or temporary file, and what to tell when it is written.
    Memory(Vec<u8>, Option<Arc<AtomicBool>>),
}

#[repr(C)]
struct File {
    base: ffi::sqlite3_file,
    contents: *mut Contents,
}

static METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    // Version 1 has no shared memory, so SQLite stays out of WAL mode.
    iVersion: 1,
    xClose: Some(close),
    xRead: Some(read),
    xWrite: Some(write),
    xTruncate: Some(truncate),
    xSync: Some(sync),
    xFileSize: Some(file_size),
    xLock: Some(lock),
    xUnlock: Some(unlock),
    xCheckReservedLock: Some(check_reserved),
    xFileControl: Some(control),
    xSectorSize: Some(sector_size),
    xDeviceCharacteristics: Some(characteristics),
    xShmMap: None,
    xShmLock: None,
    xShmBarrier: None,
    xShmUnmap: None,
    xFetch: None,
    xUnfetch: None,
};

/// Make databases available to the SQLite in `rusqlite`, under this VFS name, for the
/// rest of the process. SQLite must not be called from threads that run Tokio tasks.
pub fn register(
    name: &CStr,
    runtime: Handle,
    client: AppendClient,
    options: Options,
) -> Result<()> {
    let sqlite = Sqlite {
        find: ffi::sqlite3_vfs_find,
        register: ffi::sqlite3_vfs_register,
        print: ffi::sqlite3_mprintf,
        parameter: Some(ffi::sqlite3_uri_parameter),
    };
    // SAFETY: all belong to the same SQLite.
    unsafe { install(sqlite, name, runtime, client, options) }
}

/// Functions of the SQLite library that uses the VFS.
pub struct Sqlite {
    pub find: Find,
    pub register: Register,
    pub print: Print,
    pub parameter: Option<UriParameter>,
}

/// # Safety
/// The functions must belong to the same SQLite library.
pub unsafe fn install(
    sqlite: Sqlite,
    name: &CStr,
    runtime: Handle,
    client: AppendClient,
    options: Options,
) -> Result<()> {
    // SAFETY: the default VFS lives forever, and so do the leaked copy and context. The
    // functions kept from the default do not use its private data.
    let code = unsafe {
        let default = (sqlite.find)(ptr::null());
        ensure!(!default.is_null(), "SQLite has no default VFS");
        let context = Context {
            runtime,
            client,
            options,
            print: sqlite.print,
            parameter: sqlite.parameter,
            hubs: Mutex::default(),
            names: Mutex::default(),
        };
        let vfs = Box::leak(Box::new(ffi::sqlite3_vfs {
            iVersion: 1,
            szOsFile: size_of::<File>() as c_int,
            mxPathname: 512,
            pNext: ptr::null_mut(),
            zName: Box::leak(name.to_owned().into_boxed_c_str()).as_ptr(),
            pAppData: Box::into_raw(Box::new(context)).cast(),
            xOpen: Some(open),
            xDelete: Some(delete),
            xAccess: Some(access),
            xFullPathname: Some(full_path),
            ..*default
        }));
        (sqlite.register)(vfs, 0)
    };
    ensure!(code == ffi::SQLITE_OK, "could not register the VFS: {code}");
    Ok(())
}

/// Remember that a journal was written.
fn tell(changes: &Option<Arc<AtomicBool>>) {
    if let Some(changes) = changes {
        changes.store(true, Ordering::Relaxed);
    }
}

impl Context {
    /// The database of a journal. SQLite keeps the names of both in one piece of memory,
    /// that of the journal behind the other. If this finds nothing, commits take longer.
    ///
    /// # Safety
    /// SQLite passed this name to `open`, for a journal.
    unsafe fn journaled(&self, name: *const c_char) -> Option<Arc<AtomicBool>> {
        let journal = unsafe { CStr::from_ptr(name) }.to_bytes();
        let names = self.names.lock().unwrap_or_else(PoisonError::into_inner);
        let (&at, changes) = names.range(..name as usize).next_back()?;
        // SAFETY: a name in the list belongs to a database that is open.
        let database = unsafe { CStr::from_ptr(at as *const c_char) }.to_bytes();
        let same = journal.strip_suffix(b"-journal") == Some(database);
        same.then(|| changes.clone())
    }

    async fn hub(&self, name: &str, make: bool, options: &Options) -> Result<Arc<Hub>> {
        let slot = {
            let mut hubs = self.hubs.lock().unwrap_or_else(PoisonError::into_inner);
            let key = (name.to_owned(), options.coordination);
            if !hubs.contains_key(&key) && hubs.len() >= 1000 {
                // Names that nobody uses now.
                hubs.retain(|_, slot| {
                    Arc::strong_count(slot) > 1
                        || slot.try_lock().is_ok_and(|hub| hub.strong_count() > 0)
                });
            }
            hubs.entry(key).or_default().clone()
        };
        let mut slot = slot.lock().await;
        if let Some(hub) = slot.upgrade() {
            return Ok(hub);
        }
        let client = &self.client;
        upkeep::check_name(name)?;
        let hub = match Hub::open(client, name, options).await? {
            Some(hub) => hub,
            None => {
                ensure!(make, "there is no database {name}");
                let created = upkeep::create(client, name).await;
                let hub = Hub::open(client, name, options).await?;
                match (hub, created) {
                    // Someone else can create it at the same moment.
                    (Some(hub), _) => hub,
                    (None, Err(error)) => return Err(error),
                    (None, Ok(())) => bail!("there is no database {name}"),
                }
            }
        };
        *slot = Arc::downgrade(&hub);
        Ok(hub)
    }
}

impl Database {
    fn open(
        context: &'static Context,
        name: &str,
        make: bool,
        coordination: Option<Coordination>,
    ) -> Result<Self> {
        let mut options = context.options.clone();
        options.coordination = coordination.unwrap_or(options.coordination);
        let hub = context
            .runtime
            .block_on(context.hub(name, make, &options))?;
        hub.join();
        let snapshot = hub.snapshot();
        Ok(Self {
            context,
            known: snapshot.state.seq,
            view: View::new(snapshot),
            hub,
            lock: 0,
            refused: false,
            turn: None,
            kept: Arc::default(),
            forget: false,
            after: 0,
            since: None,
            stamp: hlc::Timestamp::default(),
            certain: true,
            changes: Arc::default(),
            name: 0,
        })
    }

    /// Start a transaction.
    async fn begin(&mut self) -> Result<()> {
        self.refused = false;
        self.changes.store(false, Ordering::Relaxed);
        let kept = self
            .kept
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let mut snapshot = None;
        if let Some(turn) = kept {
            match self.hub.speculate(&turn).await {
                Ok(state) => {
                    // SQLite reads the first page before anything tells what for.
                    let certain = match self.reveals(&state).await? {
                        true => self.hub.settle(Some(&turn), &state.base).await,
                        false => Ok(()),
                    };
                    snapshot = certain.is_ok().then_some(state);
                    self.turn = Some(turn);
                }
                Err(error) => eprintln!("append-sqlite: {error:#}"),
            }
        }
        let snapshot = match snapshot {
            Some(snapshot) => snapshot,
            None => self.latest().await?,
        };
        let seq = snapshot.state.seq;
        self.certain = snapshot.base.accepted.is_none();
        if snapshot.state.changed > self.known || snapshot.base.accepted.is_some() {
            self.forget = true;
        }
        self.known = match snapshot.base.accepted {
            Some(_) => 0,
            None => seq,
        };
        self.view.reset(snapshot);
        Ok(())
    }

    async fn latest(&mut self) -> Result<Snapshot> {
        let now = Instant::now();
        let stale = now.checked_sub(self.context.options.staleness);
        self.hub.sync(stale.max(self.since).unwrap_or(now)).await?;
        let snapshot = self.hub.latest().await;
        if snapshot.state.seq >= self.after {
            return Ok(snapshot);
        }
        // An own commit went through a coordinator, together with others.
        self.hub.sync(now).await?;
        Ok(self.hub.latest().await)
    }

    /// Show the next transactions everything that was stored until this timestamp.
    fn wait_for(&mut self, stamp: hlc::Timestamp) {
        hlc::observe(stamp);
        if self.hub.tip().state.hlc < stamp {
            self.since = Some(Instant::now());
        }
    }

    /// Before a transaction writes. If writers have been in each other's way, they take
    /// turns from here to the commit.
    async fn reserve(&mut self) -> c_int {
        if self.turn.is_some() || self.hub.tip().heated().is_zero() {
            return ffi::SQLITE_OK;
        }
        let Some((turn, current)) = self.hub.turn(&self.view.snapshot.base).await else {
            return ffi::SQLITE_BUSY;
        };
        if current {
            self.turn = Some(turn);
            return ffi::SQLITE_OK;
        }
        // Too much has changed since it began. SQLite begins again by itself if nothing
        // was read yet, and otherwise the caller has to. Keep the turn for that.
        *self.kept.lock().unwrap_or_else(PoisonError::into_inner) = Some(turn);
        let kept = Arc::downgrade(&self.kept);
        tokio::spawn(async move {
            tokio::time::sleep(AGAIN).await;
            if let Some(kept) = kept.upgrade() {
                kept.lock().unwrap_or_else(PoisonError::into_inner).take();
            }
        });
        ffi::SQLITE_BUSY
    }

    /// Whether transactions that are not stored yet have changed something in the first
    /// page that a query can show, such as the schema.
    async fn reveals(&self, snapshot: &Snapshot) -> Result<bool> {
        let Some(new) = snapshot.layer.get(&0) else {
            return Ok(false);
        };
        let mut stored = snapshot.clone();
        stored.layer = Arc::default();
        let mut old = [0; BLOCK];
        let stored = View::new(stored);
        stored.read_at(&self.hub.store, 0, &mut old).await?;
        Ok(compare(&old, new).1)
    }

    /// Wait until what a transaction has seen is stored. A writer need not do this,
    /// because it can only be stored after that. But nothing else may leave a transaction
    /// that could turn out never to have been.
    async fn ascertain(&mut self) -> c_int {
        if !self.certain {
            let base = &self.view.snapshot.base;
            if let Err(error) = self.hub.settle(self.turn.as_ref(), base).await {
                eprintln!("append-sqlite: {error:#}");
                return ffi::SQLITE_BUSY_SNAPSHOT;
            }
            self.certain = true;
        }
        ffi::SQLITE_OK
    }

    fn end(&mut self) {
        self.turn = None;
        self.view.snapshot.base.accepted = None;
    }

    /// Publish what SQLite wrote, to commit a transaction or to undo one.
    async fn sync(&mut self) -> Result<c_int> {
        if self.refused {
            return Ok(ffi::SQLITE_OK);
        }
        let store = &self.hub.store;
        self.view.undo(store).await?;
        let Some(txn) = self.view.txn(store).await? else {
            return Ok(self.ascertain().await);
        };
        match self.hub.commit(txn, self.turn.take()).await {
            Outcome::Stored { frame, alone } => {
                self.after = frame.header.seq + 1;
                self.stamp = hlc::Timestamp::new(frame.header.time_ms, frame.header.tick);
                self.view.committed(store, alone.then_some(&frame));
                let state = &self.view.snapshot.state;
                // Otherwise there are changes that SQLite does not know of.
                self.known = if state.seq == self.after {
                    state.seq
                } else {
                    0
                };
                // What the transaction saw was stored before it or with it.
                self.view.snapshot.base.accepted = None;
                Ok(ffi::SQLITE_OK)
            }
            Outcome::Unknown(error) => {
                self.refused = true;
                self.view.snapshot.base.accepted = None;
                bail!("the outcome of a commit is unknown: {error}")
            }
            Outcome::Conflict | Outcome::Moved => {
                self.refused = true;
                self.view.snapshot.base.accepted = None;
                Ok(ffi::SQLITE_BUSY_SNAPSHOT)
            }
        }
    }

    /// SQLite asks this at the beginning of a transaction to see whether the pages that it
    /// has in memory are still right. If not, it reads again all that it needs.
    fn probe(&mut self, output: &mut [u8]) {
        if std::mem::take(&mut self.forget) {
            // This cannot be what it has seen last.
            let nonce = unique();
            output.copy_from_slice(&nonce.as_bytes()[..output.len()]);
            self.view.reads.clear();
        }
    }
}

/// # Safety
/// `file` was opened by `open`, and SQLite uses it from one thread at a time.
unsafe fn contents<'a>(file: *mut ffi::sqlite3_file) -> &'a mut Contents {
    unsafe { &mut *(*file.cast::<File>()).contents }
}

fn code(result: Result<()>, failure: c_int) -> c_int {
    match result {
        Ok(()) => ffi::SQLITE_OK,
        Err(error) => {
            // SQLite has only a number for the caller.
            eprintln!("append-sqlite: {error:#}");
            failure
        }
    }
}

/// A parameter of the URI by which a database was opened.
///
/// # Safety
/// SQLite passed this name to `open`.
unsafe fn parameter<'a>(
    context: &Context,
    name: ffi::sqlite3_filename,
    key: &CStr,
) -> Result<Option<&'a str>> {
    let Some(parameter) = context.parameter else {
        return Ok(None);
    };
    let value = unsafe { parameter(name, key.as_ptr()) };
    if value.is_null() {
        return Ok(None);
    }
    Ok(Some(unsafe { CStr::from_ptr(value) }.to_str()?))
}

unsafe extern "C" fn open(
    vfs: *mut ffi::sqlite3_vfs,
    name: ffi::sqlite3_filename,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    unsafe {
        // Without methods, SQLite does not call `close` for a file that failed to open.
        (*file).pMethods = ptr::null();
        let opened = if flags & ffi::SQLITE_OPEN_MAIN_DB == 0 || name.is_null() {
            let context: &'static Context = &*(*vfs).pAppData.cast::<Context>();
            let journal = flags & ffi::SQLITE_OPEN_MAIN_JOURNAL != 0 && !name.is_null();
            let changes = journal.then(|| context.journaled(name)).flatten();
            tell(&changes);
            Contents::Memory(Vec::new(), changes)
        } else {
            let context: &'static Context = &*(*vfs).pAppData.cast::<Context>();
            let make = flags & ffi::SQLITE_OPEN_CREATE != 0;
            let database = CStr::from_ptr(name).to_str();
            let database = database.context("the name is not UTF-8");
            let opened = database.and_then(|database| {
                let coordination = parameter(context, name, c"coordination")?;
                let coordination = coordination.map(str::parse).transpose()?;
                Database::open(context, database, make, coordination)
            });
            match opened {
                Ok(mut database) => {
                    database.name = name as usize;
                    let names = context.names.lock();
                    let mut names = names.unwrap_or_else(PoisonError::into_inner);
                    names.insert(database.name, database.changes.clone());
                    Contents::Database(Box::new(database))
                }
                Err(error) => return code(Err(error), ffi::SQLITE_CANTOPEN),
            }
        };
        (*file.cast::<File>()).contents = Box::into_raw(Box::new(opened));
        (*file).pMethods = &METHODS;
        if !out_flags.is_null() {
            *out_flags = flags;
        }
        ffi::SQLITE_OK
    }
}

unsafe extern "C" fn close(file: *mut ffi::sqlite3_file) -> c_int {
    let contents = unsafe { Box::from_raw((*file.cast::<File>()).contents) };
    if let Contents::Database(mut database) = *contents {
        let names = database.context.names.lock();
        names
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&database.name);
        let runtime = &database.context.runtime;
        runtime.block_on(async {
            database.turn.take();
            let kept = database.kept.lock();
            kept.unwrap_or_else(PoisonError::into_inner).take();
            if database.hub.quit() {
                database.hub.close().await;
            }
        });
    }
    ffi::SQLITE_OK
}

/// Where SQLite looks for changes: the counter, the size and the free pages.
const PROBE: (u64, usize) = (24, 16);

unsafe extern "C" fn read(
    file: *mut ffi::sqlite3_file,
    buffer: *mut c_void,
    length: c_int,
    offset: ffi::sqlite3_int64,
) -> c_int {
    let output = unsafe { slice::from_raw_parts_mut(buffer.cast::<u8>(), length as usize) };
    let offset = offset as u64;
    let size = match unsafe { contents(file) } {
        Contents::Memory(bytes, _) => {
            output.fill(0);
            let rest = bytes.get(offset as usize..).unwrap_or_default();
            let n = rest.len().min(output.len());
            output[..n].copy_from_slice(&rest[..n]);
            bytes.len() as u64
        }
        Contents::Database(database) => {
            if database.lock < ffi::SQLITE_LOCK_RESERVED && offset >= BLOCK as u64 {
                // This may be all that the transaction does.
                let runtime = &database.context.runtime;
                let result = runtime.block_on(database.ascertain());
                if result != ffi::SQLITE_OK {
                    return result;
                }
            }
            let result = database.view.read_at(&database.hub.store, offset, output);
            if let Err(error) = database.context.runtime.block_on(result) {
                return code(Err(error), ffi::SQLITE_IOERR_READ);
            }
            let block = (offset / BLOCK as u64) as u32;
            if let Some(blocks) = database.view.scan(block, database.hub.horizon()) {
                let state = database.view.snapshot.state.clone();
                let runtime = &database.context.runtime;
                database.hub.prefetch(runtime, state, blocks);
            }
            if (offset, output.len()) == PROBE {
                database.probe(output);
            } else {
                database.view.note(offset, output.len());
            }
            database.view.size()
        }
    };
    if offset + length as u64 > size {
        return ffi::SQLITE_IOERR_SHORT_READ;
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn write(
    file: *mut ffi::sqlite3_file,
    buffer: *const c_void,
    length: c_int,
    offset: ffi::sqlite3_int64,
) -> c_int {
    let source = unsafe { slice::from_raw_parts(buffer.cast::<u8>(), length as usize) };
    match unsafe { contents(file) } {
        Contents::Memory(bytes, changes) => {
            tell(changes);
            let end = offset as usize + source.len();
            if bytes.len() < end {
                bytes.resize(end, 0);
            }
            bytes[offset as usize..end].copy_from_slice(source);
            ffi::SQLITE_OK
        }
        Contents::Database(database) => {
            let store = &database.hub.store;
            let result = database.view.write_at(store, offset as u64, source);
            let result = database.context.runtime.block_on(result);
            code(result, ffi::SQLITE_IOERR_WRITE)
        }
    }
}

unsafe extern "C" fn truncate(file: *mut ffi::sqlite3_file, size: ffi::sqlite3_int64) -> c_int {
    match unsafe { contents(file) } {
        Contents::Memory(bytes, _) => {
            bytes.truncate(size as usize);
            ffi::SQLITE_OK
        }
        Contents::Database(database) => {
            let store = &database.hub.store;
            let result = database.view.set_size(store, size as u64);
            let result = database.context.runtime.block_on(result);
            code(result, ffi::SQLITE_IOERR_TRUNCATE)
        }
    }
}

fn publish(database: &mut Database) -> c_int {
    let runtime = &database.context.runtime;
    match runtime.block_on(database.sync()) {
        Ok(code) => code,
        Err(error) => code(Err(error), ffi::SQLITE_IOERR_FSYNC),
    }
}

unsafe extern "C" fn sync(file: *mut ffi::sqlite3_file, _: c_int) -> c_int {
    match unsafe { contents(file) } {
        Contents::Memory(..) => ffi::SQLITE_OK,
        Contents::Database(database) => publish(database),
    }
}

unsafe extern "C" fn file_size(file: *mut ffi::sqlite3_file, size: *mut i64) -> c_int {
    let length = match unsafe { contents(file) } {
        Contents::Memory(bytes, _) => bytes.len() as u64,
        Contents::Database(database) => database.view.size(),
    };
    unsafe { *size = length as i64 };
    ffi::SQLITE_OK
}

unsafe extern "C" fn lock(file: *mut ffi::sqlite3_file, level: c_int) -> c_int {
    if let Contents::Database(database) = unsafe { contents(file) } {
        let runtime = &database.context.runtime;
        if database.lock == ffi::SQLITE_LOCK_NONE {
            if let Err(error) = runtime.block_on(database.begin()) {
                return code(Err(error), ffi::SQLITE_IOERR_LOCK);
            }
        } else if database.lock < level && level == ffi::SQLITE_LOCK_RESERVED {
            let result = runtime.block_on(database.reserve());
            if result != ffi::SQLITE_OK {
                return result;
            }
        } else if level == ffi::SQLITE_LOCK_EXCLUSIVE && !database.changes.load(Ordering::Relaxed) {
            // SQLite commits a transaction that has changed nothing. It does not commit
            // again if this refuses.
            let result = runtime.block_on(database.ascertain());
            if result != ffi::SQLITE_OK {
                return result;
            }
        }
        database.lock = database.lock.max(level);
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn unlock(file: *mut ffi::sqlite3_file, level: c_int) -> c_int {
    if let Contents::Database(database) = unsafe { contents(file) } {
        if level == ffi::SQLITE_LOCK_NONE && database.lock != level {
            let _runtime = database.context.runtime.enter();
            database.end();
        }
        database.lock = database.lock.min(level);
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn check_reserved(_: *mut ffi::sqlite3_file, out: *mut c_int) -> c_int {
    unsafe { *out = 0 };
    ffi::SQLITE_OK
}

unsafe extern "C" fn control(
    file: *mut ffi::sqlite3_file,
    operation: c_int,
    argument: *mut c_void,
) -> c_int {
    let Contents::Database(database) = (unsafe { contents(file) }) else {
        return ffi::SQLITE_NOTFOUND;
    };
    match operation {
        // Comes at each commit, even with `PRAGMA synchronous=OFF`.
        ffi::SQLITE_FCNTL_SYNC => publish(database),
        ffi::SQLITE_FCNTL_PRAGMA => {
            // SAFETY: SQLite passes the pragma's name and its argument or null.
            let words = unsafe { slice::from_raw_parts(argument.cast::<*const c_char>(), 3) };
            let word = |i: usize| {
                let word = words[i];
                if word.is_null() {
                    return String::new();
                }
                unsafe { CStr::from_ptr(word) }
                    .to_string_lossy()
                    .to_lowercase()
            };
            // In exclusive mode SQLite does not tell others of its changes, and there
            // is no lock that would keep them out. Without a journal it cannot undo a
            // transaction that is refused.
            let refused = [("locking_mode", "exclusive"), ("journal_mode", "off")];
            if refused.contains(&(word(1).as_str(), word(2).as_str())) {
                return ffi::SQLITE_ERROR;
            }
            let answer = |database: &Database, hlc: u64| {
                let text = CString::new(hlc.to_string()).expect("digits");
                let result = argument.cast::<*mut c_char>();
                // SAFETY: SQLite takes the result from the first word, and frees it.
                unsafe { *result = (database.context.print)(c"%s".as_ptr(), text.as_ptr()) };
                ffi::SQLITE_OK
            };
            match word(1).as_str() {
                "s3append_hlc" => answer(
                    database,
                    database.view.snapshot.state.hlc.0.max(database.stamp.0),
                ),
                "s3append_after" => {
                    let Ok(hlc) = word(2).trim_matches('\'').parse() else {
                        return ffi::SQLITE_ERROR;
                    };
                    database.wait_for(hlc::Timestamp(hlc));
                    // Python takes a result without a name for a lack of memory.
                    answer(database, hlc)
                }
                _ => ffi::SQLITE_NOTFOUND,
            }
        }
        _ => ffi::SQLITE_NOTFOUND,
    }
}

unsafe extern "C" fn sector_size(_: *mut ffi::sqlite3_file) -> c_int {
    BLOCK as c_int
}

unsafe extern "C" fn characteristics(_: *mut ffi::sqlite3_file) -> c_int {
    0
}

/// Files in memory go away when they are closed.
unsafe extern "C" fn delete(_: *mut ffi::sqlite3_vfs, _: *const c_char, _: c_int) -> c_int {
    ffi::SQLITE_OK
}

/// SQLite asks this for journals that a crash left behind, which cannot exist.
unsafe extern "C" fn access(
    _: *mut ffi::sqlite3_vfs,
    _: *const c_char,
    _: c_int,
    out: *mut c_int,
) -> c_int {
    unsafe { *out = 0 };
    ffi::SQLITE_OK
}

unsafe extern "C" fn full_path(
    _: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    length: c_int,
    out: *mut c_char,
) -> c_int {
    unsafe {
        let name = CStr::from_ptr(name).to_bytes_with_nul();
        if name.len() > length as usize {
            return ffi::SQLITE_CANTOPEN;
        }
        ptr::copy_nonoverlapping(name.as_ptr().cast(), out, name.len());
    }
    ffi::SQLITE_OK
}
