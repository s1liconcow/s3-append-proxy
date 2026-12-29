//! The entry point for programs that load this library as a SQLite extension.
use crate::{
    vfs::{install, Find, Options, Print, Register, Sqlite, UriParameter},
    AppendClient,
};
use anyhow::{ensure, Context, Result};
use rusqlite::ffi;
use std::{
    ffi::{c_char, c_int, c_void, CString},
    ptr,
    sync::Mutex,
};
use tokio::runtime::{Builder, Runtime};

/// Positions in `sqlite3_api_routines`, whose order never changes.
const LIBVERSION_NUMBER: usize = 67;
const MPRINTF: usize = 69;
const VFS_FIND: usize = 141;
const VFS_REGISTER: usize = 142;
const URI_PARAMETER: usize = 189;

static RUNTIME: Mutex<Option<Runtime>> = Mutex::new(None);

unsafe fn load(api: *const *const c_void) -> Result<()> {
    let mut runtime = RUNTIME.lock().unwrap_or_else(|lock| lock.into_inner());
    if runtime.is_some() {
        // Another connection of this process loaded it.
        return Ok(());
    }
    // SAFETY: SQLite passes its table of functions, and has had these since 3.5, except
    // for the last.
    let sqlite = unsafe {
        let version = ptr::read(
            api.add(LIBVERSION_NUMBER)
                .cast::<extern "C" fn() -> c_int>(),
        );
        let (find, register) = (*api.add(VFS_FIND), *api.add(VFS_REGISTER));
        ensure!(!find.is_null() && !register.is_null(), "SQLite is too old");
        Sqlite {
            find: std::mem::transmute::<*const c_void, Find>(find),
            register: std::mem::transmute::<*const c_void, Register>(register),
            print: ptr::read(api.add(MPRINTF).cast::<Print>()),
            parameter: (version() >= 3_007_016)
                .then(|| ptr::read(api.add(URI_PARAMETER).cast::<UriParameter>())),
        }
    };
    let options = Options::from_env()?;
    let endpoint = std::env::var("APPEND_ENDPOINT");
    let endpoint = endpoint.unwrap_or_else(|_| "http://127.0.0.1:8787".into());
    let client = AppendClient::builder(endpoint.parse().context("APPEND_ENDPOINT")?);
    let client = client
        .allow_http(std::env::var("APPEND_ALLOW_HTTP").is_ok_and(|v| v == "1") || local(&endpoint));
    let client = match std::env::var("APPEND_BEARER_TOKEN") {
        Ok(token) => client.bearer_token(token),
        Err(_) => client,
    };
    let new = Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("append-sqlite")
        .enable_all()
        .build()?;
    let handle = new.handle().clone();
    // SAFETY: all come from the SQLite that will use the VFS.
    unsafe { install(sqlite, c"s3append", handle, client.build()?, options)? };
    *runtime = Some(new);
    Ok(())
}

/// Whether requests stay on this host, so that they need no encryption.
pub fn local(endpoint: &str) -> bool {
    ["http://127.0.0.1", "http://localhost", "http://[::1]"]
        .iter()
        .filter_map(|host| endpoint.strip_prefix(host))
        .any(|rest| rest.is_empty() || rest.starts_with([':', '/']))
}

/// # Safety
/// Only SQLite may call this, as the entry point of an extension.
#[no_mangle]
pub unsafe extern "C" fn sqlite3_appendsqlite_init(
    _db: *mut ffi::sqlite3,
    message: *mut *mut c_char,
    api: *const *const c_void,
) -> c_int {
    let result = std::panic::catch_unwind(|| unsafe { load(api) });
    let error = match result {
        // The VFS stays registered, so the library must stay loaded.
        Ok(Ok(())) => return ffi::SQLITE_OK_LOAD_PERMANENTLY,
        Ok(Err(error)) => format!("{error:#}"),
        Err(_) => "the extension failed to start".into(),
    };
    if let (false, Ok(error)) = (message.is_null(), CString::new(error)) {
        // SAFETY: SQLite frees this message, so its own allocator has to make it.
        unsafe {
            let print = ptr::read(api.add(MPRINTF).cast::<Print>());
            *message = print(c"%s".as_ptr(), error.as_ptr());
        }
    }
    ffi::SQLITE_ERROR
}
