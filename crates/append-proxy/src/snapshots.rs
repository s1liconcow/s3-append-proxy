//! WAL3-style immutable prefix snapshots. Only the small root is CAS-replaced.
//! The two fixed fanouts cover the service's 100,000-entry limit with at most
//! 48 directory pointers, 31 page pointers and 64 inline receipts.
use crate::{core_error, read_bounded, AppendReply, AppendService, Config, ProxyError, Write};
use append_core::{
    digest_hex, plan_receipt, valid_digest, validate_entries, Entry, Manifest, ReceiptPlan,
    FORMAT_VERSION,
};
use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use hashlink::LinkedHashMap;
use object_store::{path::Path, UpdateVersion};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    ops::Range,
    sync::{Arc, Mutex},
};
use tokio::time::timeout;

const PAGED: u32 = 2;
const PAGE: usize = 64;
const FANOUT: usize = 32;
const CACHED_DIRECTORIES: usize = 128;

type Result<T> = std::result::Result<T, ProxyError>;

pub(super) struct Head {
    pub root: Arc<Root>,
    pub version: UpdateVersion,
    pub etag: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Root {
    format: u32,
    pub generation: u64,
    pub length: u64,
    entries: Vec<Entry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    directories: Vec<Span>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pages: Vec<Page>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    checksum: String,
}

/// The root of an object that does not exist yet.
impl Default for Root {
    fn default() -> Self {
        Manifest::default().into()
    }
}

impl From<Manifest> for Root {
    fn from(m: Manifest) -> Self {
        Self {
            format: m.format,
            generation: m.generation,
            length: m.length,
            entries: m.entries,
            directories: Vec::new(),
            pages: Vec::new(),
            checksum: String::new(),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Span {
    start: u64,
    end: u64,
    sha256: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    span: Span,
    // A negative filter only. Even an exact fingerprint hit must load the page
    // and compare the complete request ID and intent before returning a receipt.
    ids: Vec<u32>,
}

fn fingerprint(id: &str) -> u32 {
    u32::from_be_bytes(Sha256::digest(id.as_bytes())[..4].try_into().unwrap())
}

fn fingerprints(entries: &[Entry]) -> Vec<u32> {
    entries.iter().map(|e| fingerprint(&e.request_id)).collect()
}

fn checked(condition: bool) -> Result<()> {
    condition.then_some(()).ok_or(ProxyError::Corrupt)
}

fn check_entries(config: &Config, entries: &[Entry], start: u64, end: u64) -> Result<()> {
    checked(
        entries
            .iter()
            .all(|e| e.length <= config.max_append_bytes as u64),
    )?;
    validate_entries(entries, start, end).map_err(|_| ProxyError::Corrupt)
}

impl Span {
    fn path(&self) -> String {
        format!("snapshots/{}", self.sha256)
    }

    fn intersects(&self, range: &Range<u64>) -> bool {
        self.start < range.end && self.end > range.start
    }

    fn check(&self, next: u64) -> Result<u64> {
        checked(self.start == next && self.start < self.end && valid_digest(&self.sha256))?;
        Ok(self.end)
    }

    async fn fetch<T: DeserializeOwned>(&self, service: &AppendService) -> Result<T> {
        let bytes = timeout(service.config.io_timeout, async {
            let object = service
                .store
                .get(&service.location(&self.path()))
                .await
                .map_err(|e| match e {
                    object_store::Error::NotFound { .. } => ProxyError::Corrupt,
                    _ => ProxyError::Backend,
                })?;
            read_bounded(object, service.config.max_manifest_bytes).await
        })
        .await
        .map_err(|_| ProxyError::Backend)??;
        checked(digest_hex(&bytes) == self.sha256)?;
        serde_json::from_slice(&bytes).map_err(|_| ProxyError::Corrupt)
    }
}

fn check_pages(pages: &[Page], mut next: u64) -> Result<u64> {
    for page in pages {
        checked(page.ids.len() == PAGE)?;
        next = page.span.check(next)?;
    }
    Ok(next)
}

impl Page {
    async fn fetch(&self, service: &AppendService) -> Result<Vec<Entry>> {
        let entries: Vec<Entry> = self.span.fetch(service).await?;
        checked(entries.len() == PAGE && fingerprints(&entries) == self.ids)?;
        check_entries(&service.config, &entries, self.span.start, self.span.end)?;
        Ok(entries)
    }
}

// Cache only verified, immutable directories. The mutable root always comes
// from the store. An offline mark pass bypasses this cache entirely.
#[derive(Default)]
pub(super) struct DirectoryCache(Mutex<LinkedHashMap<String, Arc<Vec<Page>>>>);

impl DirectoryCache {
    async fn get(
        &self,
        service: &AppendService,
        span: &Span,
        fresh: bool,
    ) -> Result<Arc<Vec<Page>>> {
        if !fresh {
            if let Some(pages) = self.0.lock().unwrap().to_back(&span.sha256).cloned() {
                checked(
                    pages[0].span.start == span.start && pages[FANOUT - 1].span.end == span.end,
                )?;
                return Ok(pages);
            }
        }
        let pages: Vec<Page> = span.fetch(service).await?;
        checked(pages.len() == FANOUT && check_pages(&pages, span.start)? == span.end)?;
        let pages = Arc::new(pages);
        if !fresh {
            let mut cache = self.0.lock().unwrap();
            cache.insert(span.sha256.clone(), pages.clone());
            if cache.len() > CACHED_DIRECTORIES {
                cache.pop_front();
            }
        }
        Ok(pages)
    }
}

fn encode<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|_| ProxyError::Corrupt)
}

impl Root {
    pub fn decode(bytes: &[u8], config: &Config) -> Result<Self> {
        let mut root: Self = serde_json::from_slice(bytes).map_err(|_| ProxyError::Corrupt)?;
        checked(root.generation <= config.max_entries as u64)?;
        match root.format {
            FORMAT_VERSION => checked(
                root.directories.is_empty() && root.pages.is_empty() && root.checksum.is_empty(),
            )?,
            PAGED => {
                checked(
                    (!root.pages.is_empty() || !root.directories.is_empty())
                        && root.pages.len() < FANOUT
                        && (1..=PAGE).contains(&root.entries.len()),
                )?;
                // Protect the negative lookup filter as well as the byte ranges.
                let checksum = std::mem::take(&mut root.checksum);
                checked(digest_hex(&encode(&root)?) == checksum)?;
            }
            _ => return Err(ProxyError::Corrupt),
        }
        let count =
            (root.directories.len() * FANOUT + root.pages.len()) * PAGE + root.entries.len();
        checked(root.generation == count as u64)?;
        let mut next = 0;
        for span in &root.directories {
            next = span.check(next)?;
        }
        next = check_pages(&root.pages, next)?;
        check_entries(config, &root.entries, next, root.length)?;
        Ok(root)
    }

    async fn directories(
        &self,
        service: &AppendService,
        range: Range<u64>,
        fresh: bool,
    ) -> Result<Vec<Arc<Vec<Page>>>> {
        let reads: Vec<_> = self
            .directories
            .iter()
            .filter(|s| s.intersects(&range))
            .map(|span| service.directories.get(service, span, fresh))
            .collect();
        stream::iter(reads)
            .buffered(service.config.prefetch)
            .try_collect()
            .await
    }

    /// The entries of a range, if they need no pages.
    pub fn tail(&self, range: &Range<u64>) -> Option<Vec<Entry>> {
        let start = self.entries.first()?.offset;
        (start <= range.start && range.end <= self.length).then(|| {
            let entries = self.entries.iter();
            let within = |e: &&Entry| e.offset < range.end && e.offset + e.length > range.start;
            entries.filter(within).cloned().collect()
        })
    }

    /// Roughly the memory that this takes.
    pub fn weight(&self) -> usize {
        let ids = self.pages.len() * PAGE * size_of::<u32>();
        512 + 512 * self.entries.len() + ids + 128 * self.directories.len()
    }

    /// The tail may also contain earlier writes from this uncommitted batch.
    async fn find(
        &self,
        service: &AppendService,
        id: &str,
        cached: &mut Option<(usize, Vec<Entry>)>,
    ) -> Result<Option<(u64, Entry)>> {
        if let Some((i, entry)) = self
            .entries
            .iter()
            .enumerate()
            .find(|(_, e)| e.request_id == id)
        {
            let base = self.generation - self.entries.len() as u64;
            return Ok(Some((base + i as u64 + 1, entry.clone())));
        }
        if self.pages.is_empty() && self.directories.is_empty() {
            return Ok(None);
        }
        let tag = fingerprint(id);
        let dirs = self.directories(service, 0..self.length, false).await?;
        for (index, page) in dirs
            .iter()
            .flat_map(|d| d.iter())
            .chain(&self.pages)
            .enumerate()
        {
            if page.ids.contains(&tag) {
                // Retrying an ordered pack should read each page once.
                if cached.as_ref().is_none_or(|(n, _)| *n != index) {
                    *cached = Some((index, page.fetch(service).await?));
                }
                let entries = &cached.as_ref().unwrap().1;
                if let Some((i, entry)) =
                    entries.iter().enumerate().find(|(_, e)| e.request_id == id)
                {
                    return Ok(Some(((index * PAGE + i + 1) as u64, entry.clone())));
                }
            }
        }
        Ok(None)
    }

    pub async fn plan(
        &mut self,
        service: &AppendService,
        writes: &[Write<'_>],
        segment: &str,
    ) -> Result<AppendReply> {
        let before = self.generation;
        let mut last = None;
        let mut offset = 0;
        let mut cached = None;
        for write in writes {
            let input = &write.input;
            let found = self.find(service, &input.request_id, &mut cached).await?;
            let plan = plan_receipt(
                self.length,
                self.generation,
                found
                    .as_ref()
                    .map(|(generation, entry)| (*generation, entry)),
                input,
                service.config.max_entries,
            )
            .map_err(core_error)?;
            let receipt = match plan {
                ReceiptPlan::Existing(receipt) => receipt,
                ReceiptPlan::Commit(receipt) => {
                    let mut entry = Entry::from_commit(input, &receipt);
                    if writes.len() > 1 {
                        entry.segment = format!("{segment}/{offset}");
                    }
                    self.entries.push(entry);
                    self.generation = receipt.generation;
                    self.length = receipt.total_length;
                    receipt
                }
            };
            checked(write.committed.is_none_or(|expected| *expected == receipt))?;
            last = Some(receipt);
            offset += input.length;
        }
        Ok(AppendReply {
            receipt: last.ok_or(ProxyError::Corrupt)?,
            replayed: before == self.generation,
        })
    }

    /// Seal whole pages, leaving the newest receipt inline. All new objects
    /// are prepared locally so their conditional PUTs can overlap the payload.
    pub fn prepare(mut self, service: &AppendService) -> Result<Publication> {
        let mut publication = Publication::default();
        if self.format == PAGED || (!service.flat_manifests && self.entries.len() > PAGE) {
            self.format = PAGED;
            let cut = (self.entries.len() - 1) / PAGE * PAGE;
            for entries in self.entries[..cut].as_chunks::<PAGE>().0 {
                let last = &entries[PAGE - 1];
                let span = publication.add(
                    entries[0].offset,
                    last.offset + last.length,
                    entries.as_slice(),
                )?;
                self.pages.push(Page {
                    span,
                    ids: fingerprints(entries),
                });
                if self.pages.len() == FANOUT {
                    self.directories.push(publication.add(
                        self.pages[0].span.start,
                        self.pages[FANOUT - 1].span.end,
                        &self.pages,
                    )?);
                    self.pages.clear();
                }
            }
            self.entries.drain(..cut);
            self.checksum = digest_hex(&encode(&self)?);
        }
        publication.bytes = encode(&self)?.into();
        // As it is after decoding.
        self.checksum.clear();
        publication.root = self;
        let max = service.config.max_manifest_bytes;
        if publication.bytes.len() > max || publication.objects.iter().any(|(_, b)| b.len() > max) {
            return Err(ProxyError::Full);
        }
        Ok(publication)
    }

    /// Select only pages intersecting the requested bytes. The full traversal
    /// also supports cold archive imports, public snapshots, and offline GC.
    pub async fn entries(
        self,
        service: &AppendService,
        range: Range<u64>,
        mut live: Option<&mut HashSet<Path>>,
    ) -> Result<Vec<Entry>> {
        let dirs = self
            .directories(service, range.clone(), live.is_some())
            .await?;
        let pages = dirs
            .iter()
            .flat_map(|d| d.iter())
            .chain(&self.pages)
            .filter(|p| p.span.intersects(&range));
        if let Some(mark) = live.as_mut() {
            for span in self
                .directories
                .iter()
                .chain(pages.clone().map(|p| &p.span))
            {
                mark.insert(service.location(&span.path()));
            }
        }
        let reads: Vec<_> = pages.map(|p| p.fetch(service)).collect();
        let batches: Vec<Vec<Entry>> = stream::iter(reads)
            .buffered(service.config.prefetch)
            .try_collect()
            .await?;
        let mut entries = Vec::with_capacity(batches.len() * PAGE + self.entries.len());
        for batch in batches {
            entries.extend(batch);
        }
        entries.extend(self.entries);
        Ok(entries)
    }

    pub async fn materialize(
        self,
        service: &AppendService,
        live: Option<&mut HashSet<Path>>,
    ) -> Result<Manifest> {
        let length = self.length;
        let generation = self.generation;
        let entries = self.entries(service, 0..length, live).await?;
        let manifest = Manifest {
            format: FORMAT_VERSION,
            generation,
            length,
            entries,
        };
        manifest.validate().map_err(|_| ProxyError::Corrupt)?;
        Ok(manifest)
    }
}

#[derive(Default)]
pub(super) struct Publication {
    pub root: Root,
    pub bytes: Bytes,
    pub objects: Vec<(String, Bytes)>,
}

impl Publication {
    fn add<T: Serialize + ?Sized>(&mut self, start: u64, end: u64, value: &T) -> Result<Span> {
        let bytes = encode(value)?;
        let span = Span {
            start,
            end,
            sha256: digest_hex(&bytes),
        };
        self.objects.push((span.path(), bytes.into()));
        Ok(span)
    }
}
