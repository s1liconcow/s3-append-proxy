use super::*;
use crate::{ahead::AHEAD, lanes::overlap, parse_range, ReadResult};
use futures::{
    future::{join_all, BoxFuture, Shared},
    stream, FutureExt, StreamExt,
};
use std::collections::BTreeMap;
use tokio::sync::OwnedRwLockReadGuard;

/// Parts of blocks that are being fetched. A block with this digest never changes, so
/// what an older index said about it is still right.
type Ahead = BTreeMap<(String, u64, u64), Shared<BoxFuture<'static, Option<Bytes>>>>;

pub(crate) struct View {
    found: Found,
    pub etag: String,
    partial: bool,
    storage: Storage,
    ahead: Ahead,
    pin: OwnedRwLockReadGuard<()>,
    pub length: u64,
    pub start: u64,
}

/// Where a range is.
struct Found {
    start: u64,
    length: u64,
    generation: u64,
    range: Range<u64>,
    spans: Vec<Vec<Arc<Record>>>,
}

fn place(span: &[Arc<Record>]) -> Range<u64> {
    let last = &span[span.len() - 1];
    span[0].pos..last.pos + last.row.length
}

fn name(span: &[Arc<Record>]) -> (String, u64, u64) {
    let place = place(span);
    (span[0].block.digest.clone(), place.start, place.end)
}

impl Index {
    fn find(&self, key: &str, header: Option<&str>, head: bool) -> Result<Found, ProxyError> {
        let log = self.objects.get(key).ok_or(ProxyError::NotFound)?;
        let last = &log.rows.back().ok_or(ProxyError::Corrupt)?.row;
        let start = log.rows.front().ok_or(ProxyError::Corrupt)?.row.offset;
        let length = last.offset + last.length;
        let range = if head || header.is_none() {
            start..length
        } else {
            parse_range(header, length)?
        };
        if range.start < start {
            return Err(ProxyError::RangeNotSatisfiable(length));
        }
        // Adjacent records in compacted blocks cost a single S3 range GET.
        let mut spans: Vec<Vec<Arc<Record>>> = Vec::new();
        if !head {
            let lower = log
                .rows
                .partition_point(|r| r.row.offset + r.row.length <= range.start);
            let upper = log.rows.partition_point(|r| r.row.offset < range.end);
            for record in log.rows.range(lower..upper).cloned() {
                if let Some(span) = spans.last_mut() {
                    let prev = span.last().unwrap();
                    if Arc::ptr_eq(&prev.block, &record.block)
                        && prev.pos + prev.row.length == record.pos
                        && record.pos + record.row.length - span[0].pos <= 8 << 20
                    {
                        span.push(record);
                        continue;
                    }
                }
                spans.push(vec![record]);
            }
        }
        Ok(Found {
            start,
            length,
            generation: last.generation,
            range,
            spans,
        })
    }
}

impl Shard {
    /// Begin to fetch what the present index says about a range.
    fn ahead(&self, key: &str, header: Option<&str>) -> Ahead {
        let found = self.index.try_lock().ok().and_then(|slot| {
            let index = slot.as_ref()?;
            index.find(key, Some(header?), false).ok()
        });
        let mut spans = found.map_or(vec![], |found| found.spans);
        spans.retain(|span| span[0].block.inline.is_empty());
        let sizes = spans.iter().map(|span| place(span).end - place(span).start);
        let few = spans.len() <= self.storage.service.config.prefetch;
        if !few || sizes.sum::<u64>() > AHEAD {
            return Ahead::new();
        }
        let fetch = |span: &Vec<Arc<Record>>| {
            let (storage, block, place) =
                (self.storage.clone(), span[0].block.clone(), place(span));
            let duration = storage.service.config.io_timeout;
            async move {
                let bytes = timeout(duration, storage.range(&block, place)).await;
                bytes.ok()?.ok()
            }
            .boxed()
            .shared()
        };
        spans.iter().map(|span| (name(span), fetch(span))).collect()
    }
}

impl Wal {
    pub(crate) async fn view(
        &self,
        key: &str,
        header: Option<&str>,
        head: bool,
    ) -> Result<View, ProxyError> {
        validate_object_key(key).map_err(crate::core_error)?;
        let shard = &self.group(key).shard;
        let pin = shard.readers.clone().read_owned().await;
        let ahead = match head {
            true => Ahead::new(),
            false => shard.ahead(key, header),
        };
        let mut all = join_all(ahead.values().cloned());
        let (guard, _) = overlap(shard.fresh(), &mut all).await;
        let found = {
            let guard = guard?;
            let index = guard.as_ref().ok_or(ProxyError::Corrupt)?;
            index.find(key, header, head)?
        };
        let (start, length) = (found.start, found.length);
        let etag = format!(
            "\"{}\"",
            digest_hex(format!("{key}:{start}:{length}:{}", found.generation).as_bytes())
        );
        Ok(View {
            length,
            start,
            etag,
            partial: header.is_some() || start > 0,
            found,
            storage: shard.storage.clone(),
            ahead,
            pin,
        })
    }

    pub async fn read(&self, key: &str, range: Option<&str>) -> Result<ReadResult, ProxyError> {
        Ok(self.view(key, range, false).await?.read())
    }
}

impl View {
    pub fn read(self) -> ReadResult {
        let storage = self.storage;
        let Found { range, spans, .. } = self.found;
        let sizes = spans.iter().map(|span| place(span).end - place(span).start);
        let window = crate::window(&storage.service.config, sizes.max().unwrap_or(0));
        let guard = Arc::new(self.pin);
        let (ahead, whole) = (self.ahead, range.clone());
        let body = stream::iter(spans)
            .map(move |span| {
                let storage = storage.clone();
                let range = whole.clone();
                let guard = guard.clone();
                let ahead = ahead.get(&name(&span)).cloned();
                async move {
                    let _guard = guard;
                    let first = &span[0];
                    let data = match ahead {
                        Some(data) => data.await,
                        None => None,
                    };
                    let data = match data {
                        Some(data) => data,
                        None => storage.range(&first.block, place(&span)).await?,
                    };
                    for r in &span {
                        let i = (r.pos - first.pos) as usize;
                        r.row.verify(&data[i..i + r.row.length as usize])?;
                    }
                    let from = range.start.saturating_sub(first.row.offset) as usize;
                    let to = (range.end - first.row.offset).min(data.len() as u64) as usize;
                    Ok(data.slice(from..to))
                }
            })
            .buffered(window)
            .boxed();
        ReadResult {
            full_length: self.length,
            range,
            partial: self.partial,
            etag: self.etag,
            stream: body,
        }
    }
}
