use super::*;
use crate::{parse_range, ReadResult};
use futures::{stream, StreamExt};
use tokio::sync::OwnedRwLockReadGuard;

pub(crate) struct View {
    pub length: u64,
    pub start: u64,
    pub etag: String,
    range: Range<u64>,
    partial: bool,
    records: Vec<Arc<Record>>,
    storage: Storage,
    pin: OwnedRwLockReadGuard<()>,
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
        let mut guard = shard.index.lock().await;
        let index = shard.refresh(&mut guard).await?;
        let log = index.objects.get(key).ok_or(ProxyError::NotFound)?;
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
        let records = if head {
            vec![]
        } else {
            let lower = log
                .rows
                .partition_point(|r| r.row.offset + r.row.length <= range.start);
            let upper = log.rows.partition_point(|r| r.row.offset < range.end);
            log.rows.range(lower..upper).cloned().collect()
        };
        let etag = format!(
            "\"{}\"",
            digest_hex(format!("{key}:{start}:{length}:{}", last.generation).as_bytes())
        );
        Ok(View {
            length,
            start,
            etag,
            range,
            partial: header.is_some() || start > 0,
            records,
            storage: shard.storage.clone(),
            pin,
        })
    }

    pub async fn read(&self, key: &str, range: Option<&str>) -> Result<ReadResult, ProxyError> {
        Ok(self.view(key, range, false).await?.read())
    }
}

impl View {
    pub fn read(self) -> ReadResult {
        // Adjacent records in compacted blocks cost a single S3 range GET.
        let mut spans: Vec<Vec<Arc<Record>>> = Vec::new();
        for record in self.records {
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
        let storage = self.storage;
        let prefetch = storage.service.config.prefetch;
        let range = self.range.clone();
        let guard = Arc::new(self.pin);
        let body = stream::iter(spans)
            .map(move |span| {
                let storage = storage.clone();
                let range = range.clone();
                let guard = guard.clone();
                async move {
                    let _guard = guard;
                    let first = &span[0];
                    let last = span.last().unwrap();
                    let data = storage
                        .range(&first.block, first.pos..last.pos + last.row.length)
                        .await?;
                    for r in &span {
                        let i = (r.pos - first.pos) as usize;
                        r.row.verify(&data[i..i + r.row.length as usize])?;
                    }
                    let from = range.start.saturating_sub(first.row.offset) as usize;
                    let to = (range.end - first.row.offset).min(data.len() as u64) as usize;
                    Ok(data.slice(from..to))
                }
            })
            .buffered(prefetch)
            .boxed();
        ReadResult {
            full_length: self.length,
            range: self.range,
            partial: self.partial,
            etag: self.etag,
            stream: body,
        }
    }
}
