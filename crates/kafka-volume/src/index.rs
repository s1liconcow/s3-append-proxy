//! The in-memory map contains only live, non-zero extents. Reads pin immutable
//! blobs so that an overlapping write or discard can publish concurrently.
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, ops::Range, sync::Arc};

pub(crate) const BATCH_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const BATCH_OPS: usize = 128;
pub(crate) const INLINE_LIMIT: usize = 64 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Change {
    pub offset: u64,
    pub length: u32,
    pub data: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Record {
    pub sequence: u64,
    pub writer: String,
    pub changes: Vec<Change>,
    #[serde(default)]
    pub inline: usize,
}

#[derive(Debug)]
pub(crate) struct Blob {
    pub sequence: u64,
    pub key: String,
    pub start: u64,
    pub length: usize,
}

impl Record {
    pub fn validate(&self, sequence: u64, size: u64) -> Result<usize> {
        ensure!(self.sequence == sequence, "non-contiguous volume journal");
        ensure!(
            self.writer.len() == 32 && self.writer.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid journal writer ID"
        );
        ensure!(self.changes.len() <= BATCH_OPS, "oversize journal batch");
        let mut length = 0usize;
        for change in &self.changes {
            ensure!(
                change.length > 0
                    && change.offset <= size
                    && u64::from(change.length) <= size - change.offset,
                "journal extent outside volume"
            );
            if change.data {
                length = length
                    .checked_add(change.length as usize)
                    .filter(|n| *n <= BATCH_BYTES)
                    .ok_or_else(|| anyhow::anyhow!("oversize data blob"))?;
            }
        }
        ensure!(
            self.inline == 0 || (self.inline == length && length <= INLINE_LIMIT),
            "invalid inline payload length"
        );
        Ok(length)
    }
}

#[derive(Clone)]
struct Extent {
    end: u64,
    blob: Arc<Blob>,
    start_in_blob: usize,
}

pub(crate) struct ReadPart {
    pub blob: Arc<Blob>,
    pub source: Range<usize>,
    pub target: usize,
}

#[derive(Default)]
pub(crate) struct Index(BTreeMap<u64, Extent>);

impl Index {
    pub fn apply(&mut self, changes: &[Change], blob: &Arc<Blob>) {
        let mut data_offset = 0;
        for change in changes {
            let start = change.offset;
            let end = start + u64::from(change.length);
            self.cut(start);
            self.cut(end);
            while let Some((&key, _)) = self.0.range(start..end).next() {
                self.0.remove(&key);
            }
            if change.data {
                self.0.insert(
                    start,
                    Extent {
                        end,
                        blob: blob.clone(),
                        start_in_blob: data_offset,
                    },
                );
                data_offset += change.length as usize;
            }
        }
    }

    fn cut(&mut self, at: u64) {
        let Some((&start, extent)) = self.0.range_mut(..at).next_back() else {
            return;
        };
        if extent.end > at {
            let mut tail = extent.clone();
            tail.start_in_blob += (at - start) as usize;
            extent.end = at;
            self.0.insert(at, tail);
        }
    }

    pub fn read(&self, range: Range<u64>) -> Vec<ReadPart> {
        let begin = self
            .0
            .range(..=range.start)
            .next_back()
            .map(|(&key, _)| key)
            .unwrap_or(range.start);
        self.0
            .range(begin..range.end)
            .filter_map(|(&offset, extent)| {
                let start = range.start.max(offset);
                let end = range.end.min(extent.end);
                if start >= end {
                    return None;
                }
                let source = extent.start_in_blob + (start - offset) as usize;
                Some(ReadPart {
                    blob: extent.blob.clone(),
                    source: source..source + (end - start) as usize,
                    target: (start - range.start) as usize,
                })
            })
            .collect()
    }
}
