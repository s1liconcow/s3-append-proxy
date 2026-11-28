use bytes::Bytes;
use sha2::{Digest, Sha256};

use super::Error;

pub(super) const PAGE_BYTES: usize = 4096;
pub(super) const MAX_RECORD_BYTES: usize = 1024 * 1024;
pub(super) const MAX_IMAGE_PAGES: usize = 64 * 1024 * 1024 / PAGE_BYTES;

// A record is magic, final page count, changed page count, ordered pairs of
// zero-based page number and page bytes, then SHA-256 of the preceding bytes.
// Integers are big endian. The counts frame records across HTTP range chunks.
const MAGIC: &[u8; 8] = b"S3DBv1\0\0";
const HEADER_BYTES: usize = MAGIC.len() + 8;
const CHECKSUM_BYTES: usize = 32;
const CHANGE_BYTES: usize = 4 + PAGE_BYTES;

#[derive(Default)]
pub(super) struct Snapshot {
    pub offset: u64,
    pub image: Vec<u8>,
}

impl Snapshot {
    /// Apply a complete record, leaving the snapshot unchanged for incomplete
    /// or invalid records.
    pub fn apply(&mut self, buffer: &[u8]) -> Result<Option<usize>, Error> {
        let offset = self.offset;
        let invalid = || Error::InvalidLog(offset);
        let Some(header) = buffer.get(..HEADER_BYTES) else {
            return Ok(None);
        };
        let page_count = number(&header[8..12]);
        let changed = number(&header[12..16]);
        if &header[..8] != MAGIC
            || !(1..=MAX_IMAGE_PAGES).contains(&page_count)
            || changed > page_count
            || changed > (MAX_RECORD_BYTES - HEADER_BYTES - CHECKSUM_BYTES) / CHANGE_BYTES
        {
            return Err(invalid());
        }
        let end = HEADER_BYTES + changed * CHANGE_BYTES;
        let length = end + CHECKSUM_BYTES;
        let Some(record) = buffer.get(..length) else {
            return Ok(None);
        };
        if Sha256::digest(&record[..end])[..] != record[end..] {
            return Err(invalid());
        }
        let (entries, _) = record[HEADER_BYTES..end].as_chunks::<CHANGE_BYTES>();
        let current_pages = self.image.len() / PAGE_BYTES;
        let mut next_new_page = current_pages;
        let mut previous = None;
        let mut first_page = self.image.as_slice();
        for entry in entries {
            let index = number(&entry[..4]);
            if index >= page_count || previous.is_some_and(|previous| index <= previous) {
                return Err(invalid());
            }
            if index >= current_pages {
                if index != next_new_page {
                    return Err(invalid());
                }
                next_new_page += 1;
            }
            if index == 0 {
                first_page = &entry[4..];
            }
            previous = Some(index);
        }
        if next_new_page < page_count || !valid_sqlite_header(first_page, page_count) {
            return Err(invalid());
        }
        let next = offset.checked_add(length as u64).ok_or_else(invalid)?;
        self.image.resize(page_count * PAGE_BYTES, 0);
        for entry in entries {
            let start = number(&entry[..4]) * PAGE_BYTES;
            self.image[start..start + PAGE_BYTES].copy_from_slice(&entry[4..]);
        }
        self.offset = next;
        Ok(Some(length))
    }
}

pub(super) fn encode(before: &[u8], after: &[u8]) -> Result<Option<Bytes>, Error> {
    let (pages, trailing) = after.as_chunks::<PAGE_BYTES>();
    let page_count = pages.len();
    if !trailing.is_empty()
        || !(1..=MAX_IMAGE_PAGES).contains(&page_count)
        || !valid_sqlite_header(after, page_count)
    {
        return Err(Error::InvalidImage);
    }
    let mut record = Vec::new();
    record.extend_from_slice(MAGIC);
    record.extend_from_slice(&(page_count as u32).to_be_bytes());
    record.extend_from_slice(&0u32.to_be_bytes());
    let (before_pages, _) = before.as_chunks::<PAGE_BYTES>();
    for (index, page) in pages.iter().enumerate() {
        if before_pages.get(index) == Some(page) {
            continue;
        }
        if record.len() + CHANGE_BYTES + CHECKSUM_BYTES > MAX_RECORD_BYTES {
            return Err(Error::CommitTooLarge);
        }
        record.extend_from_slice(&(index as u32).to_be_bytes());
        record.extend_from_slice(page);
    }
    let changed = (record.len() - HEADER_BYTES) / CHANGE_BYTES;
    if changed == 0 && before.len() == after.len() {
        return Ok(None);
    }
    record[12..16].copy_from_slice(&(changed as u32).to_be_bytes());
    let checksum = Sha256::digest(&record);
    record.extend_from_slice(&checksum);
    Ok(Some(Bytes::from(record)))
}

fn number(bytes: &[u8]) -> usize {
    u32::from_be_bytes(bytes.try_into().expect("four-byte integer")) as usize
}

fn valid_sqlite_header(bytes: &[u8], page_count: usize) -> bool {
    let Some(header) = bytes.get(..32) else {
        return false;
    };
    &header[..16] == b"SQLite format 3\0"
        && header[16..18] == (PAGE_BYTES as u16).to_be_bytes()
        && header[18..20] == [1, 1]
        && number(&header[28..32]) == page_count
}
