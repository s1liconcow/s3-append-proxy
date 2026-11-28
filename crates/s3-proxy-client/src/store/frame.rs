use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

use super::{Error, MAX_RECORD_BYTES};

// Each record contains its size, an optional SQLite page delta, and ordered
// byte-key changes. All integers are big endian. The checksum covers the
// header and both change sets.
pub(super) const MAGIC: &[u8; 8] = b"S3KVv1\0\0";
const HEADER_BYTES: usize = 16;
const CHECKSUM_BYTES: usize = 32;
const DELETED: u32 = u32::MAX;

pub(super) struct Change<'a> {
    pub key: &'a [u8],
    pub value: Option<&'a [u8]>,
}

pub(super) struct Frame<'a> {
    pub length: usize,
    pub pages: &'a [u8],
    pub changes: Vec<Change<'a>>,
}

pub(super) fn encode(
    changes: &BTreeMap<Bytes, Option<Bytes>>,
    pages: &[u8],
) -> Result<Bytes, Error> {
    if pages.len() > MAX_RECORD_BYTES - HEADER_BYTES - CHECKSUM_BYTES {
        return Err(Error::CommitTooLarge);
    }
    let mut record = Vec::new();
    record.extend_from_slice(MAGIC);
    record.extend_from_slice(&[0; 4]);
    record.extend_from_slice(&(pages.len() as u32).to_be_bytes());
    record.extend_from_slice(pages);
    for (key, value) in changes {
        let value_len = value.as_ref().map_or(0, Bytes::len);
        let entry_len = 8usize.saturating_add(key.len()).saturating_add(value_len);
        if entry_len > MAX_RECORD_BYTES - record.len() - CHECKSUM_BYTES {
            return Err(Error::CommitTooLarge);
        }
        record.extend_from_slice(&(key.len() as u32).to_be_bytes());
        record.extend_from_slice(
            &value
                .as_ref()
                .map_or(DELETED, |_| value_len as u32)
                .to_be_bytes(),
        );
        record.extend_from_slice(key);
        if let Some(value) = value {
            record.extend_from_slice(value);
        }
    }
    let length = (record.len() + CHECKSUM_BYTES) as u32;
    record[8..12].copy_from_slice(&length.to_be_bytes());
    let checksum = Sha256::digest(&record);
    record.extend_from_slice(&checksum);
    Ok(Bytes::from(record))
}

pub(super) fn decode(buffer: &[u8], offset: u64) -> Result<Option<Frame<'_>>, Error> {
    let invalid = || Error::InvalidLog(offset);
    let Some(header) = buffer.get(..HEADER_BYTES) else {
        return Ok(None);
    };
    let length = number(&header[8..12]) as usize;
    let page_bytes = number(&header[12..16]) as usize;
    if !(HEADER_BYTES + CHECKSUM_BYTES..=MAX_RECORD_BYTES).contains(&length)
        || page_bytes > length - HEADER_BYTES - CHECKSUM_BYTES
    {
        return Err(invalid());
    }
    let Some(record) = buffer.get(..length) else {
        return Ok(None);
    };
    let (payload, checksum) = record.split_at(length - CHECKSUM_BYTES);
    if Sha256::digest(payload)[..] != *checksum {
        return Err(invalid());
    }
    let (pages, mut entries) = payload[HEADER_BYTES..].split_at(page_bytes);
    let mut changes = Vec::new();
    let mut previous: Option<&[u8]> = None;
    while !entries.is_empty() {
        let (lengths, data) = entries.split_at_checked(8).ok_or_else(invalid)?;
        let (key, tail) = data
            .split_at_checked(number(&lengths[..4]) as usize)
            .ok_or_else(invalid)?;
        if previous.is_some_and(|previous| previous >= key) {
            return Err(invalid());
        }
        let value_len = number(&lengths[4..]);
        let value = if value_len == DELETED {
            entries = tail;
            None
        } else {
            let (value, rest) = tail
                .split_at_checked(value_len as usize)
                .ok_or_else(invalid)?;
            entries = rest;
            Some(value)
        };
        changes.push(Change { key, value });
        previous = Some(key);
    }
    if pages.is_empty() && changes.is_empty() {
        return Err(invalid());
    }
    Ok(Some(Frame {
        length,
        pages,
        changes,
    }))
}

fn number(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes.try_into().expect("four-byte integer"))
}
