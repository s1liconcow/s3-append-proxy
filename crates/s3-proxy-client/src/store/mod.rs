mod frame;
pub(crate) mod pages;

use bytes::{Buf, Bytes, BytesMut};
use http::StatusCode;
use thiserror::Error;

use crate::{
    append::{self, AppendClient},
    btree::{index::Index, Edits},
};

const PREFIX: &str = "s3-proxy-client/db/v1/";
const MAX_RECORD_BYTES: usize = 1024 * 1024;

#[derive(Debug, Error)]
pub enum Error {
    #[error(transparent)]
    Append(#[from] append::Error),
    #[cfg(feature = "database")]
    #[error(transparent)]
    Sql(#[from] rusqlite::Error),
    #[error("invalid shared store name")]
    Name,
    #[error("invalid shared store log at byte {0}")]
    InvalidLog(u64),
    #[error("this legacy store requires the database feature to read its original keys")]
    LegacyDatabase,
    #[error("unsupported SQLite database image")]
    InvalidImage,
    #[error("transaction changes exceed the 1 MiB append limit")]
    CommitTooLarge,
    #[error("could not generate a commit id")]
    CommitId,
    #[error("the store changed since this transaction began")]
    Conflict,
    #[error("local transaction aborted")]
    Aborted,
    #[error("resolve the previous write with retry_commit first")]
    PendingCommit,
    #[error("commit outcome is unknown; resolve it with retry_commit")]
    CommitUnknown(#[source] append::Error),
}

pub(crate) struct Store {
    client: AppendClient,
    key: String,
    snapshot: Snapshot,
    pending: Option<Pending>,
}

#[derive(Default)]
struct Snapshot {
    offset: u64,
    image: Vec<u8>,
    index: Index,
    legacy: bool,
    legacy_table: bool,
}

struct Pending {
    id: String,
    record: Bytes,
    image: Option<Vec<u8>>,
    index: Index,
    attempted: bool,
}

impl Store {
    pub fn new(client: &AppendClient, name: &str) -> Result<Self, Error> {
        if name.is_empty() {
            return Err(Error::Name);
        }
        let key = format!("{PREFIX}{name}");
        append_core::validate_object_key(&key).map_err(|_| Error::Name)?;
        Ok(Self {
            client: client.clone(),
            key,
            snapshot: Snapshot::default(),
            pending: None,
        })
    }

    pub async fn begin(&mut self) -> Result<Edits, Error> {
        if self.pending.is_some() {
            return Err(Error::PendingCommit);
        }
        self.refresh().await?;
        Ok(Edits::new(self.snapshot.index()?))
    }

    #[cfg(feature = "database")]
    pub fn image(&self) -> &[u8] {
        &self.snapshot.image
    }

    #[cfg(feature = "database")]
    pub fn has_legacy_table(&self) -> bool {
        self.snapshot.legacy_table
    }

    pub fn prepare_commit(&mut self, edits: Edits, image: Option<&[u8]>) -> Result<(), Error> {
        let delta = image
            .map(|image| pages::encode(&self.snapshot.image, image))
            .transpose()?
            .flatten();
        if delta.is_none() && edits.changes.is_empty() {
            return Ok(());
        }
        let record = frame::encode(&edits.changes, delta.as_deref().unwrap_or_default())?;
        let mut id = [0; 16];
        getrandom::fill(&mut id).map_err(|_| Error::CommitId)?;
        self.pending = Some(Pending {
            id: hex::encode(id),
            record,
            image: delta.and(image).map(<[u8]>::to_vec),
            index: edits.index,
            attempted: false,
        });
        Ok(())
    }

    pub async fn retry_commit(&mut self) -> Result<bool, Error> {
        let Some(pending) = self.pending.as_mut() else {
            return Ok(false);
        };
        let retried = std::mem::replace(&mut pending.attempted, true);
        let result = self
            .client
            .append(
                &self.key,
                &pending.id,
                pending.record.clone(),
                Some(self.snapshot.offset),
            )
            .await;
        match result {
            Ok(reply) => {
                let pending = self.pending.take().expect("commit is pending");
                self.snapshot.offset = reply.receipt.total_length;
                self.snapshot.index = pending.index;
                self.snapshot.legacy = false;
                if let Some(image) = pending.image {
                    self.snapshot.image = image;
                    self.snapshot.legacy_table = false;
                }
                Ok(true)
            }
            // A matching receipt would have been returned before any conflict.
            Err(append::Error::Status(StatusCode::CONFLICT)) => {
                self.pending = None;
                Err(Error::Conflict)
            }
            Err(append::Error::Status(status))
                if !retried
                    && ((status.is_client_error() && status != StatusCode::REQUEST_TIMEOUT)
                        || status == StatusCode::INSUFFICIENT_STORAGE) =>
            {
                self.pending = None;
                Err(append::Error::Status(status).into())
            }
            Err(error) => Err(Error::CommitUnknown(error)),
        }
    }

    async fn refresh(&mut self) -> Result<(), Error> {
        let end = self.client.length(&self.key).await?.unwrap_or(0);
        let mut offset = self.snapshot.offset;
        if end < offset {
            return Err(Error::InvalidLog(end));
        }
        let mut buffer = BytesMut::new();
        while offset < end {
            let next = end.min(offset.saturating_add(MAX_RECORD_BYTES as u64));
            let bytes = self.client.read_range(&self.key, offset..next).await?;
            buffer.extend_from_slice(&bytes);
            while let Some(consumed) = self.snapshot.apply(&buffer)? {
                buffer.advance(consumed);
            }
            offset = next;
        }
        if !buffer.is_empty() {
            return Err(Error::InvalidLog(self.snapshot.offset));
        }
        Ok(())
    }
}

impl Snapshot {
    fn index(&self) -> Result<Index, Error> {
        if !self.legacy {
            return Ok(self.index.clone());
        }
        #[cfg(feature = "database")]
        return crate::database::import_legacy_index(&self.image);
        #[cfg(not(feature = "database"))]
        Err(Error::LegacyDatabase)
    }

    fn apply(&mut self, buffer: &[u8]) -> Result<Option<usize>, Error> {
        let Some(magic) = buffer.get(..8) else {
            return Ok(None);
        };
        if magic == pages::MAGIC && (self.offset == 0 || self.legacy) {
            let Some(delta) = pages::decode(&self.image, buffer, self.offset)? else {
                return Ok(None);
            };
            let length = delta.length;
            delta.apply(&mut self.image);
            self.offset += length as u64;
            self.legacy = true;
            self.legacy_table = true;
            return Ok(Some(length));
        }
        if magic != frame::MAGIC {
            return Err(Error::InvalidLog(self.offset));
        }
        let Some(frame) = frame::decode(buffer, self.offset)? else {
            return Ok(None);
        };
        let mut index = self.index()?;
        if !frame.pages.is_empty() {
            let delta = pages::decode(&self.image, frame.pages, self.offset)?
                .filter(|delta| delta.length == frame.pages.len())
                .ok_or(Error::InvalidLog(self.offset))?;
            delta.apply(&mut self.image);
            self.legacy_table = false;
        }
        for change in frame.changes {
            match change.value {
                Some(value) => index.insert(
                    Bytes::copy_from_slice(change.key),
                    Bytes::copy_from_slice(value),
                ),
                None => {
                    index.remove(change.key);
                }
            }
        }
        self.index = index;
        self.offset += frame.length as u64;
        self.legacy = false;
        Ok(Some(frame.length))
    }
}
