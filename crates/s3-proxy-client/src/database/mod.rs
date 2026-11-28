//! A shared SQLite database backed by a virtual append object.
//!
//! Each transaction reads one snapshot. A write publishes its changed pages in
//! one conditional append. Independent clients opening the same name share the
//! database through the append service.

mod pages;
mod sql;

use bytes::{Buf, Bytes, BytesMut};
use http::StatusCode;
use thiserror::Error;

use crate::append::{self, AppendClient};
use pages::{Snapshot, MAX_RECORD_BYTES};

pub use rusqlite::{params, types::Value, Params};
pub use sql::{BTree, Entry, QueryResult, Transaction};

const PREFIX: &str = "s3-proxy-client/db/v1/";

#[derive(Debug, Error)]
pub enum Error {
    #[error(transparent)]
    Append(#[from] append::Error),
    #[error(transparent)]
    Sql(#[from] rusqlite::Error),
    #[error("invalid shared database name")]
    Name,
    #[error("invalid shared database log at byte {0}")]
    InvalidLog(u64),
    #[error("unsupported SQLite database image")]
    InvalidImage,
    #[error("transaction page changes exceed the 1 MiB append limit")]
    CommitTooLarge,
    #[error("could not generate a database commit id")]
    CommitId,
    #[error("the database changed since this transaction began")]
    Conflict,
    #[error("SQLite rolled back the transaction")]
    Aborted,
    #[error("resolve the previous write with Database::retry_commit first")]
    PendingCommit,
    #[error("commit outcome is unknown; resolve it with Database::retry_commit")]
    CommitUnknown(#[source] append::Error),
}

/// An independent client-side cache of a shared database.
pub struct Database {
    client: AppendClient,
    key: String,
    snapshot: Snapshot,
    pending: Option<Pending>,
}

struct Pending {
    id: String,
    record: Bytes,
    image: Vec<u8>,
    attempted: bool,
}

impl AppendClient {
    /// Open a handle identified by this endpoint and database name. The first
    /// transaction loads the database and the first write creates it if absent.
    pub fn database(&self, name: &str) -> Result<Database, Error> {
        if name.is_empty() {
            return Err(Error::Name);
        }
        let key = format!("{PREFIX}{name}");
        append_core::validate_object_key(&key).map_err(|_| Error::Name)?;
        Ok(Database {
            client: self.clone(),
            key,
            snapshot: Snapshot::default(),
            pending: None,
        })
    }
}

impl Database {
    /// Refresh to the latest committed snapshot and start a local transaction.
    pub async fn begin(&mut self) -> Result<Transaction<'_>, Error> {
        if self.pending.is_some() {
            return Err(Error::PendingCommit);
        }
        self.refresh().await?;
        Transaction::begin(self)
    }

    /// Retry a commit whose reply was lost, timed out, or cancelled. This sends
    /// the same bytes, offset and idempotency key, without running the SQL
    /// again. Returns `false` if there is no pending commit to resolve.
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
                self.snapshot = Snapshot {
                    offset: reply.receipt.total_length,
                    image: pending.image,
                };
                Ok(true)
            }
            // The append API checks for a matching receipt before checking the
            // offset or capacity. A conflict proves this intent did not win.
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

    fn prepare_commit(&mut self, image: &[u8]) -> Result<(), Error> {
        if let Some(record) = pages::encode(&self.snapshot.image, image)? {
            let mut id = [0; 16];
            getrandom::fill(&mut id).map_err(|_| Error::CommitId)?;
            self.pending = Some(Pending {
                id: hex::encode(id),
                record,
                image: image.to_vec(),
                attempted: false,
            });
        }
        Ok(())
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
