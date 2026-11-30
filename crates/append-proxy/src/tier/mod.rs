//! Local append state machines, sharded Raft replication, and ordered S3 archival.
mod archive;
mod replica;
mod runtime;
mod store;
#[doc(hidden)]
pub mod verification;

pub use runtime::{Tier, TierConfig};

use crate::{AppendReply, Config, ProxyError};
use append_core::{Manifest, Receipt};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
struct Limits {
    append: usize,
    manifest: usize,
    entries: usize,
    state: usize,
}

impl Limits {
    fn new(config: &Config, state: usize) -> Self {
        Self {
            append: config.max_append_bytes,
            manifest: config.max_manifest_bytes,
            entries: config.max_entries,
            state,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
enum Command {
    Append {
        key: String,
        request_id: String,
        payload: Bytes,
        expected_offset: Option<u64>,
    },
    Archived {
        key: String,
        generation: u64,
    },
    ImportArchive {
        key: String,
        manifest: Manifest,
    },
    ArchivedBatch {
        key: String,
        first: u64,
        last: u64,
    },
    Retire {
        key: String,
        etag: Option<String>,
        require_archived: bool,
    },
}

type Applied = Result<Option<AppendReply>, ProxyError>;

#[derive(Debug)]
struct DrainRecord {
    key: String,
    receipt: Receipt,
    expected_offset: Option<u64>,
    sha256: String,
    payload: Bytes,
}

impl DrainRecord {
    async fn publish(&self, archive: &crate::AppendService) -> Result<Command, ProxyError> {
        if self.payload.len() as u64 != self.receipt.length
            || append_core::digest_hex(&self.payload) != self.sha256
        {
            return Err(ProxyError::Corrupt);
        }
        archive
            .archive(
                &self.key,
                self.payload.clone(),
                self.expected_offset,
                &self.receipt,
            )
            .await?;
        Ok(self.confirmed())
    }

    fn confirmed(&self) -> Command {
        Command::Archived {
            key: self.key.clone(),
            generation: self.receipt.generation,
        }
    }
}

fn shard_index(key: &str, count: usize) -> usize {
    let digest = append_core::digest_hex(key.as_bytes());
    let shard = u64::from_str_radix(&digest[..16], 16).expect("SHA-256 prefix");
    (shard % count as u64) as usize
}
