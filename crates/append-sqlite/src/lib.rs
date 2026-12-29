#![doc = include_str!("../README.md")]
mod extension;
mod hlc;
mod host;
mod hub;
mod journal;
mod map;
mod remote;
mod serve;
mod store;
#[cfg(test)]
mod tests;
mod upkeep;
mod vfs;
mod view;
mod volume;

pub use extension::local as is_local;
pub use journal::{At, Conflict, Gone};
pub use s3_proxy_client::append::AppendClient;
pub use serve::Coordinator;
pub use upkeep::{branch, create, delete, exists, maintain, Report};
pub use vfs::{duration, register, Coordination, Options};

use anyhow::Result;

/// How much is stored for a database.
#[derive(Debug)]
pub struct Info {
    /// Commits so far, which is the current position.
    pub position: u64,
    /// The first position that can still be branched.
    pub floor: u64,
    pub size: u64,
    /// Objects that hold the database and its history, including those of its parent
    /// that it still uses, and their bytes. Checkpoints come on top.
    pub objects: usize,
    pub stored: u64,
    /// The hybrid logical timestamp of the last commit.
    pub hlc: u64,
    /// Address of the coordinator, if there is one.
    pub coordinator: Option<String>,
}

pub async fn info(client: &AppendClient, name: &str) -> Result<Info> {
    let state = volume::Volume::open(client, name, 0).await?.state;
    Ok(Info {
        position: state.seq,
        floor: state.floor,
        size: state.size,
        hlc: state.hlc.0,
        coordinator: state.lease.map(|(lease, _)| lease.url),
        objects: state.objects.len(),
        stored: state.objects.iter().map(|o| u64::from(o.length)).sum(),
    })
}
