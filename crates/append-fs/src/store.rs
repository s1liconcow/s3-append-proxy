//! Append objects of one volume, with exact-intent retries.

use crate::frame;
use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use s3_proxy_client::append::{AppendClient, Error};
use std::{future::Future, ops::Range, time::Duration};
use tokio::{sync::Semaphore, time::Instant};

pub struct Store {
    client: AppendClient,
    base: String,
    /// Bounds bulk transfers. Journal traffic does not queue behind them.
    transfers: Semaphore,
    deadline: Duration,
}

/// The journal had a different length than the append required.
pub struct Conflict;

/// The append service has no room. A local tier says so while it waits for the
/// bucket to take older data.
fn full(error: &Error) -> bool {
    matches!(error, Error::Status(code) if code.as_u16() == 507)
}

fn transient(error: &Error) -> bool {
    match error {
        Error::Status(code) => code.is_server_error() || matches!(code.as_u16(), 408 | 429),
        Error::Transport(_) | Error::Timeout | Error::Response => true,
        _ => false,
    }
}

impl Store {
    pub fn new(client: AppendClient, volume: &str, transfers: usize, deadline: Duration) -> Self {
        Self {
            client,
            base: format!("s3afs/v1/{volume}"),
            transfers: Semaphore::new(transfers),
            deadline,
        }
    }

    /// Whether an append can finish without waiting for a connection.
    pub fn is_local(&self) -> bool {
        self.client.is_local()
    }

    fn key(&self, name: &str) -> String {
        format!("{}/{name}", self.base)
    }

    /// How long to repeat a call that got this error.
    fn patience(&self, error: &Error) -> Duration {
        // The service works, but its bucket may be slow to make room.
        self.deadline * if full(error) { 4 } else { 1 }
    }

    /// Repeat an idempotent call through transient failures until the deadline.
    async fn retry<T, F: Future<Output = Result<T, Error>>>(
        &self,
        mut call: impl FnMut() -> F,
    ) -> Result<T, Error> {
        let start = Instant::now();
        let mut pause = Duration::from_millis(2);
        loop {
            match call().await {
                Err(error)
                    if transient(&error) && start.elapsed() + pause < self.patience(&error) =>
                {
                    if full(&error) {
                        // Newer calls ask more often and would take the room first.
                        pause = pause.min(Duration::from_millis(100));
                    }
                    let mut jitter = [0];
                    let _ = getrandom::fill(&mut jitter);
                    tokio::time::sleep(pause * (128 + u32::from(jitter[0])) / 256).await;
                    pause = (pause * 2).min(Duration::from_secs(1));
                }
                result => return result,
            }
        }
    }

    /// Append at exactly `offset`. Identical calls converge on one append.
    pub async fn append(
        &self,
        name: &str,
        offset: u64,
        body: Bytes,
    ) -> Result<Result<(), Conflict>> {
        let key = self.key(name);
        let mut intent = offset.to_be_bytes().to_vec();
        intent.extend_from_slice(&frame::identity(&body));
        let id = hex::encode(frame::digest(&intent));
        match self
            .retry(|| self.client.append(&key, &id, body.clone(), Some(offset)))
            .await
        {
            Ok(_) => Ok(Ok(())),
            Err(Error::Status(code)) if code.as_u16() == 409 => Ok(Err(Conflict)),
            Err(error) => Err(error).with_context(|| format!("append {key} at {offset}")),
        }
    }

    /// Create an immutable object whose name determines its bytes.
    pub async fn put(&self, name: &str, body: Bytes) -> Result<()> {
        let _permit = self.transfers.acquire().await?;
        if self.append(name, 0, body).await?.is_err() {
            bail!("{} already exists with other contents", self.key(name));
        }
        Ok(())
    }

    /// Store file data under a fresh random name, which also identifies the
    /// append. This avoids hashing the data again here.
    pub async fn put_pack(&self, id: u128, body: Bytes) -> Result<()> {
        let _permit = self.transfers.acquire().await?;
        let name = format!("{id:032x}");
        let key = self.key(&pack_name(id));
        self.retry(|| self.client.append(&key, &name, body.clone(), Some(0)))
            .await
            .with_context(|| format!("store {key}"))?;
        Ok(())
    }

    pub async fn length(&self, name: &str) -> Result<Option<u64>> {
        let key = self.key(name);
        self.retry(|| self.client.length(&key))
            .await
            .with_context(|| format!("find the length of {key}"))
    }

    pub async fn read(&self, name: &str, range: Range<u64>) -> Result<Bytes> {
        let key = self.key(name);
        self.retry(|| self.client.read_range(&key, range.clone()))
            .await
            .with_context(|| format!("read {key} at {}", range.start))
    }

    pub async fn transfer(&self, name: &str, range: Range<u64>) -> Result<Bytes> {
        let _permit = self.transfers.acquire().await?;
        self.read(name, range).await
    }

    pub async fn page(&self, digest: &frame::Digest) -> Result<Bytes> {
        let name = format!("page/{}", hex::encode(digest));
        let length = self
            .length(&name)
            .await?
            .context("missing checkpoint page")?;
        ensure!(length <= MAX_PAGE, "oversized checkpoint page");
        self.transfer(&name, 0..length).await
    }

    pub async fn put_page(&self, digest: &frame::Digest, page: Vec<u8>) -> Result<()> {
        ensure!(page.len() as u64 <= MAX_PAGE, "oversized checkpoint page");
        self.put(&format!("page/{}", hex::encode(digest)), page.into())
            .await
    }
}

/// The error of a program whose data could not be stored.
pub fn errno(error: &anyhow::Error) -> i32 {
    match error.downcast_ref() {
        Some(error) if full(error) => libc::ENOSPC,
        _ => libc::EIO,
    }
}

pub fn pack_name(id: u128) -> String {
    format!("pack/{id:032x}")
}

const MAX_PAGE: u64 = 1024 * 1024;

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;

    #[test]
    fn refusals_are_not_retried() {
        let status = |code| transient(&Error::Status(StatusCode::from_u16(code).unwrap()));
        assert!(status(503) && status(429) && status(500) && status(507));
        assert!(!status(409) && !status(401));
    }
}
