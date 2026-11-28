//! Compatibility entry points for Kafka volumes stored under `kafka/volumes/v1`.
use anyhow::Result;
use append_nbd::AppendClient;
use std::time::Duration;

const NAMESPACE: &str = "kafka";

#[cfg(all(target_os = "linux", not(test)))]
append_nbd::export_nbdkit!("kafka-volume", NAMESPACE);

/// An s3-append block volume in Kafka's historical namespace.
pub struct Volume(append_nbd::Volume);

impl Volume {
    pub async fn open(
        client: AppendClient,
        name: &str,
        create_size: Option<u64>,
        cache_bytes: usize,
        batch_wait: Duration,
    ) -> Result<Self> {
        let volume = append_nbd::Volume::open(
            client,
            NAMESPACE,
            name,
            create_size,
            cache_bytes,
            batch_wait,
        )
        .await?;
        Ok(Self(volume))
    }

    pub fn size(&self) -> u64 {
        self.0.size()
    }

    pub async fn read_at(&self, offset: u64, output: &mut [u8]) -> Result<()> {
        self.0.read_at(offset, output).await
    }

    pub async fn write_at(&self, offset: u64, bytes: &[u8]) -> Result<()> {
        self.0.write_at(offset, bytes).await
    }

    pub async fn zero(&self, offset: u64, length: u32) -> Result<()> {
        self.0.zero(offset, length).await
    }

    pub async fn flush(&self) -> Result<()> {
        self.0.flush().await
    }
}
