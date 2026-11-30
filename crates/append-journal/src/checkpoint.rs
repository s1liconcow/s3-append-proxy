//! Immutable Kafka projection checkpoints. The tail CAS fences a checkpoint
//! built from a stale projection. Only the final index append publishes it.
use super::*;
use serde::{Deserialize, Serialize};
use std::{fs::File, io::Read};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    version: u32,
    sequence: u64,
    first_part: u64,
    id: [u8; 16],
    bytes: u64,
    sha256: [u8; 32],
}

enum ObjectVersion {
    Present(String),
    Absent,
    Retired,
}

impl Journal {
    fn checkpoint_key(&self, sequence: u64) -> String {
        format!("{}/checkpoints/{sequence:016x}", self.prefix)
    }

    fn snapshot_chunk(&self, id: &[u8; 16], index: u64) -> String {
        format!("{}/snapshot/{}/{index:016x}", self.prefix, hex::encode(id))
    }

    async fn checkpoint_at(&self, sequence: u64) -> Result<Checkpoint> {
        let key = self.checkpoint_key(sequence);
        let len = self
            .length(&key)
            .await?
            .context("checkpoint index is missing")?;
        ensure!((1..=1024).contains(&len), "invalid checkpoint index length");
        let checkpoint: Checkpoint = serde_json::from_slice(&self.range(&key, 0, len).await?)?;
        ensure!(
            checkpoint.version == 1
                && checkpoint.sequence == sequence
                && checkpoint.bytes > 0
                && checkpoint.first_part > 0,
            "invalid checkpoint index"
        );
        Ok(checkpoint)
    }

    /// Index slots are immutable, contiguous, and retained even after their
    /// snapshot chunks are collected. A legacy journal has no first slot.
    pub async fn latest_checkpoint(&self) -> Result<Option<Checkpoint>> {
        let mut high = 1u64;
        while self.length(&self.checkpoint_key(high)).await?.is_some() {
            high = high.checked_mul(2).context("checkpoint index exhausted")?;
        }
        let mut low = high / 2;
        while high - low > 1 {
            let mid = low + (high - low) / 2;
            if self.length(&self.checkpoint_key(mid)).await?.is_some() {
                low = mid;
            } else {
                high = mid;
            }
        }
        if low == 0 {
            Ok(None)
        } else {
            Ok(Some(self.checkpoint_at(low).await?))
        }
    }

    async fn read_checkpoint(&self, checkpoint: &Checkpoint, out: &mut impl Write) -> Result<()> {
        let mut hash = Sha256::new();
        for i in 0..checkpoint.bytes.div_ceil(CHUNK as u64) {
            let n = (checkpoint.bytes - i * CHUNK as u64).min(CHUNK as u64);
            let bytes = self
                .range(&self.snapshot_chunk(&checkpoint.id, i), 0, n)
                .await?;
            hash.update(&bytes);
            out.write_all(&bytes)?;
        }
        ensure!(
            hash.finalize()[..] == checkpoint.sha256,
            "checkpoint checksum mismatch"
        );
        Ok(())
    }

    pub async fn restore_checkpoint(
        &mut self,
        checkpoint: &Checkpoint,
        out: &mut impl Write,
    ) -> Result<()> {
        self.read_checkpoint(checkpoint, out).await?;
        self.cursor = Cursor {
            part: checkpoint.first_part,
            ..Default::default()
        };
        Ok(())
    }

    pub async fn publish_checkpoint(
        &mut self,
        previous: Option<&Checkpoint>,
        mut file: File,
    ) -> Result<()> {
        let bytes = file.metadata()?.len();
        ensure!(bytes > 0, "empty Kafka checkpoint");
        let sequence = previous
            .map_or(0, |c| c.sequence)
            .checked_add(1)
            .context("checkpoint index exhausted")?;
        let mut id = [0; 16];
        getrandom::fill(&mut id)?;
        self.reserve(RESERVE_SNAPSHOT, bytes, &id).await?;
        let first_part = self
            .cursor
            .part
            .checked_add(1)
            .context("journal part exhausted")?;
        let mut hash = Sha256::new();
        let mut buf = vec![0; CHUNK];
        for i in 0..bytes.div_ceil(CHUNK as u64) {
            let n = (bytes - i * CHUNK as u64).min(CHUNK as u64) as usize;
            file.read_exact(&mut buf[..n])?;
            hash.update(&buf[..n]);
            post(
                &self.endpoints,
                &self.snapshot_chunk(&id, i),
                &id,
                0,
                Bytes::copy_from_slice(&buf[..n]),
            )
            .await?;
        }
        let checkpoint = Checkpoint {
            version: 1,
            sequence,
            id,
            first_part,
            bytes,
            sha256: hash.finalize().into(),
        };
        self.read_checkpoint(&checkpoint, &mut std::io::sink())
            .await?;

        // Seal the observed part with ordinary empty claims in one conditional
        // append. Legacy readers count these frames and roll at the same boundary.
        let mut claim = Vec::from(MAGIC.as_slice());
        claim.push(CLAIM);
        claim.extend_from_slice(&0u64.to_be_bytes());
        claim.extend_from_slice(&id);
        claim.extend_from_slice(&Sha256::digest([]));
        let padding = claim.repeat((FRAMES_PER_PART - self.cursor.frames) as usize);
        post(
            &self.endpoints,
            &self.part_key(self.cursor.part),
            &id,
            self.cursor.offset,
            padding.into(),
        )
        .await?;
        post(
            &self.endpoints,
            &self.checkpoint_key(sequence),
            &id,
            0,
            serde_json::to_vec(&checkpoint)?.into(),
        )
        .await?;
        self.cursor = Cursor {
            part: first_part,
            ..Default::default()
        };
        Ok(())
    }

    async fn current_validator(&self, key: &str) -> Result<ObjectVersion> {
        match retry(&self.endpoints, |c| c.validator(key)).await {
            Ok(tag) => Ok(ObjectVersion::Present(tag)),
            Err(Error::Status(s)) if s.as_u16() == 404 => Ok(ObjectVersion::Absent),
            Err(Error::Status(s)) if s.as_u16() == 410 => Ok(ObjectVersion::Retired),
            Err(e) => Err(e.into()),
        }
    }

    async fn retire_version(&self, key: &str, tag: Option<&str>) -> Result<()> {
        retry(&self.endpoints, |c| c.retire(key, tag)).await?;
        Ok(())
    }

    async fn retire_chunk(&self, key: &str) -> Result<u64> {
        let tag = match self.current_validator(key).await? {
            ObjectVersion::Retired => return Ok(0),
            ObjectVersion::Present(tag) => Some(tag),
            ObjectVersion::Absent => None, // Fence a stalled uploader before it can create the chunk.
        };
        self.retire_version(key, tag.as_deref()).await?;
        Ok(1)
    }

    /// Walk only sealed history covered by a verified checkpoint. Chunks are
    /// retired before their page, keeping the inventory available after a crash.
    pub async fn collect_history(&self, checkpoint: &Checkpoint) -> Result<u64> {
        self.read_checkpoint(checkpoint, &mut std::io::sink())
            .await?;
        let mut retired = 0;
        for part in 0..checkpoint.first_part {
            let key = self.part_key(part);
            let tag = match self.current_validator(&key).await? {
                ObjectVersion::Retired => continue,
                ObjectVersion::Absent => bail!("sealed page is missing: {key}"),
                ObjectVersion::Present(tag) => tag,
            };
            let end = self.length(&key).await?.context("sealed page is missing")?;
            ensure!(
                end > 0 && end <= FRAMES_PER_PART * (HEADER + INLINE) as u64,
                "invalid sealed page length"
            );
            let data = self.range(&key, 0, end).await?;
            let mut page = data.as_ref();
            let mut allocations = std::collections::BTreeSet::new();
            for _ in 0..FRAMES_PER_PART {
                let (kind, length, stored) = frame_layout(page)?;
                ensure!(page.len() >= HEADER + stored, "truncated sealed page");
                let id: [u8; 16] = page[13..29].try_into()?;
                match kind {
                    BLOB | RESERVE_BLOB => {
                        ensure!(length <= (128 << 20) + 4, "invalid Kafka group size");
                        allocations.insert((false, id, length));
                    }
                    RESERVE_SNAPSHOT if id != checkpoint.id => {
                        allocations.insert((true, id, length));
                    }
                    _ => {}
                }
                page = &page[HEADER + stored..];
            }
            ensure!(page.is_empty(), "extra bytes in sealed journal page");
            for (snapshot, id, bytes) in allocations {
                for i in 0..bytes.div_ceil(CHUNK as u64) {
                    let chunk = if snapshot {
                        self.snapshot_chunk(&id, i)
                    } else {
                        self.chunk_key(&id, i)
                    };
                    retired += self.retire_chunk(&chunk).await?;
                }
            }
            self.retire_version(&key, Some(&tag)).await?;
            retired += 1;
        }
        for sequence in 1..checkpoint.sequence {
            let old = self.checkpoint_at(sequence).await?;
            ensure!(
                old.first_part < checkpoint.first_part && old.id != checkpoint.id,
                "unordered checkpoints"
            );
            for i in 0..old.bytes.div_ceil(CHUNK as u64) {
                retired += self.retire_chunk(&self.snapshot_chunk(&old.id, i)).await?;
            }
        }
        Ok(retired)
    }
}
