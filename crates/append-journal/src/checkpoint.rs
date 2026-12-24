//! Immutable checkpoints of a journal's materialized state. Only the final
//! index append publishes one, and only published checkpoints permit collection.
//!
//! An offline owner calls `publish_checkpoint` with a snapshot of the replayed
//! state. The tail CAS fences a snapshot built from a stale replay.
//!
//! A live owner calls `seal` and captures its state before the next commit. It
//! keeps committing after the cut while the snapshot is written, then calls
//! `reserve_snapshot`. Another `Journal` handle can upload and publish.
//!
//! In both cases the snapshot's reservation precedes its first chunk. A
//! checkpoint can only be published while the latest one starts before it, so a
//! collector that passes an unpublished reservation has already fenced it.
use super::*;
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::{Seek, SeekFrom},
    os::unix::fs::FileExt,
};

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

impl Checkpoint {
    /// Size of the snapshot payload.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// First journal part to replay after restoring the snapshot.
    pub fn first_part(&self) -> u64 {
        self.first_part
    }
}

/// The state after every part before `first_part`.
#[derive(Clone, Copy)]
pub struct Cut {
    first_part: u64,
}

/// A snapshot whose chunks the journal already accounts for.
pub struct Reservation {
    id: [u8; 16],
    first_part: u64,
    bytes: u64,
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

    /// Restore the newest checkpoint and the journal after it into `file`. A
    /// live primary can publish and collect while this reads. Start over from
    /// its new checkpoint if that retired something this replay still needed.
    pub async fn recover_latest(&mut self, file: &mut File) -> Result<Option<Checkpoint>> {
        let mut checkpoint = self.latest_checkpoint().await?;
        loop {
            file.set_len(0)?;
            file.seek(SeekFrom::Start(0))?;
            self.cursor = Cursor::default();
            let result = async {
                if let Some(checkpoint) = &checkpoint {
                    self.restore_checkpoint(checkpoint, file).await?;
                }
                self.recover(file).await
            }
            .await;
            let Err(error) = result else {
                return Ok(checkpoint);
            };
            let latest = self.latest_checkpoint().await?;
            if latest.as_ref().map(|c| c.sequence) == checkpoint.as_ref().map(|c| c.sequence) {
                return Err(error);
            }
            checkpoint = latest;
        }
    }

    /// End the current part so that a checkpoint can start at the next one. The
    /// caller must capture its state before committing anything else.
    pub async fn seal(&mut self) -> Result<Cut> {
        let mut id = [0; 16];
        getrandom::fill(&mut id)?;
        let first_part = self.seal_part(&id).await?;
        Ok(Cut { first_part })
    }

    /// Fill the part with ordinary empty claims in one conditional append.
    /// Legacy readers count these frames and roll at the same boundary.
    async fn seal_part(&mut self, id: &[u8; 16]) -> Result<u64> {
        let first_part = self
            .cursor
            .part
            .checked_add(1)
            .context("journal part exhausted")?;
        let mut claim = Vec::from(MAGIC.as_slice());
        claim.push(CLAIM);
        claim.extend_from_slice(&0u64.to_be_bytes());
        claim.extend_from_slice(id);
        claim.extend_from_slice(&Sha256::digest([]));
        let padding = claim.repeat((FRAMES_PER_PART - self.cursor.frames) as usize);
        post(
            &self.endpoints,
            &self.part_key(self.cursor.part),
            id,
            self.cursor.offset,
            padding.into(),
        )
        .await?;
        self.cursor = Cursor {
            part: first_part,
            ..Default::default()
        };
        Ok(first_part)
    }

    /// Record a snapshot of `cut` in the journal before staging its chunks, so
    /// that a later collection finds them even if this checkpoint is abandoned.
    pub async fn reserve_snapshot(&mut self, cut: Cut, bytes: u64) -> Result<Reservation> {
        ensure!(bytes > 0, "empty checkpoint");
        let mut id = [0; 16];
        getrandom::fill(&mut id)?;
        self.reserve(RESERVE_SNAPSHOT, bytes, &id).await?;
        Ok(Reservation {
            id,
            first_part: cut.first_part,
            bytes,
        })
    }

    /// Upload, read back and publish a reserved snapshot. This leaves the cursor
    /// alone, so the handle need not be the one that owns the journal tail.
    pub async fn publish_snapshot(
        &self,
        snapshot: &Reservation,
        file: &File,
    ) -> Result<Checkpoint> {
        let staged = async {
            let sha256 = self.stage(&snapshot.id, snapshot.bytes, file).await?;
            let latest = self.latest_checkpoint().await?;
            ensure!(
                latest
                    .as_ref()
                    .is_none_or(|c| c.first_part < snapshot.first_part),
                "a newer checkpoint was already published"
            );
            let sequence = latest
                .map_or(0, |c| c.sequence)
                .checked_add(1)
                .context("checkpoint index exhausted")?;
            let checkpoint = Checkpoint {
                version: 1,
                sequence,
                id: snapshot.id,
                first_part: snapshot.first_part,
                bytes: snapshot.bytes,
                sha256,
            };
            self.read_checkpoint(&checkpoint, &mut std::io::sink())
                .await?;
            Ok(checkpoint)
        }
        .await;
        match staged {
            Ok(checkpoint) => {
                // After this request, even an error can mean that it published.
                self.publish_index(&checkpoint).await?;
                Ok(checkpoint)
            }
            Err(error) => {
                // Nothing can refer to this snapshot now. Free its space if the
                // service allows it. A later collection covers what remains.
                let _ = self.retire_snapshot(&snapshot.id, snapshot.bytes).await;
                Err(error)
            }
        }
    }

    async fn stage(&self, id: &[u8; 16], bytes: u64, file: &File) -> Result<[u8; 32]> {
        let mut hash = Sha256::new();
        let mut buf = vec![0; CHUNK];
        for i in 0..bytes.div_ceil(CHUNK as u64) {
            let start = i * CHUNK as u64;
            let n = (bytes - start).min(CHUNK as u64) as usize;
            file.read_exact_at(&mut buf[..n], start)?;
            hash.update(&buf[..n]);
            post(
                &self.endpoints,
                &self.snapshot_chunk(id, i),
                id,
                0,
                Bytes::copy_from_slice(&buf[..n]),
            )
            .await?;
        }
        Ok(hash.finalize().into())
    }

    async fn publish_index(&self, checkpoint: &Checkpoint) -> Result<()> {
        post(
            &self.endpoints,
            &self.checkpoint_key(checkpoint.sequence),
            &checkpoint.id,
            0,
            serde_json::to_vec(checkpoint)?.into(),
        )
        .await?;
        Ok(())
    }

    /// Checkpoint a journal that nothing else is writing.
    pub async fn publish_checkpoint(
        &mut self,
        previous: Option<&Checkpoint>,
        file: File,
    ) -> Result<()> {
        let bytes = file.metadata()?.len();
        ensure!(bytes > 0, "empty checkpoint");
        let sequence = previous
            .map_or(0, |c| c.sequence)
            .checked_add(1)
            .context("checkpoint index exhausted")?;
        let mut id = [0; 16];
        getrandom::fill(&mut id)?;
        self.reserve(RESERVE_SNAPSHOT, bytes, &id).await?;
        let checkpoint = Checkpoint {
            version: 1,
            sequence,
            id,
            first_part: self
                .cursor
                .part
                .checked_add(1)
                .context("journal part exhausted")?,
            bytes,
            sha256: self.stage(&id, bytes, &file).await?,
        };
        self.read_checkpoint(&checkpoint, &mut std::io::sink())
            .await?;
        self.seal_part(&id).await?;
        self.publish_index(&checkpoint).await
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

    async fn retire_snapshot(&self, id: &[u8; 16], bytes: u64) -> Result<u64> {
        let mut retired = 0;
        for i in 0..bytes.div_ceil(CHUNK as u64) {
            retired += self.retire_chunk(&self.snapshot_chunk(id, i)).await?;
        }
        Ok(retired)
    }

    async fn is_retired(&self, key: &str) -> Result<bool> {
        Ok(matches!(
            self.current_validator(key).await?,
            ObjectVersion::Retired
        ))
    }

    /// Parts are retired in order, so the retired ones are a prefix.
    async fn first_live_part(&self, end: u64) -> Result<u64> {
        let (mut low, mut high) = (0, end);
        while low < high {
            let mid = low + (high - low) / 2;
            if self.is_retired(&self.part_key(mid)).await? {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        Ok(low)
    }

    /// Retire only what `checkpoint` replaces: earlier snapshots, and sealed
    /// parts before its first one. A later checkpoint may exist, and readers and
    /// the writer may be active. Chunks are retired before the part that lists
    /// them, keeping the inventory available after a crash.
    pub async fn collect_history(&mut self, checkpoint: &Checkpoint) -> Result<u64> {
        let mut superseded = Vec::new();
        for sequence in self.collected + 1..checkpoint.sequence {
            let old = self.checkpoint_at(sequence).await?;
            ensure!(
                old.first_part < checkpoint.first_part && old.id != checkpoint.id,
                "unordered checkpoints"
            );
            // Chunks are retired in order, so the last one completes the set.
            let last = self.snapshot_chunk(&old.id, (old.bytes - 1) / CHUNK as u64);
            if !self.is_retired(&last).await? {
                superseded.push(old);
            }
        }
        let first = self.first_live_part(checkpoint.first_part).await?;
        let mut retired = 0;
        if !superseded.is_empty() || first < checkpoint.first_part {
            // Prove that recovery works without the history before touching it.
            self.read_checkpoint(checkpoint, &mut std::io::sink())
                .await?;
        }
        for old in superseded {
            retired += self.retire_snapshot(&old.id, old.bytes).await?;
        }
        self.collected = self.collected.max(checkpoint.sequence - 1);
        for part in first..checkpoint.first_part {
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
            let mut data = BytesMut::new();
            while (data.len() as u64) < end {
                let start = data.len() as u64;
                let next = end.min(start + CHUNK as u64);
                data.extend_from_slice(&self.range(&key, start, next).await?);
            }
            let mut page = data.as_ref();
            let mut allocations = std::collections::BTreeSet::new();
            for _ in 0..FRAMES_PER_PART {
                let (kind, length, stored) = frame_layout(page)?;
                ensure!(page.len() >= HEADER + stored, "truncated sealed page");
                let id: [u8; 16] = page[13..29].try_into()?;
                match kind {
                    BLOB | RESERVE_BLOB => {
                        ensure!(length <= MAX_TRACKED, "invalid journal group size");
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
                if snapshot {
                    retired += self.retire_snapshot(&id, bytes).await?;
                    continue;
                }
                for i in 0..bytes.div_ceil(CHUNK as u64) {
                    retired += self.retire_chunk(&self.chunk_key(&id, i)).await?;
                }
            }
            self.retire_version(&key, Some(&tag)).await?;
            retired += 1;
        }
        Ok(retired)
    }
}
