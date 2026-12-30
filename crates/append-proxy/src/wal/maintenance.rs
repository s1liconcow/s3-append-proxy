//! Copy bounded runs, then publish their replacement. Old blocks are
//! collectible only after the publishing CAS and after readers release pins.
use super::*;
use futures::TryStreamExt;
use std::{collections::HashSet, sync::Weak};

pub(super) async fn run(shard: Weak<Shard>, interval: Duration) {
    loop {
        tokio::time::sleep(interval).await;
        let Some(s) = shard.upgrade() else { return };
        if let Err(e) = s.maintain().await {
            tracing::warn!(%e,"WAL maintenance will retry");
        }
    }
}

impl Index {
    fn candidates(&self, options: &Options) -> Option<Range<usize>> {
        let blocks = &self.root.blocks;
        let first = blocks.iter().position(|b| !b.sealed);
        let hot = first.filter(|&i| blocks.len() - i >= options.compact_after);
        let dirty = if options.retain_records > 0 {
            blocks
                .iter()
                .position(|b| self.discarded.contains(&b.digest))
        } else {
            None
        };
        let start = match (dirty, hot) {
            (Some(i), Some(j)) => i.min(j),
            (Some(i), _) | (_, Some(i)) => i,
            _ => return None,
        };
        let mut end = start;
        let mut size = 0;
        let mut headers = 0;
        for b in &blocks[start..] {
            if end > start
                && (size + b.size > MAX_BLOCK as u64
                    || headers + b.header_len > 16 << 20
                    || b.sealed
                    || end - start >= options.compact_after)
            {
                break;
            }
            size += b.size;
            headers += b.header_len;
            end += 1;
        }
        Some(start..end)
    }
}

impl Shard {
    async fn compact(&self) -> Result<(), ProxyError> {
        let (selected, old, floors) = {
            let mut slot = self.index.lock().await;
            let index = self.refresh(&mut slot).await?;
            let Some(range) = index.candidates(&self.options) else {
                return Ok(());
            };
            let blocks = index.root.blocks[range.clone()].to_vec();
            let floors: HashMap<String, u64> = index
                .objects
                .iter()
                .filter_map(|(k, log)| Some((k.clone(), log.rows.front()?.row.generation)))
                .collect();
            (range, blocks, floors)
        };
        // Fetch and validate without stopping appends. Concurrent appends may
        // move the retention floor forward, never backward.
        let mut rows = Contents::new();
        for block in &old {
            for (row, data) in self.storage.contents(block).await? {
                if row.generation >= *floors.get(&row.key).ok_or(ProxyError::Corrupt)? {
                    rows.push((row, data));
                }
            }
        }
        rows.sort_unstable_by(|a, b| (&a.0.key, a.0.generation).cmp(&(&b.0.key, b.0.generation)));
        let _turn = self.turn.lock().await;
        let mut slot = self.index.lock().await;
        let index = self.refresh(&mut slot).await?;
        if index.root.blocks.get(selected.clone()) != Some(&old) {
            return Ok(());
        }
        let (mut root, version) = (index.root.clone(), index.version.clone());
        drop(slot);
        root.rev = root.rev.checked_add(1).ok_or(ProxyError::Full)?;
        let replacement = if rows.is_empty() {
            None
        } else {
            Some(self.storage.upload(root.rev, &rows, true, 0).await?)
        };
        root.blocks.splice(selected, replacement.clone());
        let version = self.replace(&root, version).await?;
        let mut slot = self.index.lock().await;
        if let Some(mut index) = slot.take_if(|index| index.root.rev < root.rev) {
            for b in old {
                index.discarded.remove(&b.digest);
            }
            if let Some(b) = replacement {
                index.relocate(&b, rows.into_iter().map(|r| r.0))?;
            }
            (index.root, index.version) = (root, version);
            self.install(&mut slot, index);
        }
        Ok(())
    }

    async fn sweep(&self) -> Result<usize, ProxyError> {
        let Ok(_exclusive) = self.readers.try_write() else {
            return Ok(0);
        };
        let service = &self.storage.service;
        let dir = format!("{}/blocks", self.storage.prefix);
        let (root, _) = self.storage.load(None).await?.ok_or(ProxyError::Corrupt)?;
        let live: HashSet<_> = root
            .blocks
            .iter()
            .map(|b| service.location(&self.storage.path(b)))
            .collect();
        let mut listed = service.store.list(Some(&service.location(&dir)));
        let mut count = 0;
        while let Some(file) = listed.try_next().await.map_err(|_| ProxyError::Backend)? {
            let path = &file.location;
            let Some((revision, hash)) = path.filename().and_then(|n| n.split_once('-')) else {
                continue;
            };
            let Ok(revision) = revision.parse::<u64>() else {
                continue;
            };
            // A writer targeting rev+1 can still win, even if its immutable
            // PUT predates this LIST. Never collect its files by age alone.
            if revision > root.rev
                || !append_core::valid_digest(hash)
                || live.contains(path)
                || *path != service.location(&format!("{dir}/{revision:020}-{hash}"))
            {
                continue;
            }
            service
                .store
                .delete(path)
                .await
                .map_err(|_| ProxyError::Backend)?;
            count += 1;
        }
        Ok(count)
    }

    /// Once appends pause, publish a root without the payloads that have
    /// external copies. A busy shard does this as part of its next commit.
    async fn trim(&self) -> Result<(), ProxyError> {
        let _turn = self.turn.lock().await;
        let mut slot = self.index.lock().await;
        let rev = self.refresh(&mut slot).await?.root.rev;
        if self.idle_rev.swap(rev, Ordering::Relaxed) != rev {
            return Ok(());
        }
        let mut index = slot.take().ok_or(ProxyError::Corrupt)?;
        self.spill(&index.root, &mut index.spills);
        if !index.spills.is_empty() {
            self.settle(&mut index, 0).await?;
            index.root.rev = rev.checked_add(1).ok_or(ProxyError::Full)?;
            index.version = self.storage.publish(&index.root, index.version).await?;
        }
        self.install(&mut slot, index);
        Ok(())
    }

    pub(super) async fn maintain(&self) -> Result<usize, ProxyError> {
        self.trim().await?;
        self.compact().await?;
        self.sweep().await
    }
}
