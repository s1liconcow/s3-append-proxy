//! Reclaim immutable payloads and metadata during exclusive archive maintenance.
use crate::{read_bounded, AppendService, ProxyError};
use append_core::{manifest_key, valid_digest as digest};
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::{path::Path, Error, PutMode, PutOptions};
use serde::Serialize;
use std::collections::HashSet;

pub(super) const TOMBSTONE: &[u8] = b"retired-v1";

#[derive(Default, Serialize)]
pub struct Collection {
    pub manifests: u64,
    pub retired_objects: u64,
    pub orphan_segments: u64,
    pub orphan_bytes: u64,
    pub deleted_segments: u64,
    pub orphan_snapshots: u64,
    pub orphan_snapshot_bytes: u64,
    pub deleted_snapshots: u64,
}

impl AppendService {
    pub(super) async fn retire(&self, key: &str, etag: Option<&str>) -> Result<(), ProxyError> {
        let mode = match (self.load(key).await, etag) {
            (Err(ProxyError::Retired), _) => return Ok(()),
            (Err(e), _) => return Err(e),
            (Ok(None), None) => PutMode::Create,
            (Ok(Some(s)), Some(tag)) if s.etag == tag => PutMode::Update(s.version),
            _ => return Err(ProxyError::Precondition),
        };
        self.store
            .put_opts(
                &self.location(&manifest_key(key)),
                Bytes::from_static(TOMBSTONE).into(),
                PutOptions {
                    mode,
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| match e {
                Error::Precondition { .. } | Error::AlreadyExists { .. } => {
                    ProxyError::Precondition
                }
                _ => ProxyError::Backend,
            })?;
        Ok(())
    }

    /// Applying a sweep requires exclusive access to the prefix. A paused writer
    /// can otherwise publish a segment between the mark and delete operations.
    pub async fn collect_offline(&self, apply: bool) -> anyhow::Result<Collection> {
        let mut report = Collection::default();
        let mut live = HashSet::new();
        let objects = self.location("objects");
        let mut manifests = self.store.list(Some(&objects));
        while let Some(meta) = manifests.try_next().await? {
            let parts: Vec<_> = meta
                .location
                .prefix_match(&objects)
                .into_iter()
                .flatten()
                .collect();
            anyhow::ensure!(
                matches!(parts.as_slice(), [id, file] if digest(id.as_ref()) && file.as_ref() == "manifest.json"),
                "unknown manifest layout at {}",
                meta.location
            );
            let result = self.store.get(&meta.location).await?;
            let bytes = read_bounded(result, self.config.max_manifest_bytes).await?;
            if bytes.as_ref() == TOMBSTONE {
                report.retired_objects += 1;
                continue;
            }
            let root = crate::Root::decode(&bytes, &self.config)?;
            let manifest = root.materialize(self, Some(&mut live)).await?;
            report.manifests += 1;
            for entry in &manifest.entries {
                let path = entry
                    .packed_segment()
                    .map_or(entry.segment.as_str(), |(path, _)| path);
                live.insert(self.location(path));
            }
        }

        let segments = self.location("segments");
        let mut listed = self.store.list(Some(&segments));
        while let Some(meta) = listed.try_next().await? {
            if live.contains(&meta.location) || !managed_segment(&segments, &meta.location) {
                continue;
            }
            report.orphan_segments += 1;
            report.orphan_bytes += meta.size;
            if apply {
                self.store.delete(&meta.location).await?;
                report.deleted_segments += 1;
            }
        }
        let snapshots = self.location("snapshots");
        let mut listed = self.store.list(Some(&snapshots));
        while let Some(meta) = listed.try_next().await? {
            let Some(mut parts) = meta.location.prefix_match(&snapshots) else {
                continue;
            };
            if live.contains(&meta.location)
                || !matches!((parts.next(),parts.next()), (Some(id),None) if digest(id.as_ref()))
            {
                continue;
            }
            report.orphan_snapshots += 1;
            report.orphan_snapshot_bytes += meta.size;
            if apply {
                self.store.delete(&meta.location).await?;
                report.deleted_snapshots += 1;
            }
        }
        Ok(report)
    }
}

fn managed_segment(root: &Path, path: &Path) -> bool {
    let Some(mut parts) = path.prefix_match(root) else {
        return false;
    };
    let (Some(dir), Some(file), None) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    if dir.as_ref() == "packed" {
        digest(file.as_ref())
    } else {
        digest(dir.as_ref())
            && file
                .as_ref()
                .split_once('-')
                .is_some_and(|(id, hash)| digest(id) && digest(hash))
    }
}
