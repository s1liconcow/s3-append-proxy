use super::{Command, DrainRecord};
use crate::{backoff, core_error, read_bounded, AppendService, ProxyError, Snapshot};
use append_core::{
    digest_hex, manifest_key, plan_append, AppendInput, AppendPlan, Manifest, PACKED_SEGMENT_PREFIX,
};
use bytes::{Bytes, BytesMut};
use object_store::{Error, PutMode, PutOptions};
use tokio::time::timeout;

pub(super) async fn publish(
    archive: &AppendService,
    records: &[DrainRecord],
) -> Result<Command, ProxyError> {
    let first = records.first().ok_or(ProxyError::Corrupt)?;
    if records.len() == 1 {
        return first.publish(archive).await;
    }

    let mut body = BytesMut::with_capacity(records.iter().map(|r| r.payload.len()).sum());
    let mut inputs = Vec::with_capacity(records.len());
    for record in records {
        let input = AppendInput::from_bytes(
            &first.key,
            &record.receipt.request_id,
            &record.payload,
            record.expected_offset,
        );
        if input.sha256 != record.sha256 || input.length != record.receipt.length {
            return Err(ProxyError::Corrupt);
        }
        inputs.push((input, body.len()));
        body.extend_from_slice(&record.payload);
    }
    let body = body.freeze();
    let segment = format!("{PACKED_SEGMENT_PREFIX}{}", digest_hex(&body));
    let pack_path = archive.location(&segment);
    let manifest_path = archive.location(&manifest_key(&first.key));
    let put = |mode| PutOptions {
        mode,
        ..Default::default()
    };

    timeout(archive.config.append_timeout, async {
        let mut uploaded = false;
        for attempt in 0..archive.config.max_attempts {
            let snapshot = match archive.load(&first.key).await {
                Ok(snapshot) => snapshot,
                Err(ProxyError::Backend) => {
                    backoff(attempt).await;
                    continue;
                }
                Err(error) => return Err(error),
            };
            let (manifest, changed) = plan(archive, snapshot.as_ref(), records, &inputs, &segment)?;
            if !changed {
                return Ok(());
            }
            let manifest = serde_json::to_vec(&manifest).map_err(|_| ProxyError::Corrupt)?;
            if manifest.len() > archive.config.max_manifest_bytes {
                return Err(ProxyError::Full);
            }

            if !uploaded {
                match timeout(
                    archive.config.io_timeout,
                    archive
                        .store
                        .put_opts(&pack_path, body.clone().into(), put(PutMode::Create)),
                )
                .await
                {
                    Ok(Ok(_)) => uploaded = true,
                    Ok(Err(Error::AlreadyExists { .. } | Error::Precondition { .. })) => {
                        let existing = timeout(archive.config.io_timeout, async {
                            let result = archive
                                .store
                                .get(&pack_path)
                                .await
                                .map_err(|_| ProxyError::Backend)?;
                            read_bounded(result, body.len()).await
                        })
                        .await;
                        match existing {
                            Ok(Ok(existing)) if existing == body => uploaded = true,
                            Ok(Ok(_)) | Ok(Err(ProxyError::Corrupt)) => {
                                return Err(ProxyError::Corrupt)
                            }
                            _ => {}
                        }
                    }
                    _ => {}
                }
                if !uploaded {
                    backoff(attempt).await;
                    continue;
                }
            }

            let mode = snapshot.map_or(PutMode::Create, |s| PutMode::Update(s.version));
            if matches!(
                timeout(
                    archive.config.io_timeout,
                    archive
                        .store
                        .put_opts(&manifest_path, Bytes::from(manifest).into(), put(mode)),
                )
                .await,
                Ok(Ok(_))
            ) {
                return Ok(());
            }
            backoff(attempt).await;
        }

        if let Ok(Some(snapshot)) = archive.load(&first.key).await {
            if let Ok((_, false)) = plan(archive, Some(&snapshot), records, &inputs, &segment) {
                return Ok(());
            }
        }
        Err(ProxyError::Unavailable)
    })
    .await
    .map_err(|_| ProxyError::Unavailable)??;

    Ok(Command::ArchivedBatch {
        key: first.key.clone(),
        first: first.receipt.generation,
        last: records.last().unwrap().receipt.generation,
    })
}

fn plan(
    archive: &AppendService,
    snapshot: Option<&Snapshot>,
    records: &[DrainRecord],
    inputs: &[(AppendInput, usize)],
    segment: &str,
) -> Result<(Manifest, bool), ProxyError> {
    let mut manifest = snapshot.map_or_else(Manifest::default, |s| s.manifest.clone());
    let mut changed = false;
    for (record, (input, offset)) in records.iter().zip(inputs) {
        match plan_append(&manifest, input, archive.config.max_entries).map_err(core_error)? {
            AppendPlan::Existing(receipt) if receipt == record.receipt => {}
            AppendPlan::Commit {
                manifest: mut next,
                receipt,
            } if receipt == record.receipt => {
                next.entries.last_mut().unwrap().segment = format!("{segment}/{offset}");
                manifest = next;
                changed = true;
            }
            _ => return Err(ProxyError::Corrupt),
        }
    }
    Ok((manifest, changed))
}
