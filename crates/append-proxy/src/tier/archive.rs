//! Pack consecutive committed records. The direct writer owns snapshot
//! rollover, immutable uploads, receipt checks and the single root CAS.
use super::{Command, DrainRecord};
use crate::{AppendService, ProxyError, Write};
use append_core::AppendInput;
use bytes::BytesMut;

pub(super) async fn publish(
    archive: &AppendService,
    records: &[DrainRecord],
) -> Result<Command, ProxyError> {
    let first = records.first().ok_or(ProxyError::Corrupt)?;
    let mut writes = Vec::with_capacity(records.len());
    for record in records {
        let input = AppendInput::from_bytes(
            &record.key,
            &record.receipt.request_id,
            &record.payload,
            record.expected_offset,
        );
        if record.key != first.key
            || input.sha256 != record.sha256
            || input.length != record.receipt.length
        {
            return Err(ProxyError::Corrupt);
        }
        writes.push(Write {
            input,
            committed: Some(&record.receipt),
        });
    }
    let body = if records.len() == 1 {
        first.payload.clone()
    } else {
        let mut body = BytesMut::with_capacity(records.iter().map(|r| r.payload.len()).sum());
        for record in records {
            body.extend_from_slice(&record.payload);
        }
        body.freeze()
    };
    archive.publish(&first.key, body, &writes).await?;
    if records.len() == 1 {
        return Ok(first.confirmed());
    }
    Ok(Command::ArchivedBatch {
        key: first.key.clone(),
        first: first.receipt.generation,
        last: records.last().unwrap().receipt.generation,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Config;
    use append_core::{digest_hex, manifest_key, Receipt};
    use bytes::Bytes;
    use futures::TryStreamExt;
    use object_store::{memory::InMemory, ObjectStore};
    use std::sync::Arc;

    #[tokio::test]
    async fn packed_drain_rolls_directories_and_cold_recovery_checks_full_intents() {
        let store = Arc::new(InMemory::new());
        let service = || AppendService::new(store.clone(), Config::default()).unwrap();
        let writer = service();
        let records: Vec<_> = (0..2113u64)
            .map(|i| {
                let payload = Bytes::copy_from_slice(&i.to_be_bytes());
                DrainRecord {
                    key: "log".into(),
                    receipt: Receipt {
                        request_id: format!("request-{i}"),
                        offset: i * 8,
                        length: 8,
                        total_length: (i + 1) * 8,
                        generation: i + 1,
                    },
                    expected_offset: Some(i * 8),
                    sha256: digest_hex(&payload),
                    payload,
                }
            })
            .collect();
        // Non-aligned batches straddle page and directory boundaries.
        for batch in records.chunks(193) {
            publish(&writer, batch).await.unwrap();
        }
        let reader = service();
        let snapshot = reader.snapshot("log").await.unwrap();
        assert_eq!(snapshot.manifest.entries.len(), records.len());
        for (i, r) in records.iter().enumerate() {
            assert_eq!(snapshot.manifest.receipt(i), r.receipt);
            assert!(snapshot.manifest.entries[i].packed_segment().is_some());
        }
        // A lost drain acknowledgment may be retried with different pack boundaries.
        publish(&reader, &records[1980..]).await.unwrap();
        let cold = service();
        let first = &records[0];
        let replay = cold
            .append(
                "log",
                &first.receipt.request_id,
                first.payload.clone(),
                Some(0),
            )
            .await
            .unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.receipt, first.receipt);
        let bytes = cold
            .read("log", Some("bytes=16376-16391"))
            .await
            .unwrap()
            .stream
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .concat();
        assert_eq!(
            bytes,
            [2047u64.to_be_bytes(), 2048u64.to_be_bytes()].concat()
        );
        let report = cold.collect_offline(true).await.unwrap();
        assert_eq!((report.deleted_segments, report.deleted_snapshots), (0, 0));

        // A cached directory must not hide damage during an offline sweep.
        let root = store
            .get(&cold.location(&manifest_key("log")))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let doc: serde_json::Value = serde_json::from_slice(&root).unwrap();
        let hash = doc["directories"][0]["sha256"].as_str().unwrap();
        store
            .delete(&cold.location(&format!("snapshots/{hash}")))
            .await
            .unwrap();
        assert!(cold.collect_offline(true).await.is_err());
        let fresh = service();
        assert!(matches!(
            fresh
                .append("log", "next", Bytes::from_static(b"!"), None)
                .await,
            Err(ProxyError::Corrupt)
        ));
        let tail = fresh
            .read("log", Some("bytes=-8"))
            .await
            .unwrap()
            .stream
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .concat();
        assert_eq!(tail, 2112u64.to_be_bytes());
    }
}
