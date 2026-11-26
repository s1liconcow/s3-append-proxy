//! Reference history assembled from original client intents and delivered replies.
use super::super::{replica::Position, Applied};
use crate::ProxyError;
use append_core::{Manifest, Receipt};
use serde::Serialize;

#[derive(Clone, PartialEq, Eq, Serialize)]
pub(super) struct Intent {
    pub id: String,
    pub data: Vec<u8>,
    pub offset: Option<u64>,
}

#[derive(Serialize)]
pub(super) struct Record {
    pub position: Position,
    intent: Intent,
    receipt: Receipt,
}

#[derive(Default, Serialize)]
pub(super) struct History {
    pub records: Vec<Record>,
    pub acknowledged: u64,
}

impl History {
    pub fn observe(
        &mut self,
        position: Position,
        intent: &Intent,
        result: &Applied,
        acknowledge: bool,
    ) -> bool {
        let prior: Vec<_> = self
            .records
            .iter()
            .filter(|r| r.position.0 < position.0)
            .collect();
        let prior_length = prior.iter().map(|r| r.intent.data.len() as u64).sum();
        let existing = prior.iter().find(|r| r.intent.id == intent.id);
        let conflict = existing.map_or_else(
            || intent.offset.is_some_and(|offset| offset != prior_length),
            |record| &record.intent != intent,
        );
        if conflict {
            return matches!(result, Err(ProxyError::Conflict(_)));
        }
        let Ok(Some(reply)) = result else {
            return false;
        };
        let receipt = existing.map_or_else(
            || Receipt {
                request_id: intent.id.clone(),
                offset: prior_length,
                length: intent.data.len() as u64,
                total_length: prior_length + intent.data.len() as u64,
                generation: prior.len() as u64 + 1,
            },
            |record| record.receipt.clone(),
        );
        if reply.receipt != receipt || reply.replayed != existing.is_some() {
            return false;
        }
        if existing.is_none() {
            if let Some(record) = self.records.get(prior.len()) {
                if record.position != position || &record.intent != intent {
                    return false;
                }
            } else {
                self.records.push(Record {
                    position,
                    intent: intent.clone(),
                    receipt,
                });
            }
        }
        if acknowledge {
            self.acknowledged = self.acknowledged.max(reply.receipt.generation);
        }
        true
    }

    pub fn matches(&self, manifest: &Manifest, count: usize) -> bool {
        let Some(prefix) = self.records.get(..count) else {
            return false;
        };
        manifest.length == prefix.iter().map(|r| r.receipt.length).sum::<u64>()
            && manifest.entries.len() == count
            && manifest.entries.iter().zip(prefix).all(|(entry, record)| {
                entry.request_id == record.intent.id
                    && entry.length == record.receipt.length
                    && entry.offset == record.receipt.offset
                    && entry.expected_offset == record.intent.offset
                    && entry.sha256 == append_core::digest_hex(&record.intent.data)
            })
    }

    pub fn bytes(&self, count: usize) -> Vec<u8> {
        self.records
            .iter()
            .take(count)
            .flat_map(|record| record.intent.data.iter().copied())
            .collect()
    }

    pub fn payload(&self, index: usize) -> &[u8] {
        &self.records[index].intent.data
    }

    pub fn applied_count(&self, index: u64) -> usize {
        self.records
            .iter()
            .take_while(|record| record.position.0 <= index)
            .count()
    }
}
