//! Pure production append planning shared by the HTTP proxy and deterministic simulator.
//! Durability and serialization come from publishing the returned manifest with a
//! compare-and-swap against the version read, after its immutable segment exists.
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use thiserror::Error;

pub const FORMAT_VERSION: u32 = 1;
pub const DEFAULT_MAX_ENTRIES: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub format: u32,
    pub generation: u64,
    pub length: u64,
    pub entries: Vec<Entry>,
}

impl Default for Manifest {
    fn default() -> Self {
        Self {
            format: FORMAT_VERSION,
            generation: 0,
            length: 0,
            entries: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub request_id: String,
    pub offset: u64,
    pub length: u64,
    pub sha256: String,
    pub segment: String,
    pub expected_offset: Option<u64>,
}

/// A packed entry addresses its own byte interval within an immutable object.
/// The final path component is a decimal offset, not part of the S3 key.
pub const PACKED_SEGMENT_PREFIX: &str = "segments/packed/";

impl Entry {
    /// Build a descriptor from a validated input and its planned commit.
    pub fn from_commit(input: &AppendInput, receipt: &Receipt) -> Self {
        Self {
            request_id: input.request_id.clone(),
            offset: receipt.offset,
            length: input.length,
            sha256: input.sha256.clone(),
            segment: input.segment.clone(),
            expected_offset: input.expected_offset,
        }
    }

    fn receipt(&self, generation: u64) -> Receipt {
        Receipt {
            request_id: self.request_id.clone(),
            offset: self.offset,
            length: self.length,
            total_length: self.offset + self.length,
            generation,
        }
    }

    pub fn packed_segment(&self) -> Option<(&str, std::ops::Range<u64>)> {
        self.segment.strip_prefix(PACKED_SEGMENT_PREFIX)?;
        let (path, offset) = self.segment.rsplit_once('/')?;
        if !valid_digest(path.strip_prefix(PACKED_SEGMENT_PREFIX)?) {
            return None;
        }
        let start: u64 = offset.parse().ok()?;
        Some((path, start..start.checked_add(self.length)?))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendInput {
    pub request_id: String,
    pub length: u64,
    pub sha256: String,
    pub segment: String,
    pub expected_offset: Option<u64>,
}

impl AppendInput {
    pub fn from_bytes(
        key: &str,
        request_id: &str,
        body: &[u8],
        expected_offset: Option<u64>,
    ) -> Self {
        let sha256 = digest_hex(body);
        Self {
            request_id: request_id.to_owned(),
            length: body.len() as u64,
            segment: segment_key(key, request_id, &sha256),
            sha256,
            expected_offset,
        }
    }

    pub fn validate(&self) -> Result<(), AppendError> {
        validate_request_id(&self.request_id)?;
        if self.length == 0 {
            return Err(AppendError::Invalid(
                "an append must contain at least one byte".into(),
            ));
        }
        if !valid_digest(&self.sha256) {
            return Err(AppendError::Invalid(
                "payload digest must be lowercase SHA-256".into(),
            ));
        }
        validate_segment(&self.segment)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub request_id: String,
    pub offset: u64,
    pub length: u64,
    /// Length immediately after this append committed, including on an old retry.
    pub total_length: u64,
    /// Generation of this append's commit, including on an old retry.
    pub generation: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AppendPlan {
    Existing(Receipt),
    Commit {
        manifest: Manifest,
        receipt: Receipt,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReceiptPlan {
    Existing(Receipt),
    Commit(Receipt),
}

#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum AppendError {
    #[error("the idempotency key is already bound to a different append intent")]
    IdempotencyConflict,
    #[error("expected append offset {expected}, current length is {actual}")]
    OffsetConflict { expected: u64, actual: u64 },
    #[error("object reached its {limit}-append metadata limit; rotate to a new object")]
    Full { limit: usize },
    #[error("{0}")]
    Invalid(String),
    #[error("object length or generation overflow")]
    Overflow,
}

pub fn validate_request_id(id: &str) -> Result<(), AppendError> {
    if id.is_empty() || id.len() > 128 || id.bytes().any(|c| !(0x21..=0x7e).contains(&c)) {
        return Err(AppendError::Invalid(
            "idempotency key must be 1-128 visible ASCII bytes".into(),
        ));
    }
    Ok(())
}

pub fn validate_object_key(key: &str) -> Result<(), AppendError> {
    if key.is_empty() || key.len() > 1024 || key.chars().any(char::is_control) {
        return Err(AppendError::Invalid(
            "object key must be 1-1024 bytes without control characters".into(),
        ));
    }
    Ok(())
}

pub fn valid_digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

fn validate_segment(s: &str) -> Result<(), AppendError> {
    if !s.starts_with("segments/")
        || s.len() > 256
        || !s
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || b"/-".contains(&c))
        || s.contains("//")
    {
        return Err(AppendError::Invalid(
            "invalid immutable segment path".into(),
        ));
    }
    Ok(())
}

/// Validate a contiguous slice of a log, retaining absolute offsets.
/// A caller combining slices must also enforce request ID uniqueness across slices.
pub fn validate_entries(entries: &[Entry], start: u64, end: u64) -> Result<(), AppendError> {
    let mut next = start;
    let mut seen = BTreeSet::new();
    for entry in entries {
        validate_request_id(&entry.request_id)?;
        validate_segment(&entry.segment)?;
        if entry.segment.starts_with(PACKED_SEGMENT_PREFIX) && entry.packed_segment().is_none() {
            return Err(AppendError::Invalid(
                "invalid packed segment interval".into(),
            ));
        }
        if entry.length == 0 || !valid_digest(&entry.sha256) {
            return Err(AppendError::Invalid(
                "invalid segment length or digest".into(),
            ));
        }
        if !seen.insert(&entry.request_id) {
            return Err(AppendError::Invalid(
                "duplicate committed request ID".into(),
            ));
        }
        if entry.offset != next {
            return Err(AppendError::Invalid(
                "manifest offsets are not contiguous".into(),
            ));
        }
        if entry
            .expected_offset
            .is_some_and(|offset| offset != entry.offset)
        {
            return Err(AppendError::Invalid(
                "committed offset differs from append precondition".into(),
            ));
        }
        next = next
            .checked_add(entry.length)
            .ok_or(AppendError::Overflow)?;
    }
    if next != end {
        return Err(AppendError::Invalid(
            "manifest length differs from its segments".into(),
        ));
    }
    Ok(())
}

impl Manifest {
    pub fn validate(&self) -> Result<(), AppendError> {
        if self.format != FORMAT_VERSION {
            return Err(AppendError::Invalid("unsupported manifest format".into()));
        }
        if self.generation != self.entries.len() as u64 {
            return Err(AppendError::Invalid(
                "generation does not match append count".into(),
            ));
        }
        validate_entries(&self.entries, 0, self.length)
    }

    pub fn receipt(&self, index: usize) -> Receipt {
        self.entries[index].receipt(index as u64 + 1)
    }
}

/// Plan one operation against one immutable manifest snapshot.
///
/// Existing receipts are resolved before offset checks and capacity checks. The
/// caller must upload the immutable payload first, then conditionally publish
/// the returned manifest with the exact ETag associated with this snapshot.
/// On conditional conflict or ambiguous response, reread and call this again.
pub fn plan_append(
    current: &Manifest,
    input: &AppendInput,
    limit: usize,
) -> Result<AppendPlan, AppendError> {
    current.validate()?;
    let existing = current
        .entries
        .iter()
        .enumerate()
        .find(|(_, entry)| entry.request_id == input.request_id)
        .map(|(index, entry)| (index as u64 + 1, entry));
    let receipt = match plan_receipt(current.length, current.generation, existing, input, limit)? {
        ReceiptPlan::Existing(receipt) => return Ok(AppendPlan::Existing(receipt)),
        ReceiptPlan::Commit(receipt) => receipt,
    };
    let mut manifest = current.clone();
    manifest.entries.push(Entry::from_commit(input, &receipt));
    manifest.length = receipt.total_length;
    manifest.generation = receipt.generation;
    Ok(AppendPlan::Commit { manifest, receipt })
}

/// Resolve an append against an indexed log's committed head and matching entry.
/// The caller supplies a consistent snapshot and publishes a new receipt and
/// payload atomically if this returns `Commit`.
pub fn plan_receipt(
    length: u64,
    generation: u64,
    existing: Option<(u64, &Entry)>,
    input: &AppendInput,
    limit: usize,
) -> Result<ReceiptPlan, AppendError> {
    input.validate()?;
    if let Some((committed_generation, entry)) = existing {
        if entry.length != input.length
            || entry.sha256 != input.sha256
            || entry.expected_offset != input.expected_offset
            || (entry.segment != input.segment && entry.packed_segment().is_none())
        {
            return Err(AppendError::IdempotencyConflict);
        }
        return Ok(ReceiptPlan::Existing(entry.receipt(committed_generation)));
    }
    if let Some(expected) = input.expected_offset {
        if expected != length {
            return Err(AppendError::OffsetConflict {
                expected,
                actual: length,
            });
        }
    }
    if generation >= limit as u64 {
        return Err(AppendError::Full { limit });
    }
    let total_length = length
        .checked_add(input.length)
        .ok_or(AppendError::Overflow)?;
    let generation = generation.checked_add(1).ok_or(AppendError::Overflow)?;
    Ok(ReceiptPlan::Commit(Receipt {
        request_id: input.request_id.clone(),
        offset: length,
        length: input.length,
        total_length,
        generation,
    }))
}

pub fn digest_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

pub fn manifest_key(object_key: &str) -> String {
    format!(
        "objects/{}/manifest.json",
        digest_hex(object_key.as_bytes())
    )
}

pub fn segment_key(object_key: &str, request_id: &str, payload_digest: &str) -> String {
    format!(
        "segments/{}/{}-{}",
        digest_hex(object_key.as_bytes()),
        digest_hex(request_id.as_bytes()),
        payload_digest
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    fn input(id: &str, body: &[u8], expected: Option<u64>) -> AppendInput {
        AppendInput::from_bytes("log", id, body, expected)
    }
    fn commit(m: &Manifest, i: &AppendInput) -> (Manifest, Receipt) {
        match plan_append(m, i, 8).unwrap() {
            AppendPlan::Commit { manifest, receipt } => (manifest, receipt),
            _ => panic!("expected commit"),
        }
    }

    #[test]
    fn retry_resolves_original_receipt_before_stale_offset_and_full_limit() {
        let first = input("a", b"hello", Some(0));
        let (m, receipt) = commit(&Manifest::default(), &first);
        let (m, _) = commit(&m, &input("b", b"world", None));
        assert_eq!(
            plan_append(&m, &first, 0).unwrap(),
            AppendPlan::Existing(receipt)
        );
    }

    #[test]
    fn idempotency_binds_payload_and_offset_intent() {
        let first = input("a", b"one", None);
        let (m, _) = commit(&Manifest::default(), &first);
        assert_eq!(
            plan_append(&m, &input("a", b"two", None), 8),
            Err(AppendError::IdempotencyConflict)
        );
        assert_eq!(
            plan_append(&m, &input("a", b"one", Some(0)), 8),
            Err(AppendError::IdempotencyConflict)
        );
    }

    #[test]
    fn stale_offset_is_rejected_for_new_operation() {
        let (m, _) = commit(&Manifest::default(), &input("a", b"abc", None));
        assert_eq!(
            plan_append(&m, &input("b", b"d", Some(0)), 8),
            Err(AppendError::OffsetConflict {
                expected: 0,
                actual: 3
            })
        );
    }

    #[test]
    fn concurrent_snapshots_require_conditional_publication() {
        let initial = Manifest::default();
        let (a, _) = commit(&initial, &input("a", b"A", None));
        let (b_stale, _) = commit(&initial, &input("b", b"B", None));
        assert_eq!(a.generation, b_stale.generation);
        // The store rejects b_stale's outdated ETag; planning against a keeps both.
        let (both, _) = commit(&a, &input("b", b"B", None));
        assert_eq!(both.length, 2);
        assert_eq!(
            both.entries
                .iter()
                .map(|e| e.request_id.as_str())
                .collect::<Vec<_>>(),
            ["a", "b"]
        );
    }

    #[test]
    fn malformed_manifest_fails_before_planning() {
        let (mut m, _) = commit(&Manifest::default(), &input("a", b"x", None));
        m.entries[0].offset = 8;
        assert!(matches!(
            plan_append(&m, &input("b", b"y", None), 8),
            Err(AppendError::Invalid(_))
        ));
    }

    #[test]
    fn limits_never_silently_evict_idempotency_receipts() {
        let (m, _) = commit(&Manifest::default(), &input("a", b"x", None));
        assert_eq!(
            plan_append(&m, &input("b", b"y", None), 1),
            Err(AppendError::Full { limit: 1 })
        );
        assert!(matches!(
            plan_append(&m, &input("a", b"x", None), 1),
            Ok(AppendPlan::Existing(_))
        ));
    }

    #[test]
    fn key_namespace_is_collision_resistant_and_does_not_embed_user_paths() {
        let key = manifest_key("../../a/☃");
        assert!(key.starts_with("objects/"));
        assert!(!key.contains(".."));
        assert_ne!(key, manifest_key("../../a"));
        assert_ne!(
            segment_key("a", "id", &digest_hex(b"x")),
            segment_key("b", "id", &digest_hex(b"x"))
        );
    }

    #[test]
    fn empty_append_and_control_ids_are_rejected() {
        assert!(input("a", b"", None).validate().is_err());
        assert!(input("bad\nid", b"x", None).validate().is_err());
    }
}
