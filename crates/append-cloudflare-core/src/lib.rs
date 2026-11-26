use append_core::{
    plan_receipt, AppendError, AppendInput, Entry, ReceiptPlan, DEFAULT_MAX_ENTRIES,
};
use serde::Deserialize;
use serde_json::{json, Value};
use wasm_bindgen::prelude::*;

// The Durable Object indexes staged receipts in SQLite. Its archive placement
// is independent of the append intent and can change after acknowledgement.
const SEGMENT: &str = "segments/staged";

#[derive(Deserialize)]
struct Existing {
    generation: u64,
    offset: u64,
    length: u64,
    sha256: String,
    expected_offset: Option<u64>,
}

#[derive(Deserialize)]
struct PlanRequest {
    length: u64,
    generation: u64,
    request_id: String,
    payload_length: u64,
    sha256: String,
    expected_offset: Option<String>,
    existing: Option<Existing>,
}

fn plan(request: PlanRequest) -> Result<Value, AppendError> {
    let expected_offset = request
        .expected_offset
        .map(|offset| {
            offset.parse::<u64>().map_err(|_| {
                AppendError::Invalid("Append-Offset must be an unsigned integer".into())
            })
        })
        .transpose()?;
    let existing = request.existing.map(|stored| {
        let entry = Entry {
            request_id: request.request_id.clone(),
            offset: stored.offset,
            length: stored.length,
            sha256: stored.sha256,
            segment: SEGMENT.to_owned(),
            expected_offset: stored.expected_offset,
        };
        (stored.generation, entry)
    });
    let input = AppendInput {
        request_id: request.request_id,
        length: request.payload_length,
        sha256: request.sha256,
        segment: SEGMENT.to_owned(),
        expected_offset,
    };
    let plan = plan_receipt(
        request.length,
        request.generation,
        existing
            .as_ref()
            .map(|(generation, entry)| (*generation, entry)),
        &input,
        DEFAULT_MAX_ENTRIES,
    )?;
    let (receipt, replayed) = match plan {
        ReceiptPlan::Existing(receipt) => (receipt, true),
        ReceiptPlan::Commit(receipt) => (receipt, false),
    };
    Ok(json!({"receipt": receipt, "replayed": replayed}))
}

#[wasm_bindgen]
pub fn plan_staged_append(request: &str) -> String {
    let result = serde_json::from_str(request)
        .map_err(|_| AppendError::Invalid("invalid staged append parameters".into()))
        .and_then(plan);
    match result {
        Ok(value) => value.to_string(),
        Err(error) => {
            let (status, code) = match error {
                AppendError::IdempotencyConflict | AppendError::OffsetConflict { .. } => {
                    (409, "conflict")
                }
                AppendError::Full { .. } => (507, "manifest_full"),
                AppendError::Invalid(_) => (400, "invalid_request"),
                AppendError::Overflow => (413, "payload_too_large"),
            };
            json!({"status": status, "error": code, "message": error.to_string()}).to_string()
        }
    }
}
