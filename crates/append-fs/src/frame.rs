//! Self-checking metadata frames, as specified in `FS.md`.
//!
//! A 16-byte header holds the magic, kind and lengths. The payload follows,
//! then a SHA-256 of both and the total length for reading backward.

use anyhow::{ensure, Result};
use sha2::{Digest as _, Sha256};

pub type Digest = [u8; 32];

pub const FORMAT: u8 = 1;
pub const BEGIN: u8 = 2;
pub const BATCH: u8 = 3;
pub const SEAL: u8 = 4;
pub const PAGE: u8 = 5;

const MAGIC: [u8; 8] = *b"S3AFSV1\0";
pub const HEADER: usize = 16;
pub const TRAILER: usize = 36;

pub fn digest(bytes: &[u8]) -> Digest {
    Sha256::digest(bytes).into()
}

fn header(kind: u8, payload: usize) -> [u8; HEADER] {
    let mut header = [0; HEADER];
    header[..8].copy_from_slice(&MAGIC);
    header[8] = kind;
    header[11] = HEADER as u8;
    header[12..].copy_from_slice(&(payload as u32).to_be_bytes());
    header
}

pub fn encode(kind: u8, payload: &[u8]) -> Vec<u8> {
    encode_parts(kind, &[payload])
}

pub fn encode_parts(kind: u8, parts: &[&[u8]]) -> Vec<u8> {
    let length = parts.iter().map(|part| part.len()).sum();
    let mut frame = Vec::with_capacity(HEADER + length + TRAILER);
    frame.extend_from_slice(&header(kind, length));
    for part in parts {
        frame.extend_from_slice(part);
    }
    let digest = digest(&frame);
    frame.extend_from_slice(&digest);
    frame.extend_from_slice(&((HEADER + length + TRAILER) as u32).to_be_bytes());
    frame
}

/// Split the first frame from `bytes`.
pub fn split(bytes: &[u8]) -> Result<(&[u8], &[u8])> {
    ensure!(
        bytes.len() >= HEADER + TRAILER && bytes[..8] == MAGIC && bytes[9..12] == [0, 0, 16],
        "invalid metadata frame header"
    );
    let payload = u32::from_be_bytes(bytes[12..16].try_into().unwrap()) as usize;
    let total = HEADER + payload + TRAILER;
    ensure!(bytes.len() >= total, "incomplete metadata frame");
    Ok(bytes.split_at(total))
}

/// A digest that identifies frames made in this process. A single frame has
/// one already.
pub fn identity(frames: &[u8]) -> Digest {
    match split(frames) {
        Ok((frame, [])) => frame[frame.len() - TRAILER..][..32].try_into().unwrap(),
        _ => digest(frames),
    }
}

/// Validate one complete frame and return its kind and payload.
pub fn decode(bytes: &[u8]) -> Result<(u8, &[u8])> {
    let (frame, rest) = split(bytes)?;
    ensure!(rest.is_empty(), "unexpected bytes after a metadata frame");
    let body = frame.len() - TRAILER;
    ensure!(
        frame[body..body + 32] == digest(&frame[..body])
            && frame[body + 32..] == (frame.len() as u32).to_be_bytes(),
        "metadata frame is damaged"
    );
    Ok((frame[8], &frame[HEADER..body]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identities_differ_between_frames() {
        let (one, two) = (encode(BATCH, b"one"), encode(BATCH, b"two"));
        let both = [one.clone(), two.clone()].concat();
        assert_eq!(identity(&one), digest(&one[..one.len() - TRAILER]));
        let all = [&one[..], &two, &both, &both[1..], b""].map(identity);
        for (index, identity) in all.iter().enumerate() {
            assert!(!all[..index].contains(identity));
        }
    }
}
