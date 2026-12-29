//! Which processes can reach each other at a loopback address.
use sha2::{Digest, Sha256};
use std::sync::OnceLock;

/// Tells hosts apart, and also containers that have a network of their own.
pub fn here() -> &'static str {
    static HERE: OnceLock<String> = OnceLock::new();
    HERE.get_or_init(|| {
        let mut parts = Sha256::new();
        // A host has another ID after each start.
        let boot = std::fs::read("/proc/sys/kernel/random/boot_id");
        match (boot, std::fs::read_link("/proc/self/ns/net")) {
            (Ok(boot), Ok(network)) => {
                parts.update(boot);
                parts.update(network.as_os_str().as_encoded_bytes());
            }
            _ => match name() {
                Some(name) => parts.update(name),
                // Count as a host of its own.
                None => parts.update(crate::journal::unique()),
            },
        }
        hex::encode(&parts.finalize()[..8])
    })
}

#[cfg(unix)]
fn name() -> Option<Vec<u8>> {
    let mut name = vec![0u8; 256];
    // SAFETY: the buffer has this length.
    let result = unsafe { libc::gethostname(name.as_mut_ptr().cast(), name.len()) };
    name.truncate(name.iter().position(|&b| b == 0)?);
    (result == 0 && !name.is_empty()).then_some(name)
}

#[cfg(not(unix))]
fn name() -> Option<Vec<u8>> {
    std::env::var("COMPUTERNAME").ok().map(String::into_bytes)
}
