//! Small hashing helpers (SHA-256 hex) shared by the host fingerprint (§10) and
//! the status-token fingerprint (§8.6).

use sha2::{Digest, Sha256};

/// Lower-case hex of the SHA-256 digest of `bytes` (64 chars).
#[must_use]
pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// The first `chars` hex characters of `sha256_hex(bytes)` — a non-reversible
/// short fingerprint (for logging a value without revealing it).
#[must_use]
pub fn short_sha256_hex(bytes: &[u8], chars: usize) -> String {
    let mut h = sha256_hex(bytes);
    h.truncate(chars);
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_vector() {
        // SHA-256("") well-known digest.
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(short_sha256_hex(b"", 8), "e3b0c442");
    }
}
