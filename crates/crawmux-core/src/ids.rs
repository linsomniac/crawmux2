//! Identifier primitives (spec §10, D14).
//!
//! `InstanceId` is an 8-character Crockford base32 string drawn from a CSPRNG
//! (40 bits of entropy). It labels a session instance within a host and appears
//! in socket paths, so generation is paired with a **collision-resample** helper
//! and an **AF_UNIX path-length** check (an over-long runtime dir would silently
//! truncate `sun_path`).

use rand::RngCore;
use serde::{Deserialize, Serialize};
use std::fmt;

/// Crockford base32 alphabet (RFC-free; excludes I, L, O, U to avoid ambiguity).
/// 32 symbols → 5 bits per character.
const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/// Number of characters in an [`InstanceId`].
pub const INSTANCE_ID_LEN: usize = 8;

/// Entropy bytes backing an [`InstanceId`]: 8 chars × 5 bits = 40 bits = 5 bytes.
const INSTANCE_ID_BYTES: usize = 5;

/// Capacity of `sockaddr_un.sun_path` (including the NUL terminator) for the
/// target OS. Linux uses 108; the BSDs/macOS use 104. The usable path length is
/// one less (room for the terminating NUL).
// AIDEV-NOTE: hard-coded per-OS rather than via `size_of::<libc::sockaddr_un>()`
// so the bound is explicit and unit-testable without constructing a socket.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub const SUN_PATH_CAPACITY: usize = 108;
#[cfg(not(any(target_os = "linux", target_os = "android")))]
pub const SUN_PATH_CAPACITY: usize = 104;

/// The longest AF_UNIX socket path that fits in `sun_path` (excludes the NUL).
pub const SUN_PATH_MAX: usize = SUN_PATH_CAPACITY - 1;

/// An instance identifier: 8 canonical-uppercase Crockford base32 characters.
///
/// Serialized as its string form; **deserialization re-validates** (via
/// [`InstanceId::parse`]) so a malformed id on the wire is rejected, not trusted.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct InstanceId(String);

impl TryFrom<String> for InstanceId {
    type Error = InvalidInstanceId;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

impl From<InstanceId> for String {
    fn from(id: InstanceId) -> Self {
        id.0
    }
}

impl InstanceId {
    /// Generate a fresh `InstanceId` from the OS CSPRNG.
    #[must_use]
    pub fn generate() -> Self {
        let mut bytes = [0u8; INSTANCE_ID_BYTES];
        // `rand::rngs::OsRng` reads the OS CSPRNG (getrandom); it does not fall
        // back to a userspace PRNG, which is what we want for an id.
        rand::rngs::OsRng.fill_bytes(&mut bytes);
        Self(encode_crockford_40(&bytes))
    }

    /// Generate a fresh `InstanceId` that is not already in use, resampling on
    /// collision. `exists` reports whether a candidate is taken (e.g. a registry
    /// lookup). Returns `None` if a free id is not found within `max_attempts`
    /// (a degenerate situation — the 40-bit space is enormous — that signals a
    /// broken `exists` predicate rather than genuine exhaustion).
    #[must_use]
    pub fn generate_unique(
        mut exists: impl FnMut(&InstanceId) -> bool,
        max_attempts: u32,
    ) -> Option<Self> {
        (0..max_attempts)
            .map(|_| Self::generate())
            .find(|id| !exists(id))
    }

    /// Parse a string into an `InstanceId`, validating length and alphabet.
    /// Accepts lower-case input by upper-casing it (Crockford is
    /// case-insensitive); does **not** apply Crockford's I/L→1, O→0 decode
    /// remapping, since ids we mint never contain those symbols.
    pub fn parse(s: &str) -> Result<Self, InvalidInstanceId> {
        // Length is measured in bytes; the byte-wise alphabet check below also
        // rejects any non-ASCII input (its bytes are >= 0x80, outside the
        // alphabet), so an N-byte multi-byte string can never masquerade as an
        // N-character id.
        if s.len() != INSTANCE_ID_LEN {
            return Err(InvalidInstanceId::Length { got: s.len() });
        }
        let upper = s.to_ascii_uppercase();
        // Validate raw BYTES, not `char as u8` (which would truncate a non-ASCII
        // scalar and could spuriously match a low byte in the alphabet).
        if let Some(&b) = upper.as_bytes().iter().find(|b| !CROCKFORD.contains(b)) {
            return Err(InvalidInstanceId::Char { got: b as char });
        }
        Ok(Self(upper))
    }

    /// The id as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for InstanceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for InstanceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "InstanceId({})", self.0)
    }
}

/// Why a string is not a valid [`InstanceId`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InvalidInstanceId {
    /// Wrong number of characters.
    Length { got: usize },
    /// A character outside the Crockford base32 alphabet.
    Char { got: char },
}

impl fmt::Display for InvalidInstanceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Length { got } => {
                write!(
                    f,
                    "instance id must be {INSTANCE_ID_LEN} characters, got {got}"
                )
            }
            Self::Char { got } => write!(f, "invalid Crockford base32 character {got:?}"),
        }
    }
}

impl std::error::Error for InvalidInstanceId {}

/// Encode exactly 5 bytes (40 bits) as 8 Crockford base32 characters,
/// most-significant bit first.
fn encode_crockford_40(bytes: &[u8; INSTANCE_ID_BYTES]) -> String {
    // Pack the 40 bits big-endian into a u64, then peel off 5 bits at a time
    // from the top, producing 8 symbols.
    let mut acc: u64 = 0;
    for &b in bytes {
        acc = (acc << 8) | u64::from(b);
    }
    let mut out = String::with_capacity(INSTANCE_ID_LEN);
    for i in 0..INSTANCE_ID_LEN {
        // The top 5 bits of the 40-bit value for symbol `i`.
        let shift = 40 - 5 * (i + 1);
        let idx = ((acc >> shift) & 0b1_1111) as usize;
        out.push(CROCKFORD[idx] as char);
    }
    out
}

/// Check whether `path` fits in an AF_UNIX `sun_path` for this OS.
///
/// Returns `Err` with the offending length if the path's byte length exceeds
/// [`SUN_PATH_MAX`]. Used before binding a Unix socket so a long runtime dir is
/// rejected loudly rather than silently truncated.
pub fn check_unix_socket_path(path: &std::path::Path) -> Result<(), UnixPathTooLong> {
    let len = path.as_os_str().len();
    if len > SUN_PATH_MAX {
        Err(UnixPathTooLong {
            len,
            max: SUN_PATH_MAX,
        })
    } else {
        Ok(())
    }
}

/// An AF_UNIX socket path that does not fit in `sun_path`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnixPathTooLong {
    /// The path's byte length.
    pub len: usize,
    /// The maximum usable length on this OS.
    pub max: usize,
}

impl fmt::Display for UnixPathTooLong {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "AF_UNIX socket path is {} bytes, exceeds the {}-byte limit for this OS",
            self.len, self.max
        )
    }
}

impl std::error::Error for UnixPathTooLong {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::path::PathBuf;

    #[test]
    fn generated_ids_are_well_formed() {
        for _ in 0..1000 {
            let id = InstanceId::generate();
            assert_eq!(id.as_str().len(), INSTANCE_ID_LEN);
            assert!(id.as_str().bytes().all(|b| CROCKFORD.contains(&b)));
            // Round-trips through parse.
            assert_eq!(InstanceId::parse(id.as_str()).unwrap(), id);
        }
    }

    #[test]
    fn generated_ids_are_practically_unique() {
        // 10k draws from a 40-bit space: a collision here would indicate a
        // broken RNG, not bad luck.
        let mut seen = HashSet::new();
        for _ in 0..10_000 {
            assert!(seen.insert(InstanceId::generate()), "unexpected collision");
        }
    }

    #[test]
    fn encode_is_deterministic_and_big_endian() {
        // All-zero bytes → all-zero ('0') symbols.
        assert_eq!(encode_crockford_40(&[0; 5]), "00000000");
        // All-ones bytes → all 'Z' (index 31) symbols.
        assert_eq!(encode_crockford_40(&[0xFF; 5]), "ZZZZZZZZ");
        // 0x00000000_01 → last symbol is the low 5 bits = 1 → '1'.
        assert_eq!(encode_crockford_40(&[0, 0, 0, 0, 1]), "00000001");
        // Top byte 0x80 sets bit 39 → first symbol index 0b10000 = 16 → 'G'.
        assert_eq!(
            encode_crockford_40(&[0x80, 0, 0, 0, 0]).chars().next(),
            Some('G')
        );
    }

    #[test]
    fn parse_rejects_bad_input() {
        assert!(matches!(
            InstanceId::parse("ABC"),
            Err(InvalidInstanceId::Length { got: 3 })
        ));
        // 'I', 'L', 'O', 'U' are excluded from the alphabet.
        assert!(matches!(
            InstanceId::parse("IIIIIIII"),
            Err(InvalidInstanceId::Char { got: 'I' })
        ));
        // Lower-case is accepted (upper-cased).
        assert_eq!(InstanceId::parse("abcdefgh").unwrap().as_str(), "ABCDEFGH");

        // Non-ASCII must be rejected even when its byte length is exactly 8.
        // "ABCDEF" (6 bytes) + "\u{0100}" (2 bytes) = 8 bytes, 7 chars. A naive
        // `char as u8` check would truncate U+0100 to 0x00 ('0', a valid symbol)
        // and wrongly accept it; the byte check rejects the 0xC4 lead byte.
        let non_ascii = "ABCDEF\u{0100}";
        assert_eq!(non_ascii.len(), INSTANCE_ID_LEN);
        assert!(matches!(
            InstanceId::parse(non_ascii),
            Err(InvalidInstanceId::Char { .. })
        ));
    }

    #[test]
    fn generate_unique_resamples_past_taken_ids() {
        // Pretend the first two candidates are taken; the helper must skip them.
        let mut calls = 0u32;
        let id = InstanceId::generate_unique(
            |_| {
                calls += 1;
                calls <= 2
            },
            10,
        );
        assert!(id.is_some());
        assert!(calls >= 3, "should have resampled at least twice");
    }

    #[test]
    fn generate_unique_gives_up_when_everything_is_taken() {
        // A predicate that claims every id is taken must not loop forever.
        assert!(InstanceId::generate_unique(|_| true, 16).is_none());
    }

    #[test]
    fn unix_socket_path_bounds() {
        let ok = PathBuf::from("/run/user/1000/crawmux/inst-ABCDEFGH.sock");
        assert!(check_unix_socket_path(&ok).is_ok());

        let long = PathBuf::from(format!("/{}", "x".repeat(SUN_PATH_MAX)));
        let err = check_unix_socket_path(&long).unwrap_err();
        assert_eq!(err.len, SUN_PATH_MAX + 1);
        assert_eq!(err.max, SUN_PATH_MAX);

        // Exactly at the limit is allowed.
        let exact = PathBuf::from("x".repeat(SUN_PATH_MAX));
        assert!(check_unix_socket_path(&exact).is_ok());
    }
}
