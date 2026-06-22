//! A bounded, host-local ring buffer of raw PTY output (spec §4.5).
//!
//! For a fast-failing launch the program's initial output (a missing-binary error,
//! a usage message) is the most useful evidence, but it can scroll off the rendered
//! grid. The Host keeps the most recent raw bytes here — **strictly host-local**:
//! the raw stream can echo the command line / environment, so it is reviewable only
//! via a read-only attach (the final grid, §6.2) and is **never** sent to the
//! Coordinator or logged (§13).

#![cfg(unix)]

use std::collections::VecDeque;
use std::fmt;

/// Default capacity (bytes) of the host-local output ring.
pub const DEFAULT_CAPACITY: usize = 256 * 1024; // 256 KiB

/// A fixed-capacity ring of the most recent raw PTY-output bytes.
///
/// `Debug` is hand-written to print only `len`/`cap` — the buffered bytes are raw
/// PTY output that can echo the command line / environment, so they must never reach
/// a log even via `{:?}` (§13).
pub struct OutputRing {
    buf: VecDeque<u8>,
    cap: usize,
}

impl fmt::Debug for OutputRing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OutputRing")
            .field("len", &self.buf.len())
            .field("cap", &self.cap)
            .finish_non_exhaustive()
    }
}

impl OutputRing {
    /// A ring holding at most `cap` bytes (`cap` is floored at 1).
    #[must_use]
    pub fn new(cap: usize) -> Self {
        Self {
            buf: VecDeque::new(),
            cap: cap.max(1),
        }
    }

    /// Append `bytes`, evicting the oldest bytes so the ring never exceeds `cap`.
    pub fn push(&mut self, bytes: &[u8]) {
        if bytes.len() >= self.cap {
            // The new data alone fills/overflows the ring: keep only its tail.
            self.buf.clear();
            self.buf.extend(&bytes[bytes.len() - self.cap..]);
            return;
        }
        // Evict just enough of the oldest bytes to make room.
        let overflow = (self.buf.len() + bytes.len()).saturating_sub(self.cap);
        drop(self.buf.drain(..overflow));
        self.buf.extend(bytes);
    }

    /// The buffered bytes, oldest first.
    #[must_use]
    pub fn contents(&self) -> Vec<u8> {
        self.buf.iter().copied().collect()
    }

    /// The number of buffered bytes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    /// Whether the ring is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    /// The ring's capacity in bytes.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.cap
    }
}

impl Default for OutputRing {
    fn default() -> Self {
        Self::new(DEFAULT_CAPACITY)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_everything_under_capacity() {
        let mut ring = OutputRing::new(16);
        ring.push(b"hello ");
        ring.push(b"world");
        assert_eq!(ring.contents(), b"hello world");
        assert_eq!(ring.len(), 11);
        assert!(!ring.is_empty());
    }

    #[test]
    fn evicts_oldest_bytes_past_capacity() {
        let mut ring = OutputRing::new(8);
        ring.push(b"abcdef"); // [abcdef]
        ring.push(b"ghij"); // overflow 2 → drop "ab" → [cdefghij]
        assert_eq!(ring.contents(), b"cdefghij");
        assert_eq!(ring.len(), 8);
    }

    #[test]
    fn a_single_oversized_chunk_keeps_only_its_tail() {
        let mut ring = OutputRing::new(4);
        ring.push(b"0123456789"); // keep the last 4 bytes
        assert_eq!(ring.contents(), b"6789");
        assert_eq!(ring.len(), 4);
    }

    #[test]
    fn capacity_is_floored_at_one() {
        let mut ring = OutputRing::new(0);
        assert_eq!(ring.capacity(), 1);
        ring.push(b"xy");
        assert_eq!(ring.contents(), b"y");
    }

    #[test]
    fn empty_by_default() {
        let ring = OutputRing::default();
        assert!(ring.is_empty());
        assert_eq!(ring.capacity(), DEFAULT_CAPACITY);
    }

    #[test]
    fn debug_does_not_leak_the_raw_bytes() {
        let mut ring = OutputRing::new(64);
        ring.push(b"SECRET-API-KEY-12345");
        let dbg = format!("{ring:?}");
        assert!(
            !dbg.contains("SECRET"),
            "Debug must not print raw output: {dbg}"
        );
        assert!(dbg.contains("len"), "Debug shows the length: {dbg}");
    }
}
