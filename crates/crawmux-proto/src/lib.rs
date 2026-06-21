//! `crawmux-proto` — the wire layer: the `Hello` byte-prelude + `HelloAck` +
//! `LengthDelimitedCodec` framing + codec selection (postcard/json-debug),
//! wrapping the core message bodies (impl-guide §2; spec §9).
//!
//! P0: crate skeleton only.
#![forbid(unsafe_code)]
