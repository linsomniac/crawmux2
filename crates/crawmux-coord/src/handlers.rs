//! Per-channel connection handlers, dispatched after a successful `Hello` handshake.
//!
//! **M4 line 70 — STUBS.** The handshake + channel demux is the deliverable here; the
//! actual per-channel protocols land next:
//! - `run_host` → the **HostHandler** (reserve-id / register / status / heartbeat /
//!   deregister, reservations, `ApplyMetadata`, the late-`Register` re-check) — M4
//!   line 71, with the host-side `CoordinatorClient` at line 80.
//! - `run_viewer` → the **ViewerHandler** (subscribe/query dashboard fan-out, the
//!   mutating metadata requests, `Kill`/`Dismiss` routing) — M4 line 77.
//!
//! Until then, each handler drains its connection to EOF so a connected peer is not
//! abruptly reset, logging the frame count for the `--debug-protocol` trace.

use futures::StreamExt;
use tokio::net::UnixStream;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crawmux_proto::CodecId;

use crate::context::CoordContext;

/// A `coord.sock` connection framed with the §9 length-delimited codec, after the
/// `Hello`/`HelloAck` handshake has selected the channel.
pub type CoordFramed = Framed<UnixStream, LengthDelimitedCodec>;

/// Serve a `HOST_COORD` control connection (STUB — see the module docs). `codec` is the
/// body codec negotiated at `Hello`; the real HostHandler decodes its frames with it.
pub async fn run_host(framed: CoordFramed, codec: CodecId, ctx: &CoordContext) {
    // AIDEV-TODO(M4 line 71): the HostHandler — registry/reservations/ApplyMetadata,
    // decoding/encoding frames with `codec`.
    drain_to_eof("HOST_COORD", framed, codec, ctx).await;
}

/// Serve a `VIEWER_COORD` dashboard connection (STUB — see the module docs). `codec` is
/// the body codec negotiated at `Hello`; the real ViewerHandler decodes its frames with
/// it.
pub async fn run_viewer(framed: CoordFramed, codec: CodecId, ctx: &CoordContext) {
    // AIDEV-TODO(M4 line 77): the ViewerHandler — subscribe/query fan-out + edits,
    // decoding/encoding frames with `codec`.
    drain_to_eof("VIEWER_COORD", framed, codec, ctx).await;
}

/// Read and discard frames until the peer closes the connection (EOF) or errors,
/// keeping the connection alive in the meantime. A decode error (e.g. an over-budget
/// frame, already rejected by the codec) ends the connection.
async fn drain_to_eof(channel: &str, mut framed: CoordFramed, codec: CodecId, ctx: &CoordContext) {
    let mut frames: u64 = 0;
    while let Some(item) = framed.next().await {
        match item {
            Ok(_frame) => frames += 1,
            Err(e) => {
                tracing::debug!(
                    coord_pid = ctx.pid(),
                    channel,
                    ?codec,
                    frames,
                    error = %e,
                    "coord connection ended on a frame error"
                );
                return;
            }
        }
    }
    tracing::debug!(
        coord_pid = ctx.pid(),
        channel,
        ?codec,
        frames,
        "coord connection closed (EOF)"
    );
}
