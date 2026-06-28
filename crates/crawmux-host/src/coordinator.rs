//! The `CoordinatorClient` **seam** (spec §4.4/§5; impl-guide §2/M2).
//!
//! The Session Host runs the §4.4 launch ordering — reserve an `instance_id`,
//! spawn the child, register, then heartbeat — against this trait, *not* a socket.
//! M2 ships an in-process [`FakeCoordinatorClient`] so the whole ordering runs with
//! **no socket/election wiring**; M4 swaps in a `coord.sock`-backed client with
//! zero host-side rework. The seam is typed over `crawmux-core` types (not
//! `crawmux-proto` wire frames), so `crawmux-host` compiles at M2 against
//! `core`+`vt` only — the real client maps these to `HostToCoord`/`CoordToHost`.
//!
//! AIDEV-NOTE: the AF_UNIX `sun_path` length check (§10) is the **host's**
//! responsibility at §4.4 step 4 (socket creation, before bind) — NOT the
//! Coordinator's (the real Coordinator has no knowledge of the host's `$RT`). It
//! lives in the host launch path (M2 line 56), not in this seam.

use std::collections::HashSet;
use std::fmt;
use std::future::Future;

use crawmux_core::ids::InstanceId;
use crawmux_core::wire::{ArgvRepr, AttachEndpoint, HostId};

/// Result of a [`CoordinatorClient::reserve_id`] (§4.4 step 3): the Coordinator
/// either accepts the reservation or asks the host to pick a fresh id (collision).
///
/// This is the lossless host-side mapping of `CoordToHost::IdResult { ok, resample }`:
/// `ok` ⇒ [`Accepted`](Self::Accepted); `!ok && resample` ⇒ [`Resample`](Self::Resample);
/// `!ok && !resample` (a hard rejection) ⇒ `Err(`[`CoordinatorError::Rejected`]`)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReserveOutcome {
    /// The id is reserved — proceed to spawn + [`CoordinatorClient::register`].
    Accepted,
    /// Collision — resample a new `instance_id` and reserve again.
    Resample,
}

/// The host-side Register payload (§4.4 step 6), typed over `crawmux-core` types.
/// The real M4 client maps this field-for-field to `HostToCoord::Register`.
#[derive(Debug, Clone)]
pub struct Registration {
    /// Persisted host identity (§4.4 step 2).
    pub host_id: HostId,
    /// Human-readable host label for the dashboard host column.
    pub host_label: String,
    /// The reserved instance id.
    pub instance_id: InstanceId,
    /// Operator-facing name (default `<program-basename>-<id>`).
    pub name: String,
    /// Operator-facing description.
    pub description: String,
    /// The Session Host daemon's pid.
    pub host_pid: u32,
    /// The spawned program (basename).
    pub program: String,
    /// `argv` per `persist-argv` — never raw values unless opted in (§9.1/§13).
    pub argv_repr: ArgvRepr,
    /// The child's working directory.
    pub cwd: String,
    /// Start time, milliseconds since the Unix epoch.
    pub started_at: u64,
    /// How a viewer attaches to this instance (a tagged endpoint, §10).
    pub attach_endpoint: AttachEndpoint,
}

/// Why a Coordinator interaction failed.
#[derive(Debug)]
pub enum CoordinatorError {
    /// The Coordinator rejected the request (a hard `!ok` reserve, or a lapsed
    /// reservation at `register`, §5.2). Carries a sanitized reason.
    Rejected(String),
    /// Transport failure talking to the Coordinator (the real client's socket I/O;
    /// the in-process fake never returns this).
    Transport(std::io::Error),
    /// A protocol/codec fault on the control connection (the real client only): a
    /// frame body that would not encode/decode, or an unexpected reply variant where a
    /// specific one was required. Distinct from [`Self::Transport`] (the bytes moved
    /// fine) and [`Self::Rejected`] (the Coordinator answered, just unfavourably).
    Protocol(String),
}

impl fmt::Display for CoordinatorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(msg) => write!(f, "coordinator rejected the request: {msg}"),
            Self::Transport(e) => write!(f, "coordinator transport error: {e}"),
            Self::Protocol(msg) => write!(f, "coordinator protocol error: {msg}"),
        }
    }
}

impl std::error::Error for CoordinatorError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transport(e) => Some(e),
            Self::Rejected(_) | Self::Protocol(_) => None,
        }
    }
}

/// The Session Host's view of the Coordinator (§4.4/§5).
///
/// Implementations are driven sequentially by the host's launch path: `reserve_id`
/// (pre-spawn, retried on [`ReserveOutcome::Resample`] — see [`reserve_instance_id`])
/// → `register` (post-spawn) → `heartbeat` (every ~5s, §5.5). The futures are `Send`
/// so the host can drive them from `tokio` tasks; the trait is generic (M4
/// instantiates the host with a socket-backed client, M2 with
/// [`FakeCoordinatorClient`]).
pub trait CoordinatorClient: Send {
    /// Reserve the final `instance_id` before spawning (§4.4 step 3). A
    /// [`ReserveOutcome::Resample`] means the host must pick a new id and retry.
    fn reserve_id(
        &mut self,
        host_id: HostId,
        instance_id: InstanceId,
    ) -> impl Future<Output = Result<ReserveOutcome, CoordinatorError>> + Send;

    /// Promote the reservation to a full registration after the child spawned
    /// (§4.4 step 6).
    fn register(
        &mut self,
        registration: Registration,
    ) -> impl Future<Output = Result<(), CoordinatorError>> + Send;

    /// Liveness heartbeat (§5.5), sent every ~5s until the instance is finalized.
    fn heartbeat(
        &mut self,
        instance_id: InstanceId,
        ts: u64,
    ) -> impl Future<Output = Result<(), CoordinatorError>> + Send;
}

/// Reserve a fresh `instance_id`, resampling on collision (§4.4 step 3). Candidate
/// ids come from `generate` (the host passes `InstanceId::generate`); on
/// [`ReserveOutcome::Resample`] a new candidate is drawn, up to `max_attempts`
/// times (which must be ≥ 1). Exhausting the attempts is a degenerate situation
/// (the 40-bit id space is enormous) and yields [`CoordinatorError::Rejected`].
pub async fn reserve_instance_id<C: CoordinatorClient>(
    client: &mut C,
    host_id: HostId,
    mut generate: impl FnMut() -> InstanceId + Send,
    max_attempts: u32,
) -> Result<InstanceId, CoordinatorError> {
    debug_assert!(max_attempts >= 1, "max_attempts must be >= 1");
    for _ in 0..max_attempts {
        let id = generate();
        match client.reserve_id(host_id, id.clone()).await? {
            ReserveOutcome::Accepted => return Ok(id),
            ReserveOutcome::Resample => continue,
        }
    }
    Err(CoordinatorError::Rejected(format!(
        "instance-id reservation exhausted {max_attempts} attempts"
    )))
}

/// An in-process Coordinator stand-in for M2 (impl-guide M2). It models the
/// Coordinator's reservation registry: an `instance_id` already reserved here yields
/// [`ReserveOutcome::Resample`] (collision), a fresh one is [`ReserveOutcome::Accepted`]
/// and recorded; `register`/`heartbeat` are recorded no-ops. So the host runs the
/// real §4.4 ordering — including the resample-on-collision retry — with no socket
/// or election wiring. M4 replaces it with a `coord.sock` client.
///
/// It models a **single-host** registry — collisions are keyed on `instance_id`
/// alone (the real Coordinator's registry keys on `(host_id, instance_id)`, §5.2,
/// and distinguishes a re-reservation by a *different host connection*; that
/// cross-host distinction is an M4 concern). `host_id` is therefore ignored at
/// reserve, which is conservative (it never collides *less* than reality).
#[derive(Debug, Default)]
pub struct FakeCoordinatorClient {
    /// Ids currently reserved/registered — the collision set (§4.4 step 3).
    reserved: HashSet<InstanceId>,
    /// Instance ids that were registered, in order (test/observability).
    registered: Vec<InstanceId>,
    /// Count of heartbeats received (test/observability).
    heartbeats: u32,
}

impl FakeCoordinatorClient {
    /// A fresh fake with an empty reservation registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether `id` is currently reserved in the fake registry.
    #[must_use]
    pub fn is_reserved(&self, id: &InstanceId) -> bool {
        self.reserved.contains(id)
    }

    /// Instance ids that have been registered, in order.
    #[must_use]
    pub fn registered(&self) -> &[InstanceId] {
        &self.registered
    }

    /// How many heartbeats have been received.
    #[must_use]
    pub fn heartbeat_count(&self) -> u32 {
        self.heartbeats
    }
}

impl CoordinatorClient for FakeCoordinatorClient {
    // The trait declares `-> impl Future + Send`; an `async fn` impl satisfies it
    // (the compiler checks each future is `Send`). Work happens on `.await`, like a
    // real socket round-trip would.
    async fn reserve_id(
        &mut self,
        _host_id: HostId,
        instance_id: InstanceId,
    ) -> Result<ReserveOutcome, CoordinatorError> {
        // Model the Coordinator's collision check: a known id must be resampled.
        if self.reserved.contains(&instance_id) {
            Ok(ReserveOutcome::Resample)
        } else {
            self.reserved.insert(instance_id);
            Ok(ReserveOutcome::Accepted)
        }
    }

    async fn register(&mut self, registration: Registration) -> Result<(), CoordinatorError> {
        self.registered.push(registration.instance_id);
        Ok(())
    }

    async fn heartbeat(
        &mut self,
        _instance_id: InstanceId,
        _ts: u64,
    ) -> Result<(), CoordinatorError> {
        self.heartbeats += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reg(instance_id: InstanceId) -> Registration {
        Registration {
            host_id: HostId::generate(),
            host_label: "laptop".into(),
            instance_id,
            name: "build".into(),
            description: String::new(),
            host_pid: 4242,
            program: "claude".into(),
            argv_repr: ArgvRepr::Redacted {
                program_basename: "claude".into(),
                argc: 1,
            },
            cwd: "/home/op/proj".into(),
            started_at: 1_700_000_000_000,
            attach_endpoint: AttachEndpoint::LocalSocket("/run/u/crawmux/ABCDEFGH.sock".into()),
        }
    }

    #[tokio::test]
    async fn full_ordering_reserve_register_heartbeat() {
        let mut client = FakeCoordinatorClient::new();
        let host_id = HostId::generate();

        // §4.4 step 3: reserve (with resample-retry) → a fresh accepted id.
        let id = reserve_instance_id(&mut client, host_id, InstanceId::generate, 32)
            .await
            .unwrap();
        assert!(client.is_reserved(&id));

        // step 6: register; §5.5: heartbeat.
        client.register(reg(id.clone())).await.unwrap();
        client
            .heartbeat(id.clone(), 1_700_000_000_500)
            .await
            .unwrap();
        client
            .heartbeat(id.clone(), 1_700_000_005_500)
            .await
            .unwrap();

        assert_eq!(client.registered(), &[id]);
        assert_eq!(client.heartbeat_count(), 2);
    }

    #[tokio::test]
    async fn reserving_a_taken_id_resamples() {
        let mut client = FakeCoordinatorClient::new();
        let host_id = HostId::generate();
        let id = InstanceId::parse("ABCDEFGH").unwrap();

        assert_eq!(
            client.reserve_id(host_id, id.clone()).await.unwrap(),
            ReserveOutcome::Accepted
        );
        // Same id again is a collision.
        assert_eq!(
            client.reserve_id(host_id, id).await.unwrap(),
            ReserveOutcome::Resample
        );
    }

    #[tokio::test]
    async fn reserve_instance_id_retries_past_a_collision() {
        let mut client = FakeCoordinatorClient::new();
        let host_id = HostId::generate();
        let taken = InstanceId::parse("ABCDEFGH").unwrap();
        // Pre-reserve the id the generator will offer first.
        client.reserve_id(host_id, taken.clone()).await.unwrap();

        // The generator yields the taken id once (→ Resample), then fresh ones.
        let mut calls = 0u32;
        let fresh = InstanceId::parse("JKMNPQRS").unwrap();
        let fresh_for_gen = fresh.clone();
        let id = reserve_instance_id(
            &mut client,
            host_id,
            move || {
                calls += 1;
                if calls == 1 {
                    taken.clone()
                } else {
                    fresh_for_gen.clone()
                }
            },
            8,
        )
        .await
        .unwrap();

        assert_eq!(id, fresh, "retried past the collision to the fresh id");
    }

    #[tokio::test]
    async fn reserve_instance_id_gives_up_when_every_candidate_collides() {
        let mut client = FakeCoordinatorClient::new();
        let host_id = HostId::generate();
        let taken = InstanceId::parse("ABCDEFGH").unwrap();
        client.reserve_id(host_id, taken.clone()).await.unwrap();

        // A generator that only ever offers the taken id can never succeed.
        let err = reserve_instance_id(&mut client, host_id, move || taken.clone(), 4)
            .await
            .unwrap_err();
        assert!(matches!(err, CoordinatorError::Rejected(_)), "{err}");
    }
}
