//! The Coordinator's **dashboard delta fan-out** (spec §9.2): a viewer that `Subscribe`s
//! receives one full `Dashboard` snapshot, then a stream of `InstanceAdded`/`InstanceUpdated`/
//! `InstanceRemoved` deltas, **coalesced on the Coordinator's dashboard tick**.
//!
//! # Model — one global baseline, diffed on a tick
//! [`DashboardState`] (held behind a `Mutex` on [`CoordContext`](crate::context::CoordContext))
//! owns a single **last-broadcast baseline** of every instance's [`InstanceInfo`] plus the live
//! viewer subscriber senders. A periodic tick ([`crate::daemon`]) calls
//! [`CoordContext::dashboard_broadcast`](crate::context::CoordContext::dashboard_broadcast),
//! which diffs the current Registry projection against the baseline and broadcasts the resulting
//! deltas to **every** subscriber, then advances the baseline. Because the diff runs only at the
//! tick boundary, a burst of changes to one instance between ticks **collapses to one
//! `InstanceUpdated`** carrying the latest state (the §9.2 coalescing). `last_activity_at`-only
//! churn is additionally **rate-limited** to one update per [`LAST_ACTIVITY_REFRESH_MS`] per
//! instance, so heartbeat/notification timestamp bumps cannot drive a per-tick storm at the
//! ≥50-session scale.
//!
//! # No missed delta (the subscribe/tick interleave)
//! On **every** subscribe, the registration + the initial snapshot are computed **while the
//! dashboard lock is held** (see
//! [`CoordContext::subscribe_dashboard`](crate::context::CoordContext::subscribe_dashboard)), so
//! no broadcast can interleave. Crucially, subscribe first **advances the baseline to the current
//! projection** (broadcasting the catch-up deltas to the already-subscribed viewers), and only
//! then admits the newcomer with a snapshot equal to that same `current`. So for *every*
//! subscriber — first or late — the initial snapshot **equals** the baseline that drives its
//! subsequent diffs. That is the no-miss invariant: a change that reverts to the snapshot/baseline
//! value still yields a `current != baseline` diff at the next tick, so a phantom row can never
//! persist (the asymmetric "reseed only the first subscriber" approach is what would leave a late
//! joiner with a phantom, and is deliberately avoided). After registration the subscriber receives
//! every broadcast that advances the baseline, so it cannot miss a change.
//!
//! # Slow-viewer policy
//! Two bounds protect against a wedged viewer (a viewer not reading its socket). (1) Each
//! subscriber's delta queue is bounded ([`DASHBOARD_SUBSCRIBER_BOUND`]); a viewer that falls that
//! far behind is **dropped** on the next broadcast (`try_send` `Full`/`Closed`), and its handler
//! sees the delta stream close. (2) The handler also writes each frame under a
//! `per_viewer_write_deadline` (§7.4/§14): a viewer whose socket stalls past the deadline is
//! disconnected even while the handler is blocked **in the write** (the realistic wedge) — bound
//! (1) alone cannot help there, because a handler stuck in `send` never observes the dropped
//! sender. Either way the viewer reconnects with a fresh subscription. Closed senders are reaped
//! by [`DashboardState::prune_closed`] every tick so the fan-out returns to idle once the last
//! viewer drops.

use std::collections::BTreeMap;
use std::time::Duration;

use tokio::sync::mpsc::Sender;

use crawmux_core::wire::viewer_coord::{CoordToViewer, InstanceInfo};

use crate::registry::InstanceKey;

/// The Coordinator's dashboard diff/broadcast cadence. Not a §14 config key (the spec defines
/// none) — an internal coalescing detail. 250 ms is responsive for a human-watched dashboard and
/// cheap to diff (O(instances) per tick).
pub const DASHBOARD_TICK: Duration = Duration::from_millis(250);

/// The minimum interval between `InstanceUpdated`s whose **only** changed field is
/// `last_activity_at` (§9.2 "last_activity_at-only churn is rate-limited"). The viewer renders
/// elapsed time locally from the timestamp it already holds, so a coarse refresh keeps the
/// sort tiebreaker fresh without a per-tick storm.
pub const LAST_ACTIVITY_REFRESH_MS: u64 = 5_000;

/// Each subscribed viewer's delta-queue bound. Generous: a healthy viewer drains every tick,
/// so this is only approached by a wedged viewer (a blocked socket), which is then dropped.
/// Sized well above the worst-case per-tick burst (one delta per instance) at the ≥50-session
/// scale, so a momentary burst never disconnects a keeping-up viewer.
pub const DASHBOARD_SUBSCRIBER_BOUND: usize = 4096;

/// One instance's last-broadcast state in the global baseline, plus when we last emitted an
/// update for it (the `last_activity_at` rate-limit clock).
#[derive(Debug, Clone)]
struct BaselineEntry {
    info: InstanceInfo,
    /// Coordinator ms when an `InstanceAdded`/`InstanceUpdated` was last emitted for this key.
    last_emitted_ms: u64,
}

/// The Coordinator's dashboard fan-out state (§9.2): the single global last-broadcast baseline
/// together with the live viewer subscriber senders. Pure/synchronous — the async tick and the
/// subscribe path drive it under the [`CoordContext`](crate::context::CoordContext) `Mutex`.
#[derive(Debug, Default)]
pub struct DashboardState {
    baseline: BTreeMap<InstanceKey, BaselineEntry>,
    subscribers: Vec<Sender<CoordToViewer>>,
}

impl DashboardState {
    /// Whether there are no subscribers — the tick skips all work when idle.
    #[must_use]
    pub fn is_idle(&self) -> bool {
        self.subscribers.is_empty()
    }

    /// The number of live subscribers (diagnostics/tests).
    #[must_use]
    pub fn subscriber_count(&self) -> usize {
        self.subscribers.len()
    }

    /// Register a subscriber's delta sender. The caller
    /// ([`CoordContext::subscribe_dashboard`](crate::context::CoordContext::subscribe_dashboard))
    /// must have just advanced the baseline to the same `current` projection it hands the
    /// subscriber as its initial snapshot — so the subscriber's snapshot **equals** the baseline
    /// that drives its subsequent diffs, for **every** subscriber (first or late). That is what
    /// guarantees the no-miss invariant (see the module docs): a change that reverts to the
    /// snapshot/baseline value still produces a delta, so no phantom row can persist.
    pub fn push_subscriber(&mut self, tx: Sender<CoordToViewer>) {
        self.subscribers.push(tx);
    }

    /// Drop every subscriber whose viewer has gone away (its `Receiver` was dropped, so the
    /// `Sender` is closed). Called at the top of each dashboard tick **and** on subscribe, so a
    /// viewer that disconnects during a quiet dashboard is reaped promptly — without it the tick
    /// would never see [`Self::is_idle`] again (and repeated connect/disconnect would leak a
    /// `Sender` each cycle, since [`Self::broadcast`]'s prune only runs when there are deltas).
    pub fn prune_closed(&mut self) {
        self.subscribers.retain(|tx| !tx.is_closed());
    }

    /// Diff `current` against the baseline → the coalesced deltas to broadcast, advancing the
    /// baseline for every emitted change. A change whose **only** differing field is
    /// `last_activity_at` is rate-limited to one emission per `refresh_min_ms` per instance
    /// (§9.2). Pure (no I/O); the caller [`Self::broadcast`]s the result.
    pub fn compute_deltas(
        &mut self,
        current: &BTreeMap<InstanceKey, InstanceInfo>,
        now: u64,
        refresh_min_ms: u64,
    ) -> Vec<CoordToViewer> {
        let mut out = Vec::new();

        // Removed: baseline keys absent from `current`.
        let removed: Vec<InstanceKey> = self
            .baseline
            .keys()
            .filter(|k| !current.contains_key(*k))
            .cloned()
            .collect();
        for key in removed {
            self.baseline.remove(&key);
            out.push(CoordToViewer::InstanceRemoved {
                host_id: key.0,
                instance_id: key.1,
            });
        }

        // Added / Updated.
        for (key, info) in current {
            match self.baseline.get_mut(key) {
                None => {
                    self.baseline.insert(
                        key.clone(),
                        BaselineEntry {
                            info: info.clone(),
                            last_emitted_ms: now,
                        },
                    );
                    out.push(CoordToViewer::InstanceAdded { info: info.clone() });
                }
                Some(entry) => {
                    if entry.info == *info {
                        // Unchanged — nothing to send.
                    } else if only_last_activity_differs(&entry.info, info) {
                        // Rate-limit a last_activity_at-only bump. On suppression DO NOT advance
                        // `entry.info`, so the latest state still emits once the interval elapses
                        // (or once another field changes and takes the branch below).
                        if now.saturating_sub(entry.last_emitted_ms) >= refresh_min_ms {
                            entry.info = info.clone();
                            entry.last_emitted_ms = now;
                            out.push(CoordToViewer::InstanceUpdated { info: info.clone() });
                        }
                    } else {
                        entry.info = info.clone();
                        entry.last_emitted_ms = now;
                        out.push(CoordToViewer::InstanceUpdated { info: info.clone() });
                    }
                }
            }
        }

        out
    }

    /// Broadcast `deltas` to every subscriber, **dropping** any whose queue is full or closed
    /// (a wedged or gone viewer — the §7.4 slow-viewer-disconnect analog). Each delta is cloned
    /// per subscriber. A no-op when `deltas` is empty.
    pub fn broadcast(&mut self, deltas: &[CoordToViewer]) {
        if deltas.is_empty() {
            return;
        }
        self.subscribers.retain(|tx| {
            for delta in deltas {
                // `try_send` never blocks the tick on a slow viewer; Full/Closed both drop it.
                if tx.try_send(delta.clone()).is_err() {
                    return false;
                }
            }
            true
        });
    }
}

/// Whether `a` and `b` differ in **only** the `last_activity_at` field (§9.2 rate-limit). The
/// caller has already established `a != b`.
fn only_last_activity_differs(a: &InstanceInfo, b: &InstanceInfo) -> bool {
    if a.last_activity_at == b.last_activity_at {
        return false; // they agree on last_activity_at, so some other field is what differs
    }
    let mut a_aligned = a.clone();
    a_aligned.last_activity_at = b.last_activity_at;
    a_aligned == *b
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::ids::InstanceId;
    use crawmux_core::status::{AttentionReason, Liveness, Status};
    use crawmux_core::wire::{AttachEndpoint, HostId};
    use tokio::sync::mpsc;
    use uuid::Uuid;

    fn key(n: u8) -> InstanceKey {
        (
            HostId::from_uuid(Uuid::from_u128(u128::from(n))),
            InstanceId::parse("ABCDEFGH").unwrap(),
        )
    }

    /// A minimal dashboard row for a key, with a given status/last_activity so tests can flip
    /// individual fields.
    fn info(k: &InstanceKey, status: Status, last_activity_at: u64) -> InstanceInfo {
        InstanceInfo {
            host_id: k.0,
            host_label: "laptop".into(),
            instance_id: k.1.clone(),
            name: "n".into(),
            description: "d".into(),
            note: None,
            manual_label: None,
            program: "claude".into(),
            cwd: "/p".into(),
            status,
            liveness: Liveness::Live,
            status_summary: None,
            attention_reason: None,
            exit_code: None,
            last_activity_at,
            started_at: 1_000,
            attach_endpoint: AttachEndpoint::LocalSocket("/run/x.sock".into()),
        }
    }

    fn snapshot(infos: &[InstanceInfo]) -> BTreeMap<InstanceKey, InstanceInfo> {
        infos
            .iter()
            .map(|i| ((i.host_id, i.instance_id.clone()), i.clone()))
            .collect()
    }

    #[test]
    fn add_update_remove_produce_the_matching_deltas() {
        let mut s = DashboardState::default();
        let k = key(1);
        // First diff against an empty baseline → InstanceAdded.
        let added = s.compute_deltas(&snapshot(&[info(&k, Status::Working, 100)]), 1_000, 5_000);
        assert!(matches!(
            added.as_slice(),
            [CoordToViewer::InstanceAdded { .. }]
        ));

        // A status change → InstanceUpdated.
        let updated = s.compute_deltas(&snapshot(&[info(&k, Status::Idle, 100)]), 1_100, 5_000);
        match updated.as_slice() {
            [CoordToViewer::InstanceUpdated { info }] => assert_eq!(info.status, Status::Idle),
            other => panic!("expected one InstanceUpdated, got {other:?}"),
        }

        // Vanishing from `current` → InstanceRemoved.
        let removed = s.compute_deltas(&snapshot(&[]), 1_200, 5_000);
        match removed.as_slice() {
            [CoordToViewer::InstanceRemoved { host_id, .. }] => assert_eq!(*host_id, k.0),
            other => panic!("expected one InstanceRemoved, got {other:?}"),
        }
        // Baseline no longer tracks it.
        assert!(s.compute_deltas(&snapshot(&[]), 1_300, 5_000).is_empty());
    }

    #[test]
    fn an_unchanged_instance_produces_no_delta() {
        let mut s = DashboardState::default();
        let k = key(1);
        let snap = snapshot(&[info(&k, Status::Working, 100)]);
        assert_eq!(s.compute_deltas(&snap, 1_000, 5_000).len(), 1); // Added
        assert!(
            s.compute_deltas(&snap, 1_100, 5_000).is_empty(),
            "an identical projection emits nothing"
        );
    }

    #[test]
    fn last_activity_only_churn_is_rate_limited() {
        let mut s = DashboardState::default();
        let k = key(1);
        // Seed the baseline (Added, last_emitted = 1_000).
        assert_eq!(
            s.compute_deltas(&snapshot(&[info(&k, Status::Working, 100)]), 1_000, 5_000)
                .len(),
            1
        );
        // last_activity-only bump, only 1s later (< 5s refresh) → suppressed.
        assert!(
            s.compute_deltas(&snapshot(&[info(&k, Status::Working, 200)]), 2_000, 5_000)
                .is_empty(),
            "a last_activity-only bump within the refresh window is suppressed"
        );
        // Still within the window with a newer bump → still suppressed (not advanced).
        assert!(s
            .compute_deltas(&snapshot(&[info(&k, Status::Working, 300)]), 3_000, 5_000)
            .is_empty());
        // Past the refresh window (1_000 + 5_000 = 6_000) → emit the LATEST last_activity.
        match s
            .compute_deltas(&snapshot(&[info(&k, Status::Working, 400)]), 6_100, 5_000)
            .as_slice()
        {
            [CoordToViewer::InstanceUpdated { info }] => {
                assert_eq!(
                    info.last_activity_at, 400,
                    "the latest value is emitted, not 200"
                );
            }
            other => panic!("expected one InstanceUpdated, got {other:?}"),
        }
    }

    #[test]
    fn a_real_field_change_is_never_rate_limited_even_with_a_last_activity_bump() {
        let mut s = DashboardState::default();
        let k = key(1);
        s.compute_deltas(&snapshot(&[info(&k, Status::Working, 100)]), 1_000, 5_000);
        // status AND last_activity both change → not last_activity-only → emit immediately.
        let d = s.compute_deltas(&snapshot(&[info(&k, Status::Idle, 200)]), 1_500, 5_000);
        match d.as_slice() {
            [CoordToViewer::InstanceUpdated { info }] => {
                assert_eq!(info.status, Status::Idle);
                assert_eq!(info.last_activity_at, 200);
            }
            other => panic!("expected one InstanceUpdated, got {other:?}"),
        }
    }

    #[test]
    fn an_attention_change_alone_emits_an_update() {
        // attention_reason is a rendered/sort-affecting field (§9.2) → its change is a delta.
        let mut s = DashboardState::default();
        let k = key(1);
        let mut base = info(&k, Status::Working, 100);
        s.compute_deltas(&snapshot(&[base.clone()]), 1_000, 5_000);
        base.attention_reason = Some(AttentionReason::Stalled);
        let d = s.compute_deltas(&snapshot(&[base]), 1_100, 5_000);
        match d.as_slice() {
            [CoordToViewer::InstanceUpdated { info }] => {
                assert_eq!(info.attention_reason, Some(AttentionReason::Stalled));
            }
            other => panic!("expected one InstanceUpdated, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn prune_closed_drops_disconnected_senders_without_a_delta() {
        // The leak/non-quiescence guard: a viewer that disconnects during a quiet dashboard
        // (no deltas to trigger broadcast's prune) must still be reaped, so the tick returns to
        // idle and the subscriber vector cannot grow across connect/disconnect cycles.
        let mut s = DashboardState::default();
        let (tx_live, _rx_live) = mpsc::channel(DASHBOARD_SUBSCRIBER_BOUND);
        let (tx_dead, rx_dead) = mpsc::channel(DASHBOARD_SUBSCRIBER_BOUND);
        s.push_subscriber(tx_live);
        s.push_subscriber(tx_dead);
        assert_eq!(s.subscriber_count(), 2);
        assert!(!s.is_idle());

        drop(rx_dead); // a viewer disconnects (no delta in flight)
        s.prune_closed();
        assert_eq!(s.subscriber_count(), 1, "the disconnected sender is reaped");
        // And once the last viewer drops, prune_closed makes the state idle again.
        drop(_rx_live);
        s.prune_closed();
        assert!(
            s.is_idle(),
            "no live subscribers → idle (the tick can quiesce)"
        );
    }

    #[tokio::test]
    async fn broadcast_delivers_to_every_live_subscriber_and_drops_closed_ones() {
        // §9.2 'broadcasts to EVERY subscriber' — exercise more than one live subscriber so a
        // regression that stopped iterating on the first drop would fail.
        let mut s = DashboardState::default();
        let k = key(1);
        let (tx_a, mut rx_a) = mpsc::channel(DASHBOARD_SUBSCRIBER_BOUND);
        let (tx_dead, rx_dead) = mpsc::channel(DASHBOARD_SUBSCRIBER_BOUND);
        let (tx_b, mut rx_b) = mpsc::channel(DASHBOARD_SUBSCRIBER_BOUND);
        s.push_subscriber(tx_a);
        s.push_subscriber(tx_dead); // a closed sender mixed in between two live ones
        s.push_subscriber(tx_b);
        assert_eq!(s.subscriber_count(), 3);

        drop(rx_dead); // the middle viewer is gone → its sender is closed

        let deltas = vec![CoordToViewer::InstanceRemoved {
            host_id: k.0,
            instance_id: k.1.clone(),
        }];
        s.broadcast(&deltas);

        // BOTH live subscribers received the delta (iteration did not stop at the closed one)...
        assert!(matches!(
            rx_a.try_recv(),
            Ok(CoordToViewer::InstanceRemoved { .. })
        ));
        assert!(matches!(
            rx_b.try_recv(),
            Ok(CoordToViewer::InstanceRemoved { .. })
        ));
        // ...and only the closed subscriber was dropped.
        assert_eq!(s.subscriber_count(), 2, "a closed subscriber is dropped");
    }

    #[tokio::test]
    async fn broadcast_drops_a_wedged_subscriber_whose_queue_is_full() {
        let mut s = DashboardState::default();
        let k = key(1);
        // A tiny channel to simulate a wedged viewer: fill it, then a broadcast finds it Full.
        let (tx, _rx) = mpsc::channel(1);
        s.push_subscriber(tx);
        // Pre-fill the one slot directly so the next broadcast overflows.
        if let Some(only) = s.subscribers.first() {
            only.try_send(CoordToViewer::Dashboard { instances: vec![] })
                .unwrap();
        }
        s.broadcast(&[CoordToViewer::InstanceRemoved {
            host_id: k.0,
            instance_id: k.1.clone(),
        }]);
        assert_eq!(
            s.subscriber_count(),
            0,
            "a wedged (Full-queue) subscriber is dropped"
        );
    }
}
