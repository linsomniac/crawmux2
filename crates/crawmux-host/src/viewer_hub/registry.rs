//! The ViewerHub's **controller/observer arbitration** state machine (§6.4) — a
//! pure, synchronous roster with no I/O, so the hard policy (single-controller
//! arbitration, `steal`, and longest-attached-observer handoff) is unit-testable in
//! isolation from the async accept loop that drives it.
//!
//! The async [`super`] layer holds one [`ViewerRegistry`] behind a `Mutex` alongside a
//! parallel map of per-connection notification senders keyed by [`ViewerId`]: the
//! registry decides *who* changes role, the async layer *tells* them. Both maps are
//! mutated under the **same** lock, so the roster and the notifier set never diverge.

use crawmux_core::wire::Role;

/// A connection's hub-local identity — a monotonic counter, **never reused** within a
/// host process, so a stale notification can never address a later viewer.
pub type ViewerId = u64;

/// One attached viewer's roster entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ViewerEntry {
    id: ViewerId,
    role: Role,
    /// Tenure order on the **current** connection — assigned at attach and never
    /// changed (a steal/handoff changes `role`, not tenure; tenure resets only when a
    /// viewer reconnects as a fresh entry). The longest-attached observer is the live
    /// observer with the smallest `attach_seq` (§6.4 handoff).
    attach_seq: u64,
}

/// The outcome of [`ViewerRegistry::attach`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttachGrant {
    /// The new viewer's hub id.
    pub id: ViewerId,
    /// The role actually granted (may differ from the request, §6.4).
    pub granted: Role,
    /// A prior controller demoted to observer by a `steal` — the async layer must
    /// notify it with `ControllerChanged { you_are_now: Observer }` (§6.4).
    pub displaced_controller: Option<ViewerId>,
}

/// The single-controller arbitration roster (§6.4). Pure + synchronous; the async
/// ViewerHub owns one behind a `Mutex`.
///
/// Invariant: **at most one** controller at any instant (zero is legal — a headless
/// instance with only observers, e.g. after the controller detaches with no observer
/// to promote, or an explicit `Observer` attach while free).
#[derive(Debug, Default)]
pub struct ViewerRegistry {
    viewers: Vec<ViewerEntry>,
    next_id: ViewerId,
    next_attach_seq: u64,
}

impl ViewerRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Admit a new viewer requesting `requested`, honoring `steal` (§6.4):
    /// - an `Observer` request is always granted observer (`steal` is ignored — only a
    ///   controller request contends for control; an observer can pan or later steal);
    /// - a `Controller` request is granted controller iff none exists, **or** `steal`
    ///   is set (demoting the incumbent to observer, reported in
    ///   [`AttachGrant::displaced_controller`]); otherwise it is granted observer.
    ///
    /// The grid is **never** auto-resized here — a newly granted controller must send
    /// its own explicit `Resize` (§6.4); arbitration only assigns roles.
    pub fn attach(&mut self, requested: Role, steal: bool) -> AttachGrant {
        // AIDEV-NOTE: plain `+= 1` on these `u64` monotonic counters cannot wrap in any
        // realistic host lifetime (2^64 attaches ≈ 584 years at one per nanosecond), so a
        // `checked_add` guard would be unreachable code; this matches the codebase's other
        // monotonic counters (e.g. the VtBackend per-frame `seq`).
        let id = self.next_id;
        self.next_id += 1;
        let attach_seq = self.next_attach_seq;
        self.next_attach_seq += 1;

        let (granted, displaced) = match requested {
            Role::Observer => (Role::Observer, None),
            Role::Controller => match self.controller() {
                None => (Role::Controller, None),
                Some(existing) if steal => {
                    self.set_role(existing, Role::Observer);
                    (Role::Controller, Some(existing))
                }
                Some(_) => (Role::Observer, None),
            },
        };
        self.viewers.push(ViewerEntry {
            id,
            role: granted,
            attach_seq,
        });
        self.debug_assert_one_controller();
        AttachGrant {
            id,
            granted,
            displaced_controller: displaced,
        }
    }

    /// Remove a viewer. If it held control, promote the **longest-attached observer**
    /// (smallest `attach_seq`) to controller and return its id (the async layer must
    /// notify it with `ControllerChanged { you_are_now: Controller }`, §6.4); if no
    /// observer remains the instance goes headless (`None`). Detaching an observer — or
    /// an unknown / already-removed id — promotes no one (`None`). **Idempotent.**
    pub fn detach(&mut self, id: ViewerId) -> Option<ViewerId> {
        let pos = self.viewers.iter().position(|v| v.id == id)?;
        let removed = self.viewers.remove(pos);
        let promoted = if removed.role == Role::Controller {
            let next = self.longest_attached_observer();
            if let Some(observer) = next {
                self.set_role(observer, Role::Controller);
            }
            next
        } else {
            None
        };
        self.debug_assert_one_controller();
        promoted
    }

    /// The current role of `id`, or `None` if it is not attached.
    #[must_use]
    pub fn role(&self, id: ViewerId) -> Option<Role> {
        self.viewers.iter().find(|v| v.id == id).map(|v| v.role)
    }

    /// The id of the current controller, if any.
    #[must_use]
    pub fn controller(&self) -> Option<ViewerId> {
        self.viewers
            .iter()
            .find(|v| v.role == Role::Controller)
            .map(|v| v.id)
    }

    /// The number of attached viewers (controller + observers).
    #[must_use]
    pub fn viewer_count(&self) -> usize {
        self.viewers.len()
    }

    fn longest_attached_observer(&self) -> Option<ViewerId> {
        self.viewers
            .iter()
            .filter(|v| v.role == Role::Observer)
            .min_by_key(|v| v.attach_seq)
            .map(|v| v.id)
    }

    fn set_role(&mut self, id: ViewerId, role: Role) {
        if let Some(v) = self.viewers.iter_mut().find(|v| v.id == id) {
            v.role = role;
        }
    }

    fn debug_assert_one_controller(&self) {
        debug_assert!(
            self.viewers
                .iter()
                .filter(|v| v.role == Role::Controller)
                .count()
                <= 1,
            "ViewerRegistry invariant: at most one controller"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_controller_request_is_granted_control() {
        let mut reg = ViewerRegistry::new();
        let g = reg.attach(Role::Controller, false);
        assert_eq!(g.granted, Role::Controller);
        assert_eq!(g.displaced_controller, None);
        assert_eq!(reg.controller(), Some(g.id));
        assert_eq!(reg.viewer_count(), 1);
    }

    #[test]
    fn a_second_controller_request_without_steal_is_downgraded_to_observer() {
        let mut reg = ViewerRegistry::new();
        let a = reg.attach(Role::Controller, false);
        let b = reg.attach(Role::Controller, false);
        assert_eq!(b.granted, Role::Observer);
        assert_eq!(b.displaced_controller, None);
        // The incumbent keeps control.
        assert_eq!(reg.controller(), Some(a.id));
        assert_eq!(reg.role(a.id), Some(Role::Controller));
        assert_eq!(reg.role(b.id), Some(Role::Observer));
    }

    #[test]
    fn steal_transfers_control_and_reports_the_displaced_controller() {
        let mut reg = ViewerRegistry::new();
        let a = reg.attach(Role::Controller, false);
        let b = reg.attach(Role::Controller, true);
        assert_eq!(b.granted, Role::Controller);
        assert_eq!(b.displaced_controller, Some(a.id));
        // Control moved; the old controller is now an observer.
        assert_eq!(reg.controller(), Some(b.id));
        assert_eq!(reg.role(a.id), Some(Role::Observer));
        assert_eq!(reg.role(b.id), Some(Role::Controller));
    }

    #[test]
    fn steal_with_no_incumbent_just_grants_control_displacing_no_one() {
        let mut reg = ViewerRegistry::new();
        let a = reg.attach(Role::Controller, true);
        assert_eq!(a.granted, Role::Controller);
        assert_eq!(a.displaced_controller, None);
    }

    #[test]
    fn an_observer_request_stays_observer_even_when_control_is_free() {
        // Arbitration never auto-upgrades an explicit Observer request (§6.4); a
        // headless-with-observer state is legal.
        let mut reg = ViewerRegistry::new();
        let a = reg.attach(Role::Observer, false);
        assert_eq!(a.granted, Role::Observer);
        assert_eq!(reg.controller(), None);
        // `steal` on an observer request is ignored.
        let b = reg.attach(Role::Observer, true);
        assert_eq!(b.granted, Role::Observer);
        assert_eq!(reg.controller(), None);
    }

    #[test]
    fn controller_detach_promotes_the_longest_attached_observer() {
        let mut reg = ViewerRegistry::new();
        let ctrl = reg.attach(Role::Controller, false);
        let obs1 = reg.attach(Role::Controller, false); // downgraded — attached first
        let obs2 = reg.attach(Role::Controller, false); // downgraded — attached second
        assert_eq!(reg.role(obs1.id), Some(Role::Observer));
        assert_eq!(reg.role(obs2.id), Some(Role::Observer));

        let promoted = reg.detach(ctrl.id);
        assert_eq!(promoted, Some(obs1.id), "longest-attached observer wins");
        assert_eq!(reg.controller(), Some(obs1.id));
        assert_eq!(reg.role(obs2.id), Some(Role::Observer));
    }

    #[test]
    fn handoff_order_follows_attach_tenure_not_id_after_a_steal() {
        // A steal demotes the incumbent to observer; its ORIGINAL tenure is retained,
        // so on a later handoff it is still considered "longest attached".
        let mut reg = ViewerRegistry::new();
        let first = reg.attach(Role::Controller, false); // attach_seq 0
        let second = reg.attach(Role::Controller, false); // attach_seq 1 → observer
        let stealer = reg.attach(Role::Controller, true); // attach_seq 2 → steals control
        assert_eq!(reg.controller(), Some(stealer.id));
        assert_eq!(reg.role(first.id), Some(Role::Observer)); // demoted, tenure 0

        // The stealer leaves → the longest-attached observer (the original `first`,
        // tenure 0) is promoted, not `second` (tenure 1).
        let promoted = reg.detach(stealer.id);
        assert_eq!(promoted, Some(first.id));
        assert_eq!(reg.role(second.id), Some(Role::Observer));
    }

    #[test]
    fn controller_detach_with_no_observers_goes_headless() {
        let mut reg = ViewerRegistry::new();
        let ctrl = reg.attach(Role::Controller, false);
        assert_eq!(reg.detach(ctrl.id), None);
        assert_eq!(reg.controller(), None);
        assert_eq!(reg.viewer_count(), 0);
    }

    #[test]
    fn observer_detach_promotes_no_one() {
        let mut reg = ViewerRegistry::new();
        let ctrl = reg.attach(Role::Controller, false);
        let obs = reg.attach(Role::Controller, false);
        assert_eq!(reg.detach(obs.id), None);
        assert_eq!(reg.controller(), Some(ctrl.id));
        assert_eq!(reg.viewer_count(), 1);
    }

    #[test]
    fn detach_is_idempotent_and_unknown_ids_are_inert() {
        let mut reg = ViewerRegistry::new();
        let ctrl = reg.attach(Role::Controller, false);
        assert_eq!(reg.detach(ctrl.id), None);
        // Detaching the same id again, or an id that never existed, promotes no one and
        // does not panic.
        assert_eq!(reg.detach(ctrl.id), None);
        assert_eq!(reg.detach(9999), None);
        assert_eq!(reg.viewer_count(), 0);
    }

    #[test]
    fn ids_are_never_reused() {
        let mut reg = ViewerRegistry::new();
        let a = reg.attach(Role::Controller, false);
        reg.detach(a.id);
        let b = reg.attach(Role::Controller, false);
        assert_ne!(a.id, b.id, "a detached id is never handed out again");
    }
}
