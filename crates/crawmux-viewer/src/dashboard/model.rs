//! The pure, render-agnostic dashboard model (spec §6.2, §8.4, §13).
//!
//! This module owns the parts of the DashboardClient that need no I/O and no
//! `ratatui`: the **§8.4 attention ranking**, the **§6.2 row-field projection**
//! (with the description/note → `name+cwd+program` fallback), and the **§13
//! sanitization** of every program/operator-sourced string before it can reach
//! the operator's terminal. The socket-driven controller (Subscribe / apply
//! deltas / edit+`Ack`) and the `ratatui` rendering are built on top of the
//! [`RenderRow`]s this produces.
//!
//! AIDEV-NOTE: the §13 invariant is **type-enforced** — every string field on a
//! [`RenderRow`] is a [`Sanitized`], whose only constructor runs
//! [`sanitize_to_printable`]. So a render row is render-safe by construction (the
//! render layer writes the strings to the terminal verbatim, after width
//! truncation), and no future code path can smuggle a raw program/operator string
//! into a rendered field.

use std::cmp::Reverse;

use crawmux_core::ids::InstanceId;
use crawmux_core::sanitize::sanitize_to_printable;
use crawmux_core::status::{AttentionReason, Liveness, Status};
use crawmux_core::wire::viewer_coord::InstanceInfo;
use crawmux_core::wire::HostId;

/// Sanitize-and-store cap (in characters) for short single-line fields — name,
/// program, `cwd`, `host_label`, `manual_label`, `status_summary`. Generous: the
/// render layer truncates to the real column width, so this only bounds a
/// pathological program/operator string so one field can't blow the render (§13).
const FIELD_CAP: usize = 512;

/// Sanitize-and-store cap for the free-text fields (description, note), which the
/// detail pane shows in full — larger than [`FIELD_CAP`] but still bounded.
const FREETEXT_CAP: usize = 4096;

/// A string that has passed the §13 sanitizer. Its **only** constructor
/// ([`Sanitized::new`]) runs [`sanitize_to_printable`], and the inner `String` is
/// private, so a value of this type is render-safe **by construction**: there is
/// no way to obtain a `Sanitized` holding control/escape/bidi bytes. Every
/// program/operator/hook-sourced string field on a [`RenderRow`] is a `Sanitized`,
/// which makes the §13 "sanitize before render" rule a type invariant rather than
/// a convention a future edit could forget.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sanitized(String);

impl Sanitized {
    /// Sanitize `raw` (strip control/escape/C1/bidi/zero-width; cap to `max_chars`)
    /// and wrap it. The sole constructor — see the type docs.
    #[must_use]
    pub fn new(raw: &str, max_chars: usize) -> Self {
        Self(sanitize_to_printable(raw, max_chars))
    }

    /// The sanitized text, safe to render verbatim.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether the sanitized text is empty (e.g. an unset field, or a field whose
    /// every character was stripped).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether the sanitized text has no **visible** content — empty, or only
    /// whitespace (`sanitize_to_printable` keeps ordinary spaces, so a field of
    /// only spaces is non-empty but carries nothing to show). Used for the §6.2
    /// fallback so a blank-but-present field does not suppress the chain.
    #[must_use]
    pub fn is_blank(&self) -> bool {
        self.0.trim().is_empty()
    }
}

/// The §8.4 ranking tier for a `(status, attention_reason)` pair — **lower = more
/// attention** (sorts first). The spec ordering, verbatim:
///
/// `WAITING_INPUT`(1) > `IDLE(error)`(2) > `IDLE`(3) > `EXITED`(4) >
/// `WORKING(stalled)`(5) > `degraded`(6) > `WORKING(denied)`(7) > `UNKNOWN`(8) >
/// `WORKING`(9) > `STARTING`(10).
///
/// AIDEV-NOTE: tiering is **attention-reason first, status second** — NOT
/// status-keyed. The Coordinator's [`derive`](../../../crawmux_coord/attention/fn.derive.html)
/// (§8.4) attaches a `Stalled`/`Denied`/`Degraded`/`Error` reason to **any** of
/// `Working`/`Starting`/`Unknown` via a host stall hint (not just the
/// status-qualified pairs the spec text names), so `(Starting, Degraded)` and
/// `(Working, Degraded)` must both land in the `degraded` tier. The reason is the
/// Coordinator's urgency signal; when it doesn't itself imply a tier (`Idle`,
/// `Stale`, or absent) the status decides. `stale` is never a tier here — the
/// stale *badge* raises attention *within* a tier (see [`RankKey`]).
#[must_use]
pub fn attention_tier(status: Status, attention: Option<AttentionReason>) -> u8 {
    use AttentionReason as A;
    // 1. The attention reason — the Coordinator's derived urgency — drives the tier
    //    when it implies one, regardless of the status it rode in on.
    match attention {
        Some(A::Permission) => return 1,
        Some(A::Error) => return 2,
        Some(A::Exited) => return 4,
        Some(A::Stalled) => return 5,
        Some(A::Degraded) => return 6,
        Some(A::Denied) => return 7,
        // `Idle` defers to the status (→ IDLE tier 3); `Stale` is a within-tier
        // badge, not a tier; `None` defers to the status.
        Some(A::Idle) | Some(A::Stale) | None => {}
    }
    // 2. No tier-implying reason: the status decides.
    match status {
        Status::WaitingInput => 1,
        Status::Idle => 3,
        Status::Exited => 4,
        Status::Unknown => 8,
        Status::Working => 9,
        Status::Starting => 10,
    }
}

/// The total sort key for a dashboard row — `Ord`, **ascending = highest
/// attention first**. Composed (most → least significant):
///
/// 1. `tier` — the §8.4 attention tier ([`attention_tier`]).
/// 2. `stale_first` — within a tier a `stale` liveness badge raises attention
///    (§8.4 "a stale badge raises attention within a status"); `0` = stale sorts
///    before `1` = live.
/// 3. `self_demote` — the session this viewer itself currently controls is
///    de-emphasized **within its tier** (§8.4 "the viewer additionally
///    de-emphasizes the session it itself currently controls"); `false` (not
///    self) sorts before `true`.
/// 4. `recent_first` — ties broken by `last_activity_at`, most-recent first.
/// 5. `(host_id, instance_id)` — a final deterministic tiebreak so equal rows
///    keep a stable order (no render flicker on re-sort).
///
/// AIDEV-NOTE (UX, operator-confirmed 2026-06): `self_demote` is a **within-tier**
/// modifier — it sits *after* `tier`/`stale_first`, so a self-controlled row sinks
/// only among rows of equal urgency, never below a less-urgent tier (a controlled
/// WAITING_INPUT session still ranks above an unrelated STARTING one). Reading
/// "additionally de-emphasizes" as a low-priority ranking modifier, not a global
/// override.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct RankKey {
    tier: u8,
    stale_first: u8,
    self_demote: bool,
    recent_first: Reverse<u64>,
    host_id: HostId,
    instance_id: InstanceId,
}

/// A sanitized, render-ready projection of one dashboard row (§6.2/§13).
///
/// Every program/operator-sourced string here is a [`Sanitized`] (so it is
/// render-safe by construction), plus the structured fields the render needs for
/// the status badge and the [`RankKey`] used to order rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderRow {
    pub host_id: HostId,
    pub instance_id: InstanceId,
    /// Operator name (may be empty if never set).
    pub name: Sanitized,
    pub status: Status,
    pub liveness: Liveness,
    pub attention: Option<AttentionReason>,
    /// `category[:tail]` (§8.4), or empty when absent. The tail is already
    /// charset-restricted at the source; sanitized again as defense-in-depth.
    pub status_summary: Sanitized,
    /// Program (the argv0/basename the host recorded).
    pub program: Sanitized,
    /// Working directory.
    pub cwd: Sanitized,
    /// Description (may be empty).
    pub description: Sanitized,
    /// Note, if present.
    pub note: Option<Sanitized>,
    /// Operator manual label, if present (§8.5).
    pub manual_label: Option<Sanitized>,
    /// Host label.
    pub host_label: Sanitized,
    pub exit_code: Option<i32>,
    /// Last-activity time (ms since the Unix epoch) — the render formats this as
    /// a relative time against its own clock.
    pub last_activity_at: u64,
    /// True iff this is the session this viewer currently controls (de-emphasized).
    pub self_controlled: bool,
}

impl RenderRow {
    /// Project + sanitize one [`InstanceInfo`] into a render-ready row (§6.2/§13).
    /// `self_controlled` marks the session this viewer currently controls so the
    /// [`RankKey`] de-emphasizes it.
    #[must_use]
    pub fn project(info: &InstanceInfo, self_controlled: bool) -> Self {
        let status_summary = info
            .status_summary
            .as_ref()
            .map(|s| Sanitized::new(&s.to_string(), FIELD_CAP))
            .unwrap_or_else(|| Sanitized::new("", FIELD_CAP));
        Self {
            host_id: info.host_id,
            instance_id: info.instance_id.clone(),
            name: Sanitized::new(&info.name, FIELD_CAP),
            status: info.status,
            liveness: info.liveness,
            attention: info.attention_reason,
            status_summary,
            program: Sanitized::new(&info.program, FIELD_CAP),
            cwd: Sanitized::new(&info.cwd, FIELD_CAP),
            description: Sanitized::new(&info.description, FREETEXT_CAP),
            // Normalize an Option that sanitizes/trims to nothing back to `None`, so
            // `Some(_)` honestly means "has visible content" for any consumer (the
            // detail pane / a note badge) — not just the in-file column logic.
            note: info
                .note
                .as_ref()
                .map(|n| Sanitized::new(n, FREETEXT_CAP))
                .filter(|n| !n.is_blank()),
            manual_label: info
                .manual_label
                .as_ref()
                .map(|l| Sanitized::new(l, FIELD_CAP))
                .filter(|l| !l.is_blank()),
            host_label: Sanitized::new(&info.host_label, FIELD_CAP),
            exit_code: info.exit_code,
            last_activity_at: info.last_activity_at,
            self_controlled,
        }
    }

    /// The §6.2 "description/note" column content: the description if non-empty,
    /// else the note if present and non-empty, else the `name + cwd + program`
    /// fallback (empty pieces skipped, joined with a space). Every piece is a
    /// [`Sanitized`], so the result is render-safe.
    #[must_use]
    pub fn description_note_column(&self) -> String {
        // `is_blank` (not `is_empty`): a whitespace-only description/note carries no
        // visible content, so it must not suppress the rest of the §6.2 chain.
        if !self.description.is_blank() {
            return self.description.as_str().to_string();
        }
        if let Some(note) = self.note.as_ref().filter(|n| !n.is_blank()) {
            return note.as_str().to_string();
        }
        // §6.2 fallback: name + cwd + program. Skip blank pieces (trimmed-empty,
        // not just length-zero) for the same reason — a whitespace-only field must
        // not leak visible whitespace into the column.
        [self.name.as_str(), self.cwd.as_str(), self.program.as_str()]
            .into_iter()
            .filter(|s| !s.trim().is_empty())
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// This row's §8.4 sort key.
    #[must_use]
    pub fn rank(&self) -> RankKey {
        RankKey {
            tier: attention_tier(self.status, self.attention),
            stale_first: match self.liveness {
                Liveness::Stale => 0,
                Liveness::Live => 1,
            },
            self_demote: self.self_controlled,
            recent_first: Reverse(self.last_activity_at),
            host_id: self.host_id,
            instance_id: self.instance_id.clone(),
        }
    }
}

/// Sort `rows` in place by the §8.4 attention ranking (highest attention first).
///
/// Uses `sort_by_cached_key` so each row's [`RankKey`] (which clones the
/// non-`Copy` `instance_id`) is computed exactly once per row, not on every
/// comparison.
pub fn sort_rows(rows: &mut [RenderRow]) {
    rows.sort_by_cached_key(RenderRow::rank);
}

/// Project every `InstanceInfo` into a sanitized [`RenderRow`] and return them
/// sorted by the §8.4 ranking. `self_key` marks the session this viewer currently
/// controls (de-emphasized), or `None` if the viewer controls nothing.
#[must_use]
pub fn project_rows<'a, I>(infos: I, self_key: Option<&(HostId, InstanceId)>) -> Vec<RenderRow>
where
    I: IntoIterator<Item = &'a InstanceInfo>,
{
    let mut rows: Vec<RenderRow> = infos
        .into_iter()
        .map(|info| {
            let is_self =
                self_key.is_some_and(|(h, i)| *h == info.host_id && *i == info.instance_id);
            RenderRow::project(info, is_self)
        })
        .collect();
    sort_rows(&mut rows);
    rows
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::status::{StatusSummary, SummaryTail};
    use crawmux_core::wire::AttachEndpoint;

    fn iid(s: &str) -> InstanceId {
        InstanceId::parse(s).unwrap()
    }

    /// A fixed, deterministic host id for tests (the all-zero UUID) — unlike
    /// `HostId::generate()`, stable so `(host_id, instance_id)` tiebreaks are
    /// reproducible.
    fn hid() -> HostId {
        HostId::parse("00000000-0000-0000-0000-000000000000").unwrap()
    }

    /// A second distinct host id (`hid() < hid2()` as UUIDs) — for the multi-host
    /// self-key and tiebreak tests, since `instance_id`s can collide across hosts.
    fn hid2() -> HostId {
        HostId::parse("11111111-1111-1111-1111-111111111111").unwrap()
    }

    /// A baseline `InstanceInfo` with a fixed `host_id`/`instance_id` so tests are
    /// deterministic (the wire tests' `info()` mints a random `HostId`).
    fn info(instance_id: &str) -> InstanceInfo {
        InstanceInfo {
            host_id: hid(),
            host_label: "laptop".into(),
            instance_id: iid(instance_id),
            name: "build".into(),
            description: String::new(),
            note: None,
            manual_label: None,
            program: "claude".into(),
            cwd: "/home/u/p".into(),
            status: Status::Working,
            liveness: Liveness::Live,
            status_summary: Some(StatusSummary::Working),
            attention_reason: None,
            exit_code: None,
            last_activity_at: 1_000,
            started_at: 1_000,
            attach_endpoint: AttachEndpoint::LocalSocket("/run/u/1000/crawmux/i.sock".into()),
        }
    }

    // ---- attention_tier ----------------------------------------------------

    #[test]
    fn attention_tier_covers_the_full_8_4_ordering() {
        use AttentionReason as A;
        // The exact spec ordering, tier by tier (the canonical status×reason pairs).
        assert_eq!(attention_tier(Status::WaitingInput, Some(A::Permission)), 1);
        assert_eq!(attention_tier(Status::WaitingInput, None), 1);
        assert_eq!(attention_tier(Status::Idle, Some(A::Error)), 2);
        assert_eq!(attention_tier(Status::Idle, Some(A::Idle)), 3);
        assert_eq!(attention_tier(Status::Idle, None), 3);
        assert_eq!(attention_tier(Status::Exited, Some(A::Exited)), 4);
        assert_eq!(attention_tier(Status::Exited, None), 4);
        assert_eq!(attention_tier(Status::Working, Some(A::Stalled)), 5);
        assert_eq!(attention_tier(Status::Unknown, Some(A::Degraded)), 6);
        assert_eq!(attention_tier(Status::Working, Some(A::Denied)), 7);
        assert_eq!(attention_tier(Status::Unknown, None), 8);
        assert_eq!(attention_tier(Status::Unknown, Some(A::Stale)), 8);
        assert_eq!(attention_tier(Status::Working, None), 9);
        assert_eq!(attention_tier(Status::Working, Some(A::Stale)), 9);
        assert_eq!(attention_tier(Status::Starting, None), 10);
    }

    #[test]
    fn attention_tier_is_strictly_increasing_in_spec_order() {
        use AttentionReason as A;
        let order = [
            (Status::WaitingInput, Some(A::Permission)),
            (Status::Idle, Some(A::Error)),
            (Status::Idle, None),
            (Status::Exited, None),
            (Status::Working, Some(A::Stalled)),
            (Status::Unknown, Some(A::Degraded)),
            (Status::Working, Some(A::Denied)),
            (Status::Unknown, None),
            (Status::Working, None),
            (Status::Starting, None),
        ];
        let tiers: Vec<u8> = order.iter().map(|(s, a)| attention_tier(*s, *a)).collect();
        assert_eq!(tiers, (1..=10).collect::<Vec<_>>());
    }

    /// The Coordinator (`crawmux_coord::attention::derive`, §8.4) attaches a
    /// `Stalled`/`Denied`/`Degraded`/`Error` reason to **any** non-blocking status
    /// (`Working`/`Starting`/`Unknown`) via a host stall hint. The viewer ranking
    /// must tier those by the **reason**, not the status — so `(Starting, Degraded)`
    /// is `degraded` (6), not `STARTING` (10). This pins the full emittable matrix
    /// so a regression to status-first tiering is caught.
    ///
    /// AIDEV-NOTE: this table mirrors `attention::derive`'s output domain; if that
    /// derivation gains a reason or a status pairing, extend this table.
    #[test]
    fn attention_tier_handles_the_full_coordinator_emitted_matrix() {
        use AttentionReason as A;
        // Every reason the stall-hint refinement can attach to a non-blocking status.
        for status in [Status::Working, Status::Starting, Status::Unknown] {
            assert_eq!(attention_tier(status, Some(A::Stalled)), 5, "{status:?}");
            assert_eq!(attention_tier(status, Some(A::Degraded)), 6, "{status:?}");
            assert_eq!(attention_tier(status, Some(A::Denied)), 7, "{status:?}");
            // A non-IDLE Error hint still surfaces as the error tier.
            assert_eq!(attention_tier(status, Some(A::Error)), 2, "{status:?}");
        }
        // A stale control connection with no stronger reason defers to the status
        // (the stale badge raises *within* the tier, it is not its own tier).
        assert_eq!(attention_tier(Status::Working, Some(A::Stale)), 9);
        assert_eq!(attention_tier(Status::Starting, Some(A::Stale)), 10);
        assert_eq!(attention_tier(Status::Unknown, Some(A::Stale)), 8);
        // The blocking/terminal statuses keep their dedicated tiers.
        assert_eq!(attention_tier(Status::WaitingInput, Some(A::Permission)), 1);
        assert_eq!(attention_tier(Status::Exited, Some(A::Exited)), 4);
        assert_eq!(attention_tier(Status::Idle, Some(A::Idle)), 3);
        assert_eq!(attention_tier(Status::Idle, Some(A::Error)), 2);
    }

    // ---- ranking / sorting -------------------------------------------------

    fn row(instance_id: &str, status: Status, attention: Option<AttentionReason>) -> RenderRow {
        let mut i = info(instance_id);
        i.status = status;
        i.attention_reason = attention;
        RenderRow::project(&i, false)
    }

    #[test]
    fn sort_orders_rows_by_the_attention_ranking() {
        use AttentionReason as A;
        // Each row's id is in REVERSE of its expected sort position (the row that
        // must sort first has the lexicographically *largest* id), so the §8.4
        // tier — not the id tiebreak — has to drive the order: a bug that ignored
        // the tier would fall back to ascending id order and fail this assertion.
        let mut rows = vec![
            row("P0000000", Status::Starting, None), // tier 10 → last
            row("Q0000000", Status::Working, None),  // tier 9
            row("R0000000", Status::Unknown, None),  // tier 8
            row("S0000000", Status::Working, Some(A::Denied)), // tier 7
            row("T0000000", Status::Unknown, Some(A::Degraded)), // tier 6
            row("V0000000", Status::Working, Some(A::Stalled)), // tier 5
            row("W0000000", Status::Exited, None),   // tier 4
            row("X0000000", Status::Idle, None),     // tier 3
            row("Y0000000", Status::Idle, Some(A::Error)), // tier 2
            row("Z0000000", Status::WaitingInput, Some(A::Permission)), // tier 1 → first
        ];
        sort_rows(&mut rows);
        let order: Vec<&str> = rows.iter().map(|r| r.instance_id.as_str()).collect();
        assert_eq!(
            order,
            [
                "Z0000000", "Y0000000", "X0000000", "W0000000", "V0000000", "T0000000", "S0000000",
                "R0000000", "Q0000000", "P0000000",
            ]
        );
    }

    #[test]
    fn stale_badge_raises_attention_within_a_status() {
        // Two WORKING rows, same activity; the stale one sorts first. The stale
        // row gets the *larger* id, so the stale-bump (not the id tiebreak) must
        // drive it first.
        let mut live = row("AAAA0000", Status::Working, None);
        live.liveness = Liveness::Live;
        let mut stale = row("ZZZZ0000", Status::Working, None);
        stale.liveness = Liveness::Stale;
        let mut rows = vec![live, stale];
        sort_rows(&mut rows);
        assert_eq!(rows[0].instance_id.as_str(), "ZZZZ0000");
        assert_eq!(rows[1].instance_id.as_str(), "AAAA0000");
    }

    #[test]
    fn stale_badge_does_not_cross_a_tier_boundary() {
        // A stale STARTING (tier 10) must NOT outrank a live WORKING (tier 9): the
        // stale bump is within-tier only. Give the stale STARTING the larger id so
        // only a (wrong) cross-tier jump could put it first.
        let mut stale_starting = row("ZZZZ0000", Status::Starting, None);
        stale_starting.liveness = Liveness::Stale;
        let live_working = row("AAAA0000", Status::Working, None);
        let mut rows = vec![stale_starting, live_working];
        sort_rows(&mut rows);
        assert_eq!(
            rows[0].instance_id.as_str(),
            "AAAA0000",
            "live WORKING first"
        );
        assert_eq!(rows[1].instance_id.as_str(), "ZZZZ0000");
    }

    #[test]
    fn ties_break_by_most_recent_activity() {
        // The newer row gets the larger id, so recency (not the id tiebreak) must
        // drive it first.
        let mut older = row("AAAA0000", Status::Working, None);
        older.last_activity_at = 100;
        let mut newer = row("ZZZZ0000", Status::Working, None);
        newer.last_activity_at = 200;
        let mut rows = vec![older, newer];
        sort_rows(&mut rows);
        assert_eq!(rows[0].instance_id.as_str(), "ZZZZ0000");
        assert_eq!(rows[1].instance_id.as_str(), "AAAA0000");
    }

    #[test]
    fn self_controlled_row_is_de_emphasized_within_its_tier() {
        // Within the SAME tier (two WORKING rows, same activity), the self-controlled
        // one sorts after the non-self one. The self row gets the smaller id, so the
        // self-demotion (not the id tiebreak) must drive it second.
        let other = RenderRow::project(&info("ZZZZ0000"), false);
        let mine = RenderRow::project(&info("AAAA0000"), true);
        let mut rows = vec![mine, other];
        sort_rows(&mut rows);
        assert_eq!(rows[0].instance_id.as_str(), "ZZZZ0000", "non-self first");
        assert_eq!(rows[1].instance_id.as_str(), "AAAA0000");
        assert!(rows[1].self_controlled);
    }

    #[test]
    fn self_controlled_de_emphasis_does_not_cross_a_tier_boundary() {
        // A self-controlled WAITING_INPUT (tier 1) still ranks ABOVE a non-self
        // STARTING (tier 10): de-emphasis is within-tier only, never a global sink.
        let urgent_self = {
            let mut i = info("AAAA0000");
            i.status = Status::WaitingInput;
            i.attention_reason = Some(AttentionReason::Permission);
            RenderRow::project(&i, true)
        };
        let calm_other = row("ZZZZ0000", Status::Starting, None);
        let mut rows = vec![calm_other, urgent_self];
        sort_rows(&mut rows);
        assert_eq!(
            rows[0].instance_id.as_str(),
            "AAAA0000",
            "self but urgent still ranks first"
        );
        assert!(rows[0].self_controlled);
        assert_eq!(rows[1].instance_id.as_str(), "ZZZZ0000");
    }

    #[test]
    fn equal_rank_rows_sort_deterministically_by_id() {
        // Same tier/liveness/activity → ordered by (host_id, instance_id).
        let a = row("AAAAAAAA", Status::Working, None);
        let b = row("BBBBBBBB", Status::Working, None);
        let mut rows = vec![b, a];
        sort_rows(&mut rows);
        assert_eq!(rows[0].instance_id.as_str(), "AAAAAAAA");
        assert_eq!(rows[1].instance_id.as_str(), "BBBBBBBB");
    }

    #[test]
    fn project_rows_marks_and_demotes_the_self_session() {
        let infos = [info("AAAAAAAA"), info("BBBBBBBB")];
        let self_key = (hid(), iid("AAAAAAAA"));
        let rows = project_rows(infos.iter(), Some(&self_key));
        // Both WORKING/None → equal tier; the self one (A) is demoted below B.
        assert_eq!(rows[0].instance_id.as_str(), "BBBBBBBB");
        assert_eq!(rows[1].instance_id.as_str(), "AAAAAAAA");
        assert!(rows[1].self_controlled);
        assert!(!rows[0].self_controlled);
    }

    #[test]
    fn self_key_requires_matching_host_id_not_just_instance_id() {
        // The instance_id matches the self_key but the HOST differs — the row must
        // NOT be treated as self (instance_ids can collide across hosts, so the
        // self-key match must compare host_id too).
        let mut i = info("AAAAAAAA");
        i.host_id = hid(); // the row's host
        let self_key = (hid2(), iid("AAAAAAAA")); // same instance_id, DIFFERENT host
        let rows = project_rows([&i], Some(&self_key));
        assert!(
            !rows[0].self_controlled,
            "a different-host row with the same instance_id must not be self"
        );
    }

    #[test]
    fn equal_rank_rows_tiebreak_by_host_id_then_instance_id() {
        // Same instance_id under two different hosts, otherwise identical rank →
        // ordered by host_id (hid() < hid2()). Exercises the host_id component of
        // the deterministic tiebreak (instance_id alone cannot disambiguate here).
        let mut a = info("AAAAAAAA");
        a.host_id = hid2(); // larger host id
        let mut b = info("AAAAAAAA");
        b.host_id = hid(); // smaller host id
        let mut rows = vec![RenderRow::project(&a, false), RenderRow::project(&b, false)];
        sort_rows(&mut rows);
        assert_eq!(rows[0].host_id, hid(), "smaller host_id sorts first");
        assert_eq!(rows[1].host_id, hid2());
    }

    // ---- sanitization (§13) ------------------------------------------------

    #[test]
    fn project_strips_control_and_escape_bytes_from_every_string_field() {
        let mut i = info("AAAAAAAA");
        i.name = "na\x1b[31mme".into(); // CSI color escape
        i.description = "de\x07sc".into(); // BEL
        i.note = Some("no\x00te".into()); // NUL
        i.manual_label = Some("la\rbel".into()); // CR
        i.program = "cla\x1bude".into(); // ESC
        i.cwd = "/p\x08ath".into(); // BS
        i.host_label = "ho\u{9b}st".into(); // C1 CSI
        i.status_summary = Some(StatusSummary::AwaitingPermission {
            tool: SummaryTail::new("Bash"),
        });
        let r = RenderRow::project(&i, false);
        for (label, s) in [
            ("name", r.name.as_str()),
            ("description", r.description.as_str()),
            ("program", r.program.as_str()),
            ("cwd", r.cwd.as_str()),
            ("host_label", r.host_label.as_str()),
            ("status_summary", r.status_summary.as_str()),
        ] {
            assert!(
                !s.chars().any(|c| c.is_control()),
                "{label} still carries a control char: {s:?}"
            );
        }
        assert!(!r
            .note
            .as_ref()
            .unwrap()
            .as_str()
            .chars()
            .any(char::is_control));
        assert!(!r
            .manual_label
            .as_ref()
            .unwrap()
            .as_str()
            .chars()
            .any(char::is_control));
        // The visible text survives, only the control bytes are gone.
        assert_eq!(r.name.as_str(), "na[31mme");
        assert_eq!(r.status_summary.as_str(), "awaiting-permission:Bash");
    }

    #[test]
    fn blank_note_and_manual_label_normalize_to_none() {
        // A note / manual_label that sanitizes or trims to nothing becomes None, so
        // `Some(_)` honestly means "has visible content" for any consumer.
        let mut i = info("AAAAAAAA");
        i.note = Some("  ".into()); // whitespace-only
        i.manual_label = Some("\t ".into()); // whitespace-only
        let r = RenderRow::project(&i, false);
        assert!(r.note.is_none(), "whitespace-only note → None");
        assert!(
            r.manual_label.is_none(),
            "whitespace-only manual_label → None"
        );

        // All-control input also sanitizes away → None.
        let mut i = info("AAAAAAAA");
        i.manual_label = Some("\x00\x07".into());
        assert!(RenderRow::project(&i, false).manual_label.is_none());
    }

    #[test]
    fn sanitized_is_render_safe_by_construction() {
        // The newtype's only constructor sanitizes — there is no way to wrap a raw
        // control-bearing string.
        let s = Sanitized::new("a\x1b[2Jb", FIELD_CAP);
        assert_eq!(s.as_str(), "a[2Jb");
        assert!(!s.as_str().chars().any(char::is_control));
        assert!(Sanitized::new("", FIELD_CAP).is_empty());
    }

    // ---- §6.2 description/note column --------------------------------------

    #[test]
    fn description_note_column_prefers_description_then_note_then_fallback() {
        // Description present → description.
        let mut i = info("AAAAAAAA");
        i.description = "the description".into();
        i.note = Some("the note".into());
        assert_eq!(
            RenderRow::project(&i, false).description_note_column(),
            "the description"
        );

        // Description empty, note present → note.
        let mut i = info("AAAAAAAA");
        i.description = String::new();
        i.note = Some("the note".into());
        assert_eq!(
            RenderRow::project(&i, false).description_note_column(),
            "the note"
        );

        // Both empty → name + cwd + program fallback.
        let mut i = info("AAAAAAAA");
        i.description = String::new();
        i.note = None;
        i.name = "build".into();
        i.cwd = "/home/u/p".into();
        i.program = "claude".into();
        assert_eq!(
            RenderRow::project(&i, false).description_note_column(),
            "build /home/u/p claude"
        );

        // Empty-string note is treated as absent → fallback.
        let mut i = info("AAAAAAAA");
        i.description = String::new();
        i.note = Some(String::new());
        i.name = "x".into();
        i.cwd = String::new();
        i.program = "claude".into();
        assert_eq!(
            RenderRow::project(&i, false).description_note_column(),
            "x claude"
        );
    }

    #[test]
    fn whitespace_only_description_does_not_suppress_the_fallback_chain() {
        // A blank-but-present description (spaces survive sanitization) carries no
        // visible content, so it must fall through to the note, then the fallback —
        // not render an empty column.
        let mut i = info("AAAAAAAA");
        i.description = "   ".into();
        i.note = Some("the note".into());
        assert_eq!(
            RenderRow::project(&i, false).description_note_column(),
            "the note"
        );

        // Whitespace-only description AND note → name+cwd+program fallback. A
        // whitespace-only note is also normalized away at projection.
        let mut i = info("AAAAAAAA");
        i.description = " ".into();
        i.note = Some("\t ".into());
        i.name = "build".into();
        i.cwd = "/p".into();
        i.program = "claude".into();
        let r = RenderRow::project(&i, false);
        assert!(
            r.note.is_none(),
            "a whitespace-only note normalizes to None"
        );
        assert_eq!(r.description_note_column(), "build /p claude");
    }
}
