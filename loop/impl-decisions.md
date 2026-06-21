# crawmux — Implementation Guide Decisions Log

Decisions made while authoring `loop/impl-guide.md` and `loop/checklist.md`, especially where a
clear recommendation was chosen between options (per the project brief). The **specification**
(`loop/spec.md`) and its decisions (`loop/spec-decisions.md`) are the source of truth for *what* is
built; this log records *how*-level choices. Rejected review concerns for the impl guide go in
`loop/impl-concerns-rejected.md`.

> **Status:** The implementation guide + checklist are authored against spec revision 9 (operator
> decisions D29–D31 incorporated; internal review converged). They are subject to a final reconcile
> if the spec's Codex confirmation pass changes anything.

---

## ID1 — Cargo workspace with one crate per architectural unit + thin binary
**Status:** author-chosen

**Decision:** A single Cargo **workspace** with library crates mirroring the spec's components, plus one
thin binary crate that wires the `clap` subcommands to them:
- `crawmux-core` — shared types **incl. ALL wire payload bodies** (reconciled in impl-guide §2 build-order
  note, supersedes the original split): ids, config, the neutral grid `Cell`/`Color`/`Cursor` model +
  `DeltaOp`/`ScreenSnapshot`/`ScreenDelta` bodies + the HOST_COORD/VIEWER_COORD/VIEWER_HOST **message
  bodies** + **`InputEvent`** + **`HookEvent`**, status enum, `attention_reason`, errors, runtime-dir
  resolution/validation, process-identity (`start_time`/`boot_id`), `host_id`/`host_uuid`.
- `crawmux-proto` — the **wire layer only**: `Hello` byte-prelude + `HelloAck` + `LengthDelimitedCodec`
  framing + codec selection (postcard/json-debug) + version constants + the channel message **enums** that
  *wrap* the core bodies. (So `crawmux-host` compiles at M2 against `core`+`vt`; `proto` is added when its
  framing modules land @M4/M5/M6 — see impl-guide §2.)
- `crawmux-vt` — the `VtBackend` trait + the `libghostty-vt` backend (default), `alacritty_terminal` and
  `vt100` fallback backends, the side mode-tracker, the neutral-grid snapshot/diff, the device-query
  response path.
- `crawmux-host` — Session Host: Supervisor, PtyIo (`portable-pty`), VtEngine, InputEncoder, ViewerHub,
  StatusEngine, CoordinatorClient, daemonization.
- `crawmux-coord` — Coordinator: Registry, Store (`rusqlite`), Host/Viewer handlers, AttentionModel,
  Reconciler, election.
- `crawmux-viewer` — TUI viewer (`ratatui`+`crossterm`): DashboardClient, AttachClient, neutral-grid
  widget, input capture/normalization, keymap.
- `crawmux` (bin) — `clap` CLI dispatching `serve`/`run`/`attach`/`ui`/`ls`/`kill`/`hook-report`/`init`/
  `diag` (the Coordinator diagnostics command, §16).

**Rationale:** Matches the spec's unit boundaries (each independently testable, per §4–§7), keeps the
`libghostty-vt`/Zig build isolated in `crawmux-vt`, and lets the wire contract (`crawmux-proto`) be shared
and fuzz/round-trip tested in isolation.

---

## ID2 — `libghostty-vt` consumed via the `libghostty-vt` crate first, DIY bindgen as fallback
**Status:** author-chosen (per D29 / spec §7.2)

**Decision:** `crawmux-vt`'s default backend uses the third-party `libghostty-vt` crate
(`uzaaft/libghostty-rs`, which wraps the C ABI + builds the Zig static lib from a pinned Ghostty commit)
behind the `VtBackend` trait, gated by a `ghostty-vt` Cargo feature. **Feature default vs runtime default
(reconciled with impl-guide §3):** `ghostty-vt` is the **runtime default backend** (D29) but is **NOT
enabled in the workspace build-default until M1** — so P0/P1 build + lint over the pure-Rust
`alacritty_terminal`/`vt100` path without needing Zig/Ghostty (which are only pinned at M0); M1's
backend-matrix CI turns the feature on. If the crate proves insufficient for the C-symbol audit
(milestone-1 gate, spec §7.2), fall back to a DIY
`build.rs` (bindgen over `include/ghostty/vt.h` + `zig build-lib` of a pinned commit). `alacritty_terminal`
is wired as a non-default-feature backend for development + CI cross-check. **Note (reconciled with §7.2/§20
R1):** if the milestone-1 C-ABI gate fails, that is a **HARD v1 release blocker escalated to the operator**,
**not** a clean alacritty ship — an alacritty-backed build is a "G2 not met" degraded preview only.

**Rationale:** Reuses existing binding work; the trait + feature flag keep the Zig/ABI risk contained and
the fallback cheap, exactly as D29/§7.2 require.

---

## ID3 — TDD per spec §18; milestone-ordered build with a hard milestone-0/1 spike
**Status:** author-chosen

**Decision:** Build in the spec's milestone order (§19), but front-load a **milestone-0 spike** that
de-risks the two unverified externals before the bulk of the code depends on them: (a) the `libghostty-vt`
C-symbol audit (grid read / mode flags / `on_pty_write`) against the pinned commit, and (b) the
Claude-hook contract (event names, `Notification` subtypes, `--settings` merge, `async` field) against the
installed Claude. Each component is built test-first per §18 (golden VT snapshots via `insta`, codec
round-trip property tests, PTY integration, hook integration, e2e). The checklist's Definition-of-Done per
item is "tests green + the §18 assertions for that area pass."

**Rationale:** The spec already names these two as the only load-bearing external unknowns (R1–R4); proving
them first means a miss costs zero downstream rework. TDD matches the operator's global instructions.

---

## ID4 — Single reproducible pin filled at M0; explicit crate-first→DIY-bindgen trigger (Codex impl review)
**Status:** chosen

**Decision:** The impl guide §3 carries a **pinning table** (Rust toolchain, exact `=x.y.z` crate versions,
**Ghostty commit SHA**, **Zig version**, and the chosen libghostty-vt acquisition path) whose values are
**filled at M0** and are the one source of truth for the ABI audit — so CI and every implementer validate
the *same* ABI. The crate-first→DIY-`build.rs` fallback **trigger is explicit**: switch iff the
`libghostty-vt` crate misses a required M0 symbol (grid read / mode flags / `on_pty_write` / render-state
dirty rows), pins a different Ghostty commit, or fails on the pinned Zig. **Why:** "pinned" was asserted
but no concrete SHA/versions or fallback condition were named, so two builds could validate different ABIs.

## ID5 — M0 gates the *exact generated Claude invocation*, not just the event stream (Codex)
**Status:** chosen

**Decision:** M0's hook spike runs the literal `claude --session-id <uuid> --settings <generated> …` and
verifies fresh-`--session-id` accept + reuse-reject (for §8.6 enforcement and the `session_id_rejected`
exit path), the generated `--settings` merge form + concrete hook JSON field names, the manual-deny /
deny-rule paths (no `PermissionDenied` → `Stop` clears, D35), and **every allow-list skip case**
(`--resume`/`--fork-session`/`--setting-sources`/`-p`/unknown → injection skipped → hooks degraded),
saving all as M6 fixtures. **Why:** per-invocation injection is the default status path; discovering these
in M6 would invalidate earlier host/status assumptions, violating the "gate everything at M0" premise.

## ID6 — Two-level dependency pinning: minor requirement + committed Cargo.lock, exact `=` at consumption (P0 build review, Codex+internal MED)
**Status:** chosen

**Decision:** `[workspace.dependencies]` carries **caret/semver-compatible** version requirements (e.g.
`"1.43"`, `"0.7"`) as the human-readable contract, and the committed **`Cargo.lock`** is the
exact-reproducibility mechanism (it locks every
transitive patch — the standard mechanism for an application/bin workspace). A requirement is tightened to
an exact `=x.y.z` **per-crate at the point it is first consumed** (P1+), once `cargo build` has verified
that exact version resolves and compiles. The Ghostty commit SHA + Zig version stay M0 (ID4). **Why:** the
original §3 wording ("exact `=x.y.z`, no caret ranges") is unachievable *and unsafe* to apply at P0 because
the deps are not yet consumed — an exact patch pin on an unused crate can't be `cargo build`-verified and
risks an unresolvable manifest. A committed `Cargo.lock` already delivers exact, reproducible builds (CI
runs `--locked`), so manifest-level exact pins on unconsumed crates would be brittle (manual bumps) and
redundant. **Rejected alternative:** big-bang exact `=` pinning of all ~25 crates at P0/M0 — see
[[impl-concerns-rejected]] IRC-2. This satisfies §3's *intent* (reproducible, pinned builds) the boring,
maintainable way.

## (further impl decisions appended as the guide is authored)
