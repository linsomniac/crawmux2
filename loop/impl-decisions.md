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
- `crawmux-host` — Session Host: Supervisor, PtyIo (raw `nix` `openpty`, ID9), VtEngine, InputEncoder, ViewerHub,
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

## ID7 — M0 libghostty-vt audit: G2 capability gate MET (crate-first path A confirmed)
**Status:** chosen / **resolved at M0** (reconciles [[ID2]], [[ID4]])

**Decision / finding:** the **crate-first** acquisition path (ID2 path A) is taken — the published
`libghostty-vt` 0.2.0 crate (safe API over `libghostty-vt-sys` 0.2.0). Its `build.rs` git-clones
`ghostty-org/ghostty` at the **pinned commit `fdbf9ff3a31d7531b691cb49c98fc465a1a503a0`** and `zig build`s the
static lib (Zig **0.15.2**). The **M0 C-ABI audit is build+run-verified** (not header-only) by the harness
`crates/crawmux-vt/src/m0_ghostty_smoke.rs` (`--features ghostty-vt`), which links + runs the real Zig lib and
proves all four §7.2 capabilities:
- (a) **full-grid read** — `Terminal::grid_ref(Point::Active(..))` → `GridRef::graphemes` returns written cells.
- (b) **mode flags** — `vt_write(ESC [ ? 7 $ p)` (DECRQM) introspects mode state, replying via (c).
- (c) **device-query round-trip** — `Terminal::on_pty_write(cb)` delivers the DECRPM response bytes.
- (d) **render-state dirty-row deltas** — `RenderState::update` + `RowIterator`/`RowIteration::dirty` +
  `set_dirty(false)`: a localized write dirties only its rows (not all 24); after a render pass marks them
  clean, an idle update reports **0** dirty rows; a fresh write re-dirties. This is the delta path §7.4 needs
  (NOT a full-grid rescan).

**Consequence:** the §7.2/R1 **G2 gate is MET** — the libghostty fallback to `alacritty_terminal` (the
"G2-not-met" v1 blocker of checklist line 37) is **NOT** triggered. The DIY-bindgen fallback (ID2 path B) is
not needed.

**Why / how to apply:** the M1 `libghostty-vt` backend (checklist line 45) consumes exactly these audited
symbols. The render-state **consumer-clears-dirty** contract (the consumer calls `set_dirty(false)` after
rendering a row; `update` re-dirties only terminal-changed rows) is the model the M1 per-viewer `diff` builds
on — a render pass must mark rendered rows clean or every row stays dirty forever.

**Repro note (this env only):** the Zig build fetches 15 deps from `deps.files.ghostty.org`, which is
IPv6-first; on a host with broken IPv6, Zig's fetcher fails `NetworkUnreachable` (curl's happy-eyeballs masks
it). Worked around **non-invasively** by pre-fetching each dep over IPv4 (`curl -4`) and `zig fetch <local
file>` into `~/.cache/zig/p/<hash>` (the cache dir name is the `.hash` in `build.zig.zon`) — no `/etc/hosts`
or IPv6 system change. A normal-IPv6 CI host needs none of this.

## ID8 — Side mode-tracker: `DECSET 1049` does NOT scope input modes (empirical, supersedes spec wording)
**Status:** chosen / **empirically validated at M1b** (Codex+internal review)

**Decision:** the side mode-tracker (§7.1, `crawmux-vt::mode_tracker`) drives `ModeFlags` purely from explicit
mode SET/RESET sequences + `RIS`. It does **not** save/restore any input mode (DECCKM, mouse, bracketed paste,
keypad, keyboard protocol) on alt-screen enter/leave (`DECSET 1049`).

**Why:** the spec §7.1 names "alt-screen save/restore `DECSET 1049`", but both reviewers flagged that real
terminals scope only the **cursor + screen buffer** to 1049, not the input modes (which persist across the
switch; a TUI resets its own modes explicitly on exit). The spec's *stated goal* for tracking 1049 is "so it
**does not diverge from the backend**" — and a save/restore would itself diverge. Resolved **empirically**
against the actual backend: `crawmux-vt/src/m0_ghostty_smoke.rs::ghostty_1049_does_not_scope_input_modes` runs
the real Zig-built libghostty and confirms DECCKM set inside the alt screen still reads **set** (DECRQM value
1) after `?1049l`. So 1049-as-mode-save/restore would make the tracker *wrong*; omitting it is what keeps it in
sync. The literal "save/restore" wording is superseded by the backend's verified behavior; the spec's goal is
met. **How to apply:** if a future pinned backend is shown to scope modes to 1049, revisit — but gate any such
change on a repro test like the one above, never on the spec wording alone.

(Also at M1b: the kitty `CSI = flags ; mode u` form honors the `mode` selector — 1 replace / 2 OR / 3 AND-NOT;
the vte `ignore` overflow flag short-circuits `csi_dispatch`.)

## ID9 — M2 PTY backend: raw-`nix` async-signal-safe spawn (`portable-pty` rejected)
**Status:** chosen / **empirically validated at the M2 PTY spike** (Codex+internal review)

**Decision:** the Supervisor spawns the PTY child via a **raw-`nix` primitive** (`crawmux-host::pty`), **not**
`portable-pty` — matching the §4.5/§3.3 fallback that an unsafe pre-exec mandates. `pty::spawn_pty_child`:
`nix::pty::openpty` (before fork) → resolve the program to an **absolute path in the parent** (so the child's
`execvp` skips the PATH search — the async-signal-unsafe part) → `std::process::Command` with the slave wired to
the child's stdio and a `pre_exec` hook doing **only** `setsid()` + `ioctl(0, TIOCSCTTY)` → the master fd is
`FD_CLOEXEC` (all host fds are, §13). It is spawned **after** the `tokio` runtime exists (§4.5), which is safe
**because** the pre-exec is async-signal-safe.

**Why portable-pty was rejected (spike findings):** portable-pty 0.8.1's unix `pre_exec` calls
`close_random_fds()`, which (a) does `read_dir`/`Vec`/`String` allocation — **not** async-signal-safe (a
post-`fork` malloc deadlock if a sibling thread held the allocator lock), and (b) **closes Rust's private
CLOEXEC exec-error pipe**, so an `exec` failure is misreported as a *successful* spawn + instant exit. Its
spawn also does a PATH search in the child (`execvp`). §4.5 forbids all of these in the post-fork window.
**Initial mis-step (corrected here):** an earlier draft kept portable-pty and proposed spawning *single-threaded
before the runtime*; both reviewers flagged that §4.5's single-threaded invariant scopes the **daemonization**
(double-fork/descriptor/pipe), NOT the PTY child, and reversing it contradicts the spec. The raw primitive needs
no such reversal.

**Verification (`crawmux-host/tests/pty_spike.rs` + `src/bin/pty_probe.rs`):** an in-child probe (run via the
spawn) asserts, from *inside* the child, `isatty(0)`, `getsid==pid` (session leader), `getpgrp==pid` (group
leader), `tcgetsid(0)==getsid(0)` (the slave is the controlling tty), `tcgetpgrp(0)==getpgrp()` (the child is
the foreground group) → `PTY_OK`. Separate tests prove group isolation (`getpgid(child)!=host`), that
`killpg(SIGTERM)` terminates the child with `status.signal()==SIGTERM` while the host survives, and that a
missing program / unresolvable PATH name returns `Err` (the error pipe is preserved). The tests run from the
multithreaded harness precisely because the pre-exec is AS-safe.

**How to apply:** the PtyIo/Supervisor (M2) builds on `pty::spawn_pty_child`. Keep the pre-exec hook
**async-signal-safe** (no allocation, no locks, no PATH search) and keep all host fds `FD_CLOEXEC` (so no
post-fork close loop is ever needed). This is a load-bearing invariant; `pty.rs`'s `// SAFETY:` note records it.

## ID10 — TUI deps: ratatui `=0.30.2` + crossterm `0.29` (supersedes the §3-original ratatui 0.29 / crossterm 0.28)
**Status:** chosen at M5 5b-5 (first ratatui consumption); forced by a dependency conflict, recorded for the operator

**Decision:** the workspace pins **`ratatui = "=0.30.2"`** (default features) and **`crossterm = "0.29"`** — not the
ratatui 0.29 / crossterm 0.28 the §3 table originally named. crossterm rises to 0.29 workspace-wide (its only
consumer is the §6.3 input normalizer in `crawmux-viewer`).

**Why (point 1 is forced; point 2 is a deliberate, disclosed choice):**
1. **ratatui 0.29 is infeasible.** It hard-pins `unicode-width = "=0.2.0"`. `vt100 0.16` (the `crawmux-vt`
   test backend) needs `unicode-width = "^0.2.1"`. Cargo unifies the two `0.2.x` requirements to **one**
   version, and `=0.2.0 ∩ ^0.2.1 = ∅` → unresolvable. Downgrading/replacing `vt100` (reviewed M1 code) to
   chase a 0.2.0-compatible range is strictly worse, so ratatui must move to **0.30** (it splits out
   `ratatui-core`, which needs only `unicode-width >=0.2.0` → resolves to 0.2.2, compatible with vt100).
2. **crossterm then rises to 0.29** (a choice, given a reasonable default). We consume the **umbrella
   `ratatui` crate with its default features** — the well-trodden path that also provides the `CrosstermBackend`
   the app event loop (5b-6) will use. ratatui's default pulls `ratatui-crossterm`, whose **default** feature is
   `crossterm_0_29`, and ratatui declares that dep **without** `default-features = false`, so under defaults
   `crossterm_0_29` can't be feature-pruned. (The escape hatch — `ratatui` with `default-features = false`, or a
   direct `ratatui-core` dep — would drop `ratatui-crossterm` and let us hold crossterm 0.28, since the render
   layer imports only ungated `ratatui-core` re-exports; we judged that divergence from the mainline crate not
   worth it.) Holding 0.28 while taking ratatui's defaults would compile **both** 0.28 (the normalizer) and an
   inert 0.29, so we standardize on a **single** crossterm 0.29. The bump is a no-op for the only consumer:
   every `KeyCode`/`KeyModifiers`/`KeyEventState`/`KeyEventKind` variant `input/normalize.rs` references
   (`F`/`Media`/`Modifier`/`KeypadBegin`/`Menu`/`Pause`/… + `KEYPAD` + `SHIFT/CONTROL/ALT/SUPER/HYPER/META`)
   is unchanged in 0.29.
3. **Exact `=0.30.2`** per ID6's first-consumption pin (caret range + committed `Cargo.lock` for
   reproducibility). Historical note: at authoring `0.30` briefly resolved to a 0.30.2 whose
   `ratatui-macros = "^0.7.2"` was momentarily unpublished (latest was 0.7.1), so the pin first landed at
   `=0.30.1`; 0.7.2 shipped within the same session and `=0.30.2` (re-verified green) is the pinned version.

**How to apply:** the render layer (`crawmux-viewer::render`) draws into a ratatui `Buffer`; its tests assert
directly against a `ratatui::buffer::Buffer` (no `TestBackend`/terminal needed — that arrives with the 5b-6 app
event loop). The viewer rendering needs **no** ratatui macros. If `vt100` is ever
dropped (it is a test-only backend), the ratatui-0.29 / crossterm-0.28 line becomes available again, but there
is no reason to go back. Keep crossterm a **single** version: never reintroduce a 0.28 dependency alongside
ratatui 0.30.

## ID11 — M0 Claude CLI + hook-contract spike: contract VALIDATED against claude 2.1.200
**Status:** chosen / **resolved at M0** (gates checklist line 38; operator-authorized paid spike)

**Method:** ran the installed `claude` (**2.1.200**, `/home/sean/.local/bin/claude`) with a capture
`--settings` whose hooks dump each event's raw JSON (a script that `cat`s stdin to a file). Probed: a $0
start+EOF (SessionStart/SessionEnd, no turn), a `--print` turn with a pre-allowed Bash tool, a failed-tool
turn, a `--session-id` reuse, and PTY (`script`) sessions that block on a permission / idle prompt. Fixtures
under `crates/crawmux-host/tests/fixtures/claude_hooks/` (session-id + home paths sanitized).

**Findings (crawmux's hook contract HOLDS — no code change needed):**
- **Events present** (all crawmux `hook_settings::HOOK_EVENTS`): `SessionStart` (`source:"startup"`),
  `UserPromptSubmit`, `PreToolUse`, `PostToolUse`, **`PostToolUseFailure`** (fires on a nonzero-exit tool
  instead of `PostToolUse`), `Notification`, `Stop`, `SessionEnd` (`reason:"other"`).
- **Field names** crawmux parses are all correct: `session_id`, `hook_event_name`, `notification_type`,
  `tool_name` (`tool_input`/`tool_response`/`tool_use_id` also present).
- **Notification subtypes** (the `notification_type` field): **`permission_prompt`** (message "Claude needs
  your permission" — a blocking tool-permission prompt -> crawmux `WAITING_INPUT`) and **`idle_prompt`**
  (message "Claude is waiting for your input" -> crawmux idle). Event order at a gated tool: `PreToolUse` ->
  `Notification[permission_prompt]` (then approve) -> `PostToolUse`.
- **`--session-id` (§8.6):** the injected UUID is **accepted and echoed** in every hook's `session_id` (the
  §8.6 **enforce** path — not rejected/ignored/mismatched); reusing an already-used id is **rejected**:
  `Error: Session ID <uuid> is already in use.` (exit 1) — the §8.6 reuse-rejection (an operator-supplied
  reuse conflict is a spawn error).
- **`--settings` MERGES** additively with the user's `~/.claude/settings.json`: a hook in the config dir AND
  a hook in `--settings` **both fire** on the same event — the additive merge crawmux's per-invocation
  injection depends on (validated live, not just the M6 probe).
- **§4.4 skip-set flags** all present in `--help` EXCEPT **`--exec`** (absent in 2.1.200 — crawmux skipping a
  non-existent flag is harmless/conservative; the skip set can drop it at a future cleanup). `-p`/`--print`,
  `--bg`/`--background`, `--bare`, `--session-id`, `--resume`, `--continue`, `--fork-session`, `--settings`,
  `--setting-sources`, and the subcommands (`agents`/`auth`/`mcp`/...) are all present.
- **Forward-compat:** 2.1.200 adds fields crawmux's minimal parser ignores (`permission_mode`, `prompt_id`,
  `tool_use_id`, `effort`, `duration_ms`, `stop_hook_active`, `background_tasks`, `session_crons`) — so the
  narrow `hook_event_name`/`session_id`/`notification_type`/`tool_name` parse is resilient.

**Documented gaps (low-risk, not blocking M0):** `StopFailure` (a whole-turn error) was not triggered
deterministically; explicit `PermissionDenied`/deny-rule are **not** distinct hook events in 2.1.200 (permission
is a `Notification` subtype — consistent with the 2.1.197 finding + the `hook_settings` AIDEV-TODO); the
`async`/`asyncRewake`/`timeout` schema is the hook **response** shape crawmux *emits* (its own `hook-report`
output, §8.3), not a Claude event; `Elicitation`/`ElicitationResult` need an MCP server.

**Nested-Claude distinguishability (§8.6, checklist line 39) — CONFIRMED, good case:** a crawmux-managed
parent claude (session `A`) spawned a **nested** claude (session `B`) via a Bash tool call; the capture shows
6 parent hooks (`session_id = A`) + 4 nested hooks (`session_id = B`) — the two `session_id`s are **distinct**,
so crawmux's §8.6 StatusEngine attribution (line 108) can tell them apart and **drop** the nested event (the
parent's live spawn expects only its own id). This is the good (non-`RC-1`) posture — the ids genuinely differ,
so no degrade-to-token-only-same-uid residual is needed. Fixtures `nested_parent.SessionStart.json` /
`nested_child.SessionStart.json`.

**Consequence:** the M0 Claude hook contract is validated against the shipping 2.1.200 — `hook_settings`,
`hook_adapter`, the `hook_probe` merge assumption, and the §8.6 session-id enforce/reject path all match. No
implementation change is required by this spike.

## (further impl decisions appended as the guide is authored)
