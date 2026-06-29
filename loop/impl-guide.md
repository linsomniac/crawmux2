# crawmux — Implementation Guide

**Status:** Review-converged (7 Codex + 7 internal rounds) — pending operator user-review gate
**Reads with:** `loop/spec.md` (the contract — *what*), `loop/checklist.md` (progress tracking),
`loop/impl-decisions.md` (how-level decisions), `loop/description` (north star).

This guide says **how** to build crawmux. It does not restate the spec; it references spec sections
(`§N`) and decisions (`D29`, `ID1`) for the authoritative *what/why*. Build in the order below; each
milestone has a **Definition of Done (DoD)** that the matching `loop/checklist.md` items track. Commit at
every completed checklist item (per `loop/prompt-3-build`).

---

## 0. Principles

- **TDD (operator rule):** write the test from the spec §18 assertion first, then the code. Run
  **`cargo fmt`** after writing (the Rust analogue of the operator's "format with ruff" rule) and **`cargo
  clippy -D warnings`** (the analogue of the operator's mypy/type-check gate).
- **The spec is the contract.** If implementation reveals the spec is wrong/ambiguous, fix the spec first
  (and its decisions log), then implement — do not silently diverge.
- **AIDEV anchors:** add `AIDEV-NOTE:`/`AIDEV-TODO:`/`AIDEV-QUESTION:` comments at complex/important/buggy
  spots (operator rule); grep existing anchors before editing.
- **Two external unknowns gate everything (M0):** the `libghostty-vt` C ABI and the Claude hook contract.
  Prove them before building on them (spec R1–R4, §7.2, §8.2/§8.3; ID3).
- **Security is not a phase:** apply the §13 rules (0700 dir, peer-cred fail-closed, 0600 files, safe bind,
  never-log set) as each socket/file is created, not at the end.

---

## 1. Prerequisites & toolchain

- **Rust** (stable, edition 2021/2024 per crate `rust-version`); `cargo fmt`, `cargo clippy`, `cargo
  nextest` (or `cargo test`), `cargo deny` (license/advisories).
- **Zig 0.15.x** on `PATH` — required to build the `libghostty-vt` static lib (D29/ID2).
- A **pinned Ghostty commit** (record the SHA in `crawmux-vt/build.rs` / the `libghostty-vt` crate pin).
- The **installed Claude Code** (2.1.185 was the verification target) for the M0 hook-contract spike and
  the milestone-6 settings-merge acceptance test.
- `insta` for golden snapshots; `proptest` for codec round-trips; `tempfile` for runtime-dir tests.

---

## 2. Workspace layout (ID1)

```
crawmux/                      # Cargo workspace root
├── Cargo.toml                # [workspace] members + shared [workspace.dependencies] (pinned versions)
├── crates/
│   ├── crawmux-core/         # ids, config (figment), neutral grid model + **ALL wire payload types**
│   │                         #   (Cell/Color/Cursor, DeltaOp, ScreenSnapshot/ScreenDelta bodies, the
│   │                         #   HOST_COORD/VIEWER_COORD/VIEWER_HOST message bodies, InputEvent, HookEvent),
│   │                         #   status enum, errors, runtime-dir resolution+validation (§13), host_uuid,
│   │                         #   process-identity (start_time/boot_id), the sanitize-to-printable helper
│   ├── crawmux-proto/        # the WIRE LAYER only (§9): Hello byte-prelude + HelloAck + LengthDelimitedCodec
│   │                         #   framing + codec selection (postcard/json-debug) + version constants,
│   │                         #   wrapping the core payload types. (host compiles against core+vt at M2;
│   │                         #   adds proto when its framing-using modules land — M4/M5/M6.)
│   ├── crawmux-vt/           # VtBackend trait + libghostty-vt (default), alacritty_terminal/vt100
│   │                         #   fallbacks, side mode-tracker, snapshot/diff, device-query responses
│   ├── crawmux-host/         # Session Host: Supervisor, PtyIo, VtEngine, InputEncoder, ViewerHub,
│   │                         #   StatusEngine, CoordinatorClient, daemonize
│   ├── crawmux-coord/        # Coordinator: Registry, Store (rusqlite), handlers, AttentionModel,
│   │                         #   Reconciler, election
│   └── crawmux-viewer/       # TUI: DashboardClient, AttachClient, grid widget, input normalize, keymap
├── crawmux/                  # bin crate: clap CLI → subcommands
└── xtask/                    # optional: build helpers (zig build, capture fixtures)
```

Dependency direction (no cycles; **`X → Y` = "X depends on Y"**): `proto → core`; `vt → core`;
`host → {core, vt}` (**+ `proto` only when its framing modules land @M4/M5/M6**); `coord → {core, proto}`;
`viewer → {core, proto}`; `crawmux` (bin) `→ all`.

**Build-order note (resolves the M2-before-M3 apparent inversion):** the **wire payload types** that host/
coord/viewer all exchange — the HOST_COORD/VIEWER_COORD/VIEWER_HOST message *bodies*, `InputEvent`,
`HookEvent`, plus the already-core `Cell`/`DeltaOp`/`ScreenSnapshot` — live in **`crawmux-core` (P1)**.
`crawmux-proto` (M3) adds only the **`Hello` byte prelude + `HelloAck` + `LengthDelimitedCodec` framing +
codec selection** around those core types. So **`crawmux-host` compiles at M2 against `core`+`vt` only**;
its proto-framing-using modules (real `CoordinatorClient` @M4, `ViewerHub` @M5, `StatusEngine` listener @M6)
add the `proto` dependency when they land. The M2 `CoordinatorClient` **seam** is a trait over **core**
types (not proto frames), with an in-process fake — so M2 is buildable before M3.

---

## 3. Pinned dependencies (spec §3.3)

In `[workspace.dependencies]` (pin exact minors; `cargo update` deliberately):
`tokio` (rt-multi-thread, net, io-util, macros, sync, time, process, signal),
`tokio-util` (codec), `serde`, `postcard`, `serde_json` (the only two wire codecs — `Hello.codec` =
`postcard|json-debug`, §9), `clap` (derive),
`figment` (toml+env), `tracing` + `tracing-subscriber` (env-filter), `rusqlite` (bundled),
`ratatui` (`=0.30.1`) + `crossterm` (`0.29`) — **revised from the original 0.29/0.28 at first consumption (M5 5b-5); see ID10**: ratatui 0.29 hard-pins `unicode-width =0.2.0` which conflicts with `vt100 0.16`, and ratatui 0.30 forces crossterm 0.29, so the whole workspace moved to crossterm 0.29 (a no-op for the §6.3 normalizer); `nix` (openpty/pty/signal/peercred/setsid/getpgid; ID9), `rand`
(CSPRNG for instance_id), `uuid` (host_uuid), `insta`, `proptest`, `tempfile`, `anyhow`/`thiserror`.
VT backends: `libghostty-vt` (**`optional = true`**, enabled only by the `ghostty-vt` feature — **the v1
runtime default**, D29), `alacritty_terminal`, `vt100`. **Build-default vs runtime-default:** because
`libghostty-vt` is an **optional** dependency gated behind `ghostty-vt`, and that feature is **NOT enabled in
the workspace default** until **M1**, a clean `cargo build`/`clippy` never resolves or runs `libghostty-vt`'s
Zig `build.rs` at P0/P1 — they build + lint over the pure-Rust `alacritty_terminal`/`vt100` path
so `cargo clippy` runs **without** Zig/Ghostty (which are only pinned at M0); M1's backend-matrix CI turns
`ghostty-vt` on. (libghostty-vt remains the *runtime* default once built — feature-gating the *build* is
purely so P0 "lints only, no Zig" holds.)

**Single reproducible pin (filled at M0, the one source of truth for the ABI audit — CI and every
implementer build the *same* ABI):** record exact values in `Cargo.toml` + `crawmux-vt/build.rs` and copy
them here:

| Pin | Value (recorded at M0) |
|---|---|
| Rust toolchain | `1.94.1` (rust-toolchain.toml) |
| Each crate above | **two-level pinning (ID6):** caret/semver requirement in `[workspace.dependencies]` + committed **`Cargo.lock`** for exact reproducibility; tightened to `=x.y.z` per-crate at first consumption (P1+), once `cargo build` verifies it resolves — pinning exact patches for not-yet-used crates can't be build-verified |
| **Ghostty commit SHA** | `fdbf9ff3a31d7531b691cb49c98fc465a1a503a0` — pinned by `libghostty-vt-sys` 0.2.0's `build.rs` (`ghostty-org/ghostty.git`); the C ABI is audited against this commit |
| **Zig version** | `0.15.2` (the installed toolchain that builds the static lib) |
| **libghostty-vt acquisition** | **Crate-first (ID2 path A), CHOSEN:** the `libghostty-vt` 0.2.0 crate (safe API over `libghostty-vt-sys` 0.2.0, whose `build.rs` git-clones + `zig build`s the static lib at the pinned commit). The M0 audit (below) confirmed it exposes all four §7.2 capabilities, so the DIY-bindgen fallback is **not** needed. |

**Crate-first → DIY-bindgen fallback trigger (explicit):** start with the `libghostty-vt` crate; switch to
the DIY `build.rs` **iff** the crate (a) does not expose a symbol the M0 C-ABI audit requires
(grid read / mode flags / `on_pty_write` / render-state dirty rows, spec §7.2 a–d), (b) pins a different
Ghostty commit than the one chosen, or (c) fails to build on the pinned Zig. Record which path was taken in
`impl-decisions.md`.

---

## 4. Cross-cutting foundations (build first, in `crawmux-core`/`crawmux-proto`)

- **IDs (§4.4/D14):** `instance_id` = 8-char Crockford base32 from `rand`'s CSPRNG; `host_id` = persisted
  `host_uuid` (load-or-create under `${XDG_STATE_HOME}/crawmux/host_id`) **with a hashed machine fingerprint
  (`/etc/machine-id` else `gethostid`) stored beside it — regenerate the UUID if the fingerprint differs on
  load (NFS/cloned-home guard, §10/D39a)**; helper to compute the absolute socket path and assert it's ≤ the
  AF_UNIX limit (§10).
- **Config (§14):** figment layering defaults < `config.toml` < env (`CRAWMUX_*`) < flags; all the §14 keys
  with their defaults. Negative flags override positive keys.
- **Runtime-dir (§13):** resolution order + creation (`mkdir(0700)` umask-independent, `O_NOFOLLOW`) +
  validation (owner==geteuid, no group/other, ancestor rules for custom roots, `statfs` network-FS warn).
- **Neutral grid model (§7.3):** `Cell{glyph:String, fg:Color, bg:Color, attrs:bitflags, width:u8}`,
  `Color = Rgb([u8;3]) | Default`, `Cursor`, grid bounds (`max_cols/rows/cells/glyph_bytes`).
- **Status (§8.1/§8.4):** the closed `Status` enum, `Liveness`, the closed `AttentionReason` enum, and the
  closed `status_summary` label enum (§8.4) — all `serde`-derived for the wire + SQLite.
- **Logging (§16):** `tracing` to a per-process 0600 file under `${XDG_STATE_HOME}/crawmux/logs/`; a
  redaction layer that drops the never-log set (raw PTY/input/cells/argv/token, §13).

---

## 5. Milestones (build order = spec §19)

### M0 — De-risking spike (gate before committing the defaults; ID3)
**Goal:** prove the two external unknowns. **Files:** `xtask/` + a throwaway `crawmux-vt` example +
notes captured into `loop/` fixtures.
1. **libghostty-vt C-ABI audit (spec §7.2 gate) — gate on the CAPABILITY, not literal symbol spellings**
   (the C ABI is pre-1.0/unstable; the names below are **expected/illustrative**, discover the actual
   exports on the pinned commit's `vt.h` — a renamed symbol providing the capability is NOT a miss): build
   the pinned Ghostty commit with Zig; bindgen `vt.h`; write a Rust harness that feeds a captured Claude
   alt-screen byte stream and confirms (a) full-grid cell read for snapshots (expected via
   `ghostty_terminal_grid_ref` + `ghostty_grid_ref_cell/_style/_graphemes`), (b) each required mode flag
   (DECCKM/keypad/bracketed-paste/mouse), (c) a primary-DA query round-trips via `on_pty_write`, **(d)
   per-frame render-state dirty-row tracking for the delta loop
   (`vt/render.h`; grid_ref is not for render loops, §7.2(d))**. Record which symbols exist on the pinned
   commit. **Gate on ALL of (a) grid-read, (c) device-query response, (d) render-state**: any of these
   unreachable → **operator-escalated G2-not-met `alacritty_terminal` fallback** (a query-response gap would
   hang DA/DSR-querying TUIs). **Only (b) mode-flag gaps** may be covered by the side mode-tracker.
2. **Claude CLI + hook-contract spike (spec §4.4/§8.2/§8.3/§8.6, R3) — gate the *exact generated
   invocation*, not just the event stream:** against the installed Claude,
   - run the **exact** generated launch (`claude --session-id <fresh-uuid> --settings <generated> …`) and
     record an **outcome matrix**: Claude **accepts** a fresh `--session-id` (→ enforce per §8.6) | **rejects/
     ignores** it (→ the host **relaunches WITHOUT `--session-id`**, runs **`hooks-degraded` = `UNKNOWN` +
     host-reaped `EXITED`, NOT trusted hook states** (§8.6 HIGH-r8), does **not** hard-fail the `claude`
     path) | **rejects reuse** of an
     existing id (the deliberate-operator `session_id_rejected` spawn error);
   - confirm the **generated `--settings` form** merges with the user's settings (a sentinel ambient hook
     still fires) and the concrete **hook JSON field names** (`hook_event_name`, `notification_type`,
     `session_id`, tool fields);
   - capture the event/subtype stream during: a permission prompt (**default *and* `auto` mode, *and* a
     manual deny + a `deny`-rule** — to confirm `PermissionDenied` only fires for auto-mode and that `Stop`
     is the manual-deny clearing signal, §8.2), a tool call, idle, turn end, a failed turn (`StopFailure`);
   - **nested-Claude distinguishability release gate (§8.6 FEAS-r5):** launch a crawmux-managed `claude`,
     have it spawn a **nested** `claude` (e.g. via a Bash tool call), capture **both** hook JSON streams, and
     prove their `session_id`s **differ** (and that the parent instance **drops** the nested event). If they
     match (nested reuses the parent id), record the residual: the defense degrades to the token-only same-uid
     posture (RC-1) — flagged, not assumed away;
   - exercise the **complete §4.4 allow-list skip set** (subcommands `config`/`mcp`/…; print/exec/bg modes
     `-p`/`--print`/`--exec`/`--bg`; session flags `--session-id`/`--resume`/`--continue`/`--fork-session`;
     settings flags `--settings`/`--setting-sources`; `--bare`; **any unknown flag**) → injection skipped →
     hook status degraded; **plus the positive cases**: a known-safe interactive flag and an **optional
     positional initial prompt** (`claude "query"`) → injection **applied**. Record the resulting argv for each.
   Save all captures + argv cases as M6 test fixtures.
**DoD:** the pinning table (§3) is filled (Ghostty SHA, Zig version, crate revs); **a throwaway Rust
harness in `crawmux-vt/examples` actually links against the Zig-built static lib on the pinned toolchain,
feeds the captured Claude stream, and prints a parsed cell + a device-query response** (the load-bearing
proof that the Zig-build + bindgen + static-link + run *works* on this commit — header-only symbol
inspection is **not** sufficient) — **OR** the documented fallback to `alacritty_terminal` is taken (if
**(1a) grid-read / (1c) device-query / (1d) render-state** is unreachable — only (1b) mode-flag gaps use the
side tracker — a v1 blocker/G2-not-met, §7.2, D29 fallback); the `session_id` verbatim-echo (§8.6) is confirmed; the hook
fixtures (event captures + `--session-id` accept/reuse-reject + settings-merge + every skip-case argv)
exist and drive M6 tests.

### M1 — VtBackend + grid model + fidelity gate (spec §7, §18 golden snapshots)
**Goal:** `crawmux-vt` produces the neutral grid + responses from a byte stream, backend-swappable.
- Define `VtBackend` trait: `feed_bytes(&[u8]) -> Vec<u8>` (response bytes), `resize`, `snapshot`/`diff`,
  `mode_flags()`.
- Implement the `libghostty-vt` backend (M0-audited symbols) as default; `alacritty_terminal` + `vt100`
  fallbacks; the **side mode-tracker** for any mode flag a backend doesn't expose.
- Implement the snapshot→neutral-cell mapping (RGB/Default resolution via the active palette + the
  effective `default_fg`/`default_bg`/`cursor_color` from OSC 10/11/12, §7.3) and the per-viewer `diff`
  fed by the backend's **render-state dirty rows** (§7.2(d), not a full-grid rescan) producing
  `PutCells`/`ClearRegion`/`Scroll` (with the verify-or-fallback rule, §7.4). **`Scroll.count` sign
  convention (so the diff-producer and the viewer reconstructor agree): `count > 0` moves content UP
  (toward row `top`); `count < 0` moves it DOWN.** (Implemented as `DeltaOp::Scroll{top,bottom,count:i16}`.)
**DoD:** golden `insta` snapshots of recorded streams reconstruct identically across backends; the real-
Claude capture matches a raw-byte reference; a device-query gets the right response bytes; an **OSC 10/11/12
default-color golden** carries effective RGB on the wire; scroll-heavy reconstructs bit-identically;
`Scroll` ops verified against the diff; the **analytic byte budget** (`max_cells`×per-cell-worst-case+header)
holds and an **over-budget config is rejected at startup** (the *encoded*-frame `max_frame_length` fit is the
**M3** wire-codec test, since the postcard `ScreenSnapshot` lives in proto — keeps M1 independent of M3);
**single-stream benchmark gates pass before libghostty-vt is accepted as default — a *relative* gate that
is checkable at M1 (both backends exist): max-grid snapshot build + single-stream dirty-row diff CPU for
`libghostty-vt` must be **within ~2× of `alacritty_terminal`** on the same recorded stream, and absolute
times must leave headroom for the end-to-end §17 budget (the end-to-end echo + multi-viewer §17 numbers are
measured at M5, not here); a miss → escalate (the libghostty-vt G2 gate, §7.2/R1, a v1 blocker — not a
silent alacritty ship)**.

### M2 — Session Host supervisor (headless) (spec §4, §15)
**Goal:** spawn a program in a PTY as a detached daemon, drive the VtEngine, reap correctly.
- **PTY backend spike (spec §19 M2 — DONE, ID9):** the spike **rejected `portable-pty`** — its pre-exec is
  not async-signal-safe (`close_random_fds` allocates *and* closes Rust's exec-error pipe) and PATH-searches in
  the child. **Outcome: raw `nix` `openpty` + `Command` with an async-signal-safe-only pre-exec**
  (`setsid`+`ioctl(TIOCSCTTY)`), program resolved to an absolute path pre-fork, all pty fds `FD_CLOEXEC`
  (`crawmux-host::pty::spawn_pty_child`). The spike proved child-as-session-leader + controlling TTY +
  `getpgid(child)` ≠ daemon pgid + Supervisor-owns-`wait()` + `killpg` isolation + exec-failure→`Err`.
- **CoordinatorClient SEAM:** M2 builds the host against a `CoordinatorClient` **trait** whose M2
  implementation is an in-process **fake** that returns a §4.4-conformant (CSPRNG, path-length-checked)
  `instance_id` and accepts register/heartbeat no-ops — so M2 runs the real §4.4 ordering
  (reserve→descriptor→env→spawn) with **no socket/election wiring**; M4 swaps in the real client with zero
  host-side rework. **The seam trait is typed over `crawmux-core` types (not `crawmux-proto` wire frames),
  so `crawmux-host` compiles at M2 against `core`+`vt` only** — the `proto` dependency is added at M4 when
  the real client maps the core types ↔ proto frames.
- **Daemonize-first, single-threaded (§4.5 invariant): the `setsid` double-fork + descriptor pre-write +
  readiness-pipe setup run with NO `tokio` runtime and NO threads; build the runtime ONLY in the final
  post-fork daemon** (a pre-fork runtime = broken reactor/dead workers/held locks in the child). Then bind
  sockets and spawn the child as its **own** session leader (`crawmux-host::pty`, raw `nix` openpty + AS-safe
  pre-exec, ID9; child_pgid via `getpgid`).
- PtyIo read/write loops; route VtEngine response bytes back to the PTY master.
- Teardown: signal `child_pgid` SIGTERM→grace→SIGKILL, `wait()` the direct child; `exit_reason` closed
  enum; PTY ring buffer stays host-local. Descriptor two-phase write (host fields, then child fields).
- Orphan reconciliation reads descriptors (own prior orphan only; cross-instance is the M4 Reconciler).
**DoD:** the **PTY spike passes** (child session-leadership, controlling TTY, `getpgid`, direct-child
`wait()`, `killpg` isolation — else the raw `nix` backend is implemented); §18 daemonization/handoff/
teardown tests pass (detach-before-spawn; terminal close kills only a viewer; SIGTERM→grace→SIGKILL on the
group incl. a grandchild; a dead host leaves a descriptor with a dead `host_pid` that is unlinkable /
own-prior-orphan reaped). *(Cross-instance `kill -9` orphan→EXITED via the Reconciler is an M4 DoD item.)*

### M3 — Wire protocol + codecs (spec §9, §18 wire codec)
**Goal:** `crawmux-proto` implements all four channels.
- `Hello` = a **fixed-layout manually-encoded byte prelude** (`magic`/`channel_id`/`proto_major`+`minor`/
  `codec_id`/`flags`, §9 — NOT a serde struct, so a future shape change still decodes), then a postcard-stable
  **`HelloAck { ok, error_code?, peer_role, peer_proto_major/minor, peer_pid, live_instance_count?, message? }`**
  (a rejection carries actionable peer diagnostics); exact codec + `proto_major` agreement; `LengthDelimitedCodec`
  with per-channel `max_frame_length`; postcard default, json-debug.
- The channel message **enums** for HOST_COORD/VIEWER_COORD/VIEWER_HOST **wrapping the core message bodies**
  (`InputEvent`/`HookEvent` bodies already in core, P1); the STATUS frame
  (`u32 len + u8 ver + postcard HookEvent`, no Hello).
- Peer-cred check at `accept()` before framing (§13); Hello-deadline drop.
**DoD:** §18 wire-codec tests: round-trip every message; codec-mismatch rejected at HelloAck; **exact
`protocol_version` mismatch → typed, actionable rejection at `Hello` (not an opaque hang), with
channel-appropriate diagnostics: `HOST_COORD`/`VIEWER_COORD` surface the running *Coordinator* version/pid
+ live-instance/upgrade guidance; `VIEWER_HOST` surfaces the *Host* version/pid + instance guidance**; STATUS
frame-version skew detected; `max_frame_length` overflow → typed
error; delta-op application reconstructs the grid; seq-gap (injected) → RequestSnapshot; paste reassembly;
HookEvent token validation.

### M4 — Coordinator (spec §5, §12, §18 concurrency)
**Goal:** `crawmux-coord` = detached daemon, registry, SQLite, election, liveness, fan-out.
- Single accept loop on `coord.sock` demuxed by `Hello.channel` → Host/Viewer handlers.
- **ViewerHandler (server side):** handle every mutating VIEWER_COORD request — `SetName`/`SetDescription`/
  `SetNote`/`SetManualLabel`/`Kill`/`Dismiss` — each `req_id`-`Ack`'d and routed to `ApplyMetadata`
  (precedence D17; note/label Coordinator-owned) / `Terminate` (grace→force) / `FinalizeExited`; plus
  `Subscribe`/`Query` fan-out + `GetHistory`. (M5's DashboardClient is the client side of these.)
- Registry keyed by `(host_id, instance_id)` incl. reservations (TTL, connection-bound); `ReserveId`/
  `IdResult`; metadata precedence (D17); AttentionModel derives `attention_reason` (closed set, §8.4).
- **Host-side `CoordinatorClient`** (the M2 host's pairing, built here): ReserveId/Register/StatusUpdate/
  Heartbeat (incl. while EXITED-lingering)/Deregister + reconnect-with-backoff, AND host consumption of
  `ApplyMetadata`/`Terminate`/`FinalizeExited` (§4.2/§9.1).
- **Clock domain (§12/D39b):** the Coordinator stamps `first_seen`/`last_seen`/`status_events.ts` from its
  **own wall clock** at receipt; host-authored `Register.started_at`/`StatusUpdate.activity_at` are
  **diagnostics-only**, never displayed/ordered. Field mapping `started_at`=`first_seen`,
  `last_activity_at`=`last_seen`, `status`=`last_status`, `last_status_change_at` in-memory only.
- **Dashboard fan-out coalescing (§9.2):** `InstanceUpdated` carries the **full `InstanceInfo`** and is
  **coalesced on the Coordinator's dashboard tick** (burst → one update with latest state;
  `last_activity_at`-only churn rate-limited) — this is what bounds the ≥50-session fan-out (§17).
- SQLite store (rusqlite, 0600 DB, 0700 dir): instances/notes/status_events; `GetHistory`; honor
  `persist-argv` (**default off**, D37 — full argv opt-in) + `persist-detail` (default off, length-capped nullable column) + the §13
  network-FS `statfs` warning that may refuse them.
- Election (flock held by the serve process for life; bind-temp-then-rename; readiness marker; `--replace`
  / `--replace --force` for a wedged Coordinator, §5.4); liveness (heartbeat/stale/grace); Reconciler
  (startup + periodic, owner+start_time+boot_id guards).
**DoD:** §18 concurrency tests: two `run`s elect exactly one detached Coordinator (incl. winner-dies-mid-
bind re-election, wedged-Coordinator force-replace); quitting a client doesn't stop it; reservation
prevents a duplicate id; **every mutating VIEWER_COORD request is `Ack`'d and routed (metadata precedence,
Kill→Terminate, Dismiss→FinalizeExited)**; liveness stale transitions; **a `kill -9`'d host's orphan is
reconciled to EXITED by the Reconciler** (cross-instance, owner+start_time+boot_id guarded); **durable
persistence/restart: a Coordinator restart reloads metadata/notes/history, persisted-metadata precedence
(D17) survives, and `GetHistory`/`Query`/initial `Dashboard`/coalesced `InstanceUpdated` work** (G6/G11).

### M5 — VIEWER_HOST channel: host serving side + TUI viewer (spec §4.2, §6, §7.4-§7.5, §9.3, §18)
**Goal:** build BOTH ends of the viewer↔host channel (they pair). **5a (ViewerHub/InputEncoder)** lives in
`crawmux-host` and serves viewers of a **running Session Host**, so it depends on **M1 (vt) + M2 (host
runtime: Supervisor/PtyIo/VtEngine) + M3 (proto)** — it may run **in parallel with M4** (which 5a does not
need) but **not before M2**. The **5b DashboardClient** (Subscribe/dashboard-render/metadata-edit+Ack/kill)
goes through the Coordinator, so it and its DoD bullets are **additionally gated on M4** (test against a
Coordinator stub before M4 if parallelizing).

**5a — Session Host serving side** (`crawmux-host`: the §4.2 ViewerHub + InputEncoder that M2's *headless*
milestone deliberately deferred):
- **ViewerHub:** accept loop on `$RT/<id>.sock` with `accept()`-time peer-cred (§13); `Attach` handshake +
  **controller/observer arbitration** incl. `steal` and **longest-attached-observer handoff** (§6.4); full
  **snapshot-then-per-viewer-delta** fan-out where **each viewer's delta is `current_grid` − that viewer's
  own last-sent baseline** (the render-state dirty rows are an **accelerator** bounding the compare for
  current viewers, **not** the source of truth); a viewer whose baseline **predates the rolling dirty-row
  window** (slow/just-reconnected) is **resynced with a fresh snapshot**, never an incomplete delta; the
  per-viewer **baseline advances only after a successful write**; ≤16.6 ms **tick coalescing** (a slow
  viewer coalesces multiple ticks) + small-diff **early-flush** + **write-deadline disconnect** (§7.4);
  `RequestSnapshot` handling; emit `Bell`/`ControllerChanged`/`Exited`/`Denied`; read-only for observers +
  EXITED; reply
  `Denied{reason:"unsupported"}` to `RequestNewWindow` (G10 reserved, §11.6). **Clamp** any `Resize` beyond
  `max_cols`/`max_rows` **and** `max_cells` (via `Config::clamp_to_caps` — preserve width, shrink height) to
  the cap (no error) and **truncate** a paste exceeding `max_paste_bytes`, warning the viewer (§7.3/§9.3).
- **InputEncoder:** semantic `InputEvent` → PTY bytes via the VtEngine's current mode flags. **The impl
  guide carries the authoritative, exhaustive table** (spec §7.5 delegates it here). `CSI`=`ESC[`=`0x1b 0x5b`;
  `SS3`=`ESC O`=`0x1b 0x4f`. The modifier param `M = 1 + Shift(1) + Alt(2) + Ctrl(4) + Meta(8)`.

  **Text & control chords:**
  | Input | Bytes |
  |---|---|
  | `Char(g)`, no mods or Shift only | UTF-8 of the (Shift-)cased grapheme |
  | `Alt`+`Char(g)` | `0x1b` then UTF-8(g) (ESC-prefix / meta) |
  | `Ctrl`+`a..z` | C0 `0x01..0x1a` (Ctrl-A=`0x01` … Ctrl-Z=`0x1a`) |
  | `Ctrl`+`Space` / `Ctrl`+`@` | `0x00` · `Ctrl`+`[` `0x1b` · `Ctrl`+`\` `0x1c` · `Ctrl`+`]` `0x1d` · `Ctrl`+`^` `0x1e` · `Ctrl`+`_` `0x1f` · **`Ctrl`+`?` `0x7f` (DEL; `Alt`+`Ctrl`+`?` = `0x1b 0x7f`)** |
  | `Ctrl`+`Alt`+key | `0x1b` then the Ctrl byte above |
  | Enter / Tab / Backspace / Esc | `0x0d` · `0x09` · `0x7f` (config: `0x08`) · `0x1b` |
  | `Shift`+Tab | `CSI Z` (`ESC[Z`) |

  **Cursor & editing keys** — base form; if any modifier is held, use the modified CSI `CSI 1 ; M <final>`
  (e.g. `Ctrl`+`Up`=`ESC[1;5A`, `Shift`+`Home`=`ESC[1;2H`):
  | Key | Normal (DECCKM off) | Application (DECCKM on) | Modified |
  |---|---|---|---|
  | Up/Down/Right/Left | `CSI A/B/C/D` | `SS3 A/B/C/D` | `CSI 1;M A/B/C/D` |
  | Home / End | `CSI H` / `CSI F` | `SS3 H` / `SS3 F` | `CSI 1;M H/F` |
  | Insert/Delete/PgUp/PgDn | `CSI 2~` / `CSI 3~` / `CSI 5~` / `CSI 6~` | (same) | `CSI 2;M~` … `CSI 6;M~` |

  **Function keys** (modified = insert `;M` before the final char / `~`):
  | Keys | Bytes |
  |---|---|
  | F1–F4 | `SS3 P/Q/R/S` (modified: `CSI 1;M P/Q/R/S`) |
  | F5 | `CSI 15~` · F6 `CSI 17~` · F7 `CSI 18~` · F8 `CSI 19~` |
  | F9 | `CSI 20~` · F10 `CSI 21~` · F11 `CSI 23~` · F12 `CSI 24~` |

  **Keypad** (every `core::input::KeypadKey` variant maps here): numeric mode (DECKPNM) → the literal
  digit/`.`/`,`/`=`, `Enter`=`0x0d`; application mode (DECKPAM) → `SS3 p..y` (`Num0..Num9`), `SS3 M`
  (`Enter`), `SS3 l` (`Comma`), `SS3 m` (`Subtract`), `SS3 n` (`Decimal`), `SS3 o` (`Divide`), `SS3 j`
  (`Multiply`), `SS3 k` (`Add`), `SS3 X` (`Equal`); the encoder follows the live keypad flag.

  **crossterm normalization (capture → `InputEvent`):** map `KeyEvent{code,modifiers,kind}` →
  `KeyCode::Char`→`Char`; `Enter/Tab/BackTab/Backspace/Esc/Delete/Insert/Home/End/PageUp/PageDown/Up/Down/
  Left/Right/F(n)` → the named variants above; fold `KeyModifiers` (SHIFT/ALT/CONTROL/SUPER→Meta) into the
  event's modifier set; `KeyEventKind::Press`/`Repeat` both emit, `Release` is dropped (v1); bracketed-paste
  events become `Paste*`. The host (not the viewer) consults DECCKM/DECKPAM to pick normal vs application form.

  **Repeat / release / paste:**
  | Input | Bytes |
  |---|---|
  | `repeat` | encoded identically to `press` |
  | `release` | **dropped** (v1); `super`/Meta best-effort or dropped |
  | Paste (`PasteBegin`/`Chunk`/`End`) | wrap the **whole** paste once in `CSI 200~` … `CSI 201~` **iff** bracketed-paste mode is on; else send the raw bytes |

**5b — TUI viewer** (`crawmux-viewer`):
- DashboardClient: Subscribe→Dashboard+deltas; render rows per **§6.2** (name, status+liveness badge+status_summary, **program**, **last-activity time**,
  description/note, host_label); **viewer-side sort/highlight by the §8.4 attention ranking** (WAITING_INPUT
  > IDLE(error) > IDLE > EXITED > WORKING(stalled) > degraded > WORKING(denied) > UNKNOWN > WORKING >
  STARTING; ties by last_activity_at; stale-badge raises within-status) with **de-emphasis of the session
  this viewer itself controls**; keymap (§6.5) incl. kill/dismiss/edit `SetName`/`SetDescription`/`SetNote`/
  `SetManualLabel` (with `req_id`+`Ack`); detail pane (description/note + GetHistory). **All rendered
  program/hook-sourced strings (esp. the OSC-set `title`) go through the P1 sanitizer (§13).**
- AttachClient: connect via `InstanceInfo.attach_endpoint` (`LocalSocket(path)` in v1 — the G6
  "how-to-connect" field, §9.2); send the `Attach` handshake (requests a role; the **host 5a** arbitrates);
  render the neutral grid into a ratatui widget; observer **pan** (§6.4); **send an immediate `Resize` on
  *every* controller grant — initial `attach`/`run`, *and* a `ui`-promoted or handoff/steal promotion** (host
  never auto-resizes, §6.4); handle **`Exited`** → **render the final grid read-only + exit code** (§6.2,
  the EXITED-review half of G7);
  apply snapshot+deltas; handle `Bell`/`ControllerChanged`/`Denied`; capture input → normalize to
  `InputEvent` (canonical crossterm→InputEvent rules, §6.3) → host.
- **Detach-prefix state machine** (§6.3): a configurable prefix chord (default `Ctrl-a`) buffered locally;
  `prefix d` detaches; **doubled prefix** (`Ctrl-a Ctrl-a`) passes one literal prefix through to the host;
  an **unrecognized next key** passes both keys through; a **prefix timeout** passes the prefix through; the
  detach behavior depends on the entry path (`attach` exits the process; `ui`→attach returns to dashboard).

**DoD:** §18 controller-arbitration (exactly one controller), handoff (longest-attached observer),
slow-viewer write-deadline disconnect, **stale-baseline resync (a viewer behind the dirty-row window gets a
fresh snapshot, not a corrupt delta; baseline advances only after a successful write)**, **the §18 max-grid
multi-viewer stress test (worst-case `ScreenSnapshot` × N viewers within the frame ceiling + §17 targets,
≤1 pending frame/viewer) — this is where the multi-viewer §17 numbers are measured, not M1**, `InputEvent`→bytes
matrix + paste framing, **attention-ranking order
+ viewer-side self-controlled suppression**, **oversize Resize clamps / oversize paste truncates+warns**,
**detach-prefix state machine (prefix d detaches; doubled-prefix + unrecognized-key + timeout pass through)**,
and the e2e viewer path (dashboard render, attach snapshot/deltas, metadata edit+Ack, kill, detach,
title-sanitize) all pass.

### M6 — Status integration (spec §8, §18 hook integration)
**Goal:** the Claude-hook status pipeline end to end.
- `crawmux hook-report --source injected|global`: env-only `CRAWMUX_STATUS_SOCK/INSTANCE_ID/STATUS_TOKEN`;
  **ONE bounded stdin rule on every path (§8.3): read/extract/discard up to `max_hook_stdin` bytes OR the
  short timeout, whichever first, tolerate an early pipe close, exit 0 — NOT an unconditional full-drain or
  "never broken-pipe" guarantee** (test only that *representative bounded* payloads complete cleanly). On
  the active path the **streaming JSON extractor** pulls only `hook_event_name`/`notification_type`/
  **`session_id`**/`tool_name`+truncated-args and **never materializes the large `PostToolUse`
  `tool_input`/`tool_response`**, so a multi-MB payload can't blow the ≤250ms deadline/memory/secret bounds;
  structural path validation; fire-and-forget (exit 0 always, never 2).
- **Settings merge-fallback (§8.3) — two checks:** **(1) generic merge probe** in an **isolated** temp
  `HOME`/project (only a controlled sentinel hook, never the operator's real settings) → both crawmux's hook
  + the sentinel must fire; **host-local file cache** (`${XDG_STATE_HOME}/crawmux/`, 0600) keyed on `(claude
  --version, crawmux version, settings hash/mtime)`, re-run only when the key changes (**no Coordinator IPC**;
  `init --check` surfaces it). **(2) real per-session health** = the **first-event self-test** (a `claude`
  with no recognized crawmux hook by the STARTING timeout → `hooks-degraded`). Branches: probe passes → use
  lightweight `--settings`; probe fails → **if a verified global bundle exists, use it** (+ degraded if
  uncertain); **else** (no bundle + `auto-install-on-first-run` off) → `hooks-degraded` + actionable "run
  `crawmux init`" message + continue. **Never** a hand-rolled merge. Log the path.
- Install modes (both **exec-form** hook JSON `{type:command, command:<abs crawmux>, args:[hook-report,
  --source,<mode>], async:true, timeout:2}` — never shell-form, so a path with spaces is safe, §8.3):
  per-invocation `--settings` injection (default; allow-list launch grammar, §4.4 step 5)
  and the env-gated global bundle (`crawmux init`, append-preserving, idempotency marker, **records the
  command + crawmux-binary content hash so `--check` detects drift/replacement**, `--check`/
  `--uninstall`, absolute path, refuse group/other-writable settings; **first-run auto-install gated on the
  `auto-install-on-first-run` config key — default OFF, so the default `run` path never auto-installs**,
  §8.3/§14); de-dup via `CRAWMUX_INJECTED_HOOKS` (primary) **plus the conservative socket-side backstop**
  (~50 ms, same `(instance_id, event_name, subtype)` + equal payload digest, "when in doubt keep both", §8.3).
- **Host STATUS listener** (`<id>.status.sock`): accept loop with `accept()`-time **peer-cred before
  reading the single frame**, then frame-version-skew drop+log (distinct from malformed), then hand the
  `HookEvent` to the StatusEngine (§9.4/§13).
- **Hook→state adapter** (§8.2): the versioned event(+subtype)→state mapping table (SessionStart→
  STARTING/IDLE; UserPromptSubmit/PreToolUse/PostToolUse/**PostToolUseFailure**→WORKING+refresh; Notification(permission_prompt)/
  PermissionRequest→WAITING_INPUT; PermissionDenied→denied; Notification(idle_prompt)→refresh-only;
  Stop/StopFailure→**`PENDING_IDLE` provisional** (settle window §14 → IDLE; activity within the window
  reopens WORKING — async observer hooks can't control outcomes, a blocking-Stop hook may force continue);
  **`Elicitation`→`WAITING_INPUT`** (`awaiting-elicitation[:server]`; cleared by `ElicitationResult`/activity/
  Stop/exit); **SubagentStop→no top-level change**; SessionEnd→advisory; PTY-EOF/reap→EXITED; unknown→logged)
  + concrete JSON field extraction (hook_event_name/notification_type/session_id/tool fields).
- StatusEngine: token-validated **+ `session_id`-enforced** (drop an event whose JSON `session_id` ≠ the
  instance's expected Claude UUID — the nested-Claude/inherited-token confused-deputy, §8.6; degrade hook
  status if `--session-id` was skipped). **Verbatim-echo fail-safe (§8.6):** if the *first* token-valid hook
  event in `STARTING` carries a `session_id` that doesn't match the injected UUID (the echo assumption broke
  on a new Claude), fall back to **`hooks-degraded` (= `UNKNOWN` + host-reaped `EXITED`, NOT trusted hook
  states — HIGH-r8)** (log it) — never silently
  drop *all* status; *later* mismatches after a valid session is established are dropped as nested-Claude.
  **State-precedence guards** (NOT timestamps, §8.2 — `Stop`/`StopFailure` *clears* a resolved
  `WAITING_INPUT` while a later `permission_prompt` re-raises it; **`PENDING_IDLE` wire-projection = `WORKING`
  during the settle window (a `Stop` from `WAITING_INPUT` immediately drops urgency to provisional `WORKING`,
  NOT kept urgent; a `Stop` from `WORKING` stays `WORKING`); the IDLE emit is *withheld* until the window
  elapses quietly (premature Stop never shows false-IDLE); after settling, prefer-WORKING on any activity, NO
  turn-id-less ignore (unsound); WORKING-stall is the backstop**), status_summary allowlist + stall hints → Coordinator; the **STARTING→UNKNOWN** transition (claude long/disabled vs
  non-claude immediate, §8.1) and the **hooks-degraded** diagnostic (a `claude` session with no recognized
  hook by the STARTING timeout → `status_summary`="hooks not firing — status degraded" + degraded hint;
  Coordinator derives `attention_reason=degraded`).
- **WORKING-stall safeguard** (§8.2 primary missed-attention backstop): the StatusEngine arms a per-instance
  WORKING-idle timer, reset on any WORKING-refreshing hook (UserPromptSubmit/PreToolUse/PostToolUse); on
  expiry after the `working-stall` interval (§14, default 120 s) it emits a `stalled` stall-hint to the
  Coordinator (which derives `attention_reason=stalled`).
**DoD:** §18 hook-integration tests pass (no-op env-gating + stdin drain; always-exit-0; never-2; basename
reject; token reject; exactly-one HookEvent both-modes + global-only reports; plain `async`/seconds
`timeout`; STARTING→UNKNOWN + hooks-degraded; **WORKING-stall timer fires `stalled`**; **`session_id`
mismatch drop (nested Claude) + skipped-`--session-id`→`hooks-degraded` + first-event verbatim-echo
fail-safe→token-only+degraded + `--session-id`-rejected→relaunch-without→token-only (NOT a hard-fail of the
`claude` path)**; **`PENDING_IDLE` withholds IDLE until a quiet settle window (premature Stop never shows
false-IDLE; activity in-window keeps WORKING) + `Elicitation`→WAITING_INPUT + `ElicitationResult`→clears +
streaming extractor never materializes multi-MB `PostToolUse` + `init --check` content-hash detects a swapped
binary**; **`Stop` clears a resolved `WAITING_INPUT`; manual-deny/deny-rule produce no `PermissionDenied`
(auto-mode only)**); the milestone-6 settings-merge acceptance test passes. *(This DoD is identical in the
checklist M6.)*

### M7 — `crawmux run` glue + EXITED lifecycle + full e2e (spec §11, §18 e2e)
**Goal:** the operator-facing loop — and wire **every** public subcommand/flag through the `crawmux` binary
(component logic can exist un-wired; the v1 operator surface must be complete).
- `run`: ensure-Coordinator → fork daemon → ReserveId → bind/spawn → register → attach controller (initial
  Resize); the full §4.4 flag set incl. `--no-attach`/`--no-coordinator-autostart`; default program `claude`.
- **Full CLI surface (§11/§14/§16):** `attach [--steal]`, `ui`, `ls [--json] [--history <id>]`,
  `kill [--grace <s>] [--force]` (**seconds** per §11.3; converted to `grace_ms` on the `Terminate` wire),
  `serve [--replace] [--replace --force]`, `init [--check] [--uninstall]`,
  and the Coordinator **diagnostics** command (**`crawmux diag`** — dumps registry + reservations +
  liveness + election-lock state as JSON, §16); `<name|id>` resolution per **§11.3** (exact-id /
  unique-id-prefix / exact-name; ambiguous-name error listing host_id+instance_id+name; case-sensitive).
  Each resolves via Coordinator `Query`. EXITED lifecycle (read-only attachable, linger,
  Dismiss→FinalizeExited→InstanceRemoved; **the Coordinator also arms a per-EXITED linger timer that
  auto-issues `FinalizeExited` on expiry, exactly as a Dismiss** — §11.4).
**DoD:** the §18 end-to-end test (Hello→reserve→register→status updates→attach snapshot/deltas→metadata
precedence→kill/Terminate(grace→force)→EXITED-linger→dismiss/InstanceRemoved) **plus a CLI-surface
integration test exercising every subcommand/flag above, including the actionable error messages for an
unreachable and a wedged Coordinator (§5.4/§15).**

---

## 6. Security implementation map (apply during M2–M7; spec §13)

| Spec §13 rule | Where | Test (§18) |
|---|---|---|
| runtime-dir resolve/create/validate (0700, O_NOFOLLOW, ancestors, statfs) | core (M0/M2) | security: refuse group/other-writable custom roots / non-dir leaves |
| **persistence + config roots get the SAME anchor-walk** (`$XDG_STATE_HOME/crawmux`, `$XDG_CONFIG_HOME/crawmux`: 0700, per-component O_NOFOLLOW, owner/mode); **config files O_NOFOLLOW + ignored if group/other-writable** | core (P1) | security: a symlinked state path / tampered config can't redirect sockets/DB/`host_uuid` (§13 SEC-r5) |
| peer-cred at accept(), fail closed, all 4 sockets incl STATUS | proto/coord/host (M3/M4) | **HARD v1 gate: a §18 cross-uid test on each OS — a second uid is rejected on every socket; macOS LOCAL_PEERCRED effective-uid/connect-time semantics verified** (the entire cross-uid defense, §13) |
| safe (re)bind temp+rename; descriptors/DB/coord.lock modes; coord.lock no O_EXCL | host/coord (M2/M4) | DB/state/coord.lock 0600/0700; boot_id across simulated reboot |
| hook-report env-only + structural validation + token | host (M6) | ambient sock doesn't activate; token reject |
| never-log set (PTY/input/cells/argv/token); status_summary allowlist | core/host (M2/M6) | argv/token never logged; summary has no raw bytes |
| **TUI text sanitized to printable + length-capped** (title/status_summary/name/description/note) | core helper + viewer (P1/M5) | security: control/escape bytes stripped before render (esp. the OSC-set `title`) |
| **`--debug-protocol` + `crawmux diag` redaction** (sizes/metadata only; never raw Input/Snapshot/Delta/HookEvent bodies, token, raw detail; **`argv` *values* never in logs/debug/diag regardless of `persist-argv` — only basename/argc**) | proto/coord (M3/M7) | security: debug trace + diag dump carry no never-log bytes; argv-redaction tested in both `persist-argv` modes (§16/§13) |
| generated --settings inline or $RT/<id>.settings.json 0600 O_EXCL, unlink on teardown | host (M6) | settings artifact 0600 in $RT, not /tmp |

---

## 7. CI & verification

- `cargo fmt --check`, `cargo clippy -D warnings`, `cargo nextest run`, `cargo deny check`.
- Backend matrix (**added at M1, not P0** — needs the backends + M0 default-selection): run the VtBackend
  golden tests against `libghostty-vt` (default) **and** `alacritty_terminal` (cross-check); CI fails if the
  pinned-commit mode-introspection API moves (§7.1). P0 CI is lints only.
- A gated job runs the milestone-6 Claude `--settings`-merge acceptance test against the installed Claude.
- **Scalability — two gates (§17/§18, D40):** (i) a **≥50× *stub*-PTY** test measuring **crawmux overhead**
  (RSS/CPU/FD **excluding the managed children**) — CI-feasible, isolates the daemon/coalescing cost, labeled
  as such; (ii) a **required smaller real-Claude scale gate (≥10 concurrent real `claude` sessions)**
  exercising the actual hook/VT/interaction load end-to-end (status churn correct, dashboard responsive, no
  hook backlog) — the representative "many sessions" validation. Both rely on §9.2 tick coalescing.
- Per `loop/prompt-3-build`: commit at each completed checklist item; use `/codex-review` + internal review
  on each implemented item before marking it done (that is the build-phase loop, separate from this guide's
  authoring loop).

---

## 8. Git workflow

Work on a feature branch off `main` (operator default branch is `main`; the repo currently has no
commits — make an initial commit of the `loop/` planning docs first if asked). Commit messages end with the
operator's `Co-Authored-By` trailer. Commit at every completed checklist item; never alter migration files
(here: the SQLite schema is created in-code — treat schema-version bumps as additive migrations, never
edit a released one).
