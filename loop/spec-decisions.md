# crawmux — Specification Decisions Log

This file records design decisions made while authoring `loop/spec.md`, especially
where a clear recommendation was chosen between multiple options (per the project
brief). Each entry notes the decision, who made it, and why. Decisions marked
**user-confirmed** were explicitly approved by the operator; decisions marked
**author-chosen** were selected by the recommendation latitude granted in the brief.

The companion file `loop/spec-concerns-rejected.md` records review concerns that were
considered and deliberately rejected, so reviewers do not keep re-flagging them.

---

## D1 — Primary implementation language: Rust
**Status:** user-confirmed

**Options considered:** Rust, Zig, Go, Python (the operator's house language).

**Decision:** Rust is the primary implementation language for all v1 components
(coordination server, client, TUI viewer).

**Rationale:** The client must embed a C-ABI VT library (`libghostty-vt`) to run
programs headlessly and serialize terminal state; Rust offers clean C FFI, high
performance for the hot PTY→VT→serialize path, a mature TUI stack (ratatui/crossterm),
strong async (tokio), and a credible path to native cross-platform GUI viewers later.
Zig would give the tightest libghostty-vt integration but is pre-1.0 with a thinner
ecosystem; Go's cgo adds build friction and a weaker terminal-grid/GUI story; Python
is a poor fit for a latency-sensitive VT core and native GUIs. Python remains the
operator's default elsewhere but is explicitly not used here.

---

## D2 — v1 scope: local, single-host, TUI-only
**Status:** user-confirmed

**Options considered:** (a) local single-host TUI MVP; (b) include remote/SSH in v1;
(c) include a native GUI viewer in v1.

**Decision:** v1 = coordination server + client (default program `claude`, but any
command) + a TUI viewer with auto-attach and a local dashboard — all on a single host,
communicating over Unix-domain sockets. Status is derived from Claude Code hooks.

**Deferred to later versions (designed-for, not built in v1):** SSH/remote multi-host
coordination and viewing, native GUI viewers (Linux/Windows/macOS), and
"spawn a new window in the same session context."

**Rationale:** Delivers the core value loop (run many Claude sessions, see status at a
glance, attach/detach) fastest while keeping the surface small enough to make robust.
The architecture must not preclude the deferred items (see D4).

---

## D3 — Status detection: Claude Code hooks
**Status:** user-confirmed

**Options considered:** Claude Code hooks; hooks + screen-scraping hybrid;
screen-scraping only; manual status only.

**Decision:** Derive instance status (working / waiting-for-input / done/idle) from
Claude Code's hook system, which emits events to a small per-instance reporting
endpoint (a local socket / helper) that the client forwards to the coordination server.
Non-Claude programs receive a coarse status (**UNKNOWN while alive / EXITED**) plus
optional operator-set status. *(Erratum: an earlier draft said "running/exited"; the
canonical closed enum has no RUNNING state — see §8.1 and D10.)*

**Rationale:** This is the "tight Claude Code integration" the brief centers on. Hooks
give precise, first-class state transitions without fragile output parsing. The exact
hook→state mapping will be finalized from the research brief (`claude-code-hooks`).

---

## D4 — Transport & security: Unix sockets locally, SSH for remote
**Status:** user-confirmed

**Options considered:** Unix sockets local + SSH remote; custom TCP + TLS/mTLS;
SSH for everything.

**Decision:** Same-host communication uses Unix-domain sockets, relying on filesystem
permissions for authentication. Remote hosts (a later version) are reached via SSH,
reusing the operator's existing SSH auth and connection multiplexing (ControlMaster),
forwarding per-instance/coordination sockets over the SSH channel. v1 implements only
the local Unix-socket path but defines the protocol and socket-discovery layout so the
SSH transport can be layered on without redesign.

**Rationale:** Reuses OS-level trust (no bespoke crypto/auth surface in v1), matches the
operator's stated preference for SSH multiplexing + named sockets, and keeps remote
access leveraging tooling operators already trust.

---

## D5 — VT engine: backend abstraction; pure-Rust default, libghostty-vt opt-in
**Status:** author-chosen (flagged to operator — see note)

**Options considered:** (a) depend directly on libghostty-vt's C ABI for v1; (b) a
`VtBackend` trait with a mature pure-Rust default backend and libghostty-vt as an
opt-in backend behind a Cargo feature flag.

**Decision:** (b). Define an internal `VtBackend` trait (`feed_bytes`, `resize`,
`snapshot` → neutral serializable grid + cursor, and **expose terminal mode flags** —
cursor-key/keypad/mouse/bracketed-paste — for host-side input encoding). Ship v1 on a
pure-Rust backend with `alacritty_terminal` as a default — **SUPERSEDED by D29: the operator chose
`libghostty-vt` as the v1 default; `alacritty_terminal`/`vt100` are now fallback/test backends behind the
same trait.** (Original D5 text retained below for rationale on the trait/abstraction.) (truecolor, wide/grapheme
cells, scroll regions, reflow, and `TermMode` mode introspection); `vt100` remains a
lighter alternative/test backend. Where a chosen backend cannot expose a needed mode
flag, a small **side mode-tracker** parses the output byte stream for the relevant
SET/RESET sequences. Keep `libghostty-vt` as an opt-in backend behind a
`--features ghostty-vt` flag, pinned to a specific Ghostty commit and gated in CI, to be
promoted to default once a stable tagged C ABI ships.

*(Revised in review round 2: the default moved from `vt100` to `alacritty_terminal`
because two independent reviewers flagged vt100's weaker truecolor/wide-grapheme fidelity
on Claude's alt-screen TUI and its incomplete terminal-mode introspection for the
host-side input encoder (D13). The trait seam keeps the swap cheap.)*

**Rationale:** Research confirmed libghostty-vt is real and architecturally ideal (a
zero-dependency VT parser + grid model that does *not* own a PTY) but is **public alpha
with an explicitly unstable C ABI and a Zig 0.15.x build-time toolchain requirement**,
which would make v1 build/CI fragile and couple the schedule to an upstream that may
break between commits. The abstraction keeps the project faithful to the operator's
stated intent (each instance owns a real terminal grid; eventual libghostty-vt support)
while removing the bleeding-edge dependency from the critical path. The wire format is
modeled on crawmux's own neutral cell struct so it is stable regardless of backend.

> **NOTE TO OPERATOR:** You explicitly named `libghostty-vt` in the description. This
> decision does **not** drop it — it sequences it behind a stable abstraction so v1 is
> shippable on a stable engine, with libghostty-vt as the intended eventual default. If
> you would rather hard-commit to libghostty-vt for v1 (accepting the Zig build
> dependency and ABI churn), say so and I will revise D5 and the spec.

---

## D6 — Three roles with explicit names: Coordinator, Session Host, Viewer
**Status:** author-chosen

**Decision:** The description's "coordination server / a client / operator client" map to
three clearly named roles to avoid the overloaded word "client":
- **Coordinator** — the registry/hub; tracks all instances (host, connect info, name,
  description, status, history). The description's "coordination server."
- **Session Host** ("host") — the per-instance daemon the description calls "a client":
  spawns the target program in a PTY, maintains the authoritative VT grid, reports to the
  Coordinator, and serves Viewers. One Session Host process per instance.
- **Viewer** — the operator-facing app (TUI in v1): a **dashboard view** (data from the
  Coordinator) plus an **attached session view** (live terminal from a Session Host). The
  description's "operator client" + "viewers" are unified here as one app with two views.

**Rationale:** Removes ambiguity; "Session Host" is a server to Viewers but a client to
the Coordinator, so "client" alone is confusing.

---

## D7 — Server-holds-grid model (authoritative VT state in the Session Host)
**Status:** author-chosen

**Decision:** Each Session Host parses the program's PTY output into an authoritative
terminal grid (via the VtBackend) and sends Viewers a full screen **snapshot on attach**
plus **incremental deltas** thereafter. Viewers are not dumb byte relays.

**Rationale:** This is the proven tmux/Zellij/WezTerm model: attaching/reattaching Viewers
get an instant, correct repaint and resize works, versus the dtach/abduco dumb-relay model
that forces a Ctrl-L full redraw and cannot reconstruct state. Directly serves the
"swap between instances quickly" goal.

---

## D8 — Wire protocol: length-delimited frames, binary (postcard) default, JSON debug
**Status:** author-chosen

**Decision:** All three channels use `tokio-util` `LengthDelimitedCodec` (u32 length
prefix) over the transport. Payloads are a versioned `serde` message enum encoded with
**postcard** (compact, stable, `no_std`-friendly) by default; a `--debug-protocol` mode
swaps in `serde_json` for human inspection. Every connection begins with a handshake
carrying a magic value + protocol version; mismatches are rejected with a clear error.

**Rationale:** Binary keeps the streaming cell-delta path small; JSON debug mode preserves
inspectability; explicit versioning avoids silent protocol drift across components.

---

## D9 — Socket & file layout under XDG_RUNTIME_DIR (v2 SSH-ready)
**Status:** author-chosen

**Decision:** All per-instance and coordinator sockets live at stable, user-private,
path-discoverable locations under `${XDG_RUNTIME_DIR:-/run/user/$(id -u)}/crawmux/`
(dir mode 0700; sockets owner-only). Names use short ids to stay under the ~108-byte
AF_UNIX path limit. v1 implements only the local Unix-socket path, but the layout is
fixed now so the v2 SSH transport (ControlMaster multiplexing + `direct-streamlocal`
forwarding of these exact socket paths) layers on without redesign.

**Rationale:** Research showed this single constraint is what makes v2 remote attach
trivial; baking it into v1 costs nothing and prevents a later rework.

---

## D10 — Status model: Claude Code hooks authoritative; env-gated hook bundle
**Status:** author-chosen

**Decision:** Status is a state machine (STARTING / WORKING / WAITING_INPUT / IDLE /
EXITED / UNKNOWN) driven by Claude Code hook events. *(Mapping superseded by D19/§8.2 —
the original coarse `Notification → WAITING_INPUT` shown below is replaced by a
subtype-keyed adapter: `Notification(permission_prompt)`→WAITING_INPUT,
`Notification(idle_prompt)`→refresh-activity-only, `Stop` is the authoritative IDLE source.
§8.2 is authoritative.)* Original coarse mapping:
UserPromptSubmit·PreToolUse·PostToolUse → WORKING; Notification → WAITING_INPUT (carry the
message text); Stop → IDLE; SessionStart → STARTING/IDLE; SessionEnd/PTY-EOF → EXITED.
Hooks are delivered by a crawmux hook bundle whose command (`crawmux hook-report`) is a
**no-op unless `CRAWMUX_STATUS_SOCK` is set** in the environment; the Session Host sets
that env var (plus `CRAWMUX_INSTANCE_ID`) only for the program it launches, and launches
Claude with a known `--session-id` UUID for correlation. Non-Claude programs get coarse
**UNKNOWN-while-alive / EXITED** plus operator-set manual status (the closed enum has no
RUNNING state; see §8.1). *(Revised round 2: primary install is now per-invocation hook
injection — verified to merge with, not replace, user hooks — with the env-gated global
bundle as the fallback; status hooks are `async` so they never block the Claude turn.)*

**Rationale:** Hooks are the authoritative, non-fragile status source (PTY-scraping is
brittle and explicitly deferred). The env-gated bundle activates only for crawmux-launched
sessions, so it can be installed once in user settings without affecting normal Claude use.
Known gaps (no "human is typing" event; idle Notification only after ~60s; permission
Notification may not fire in auto-approve modes) are accepted and documented.

---

## D11 — Coordinator persistence: embedded SQLite for registry, notes, history
**Status:** author-chosen

**Decision:** The Coordinator keeps authoritative live state in memory and persists
instance metadata (name, description, operator notes), and a status-event history to an
embedded SQLite database (`rusqlite`). Instances re-register on Coordinator restart.

**Rationale:** The description's core goal includes helping the operator **"remember what
they are doing"** — that requires durable descriptions/notes/history, not just live state.
SQLite is a single-file, dependency-light fit and survives Coordinator restarts.

---

## D12 — Single binary with subcommands; Coordinator auto-starts on demand
**Status:** author-chosen

**Decision:** One `crawmux` binary with subcommands: `serve` (Coordinator), `run <cmd>`
(start an instance and attach), `attach <name|id>`, `ls`, `ui` (dashboard TUI),
`hook-report` (internal status reporter), `init` (install hook bundle). If no Coordinator
is running when `run` is invoked, one is auto-started (configurable), mirroring tmux's
auto-server behavior.

**Rationale:** A single multi-call binary (git/cargo/tmux style) simplifies distribution
and discovery; auto-start removes a manual setup step for the common case.

---

## D13 — Input is sent as semantic events; the Session Host encodes to PTY bytes
**Status:** author-chosen (from review: Codex H1, internal COMP-5)

**Decision:** Viewers send **semantic input events** (key + modifiers, mouse, paste) to the
Session Host; the Host's InputEncoder converts them to the correct VT byte sequences using the
**current terminal mode state** held by its VtBackend (cursor-key/keypad/mouse-tracking/
bracketed-paste/etc.), then writes them to the PTY. Viewers do **not** encode bytes.

**Rationale:** Correct key/mouse encoding depends on terminal modes the *program* sets via its
output; those modes live in the Host's VT state, not the Viewer. A Viewer encoding bytes blind to
the active modes would mis-send arrows, keypad, mouse, and paste. This matches WezTerm-mux/Zellij.
The detach chord is intercepted at the Viewer's event layer before forwarding, so the Viewer is
not a transparent relay (consistent with D7).

---

## D14 — instance_id: 8-char Crockford base32 from a CSPRNG; no reuse of dead ids
**Status:** author-chosen (from review: internal COMP-1)

**Decision:** `instance_id` = 8 characters, Crockford base32 (unambiguous alphabet), sampled from a
CSPRNG. On collision with any **live or persisted** id, resample (bounded retries). Persisted ids
of dead instances are **not** reused, so SQLite history/notes never bleed across unrelated sessions.

**Rationale:** The id is load-bearing in three subsystems (AF_UNIX path length, SQLite PK across
restarts, hook correlation). A short fixed scheme keeps the absolute socket path well under the
~108-byte AF_UNIX limit (≈ runtime-root ≤50 + "/crawmux/" + 8 + ".status.sock" ≈ 79 bytes) while
CSPRNG + collision-resample + no-reuse avoids the silent merge-of-unrelated-sessions bug.

---

## D15 — Liveness: persistent host↔coordinator connection + heartbeat half-open detector + restart grace
**Status:** author-chosen (from review: internal COMP-4)

**Decision:** The host↔coordinator control connection is persistent. A clean socket EOF =
deregister. A `Heartbeat` every **5 s** (config) acts as a half-open detector; the Coordinator
sets **`liveness = stale`** (a field separate from `status`, never overwriting it — see D25) after
**3 missed** heartbeats (~15 s). A Coordinator restart
does **not** imply instance death: hosts reconnect with backoff and re-register, and the
Coordinator applies a **10 s restart grace window** before showing previously-persisted instances
as stale. All intervals are config-overridable.

**Rationale:** Resolves the ambiguity between "socket state" and "missed heartbeats" as liveness
signals and the coordinator-restart-drops-connection case; gives implementers one consistent
failure detector instead of two incompatible ones.

---

## D16 — EXITED lifecycle: keep visible & read-only-attachable until dismissed (or optional linger timeout)
**Status:** author-chosen (from review: internal COMP-8)

**Decision:** On child exit the Host transitions to `EXITED`, keeps the final grid and instance
socket alive (**read-only attachable** so the operator can read final output), and reports
`EXITED` + exit code. The Coordinator keeps the row on the dashboard until the operator dismisses
it (`Dismiss` → `FinalizeExited` for an already-EXITED row; `crawmux kill`/`Terminate` is the
separate action that *ends a still-running* instance) or a configurable **linger timeout** elapses
(default: keep until dismissed). On dismissal/timeout the Host deregisters, unlinks its
sockets/descriptor, and exits; the Coordinator emits `InstanceRemoved`.

**Rationale:** Makes EXITED a defined, user-visible, reviewable state with deterministic socket
cleanup and `InstanceRemoved` timing, instead of the prior "(per policy)" placeholder.

---

## D17 — Metadata precedence: operator edits win; Register only seeds first-seen instances
**Status:** author-chosen (from review: internal COMP-6)

**Decision:** Operator edits (`SetName`/`SetDescription`/`SetNote`) are authoritative and persisted.
On host (re-)register, the Coordinator uses the Register's `name`/`description` **only to seed a
first-seen instance**; for an instance with persisted operator metadata, the persisted value wins
and is pushed back to the host via `ApplyMetadata`. Launch-time `--name`/`--description` provide
the first-seen seed.

**Rationale:** Prevents the data-loss case where a host restart re-registers with the launch-time
name and clobbers an operator rename. Ties to G11 (durable operator memory).

---

## D18 — Coordinator auto-start election via exclusive lock + atomic socket bind
**Status:** author-chosen (from review: internal COMP-2)

**Decision:** When no Coordinator is reachable, an auto-starting `run`/`ui` acquires an exclusive
non-blocking `flock` on `coord.lock`. The lock winner unlinks any stale `coord.sock`, binds a temp
socket and atomically `rename()`s it over `coord.sock`, listens, then records its pid in the lock
file as a readiness signal. Losers and plain clients **poll-connect** to `coord.sock` with bounded
backoff until ready or timeout. A stale lock whose recorded pid is dead is reclaimable.

**Rationale:** Closes the TOCTOU where two concurrent `run`s each start a Coordinator; gives a
single, race-free election + readiness protocol and an atomic (gap-free) socket bind.

---

## D19 — Status from a versioned, subtype-aware, forward-compatible hook adapter
**Status:** author-chosen (from review: Codex H2, internal FEAS-3)

**Decision:** The hook→state mapping is a **versioned, data-driven adapter** keyed by hook event
name + subtype. It maps (verified events): UserPromptSubmit/PreToolUse/PostToolUse→WORKING;
`PermissionRequest` and `Notification(permission_prompt)`→WAITING_INPUT (detail = tool/permission
text); `PermissionDenied`→**no status change + `attention_reason = denied`** (revised in D28/§8.2 — the
model may continue/retry, so it is *not* WAITING_INPUT); `Notification(idle_prompt)`
→**refresh `last_activity_at` only, NOT a state transition** (`Stop` is the authoritative IDLE
source; the idle nudge may be suppressed by version/presence-detection); Stop→IDLE;
SessionStart→STARTING/IDLE; SessionEnd→advisory (PTY-EOF/reap is the authoritative EXITED);
SubagentStop→no top-level change. Unknown/future events are logged with no state change. The exact
event/subtype set is **verified against the installed Claude version at implementation time**.
*(Erratum, round 4: an earlier draft mapped `idle_prompt`→IDLE; the spec body §8.2 is authoritative
— `idle_prompt` refreshes activity only, `Stop` drives IDLE.)*

**Rationale:** The prior blanket `Notification→WAITING_INPUT` was too coarse and its "permission
events don't fire in auto mode" caveat was factually wrong — `PermissionRequest`/`PermissionDenied`
are first-class events, and this operator runs permissions `defaultMode: auto`, making
`PermissionDenied` the common attention signal. A data-driven adapter is the stable seam for hook
contract evolution (R2).

---

## D20 — Default VtBackend is `alacritty_terminal`; fidelity is still validated against a real Claude capture
**Status:** author-chosen (from review rounds 1–2: internal FEAS-7/FEAS-5, Codex H2)

**Decision:** *(SUPERSEDED by D29 — the v1 default is now `libghostty-vt`; the fidelity gate below still
applies, run against libghostty-vt, with `alacritty_terminal` as the cross-check/fallback.)*
`alacritty_terminal` is the v1 **default** backend (see D5 for why the default moved
from vt100). Regardless of backend, milestone 1 (§19) must capture a real Claude Code interactive
PTY byte stream and assert the produced neutral grid against a known-good reference, and assert the
backend exposes the mode flags the InputEncoder needs (or that the side mode-tracker supplies them).
`vt100` is the lighter alternative/test backend; `libghostty-vt` remains the eventual default (D5).

**Rationale:** The whole snapshot/delta value proposition is only as good as the grid the backend
produces, and host-side input encoding (D13) needs reliable terminal-mode introspection;
`alacritty_terminal` provides both (truecolor, wide cells, scroll regions, `TermMode`). The
`VtBackend` trait still makes any future swap cheap, and the capture gate guards fidelity.

---

## D21 — Untrusted text is sanitized before display; session content is never logged
**Status:** author-chosen (from review: internal SEC-5)

**Decision:** All program/hook-sourced strings shown in the TUI (terminal title, `status_detail`,
names/notes) are sanitized to printable text (control/escape bytes stripped or escaped) before
rendering, and length-capped before persistence. Log files are mode 0600; the optional debug
socket lives under the same 0700 runtime dir with the same peer-credential check. Raw PTY output,
typed input bytes, and snapshot cell contents are **never** logged (even at trace), and
`--debug-protocol` redacts the payloads of `Input`/`ScreenSnapshot`/`ScreenDelta` frames.

**Rationale:** crawmux coordinates Claude sessions whose terminal content can contain secrets
(pasted keys/tokens) and whose metadata strings are program-controlled; without sanitization the
dashboard is a terminal-injection surface and debug logging could persist secrets to disk.

---

## D22 — Default detach chord `Ctrl-a d`; safe atomic socket (re)bind; strict runtime-dir validation
**Status:** author-chosen (from review: Codex M2/M4, internal SEC-1/SEC-6, COMP-5)

**Decision:** The controller Viewer's default detach chord is a tmux-style prefix `Ctrl-a` then
`d` (configurable), intercepted at the Viewer's event layer. Sockets are (re)bound via
bind-temp-then-atomic-`rename` (no unlink/bind gap); descriptor files are created
`O_CREAT|O_EXCL|O_NOFOLLOW` mode 0600. Before binding anything, crawmux validates the resolved
runtime root (owner == geteuid, no group/other write, real directory via O_NOFOLLOW) and, when
`XDG_RUNTIME_DIR` is unset, prefers a private `~/.local/state/crawmux/run` (0700) rather than
silently using `/run/user/$uid`. Peer-credential checks fail **closed**.

**Rationale:** Folds several review-driven hardening items into one decision: a concrete detach UX,
a gap-free bind to prevent same-uid path-hijack races at the *boundary*, and explicit, normative
runtime-dir/peer-cred validation so the filesystem-permission trust model is actually enforced.

---

## D23 — Round-2 protocol, lifecycle & hardening refinements (consolidated)
**Status:** author-chosen (from review round 2: Codex H1/M1–M5, internal COMP-A1/A2/A7, CONS-3, SEC-A2)

A consolidated set of refinements applied in spec revision 3:

- **Daemonize before spawning the child.** `crawmux run` forks/detaches the Session Host **first**,
  and the daemon then binds sockets and spawns the PTY child **inside its own session**, so the
  child is correctly in the daemon's session/process group and the descriptor records the right
  pids. (Codex H1.)
- **Single handshake.** Every connection-oriented channel opens with one `Hello { magic, channel,
  protocol_version }` (fixed **postcard** encoding regardless of `--debug-protocol`, so the receiver
  can always decode it) / `HelloAck { ok, protocol_version }`; the `channel` field selects the
  participant/channel (there is no separate `Hello.role` — `Attach.role` carries controller/observer
  on VIEWER_HOST). `Register`/`Subscribe`/`Attach` no longer duplicate version/channel fields.
  Protocol versions are tracked **per channel** so a viewer/coordinator bump
  need not invalidate live host↔coordinator links; v1 requires exact match per channel and
  documents that upgrades may require draining sessions. (Codex M4, internal FEAS-7.)
- **Explicit termination.** A `Terminate { instance_id, grace_ms, force? }` control message (and
  `FinalizeExited`) back `crawmux kill`/`Dismiss`; teardown signals the child's **process group**
  with SIGTERM → grace → SIGKILL, `wait()`s with a timeout, and reaps the group. (Codex M3,
  internal COMP-A7/FEAS-6.)
- **`host_id` composite key.** The registry and SQLite key instances by `(host_id, instance_id)`
  from v1, so the v2 multi-host aggregation needs no schema migration. (Codex M5, internal COMP-A8.)
  *(Refined in round-8/D28: `host_id` is a **stable persisted `host_uuid`** — see §10 — not the FQDN;
  the hostname/`host_label` is display metadata only, so a hostname change can't strand persisted history.)*
- **Backend-neutral `InputEvent`.** The viewer→host `Input` payload is a crawmux-owned
  `InputEvent` enum (`Key { code, mods, kind }`, `Paste { text }`, deferred `Mouse`), not
  re-exported crossterm types, keeping the wire format TUI/backend-independent. (Internal COMP-A2.)
- **Dashboard interaction model.** v1 fixes a default (config-overridable) dashboard keymap
  (navigate, attach, steal-attach, edit name/description/note, dismiss, quit) and states that
  `run`/`attach` detach exits the viewer process (instance keeps running) while `ui` detach returns
  to the dashboard. (Internal COMP-A1.)
- **Descriptor records `host_pid` + `child_pid` (+ start-times)** so the orphan-reap logic in §4.5
  can actually identify and terminate a re-parented child. (Internal CONS-3.)
- **File modes:** the SQLite DB is mode 0600 and `${XDG_STATE_HOME}/crawmux` /
  `${XDG_CONFIG_HOME}/crawmux` are 0700, with a startup check that refuses group/other access —
  closing the one durable-artifact gap in the otherwise-strict permission model. (Internal SEC-A2.)
- **`idle_prompt` refreshes activity only** (it does **not** drive a state transition; `Stop` is the
  authoritative IDLE source — see the D19 erratum). WAITING_INPUT is reserved for permission-style
  blocking signals. An instance the operator is currently **attached to as controller** is not
  highlighted as needing attention. (Codex M2, internal FEAS-3/CONS-1.)

**Rationale:** Each item closes a concrete review-verified medium/low gap while staying within the
settled v1 scope and trust model; together they make the protocol, lifecycle, and on-disk model
implementable without guessing and consistent across sections.

---

## D24 — Round-3 correctness, protocol-channel & lifecycle refinements (consolidated)
**Status:** author-chosen (from review round 3: Codex H1–H3/M1–M5/L1, internal COMP-2/COMP-9, CONS-1–4, SEC-L1/L4)

Applied in spec revision 4:

- **Correct PTY process model.** The Session Host daemon owns the PTY **master**; the spawned
  child is made its **own session/process-group leader** (`setsid` + the PTY slave as controlling
  terminal), so the child is **not** in the daemon's process group. The descriptor records
  `child_pid` + `child_pgid`; teardown (`Terminate`/kill) signals only the **child's** process group
  (SIGTERM → grace → SIGKILL). (Codex H1.)
- **Auto-started Coordinator is a detached daemon.** When `run`/`ui` wins the auto-start election it
  spawns an **independent, double-forked `crawmux serve`** whose lifetime is decoupled from the
  launching client (quitting a `ui`/`run` never tears down the Coordinator), then poll-connects like
  a loser. Shutdown is config-driven (default: never auto-shutdown). (Internal COMP-2.)
- **Status-socket channel is specified (new §9.4).** The `hook-report`→StatusEngine link is a fourth
  wire channel: one connection per event, **connect-write-close, no `Hello`, no ack** (so the tight
  ≤250 ms fire-and-forget deadline holds), carrying a length-delimited `HookEvent { instance_id,
  event_name, subtype?, detail?, ts }`. PTY-EOF/`wait()` reap is the **authoritative** `EXITED`
  source; a `SessionEnd` hook is advisory/idempotent. (Codex H2, internal COMP-9/FEAS-3.)
- **No secrets in the default schema.** `last_status_detail` is **removed** from the default
  `instances` schema (live detail is in-memory only; opt-in persistence is a nullable column,
  length-capped). The dashboard carries a redaction-aware status summary, not full secret-bearing
  detail. (Codex H3, internal SEC-L6.)
- **`host_id` in all instance-addressing.** Viewer→Coordinator actions (`SetName`/`SetDescription`/
  `SetNote`/`SetManualLabel`/`Kill`/`Dismiss`) and `InstanceRemoved` carry `(host_id, instance_id)`;
  `<name|id>` resolution returns a composite target and a reserved `host_id:name` selector. (Codex
  M2, internal COMP-11.)
- **Color normalized for the wire.** `Color` is `Rgb(r,g,b) | Default`; the host resolves palette
  indices to RGB via the active palette and emits `Default` for terminal-default fg/bg, so snapshots
  carry no palette dependency. (Codex M4.)
- **Input-encoding matrix + paste framing.** §7.5 gives a normative encoding matrix (normal vs
  application-cursor/keypad, bracketed paste, modified keys, unsupported modifiers); v1 encodes
  `press` (treats `repeat` as press, **drops** `release` since no kitty/modifyOtherKeys negotiation),
  best-effort-or-drops `super`. Large pastes use `PasteBegin`/`PasteChunk`/`PasteEnd` so the host
  wraps one bracketed-paste stream. (Codex M5, internal COMP-5.)
- **Non-Claude manual label is real.** `SetManualLabel` message + `manual_label?` in InstanceInfo +
  a SQLite column back §8.5's operator label. (Codex L1, internal DRIFT-3.)
- **Async pinned, hardening.** Generated hooks use the plain `async: true` (never the
  conversation-injecting `asyncRewake`/`rewakeMessage`); the Claude hook-config `timeout` is in
  **seconds** (1–2 s backstop) distinct from hook-report's ~250 ms internal deadline. `crawmux init`
  refuses to write into a group/other-writable Claude settings file. (Internal FEAS-1/FEAS-2, SEC-L4.)
- **Consistency cleanups.** Per-viewer delta basis is "last-**sent**" (no ACK message); attention
  suppression for the operator's currently-controlled session is applied **viewer-side** (the viewer
  knows what it controls); `RequestNewWindow` is answered with `Denied { reason: "unsupported" }`
  (reusing the existing variant); `ResizeGrid` is removed (resize → fresh snapshot); cross-instance
  descriptor reconciliation is the Coordinator Reconciler's job (idempotent, `coord.lock`-guarded).
  (Internal CONS-1/2/3/4, COMP-1.)

**Rationale:** Each item closes a concrete round-3 review-verified gap; the PTY model, detached
Coordinator, and status-socket channel were the load-bearing corrections, the rest are protocol/
schema/UX precision that keep the spec implementable without guessing.

---

## D25 — Round-4 refinements (consolidated)
**Status:** author-chosen (from review round 4: Codex H1–H2/M1–M5, internal COMP-1/COMP-3, CONS-1, FEAS-2/3/9, SEC-R3/R4/R5)

Applied in spec revision 5:

- **Reserve `instance_id` before spawning the child (Coordinator required pre-spawn).** v1 requires a
  **reachable Coordinator before the child is spawned**: `run` ensures/auto-starts one and blocks on a
  successful `ReserveId` of `(host_id, instance_id)` **before** binding sockets/spawning the child, so
  the env-baked `CRAWMUX_INSTANCE_ID`/`CRAWMUX_STATUS_SOCK` and `--session-id` are final and **no
  post-spawn collision is possible**. If no Coordinator can be reached (autostart disabled or election
  fails), `run` **fails before spawning** rather than starting an offline host (there is no
  Coordinator-unreachable spawn path in v1). A reservation is bound to the host's control connection
  (released on EOF/abort, promoted on `Register`, bounded TTL). (Codex H1/M2, internal COMP-3/COMP-4/CONS-1.)
- **Honest process-cleanup contract.** Base guarantee = "signal the **child's process group**
  (SIGTERM→grace→SIGKILL) and `wait()` the **direct child**"; reaping arbitrary re-parented
  *descendants* is **best-effort** (PTY-master close does not guarantee all descendants exit), with
  optional Linux `PR_SET_CHILD_SUBREAPER`/cgroup escalation noted. The Coordinator's Reconciler also
  runs **periodically**, not only at startup. (Codex H2, internal FEAS-9.)
- **`ProgramKind::Claude` launch grammar.** crawmux mutates argv only for a recognized `claude`
  program (inserting `--session-id`/generated `--settings` before the prompt/positional args); for
  **generic** programs everything after `--` is passed verbatim, unmutated. (Codex M1, internal COMP-6.)
- **`liveness` + `attention_reason` on the wire.** `InstanceInfo` gains `liveness: live|stale` and
  `attention_reason?` (`permission`, `idle`, `error`, `denied`, `exited`, `stalled`, `stale`, `degraded`
  — extended in D27/§8.4) so the Coordinator
  exposes the stale overlay and the WORKING-stall safeguard **without** overloading the closed status
  enum. (Codex M3.)
- **STATUS channel is fixed-codec + versioned + token-guarded.** §9.4 always uses **postcard**
  (never JSON, even under `--debug-protocol`) with a leading version byte; the Host passes a
  per-spawn `CRAWMUX_STATUS_TOKEN`, and the StatusEngine drops events lacking the live token — closing
  a codec-skew gap and an env-inheritance confused-deputy (a descendant non-crawmux Claude
  misrouting status). (Codex M4, internal FEAS-10/SEC-R5.)
- **`argv` persistence is operator-controlled.** `argv` (operator-supplied) is distinct from program/hook-
  controlled detail; a `persist-argv` config gates whether it is retained in SQLite/descriptor/registry.
  **Default flipped to OFF — see D37** (after D31 scoped G11 to name+description, argv isn't needed for the
  goal and may carry secrets, so retention is opt-in). (Codex M5/round-4, internal SEC-R2.)
- **`status_detail` display path fixed.** The full permission/notification text is visible in the
  **live attached grid** (Claude renders it on screen); the dashboard shows only the redaction-aware
  `status_summary`. The dangling "detail pane shows status_detail" claim is removed. (Internal COMP-1.)
- **Security hardening.** The runtime-dir leaf is created `mkdir(0700)` umask-independently (never
  chmod-after-create), a pre-existing path is `O_NOFOLLOW`-checked; the liveness key pairs
  `(pid, start_time)` with a **boot id** so reused pids across reboots aren't mistaken for live; the
  non-XDG fallback documents that its mode-based guarantee assumes a local filesystem (peer-cred is
  the load-bearing control). (Internal SEC-R3/R4/R1.)
- **Diagnosability.** A `claude` session with no recognized hook within the STARTING window surfaces a
  "hooks not firing — status degraded" signal; a fast non-zero child exit surfaces captured
  stderr/exit reason in the EXITED detail. (Internal FEAS-2/FEAS-7.)

**Rationale:** Each item closes a concrete round-4 review-verified gap; the id-reservation ordering,
honest reaping contract, Claude launch grammar, `liveness`/`attention_reason` wire fields, and the
STATUS codec/token guards were the load-bearing corrections.

---

## D26 — Round-5 refinements (consolidated)
**Status:** author-chosen (from review round 5: Codex H1–H2/M1–M6/L1, internal COMP-3, CONS-1/CONS-4)

Applied in spec revision 6:

- **Coordinator-before-spawn (see D25 update) + `ReserveId` lifecycle.** Reservation is bound to the
  host control connection; the contradictory unreachable-spawn path is removed. (CONS-1, COMP-4.)
- **`Hello` fixed-encoded + `role` dropped (see D23 update).** `Hello` is postcard-always with a
  `channel` field; no `Hello.role`. (Codex M1, internal CONS-4.)
- **`status_summary` is host-produced via a redaction allowlist.** The **host** derives
  `status_summary` (it alone sees raw detail, which §13 forbids shipping to the Coordinator) by mapping
  the hook event/subtype to a **fixed category label** (no instance-supplied bytes echoed), so the
  dashboard string can never leak a secret. The Coordinator derives the final `attention_reason` from
  status + liveness + a host-supplied stall hint. (Internal COMP-3.)
- **Slow-viewer writer policy.** A viewer is never dropped merely for a low frame rate, but a write
  that stalls beyond a configured per-viewer write deadline causes that viewer to be disconnected
  (it reconnects → fresh snapshot); the per-viewer last-sent baseline advances only after a successful
  write. (Codex M3.)
- **Concrete Claude integration.** A `ProgramKind::Claude` recognition rule (`argv[0]` basename ==
  `claude` or the configured claude path) + flag-collision policy (if the user already passes
  `--session-id`/`--settings`/a hook-disabling mode, crawmux does not inject and logs a
  degraded-status warning) + crawmux inserts its flags immediately after `argv[0]` (no Claude-grammar
  parsing). Hook-JSON extraction uses concrete field names (`hook_event_name`, `notification_type`,
  tool/permission fields, `session_id`), with R3 as regression coverage; `StopFailure` is confirmed
  present in Claude 2.1.185. (Codex H1/M4, internal COMP-7, FEAS-3.)
- **PTY backend contract (Codex H2 resolved; SUPERSEDED at M2 → ID9).** The Unix backend was specced to use
  `portable-pty`'s default session-leader-with-controlling-tty spawn, with a raw `nix`
  `openpty`/`fork`/`setsid`+`TIOCSCTTY` fallback if a pinned `portable-pty` proved insufficient. **The
  milestone-2 PTY spike took that fallback:** `portable-pty` 0.8.1's pre-exec is not async-signal-safe
  (`close_random_fds` allocates and closes Rust's exec-error pipe) and PATH-searches in the child, so crawmux
  ships the raw-`nix` primitive (`crawmux-host::pty`, ID9). The contract is otherwise unchanged: `child_pid`
  via `Child::id()`, `child_pgid` via `getpgid` (== pid for a session leader), teardown via `killpg`. (Codex
  H2, internal FEAS-1; ID9.)
- **Cleanups:** "captures stderr" → "captures spawn errors + a bounded initial PTY-output ring buffer"
  (PTY merges streams); AF_UNIX **path-length validation** of every derived socket path at startup;
  `run`/`attach` controller sends one **initial `Resize`** to its terminal size after `Attached`;
  observer **pan** keybindings/origin/clamping defined; detach-prefix fallback restated in
  **`InputEvent`** terms; `last_seen_seq` is advisory-only; `coord.lock` mode 0600/`O_NOFOLLOW` and the
  Reconciler confirms a target pid is `geteuid()`-owned before signaling; the NFS carve-out extends to
  durable 0600 files (warn/`statfs`); an end-to-end echo-latency budget + small-diff early-flush.
  (Codex M5/M6/L1, internal COMP-1/2/5/6/8, CONS-2/3/5/6, SEC-1/2/3/4.)

**Rationale:** Round 5 surfaced leaf-level protocol/lifecycle/security precision gaps on an otherwise
stable core; the Coordinator-before-spawn invariant, the fixed `Hello` encoding, and the host-side
redaction-allowlist for `status_summary` were the load-bearing corrections.

---

## D27 — Round-6 refinements (consolidated)
**Status:** author-chosen (from review round 6: Codex H1–H4/M1–M3, internal CONS-1, COMP-1/COMP-2)

Applied in spec revision 7:

- **VtBackend response path (new, important).** Terminal emulation must answer device queries
  (DA/DSR/cursor-position-report, etc.). `VtBackend::feed_bytes` **emits any response bytes** the VT
  engine produces, and the Session Host routes them through `PtyIo` back to the PTY master — so querying
  TUIs don't hang or mis-detect capabilities. (Codex H1.)
- **`StatusUpdate` carries no raw `detail`; the Coordinator holds no `status_detail`.** `detail?` is
  removed from the `StatusUpdate` frame and `status_detail` from the Coordinator Registry — raw hook
  detail is **strictly host-local** (visible only in the live attached grid); only the redaction-allowlist
  `status_summary?` (+ a `stall_hint?`) crosses to the Coordinator. (Codex H2, internal CONS-1.)
- **`coord.lock` is held by the Coordinator process for its lifetime.** The detached `crawmux serve`
  process itself acquires/inherits the exclusive `flock` and holds it until exit (the launcher does not
  hold it after spawning); explicit `serve` follows the same path; `--replace` is the only takeover. This
  prevents a second client from starting a split-brain Coordinator. (Codex H3.)
- **Hook de-dup via distinct `--source` args.** The per-invocation injected hook command is `hook-report
  --source injected` and the global-bundle command is `hook-report --source global`; the `global` source
  **no-ops only when `CRAWMUX_INJECTED_HOOKS` is set** (renamed/made-conditional in D28 — set only in
  per-invocation mode so global-only mode still reports) while the `injected` source always reports, so
  exactly one event is delivered even though both inherit the env. A socket-side `(instance_id, event, ts)`
  de-dup in the StatusEngine is the backstop. (Codex H4/H1, internal FEAS-3.)
- **`Hello` carries `codec`.** `Hello { magic, channel, protocol_version, codec: postcard|json-debug }`;
  `HelloAck` accepts/rejects it; both sides require exact codec agreement before any post-handshake frame.
  (Codex M1.)
- **Child terminal identity is pinned.** The PTY child env sets a known `TERM` (e.g. `xterm-256color`) +
  `COLORTERM=truecolor` matching the backend's emulated capability set, so the program emits sequences the
  VtBackend/InputEncoder support (also bounding the side mode-tracker's scope). (Codex M2.)
- **`hook-report` drains stdin before the no-op exit.** The no-op path reads-and-discards stdin under a
  small size/time cap before exiting 0, so a non-crawmux Claude session never sees broken-pipe noise.
  (Codex M3.)
- **Single carrier for title/size.** `ScreenSnapshot`/`ScreenDelta` are the **sole** carriers of `title`
  and authoritative `cols,rows`; the standalone `Title`/`Resized` host→viewer messages are removed (resize
  → fresh snapshot, per D24). (Internal COMP-1.)
- **`status_summary` grammar pinned.** The category is a **closed set** of fixed labels; an optional
  tool-name tail is **sanitized + length-capped + `[A-Za-z0-9_-]`-restricted** (the one place a sanitized
  instance-derived token may appear), reconciling the "no raw instance bytes" wording. (Internal COMP-2.)
- **Cleanups:** generated `--settings` is passed **inline** (or, if materialized, created in `$RT` mode
  0600 `O_EXCL|O_NOFOLLOW` and unlinked on teardown); `CRAWMUX_STATUS_TOKEN`/HookEvent.token added to the
  never-log list; `summary`→`status_summary?` field rename; §8.1 host sets status_summary + degraded
  stall-hint (Coordinator derives `attention_reason`); `ApplyMetadata` narrowed to name/description;
  `Subscribe` returns an initial `Dashboard` then deltas; reservation-TTL/Hello-deadline/election/
  write-deadline/stall-interval **defaults** added to §14; `Bell` viewer behavior defined; crossterm→
  InputEvent normalization note; per-channel `max_frame_length`/grid clamp for large snapshots; argv
  mutation restricted to a **bare interactive** `claude` (skip subcommands/`-p`); peer-cred gid + macOS
  R-item. (Codex M-items, internal COMP-3..8, CONS-2..5, SEC-1..3, FEAS residuals.)

**Rationale:** The VT response path was a genuine missing capability; the `detail?` removal closes a
self-introduced leak in the redaction model; `coord.lock` lifetime and the `--source` de-dup make two
correctness mechanisms actually implementable; the rest are leaf-level protocol/security precision.

---

## D28 — Round-7 fixes (consolidated)
**Status:** author-chosen (from review round 7: Codex H1–H4/M1–M3; internal review converged — all medium+ verified down to low/nit)

Applied in spec revision 8 (mostly corrections to round-6 edits + four genuine gaps):

- **De-dup marker renamed + conditional.** `CRAWMUX_INVOCATION` → `CRAWMUX_INJECTED_HOOKS=1`, set **only
  when per-invocation injection is active**; `--source global` no-ops only under that marker — so
  **global-only** install mode reports status (the round-6 marker had broken it). (Codex H1.)
- **Guarded transitions (state-precedence, NOT timestamps).** Async hooks can race and Claude provides no
  causal source timestamp, so the StatusEngine does **not** order by `HookEvent.ts` (which is stamped when
  the async reporter runs — diagnostics only). It applies **explicit state-precedence guards** (§8.2):
  `SessionStart` applies only from STARTING/UNKNOWN; a stray `Stop` never overrides a `WAITING_INPUT` or a
  newer activity event; ambiguity prefers "needs-attention"/WORKING over IDLE. *(Round-7 used a `ts`
  forward-only rule; superseded in D28-refinement/round-8 by these guards — §8.2 is authoritative.)*
  (Codex H2/H1.)
- **`exit_code` reaches the live EXITED row.** `StatusUpdate` gains `exit_code?`/`exit_reason?` (carried
  when `status = EXITED`) and `InstanceInfo` gains `exit_code?`, so a lingering EXITED dashboard row shows
  the code before final `Deregister`. (Codex H3.)
- **`coord.lock` is not `O_EXCL`.** It is a persistent reclaimable lock; opened `O_CREAT|O_NOFOLLOW` (no
  `O_EXCL`), then `fstat` + `flock` + truncate/rewrite the marker under the lock. `O_EXCL` stays for
  per-instance descriptors only. (Codex H4, fixes a round-6 edit.)
- **`PermissionDenied`/`StopFailure` are not WAITING_INPUT.** `WAITING_INPUT` is reserved for a **live**
  permission prompt; `PermissionDenied` → no status change + `attention_reason = denied` (soft); a
  `StopFailure` turn-failure → `IDLE` + `attention_reason = error`. (Codex M1.)
- **Grid caps defined.** `max_cols`/`max_rows` (default 1000×500), `max_cells`, `max_glyph_bytes` (64),
  `max_paste_bytes`, with clamp-on-over-limit, so a worst-case `ScreenSnapshot` fits the `VIEWER_HOST`
  `max_frame_length`. (Codex M2.)
- **No-op hook drains stdin to EOF** (bounded by a generous `max_hook_stdin` cap + timeout) rather than a
  small cap, so a large `PostToolUse` payload doesn't cause a Claude-side write error. (Codex M3.)
- **Cleanups:** viewer-side-VT-engine deviation gets an explicit operator sign-off note (mirroring G11);
  ReserveId resample exhaustion → bounded-then-fail; timestamp clock domains pinned (Coordinator wall
  clock for display, host monotonic `ts` for ordering); D25 `attention_reason` list extended; spec header
  bumped to revision 8. (Internal R7 DRIFT-1/COMP-3/COMP-4/CONS-6.)

**Rationale:** Codex (which does not self-verify) caught four real regressions from the round-6 surgical
edits plus four genuine gaps; the internal review's adversarial verification confirmed full convergence
(no medium+ survived). These fixes close the regressions and gaps.

---

## D29 — Operator decision (round 9 review gate): libghostty-vt IS the v1 default backend
**Status:** operator-confirmed (overrides the earlier author-chosen D5 recommendation)

**Decision:** When asked, the operator chose to **hard-commit `libghostty-vt` as the v1 default VtBackend**
(not defer it). v1 therefore accepts the `libghostty-vt` build/runtime costs: a **Zig 0.15.x build-time
toolchain**, a **pinned Ghostty commit**, and an **explicitly unstable C ABI** (gated in CI). The
`VtBackend` trait is **retained** — `alacritty_terminal` (and `vt100`) remain selectable **fallback/test
backends** behind the trait so a libghostty-vt upstream break or build problem can't fully block work, and
so CI can cross-check fidelity — but the **shipped default is libghostty-vt**.

**Rationale:** The operator named libghostty-vt specifically and wants it from the start; the abstraction
seam keeps the fallback safety net. This **reverses** D5's "pure-Rust default" recommendation; D5's
abstraction reasoning still applies, only the *default* changes. R1 (libghostty maturity) is now an
**operator-accepted** risk rather than a deferred one; milestone 1 (§19) includes the Zig build +
pinned-commit + bindgen FFI and the real-Claude fidelity gate runs against libghostty-vt.

---

## D30 — Operator decision: host holds the grid; viewers render a neutral cell model (no viewer VT engine)
**Status:** operator-confirmed (research-confirmed, round 9)

**Decision:** The operator confirmed the **host-holds-grid** model (D7) **provided** a viewer can render
terminal contents to the operator **without embedding libghostty**, including a correct redraw after
disconnect/reconnect. Research (`loop/research-viewer-rendering.md`) **confirms this with direct prior art**
— `coder/boo` is a libghostty-vt-based multiplexer that parses host-side, holds the grid, and rehydrates
viewers on attach with no viewer parsing; tmux/WezTerm/Zellij/mosh all use the same host-parses/viewer-
renders model. So: the host
(running libghostty-vt) holds the authoritative grid and ships a **neutral cell model / snapshot**; the v1
TUI viewer **renders those cells via `ratatui`+`crossterm`** with **no VT engine of its own**, and
reattach sends a **full snapshot** so the redraw is instant and correct (exactly how tmux/wezterm-mux/
Zellij/mosh reattach works, locally and over a remote link). A **future native GUI viewer** may use
libghostty's own renderer to draw the grid — that is where "viewers use libghostty to display" is most
naturally satisfied — while the v1 TUI viewer draws cells directly.

**Rationale:** This satisfies the description's viewer-side display intent and the operator's explicit
reattach-redraw requirement without a viewer VT engine, and keeps the wire format backend-independent. The
viewer-side deviation from the literal "viewer embeds libghostty" is thus **operator-confirmed**, not just
"sign-off invited".

---

## D31 — Operator decision: G11 "remember" = operator-set name + description (context-switching)
**Status:** operator-confirmed

**Decision:** The operator clarified that "remember what they are doing" means **tagging an instance with a
`name` and a `description`** to aid context-switching (e.g. name "redesign crawmux", description
"Converting the architecture to X/Y/Z"). v1 centers **name + description** as the G11 surface (the
free-form `note` is a minor optional extra). **Claude transcript/conversation recall is NOT part of v1**
(confirmed; deferred). The status-event **history** is a lightweight, optional audit aid, not the core of
"remember"; name + description are the primary deliverable.

**Rationale:** Directly per the operator's clarification; removes the "sign-off invited" ambiguity on G11
and keeps the persistence surface minimal (name/description/note durable in SQLite; heavy history is
de-emphasized).

---

## D32 — `session_id` is an enforced routing key, not a cross-check (Codex spec review)
**Status:** chosen (closes a real confused-deputy)

**Decision:** The StatusEngine **drops** any hook event whose JSON `session_id` ≠ the instance's expected
Claude session UUID (§8.6). The host **always injects a fresh `--session-id <uuid>`** for a recognized
top-level Claude with hook status enabled (records it as expected), exports `CRAWMUX_STATUS_*` **only** to
that Claude. `--session-id` injection is **independent of hook-delivery mode** (a crawmux-launched session
is enforced whether hooks come via `--settings` **or** the global bundle); it **degrades** hook status
(`hooks-degraded` = `UNKNOWN` + reliable host-reaped EXITED, not trusted hook states — Codex r8) **only when
injection was skipped** (the §4.4 skip path: `--resume`/`--continue`/operator-supplied id/non-recognized
launch) — NOT merely because the global bundle is the delivery path. **Why:** a *nested* Claude inherits the
same socket/`INSTANCE_ID`/`STATUS_TOKEN`, so the token alone matches and would misattribute the child's
hooks to the parent — a non-malicious correctness bug, not just
same-uid spoofing. Each Claude has its own `session_id`, so enforcing the match rejects the nested session.

## D33 — Grid caps lowered to 400×160 + derived `max_frame_length` + reject unsafe configs (Codex)
**Status:** chosen

**Decision:** Default grid caps are **400×160 / `max_cells` 64 000** (not 1000×500, whose ~32 MB worst-case
frame breaks the §17 interactivity/memory claims). `max_frame_length` is **derived** from the caps (not
hand-set), there is a hard **frame ceiling** (default 16 MiB), and configs whose derived worst-case frame
exceeds it are **rejected at startup**. A §18 max-grid multi-viewer stress test guards the budget.

## D34 — Deltas use render-state dirty-row tracking; `grid_ref` is snapshot-only (Codex)
**Status:** chosen (per Ghostty's own API guidance)

**Decision:** Ghostty's headers say `grid_ref` is **not** for per-frame render loops and point renderers at
render-state dirty tracking (`vt/render.h`). So `VtBackend` exposes a dirty-row/render-state accessor that
the §7.4 per-viewer delta loop uses, reserving full-grid `grid_ref` traversal for snapshots. Milestone 1
audits symbols (a)/(c)/(d) and runs benchmark gates before libghostty-vt is accepted as default. **A miss is
a HARD v1 release blocker escalated to the operator (NOT a clean alacritty ship)** — reconciled with §7.2/
§20 R1: `alacritty_terminal` is dev/test/degraded-preview only; an alacritty-backed build is "G2 not met".

## D35 — `Stop`/`StopFailure` clears a resolved `WAITING_INPUT`; `pending_permission` re-raise (Codex)
**Status:** chosen (fixes a stuck-urgent bug)

**Decision:** A *manual* permission-dialog denial or a `deny` rule fires **no** `PermissionDenied` hook
(that hook is auto-mode-only), so `Stop` is often the only signal that a prompt was resolved. The earlier
guard ("ignore `Stop` while `WAITING_INPUT`") would strand the session as falsely-urgent forever, so `Stop`/
`StopFailure` now **clears** `WAITING_INPUT`→`IDLE`. A per-instance `pending_permission` flag lets a
*subsequent* `permission_prompt` **re-raise** `WAITING_INPUT`, defeating a genuinely stale out-of-order Stop.

## D36 — Effective default colors (OSC 10/11/12) carried on the wire (Codex)
**Status:** chosen

**Decision:** Because a program can change the terminal default fg/bg/cursor color via `OSC 10/11/12`, every
`ScreenSnapshot` carries the effective `default_fg`/`default_bg`/`cursor_color` as concrete `Rgb` (a
`ScreenDelta` carries them only on change). Otherwise viewers mapping `Default` to *their own* terminal
default would mis-render the program's chosen defaults.

---

## D37 — `persist-argv` defaults to OFF (Codex round-4; reconsidered after D31)
**Status:** chosen (reverses the earlier default-on)

**Decision:** `persist-argv` now defaults **off** — the durable `argv_repr` stores only `program_basename`
+ `argc` unless the operator opts in. **Why:** D31 scopes G11 to name+description (argv is **not** needed
for it), and command-line args / initial prompts can carry secrets, so default-on retention is both
unnecessary for the goal and a needless secret-on-disk risk. (Distinct from the never-log rule: argv values
are never in logs/debug/diag regardless; `persist-argv` controls only SQLite/descriptor/registry retention.)

## D38 — `Hello` is a fixed-layout manual byte prelude; `HelloAck` carries rejection diagnostics (Codex)
**Status:** chosen

**Decision:** The per-channel `Hello` handshake is a **manually-encoded immutable byte header** (magic /
channel_id / proto_major+minor / codec_id / flags), **not** a postcard/serde struct — because postcard is
not self-describing, so a future incompatible `Hello` shape must still decode enough to report a version
mismatch. After the prelude validates, a postcard-stable `HelloAck { ok, error_code?, peer_role,
peer_proto_major/minor, peer_pid, live_instance_count?, message? }` lets a rejection carry actionable peer
diagnostics instead of an opaque close. Match is exact on `codec` + `proto_major`.

## D39 — `host_id` is machine-fingerprint-bound; Coordinator owns displayed timestamps (Codex)
**Status:** chosen

**Decision:** (a) The persisted `host_uuid` stores a **machine fingerprint** (`/etc/machine-id`/`gethostid`,
hashed) beside it; on load from a different machine (NFS/cloned home) the host **regenerates** the UUID so
two physical machines can't collide on `(host_id, instance_id)` (important for the v2 key). (b) The
**Coordinator's wall clock** stamps all displayed/ordered timestamps (`first_seen`/`last_seen`/history `ts`);
host-authored `Register.started_at`/`StatusUpdate.activity_at` are **diagnostics-only**, never displayed —
so a skewed host clock (or v2 multi-host) can't corrupt the dashboard time view.

## D40 — v1 scalability acceptance target: ≥50 concurrent sessions (Codex)
**Status:** chosen

**Decision:** The core "many sessions" goal gets a concrete v1 acceptance target — **≥50 concurrent active
Claude sessions** within a bounded per-instance budget (~<30 MB RSS, small constant FD count, near-zero idle
CPU) with one dashboard + one attached viewer, asserted by a §18 N-session stress test. Higher counts are a
tuning concern, not a v1 gate.

## D41 — `Stop` is provisional (`PENDING_IDLE` + settle window); `Elicitation` → `WAITING_INPUT` (Codex r5)
**Status:** chosen

**Decision:** Because crawmux's hooks are **async observers that cannot control outcomes** (a blocking `Stop`
hook elsewhere may force Claude to continue; events race), `Stop`/`StopFailure` moves to a **provisional
internal `PENDING_IDLE`**, not a hard IDLE. **Wire projection (refined, Codex r8): during the settle window
the wire state is `WORKING`** — a `Stop` from `WAITING_INPUT` immediately drops the urgency to this
non-urgent provisional `WORKING` (NOT kept urgent), a `Stop` from `WORKING` stays `WORKING`; the `IDLE`
emit is **withheld** until the window elapses quietly. Within the **settle window** (§14, ~1.5 s) any
activity reopens `WORKING`/`WAITING_INPUT` (defeats a *premature* Stop sticking as false-IDLE). **After
settling, NO turn-id-less "ignore stale activity" heuristic** (unsound without a causal turn id, Codex r7):
a post-settle activity event prefers `WORKING`; the WORKING-stall timer is the backstop. Also,
**`Elicitation`** (an MCP server requesting mid-task user input) maps to `WAITING_INPUT` (`awaiting-
elicitation[:server]`), broadening G7's "waiting for user input" beyond permission prompts.

## D42 — Hooks are exec-form; `init --check` records a content hash; `HelloAck` is always-postcard (Codex r5)
**Status:** chosen

**Decision:** (a) Generated hook config is **exec form** (`{type:command, command:<abs>, args:[...],
async:true, timeout:2}`) — never shell-form, so a binary path with spaces / shell metacharacters can't break
or be re-tokenized in a trusted hook path. (b) `crawmux init` records the installed command **+ a content
hash** of the crawmux binary so **`init --check` detects drift/replacement**. (c) The `HelloAck` is
**always postcard-encoded** regardless of the requested `codec` (so a peer can always decode a rejection —
even one rejecting `codec_id`); the requested codec applies only to post-`HelloAck` frames.

## (further decisions appended below as the spec/impl guide evolve)
