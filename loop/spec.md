# crawmux — Design Specification

**Status:** Review-converged — pending operator user-review gate. Driven through 7 Codex + 7 internal
adversarial review rounds (plus ~14 earlier internal rounds); decisions D1–D42; operator decisions
D29–D31 incorporated. Residual reviewer findings are narrow polish/long-tail (see `spec-concerns-rejected.md`
RC-3/RC-4).
**Version target:** v1 (local, single-host, TUI)
**Source of truth for goals:** `loop/description`
**Decisions log:** `loop/spec-decisions.md` · **Rejected concerns:** `loop/spec-concerns-rejected.md`

---

## 1. Overview

crawmux is a **client–server terminal session coordinator** built for one job: running
**many Claude Code processes** (and, generically, any terminal program) and making it easy
for a single operator to **control, interact with, and remember what each one is doing**.

Unlike a conventional terminal multiplexer (tmux/screen), the primary use case is **not**
tiling many panes in one window. It is **coordinating many independent sessions** —
potentially spread across multiple hosts and operating systems — through a central
directory that shows, at a glance, every session's name, description, and status, so the
operator can instantly find sessions that **need attention** and jump into any of them.

Each session runs in a detached, "tmux-like" background environment: the program keeps
running whether or not anyone is watching it, and lightweight viewers attach and detach at
will. Status tracking is **tightly integrated with Claude Code** via its hook system, so a
session is reported as **working**, **waiting for input**, or **done** without fragile
screen-scraping.

Any program runs in the PTY (the default is `claude`); full status fidelity is
Claude-specific, with non-Claude programs reported as `UNKNOWN`/`EXITED` plus an optional
operator-set label. This generic capability falls out of the PTY model at no extra build cost.

This document specifies the **v1** design: local, single-host, with a terminal (TUI)
viewer. The architecture is explicitly shaped so that the deferred capabilities
(remote/multi-host over SSH, native GUI viewers, spawn-a-window-in-context) can be added
later **without redesign**. See §19 for phasing.

### 1.1 Goals (traceable to `loop/description`)

| # | Goal (from description) | Where addressed |
|---|--------------------------|-----------------|
| G1 | Run a program (default `claude`) in a background, detached, tmux-like environment | §4 Session Host, §11 Lifecycle |
| G2 | Use a real VT/terminal engine to maintain session screen state (the description names "libghostty-vt" in the **client** "to run the program", and "libghostty ... to display the session" in the **viewer**) | §7 VtBackend. **Client side (= the description's "a client" = our Session Host, D6): faithful** — the **host runs `libghostty-vt`** (v1 default, operator-confirmed D29) to hold the authoritative grid (**gated on the §7.2 milestone-1 C-ABI audit — libghostty-vt working is a hard v1 release gate, §20 R1**). **Viewer side (operator-confirmed, D30):** the viewer renders the host's neutral cell model via ratatui — no viewer VT engine — which research confirms gives correct reattach-redraw; a future **native GUI viewer** may use libghostty's own renderer |
| G3 | Report each session in to a coordination server | §5 Coordinator, §9.2 |
| G4 | Drop the operator straight into a viewer on `run` | §6 Viewer, §11.2 |
| G5 | A TUI viewer now; native viewers later | §6 Viewer, §19 |
| G6 | A dashboard of all sessions tracking the description's four fields — **host**, **how-to-connect**, name/description, status — plus swap-between and find-ones-needing-attention | §6 Viewer, §8.4 Attention; §9.2 `InstanceInfo` carries `host_id`/`host_label` (host) + `attach_endpoint` (how-to-connect) + name/description/status |
| G7 | Status mimics Claude Code states (working / waiting / done) | §8 Status — the description's "done" splits into **IDLE** (turn complete) + **EXITED** (process ended); STARTING/UNKNOWN are robustness states |
| G8 | Secure connection from viewer to a session | §13 Security — **v1: local Unix-socket perms + peer-cred; the SSH-secured *remote* connection is the v2 portion of G8 (= G9)** |
| G9 | Coordinate sessions across multiple hosts and OSes (Linux/Windows/macOS) | **Deferred to v2** (designed-for): §10 socket layout + `host_id`; cross-platform PTY **seam** §4.2 (Unix implemented; Windows ConPTY deferred, §19) |
| G10 | Trigger a session (from the viewer) to open a new window in the same context for a second CLI | **Deferred to v1.x — v1 ships a reserved message + `Denied{unsupported}` only (zero functionality):** §11.6, §9.3, §19 v1.x line (a local convenience, not gated on any v2 work) |
| G11 | Help the operator **remember** what each session is doing — primarily by **tagging an instance with a name + description** for context-switching (operator-confirmed, D31) | §5/§12 persistence of name/description (+ optional note); §6.2 dashboard renders name+description + detail pane. Status-event history is a lightweight optional audit aid, not the core; transcript recall is deferred |

The §21 traceability summary states honestly which goals v1 fully delivers vs. defers.

### 1.2 Non-goals (v1)

> **Author-added-but-justified scope (not literal description goals):** (a) **viewer-initiated termination**
> of a *running* instance (`Kill`/`Terminate`, dashboard `K`, `crawmux kill`) — a natural complement to the
> description's "control"/"run many sessions" that stays inside the OS-user trust boundary; (b) **generic
> non-Claude programs** (§8.5), an emergent side effect of the PTY model kept intentionally minimal (run +
> coarse `UNKNOWN`/`EXITED` + manual label only). These are the principal author-added user-facing
> capabilities, listed so the §1.1 traceability table is not read as deriving them from a stated goal; the
> remaining additions (`ls`/`init` family/`serve --replace --force`/the optional `note`) are operational
> plumbing for stated goals. **v1 coupling deviation:** unlike the description's loose "run, then *report
> in*" model, v1 requires a **reachable Coordinator *before* a session is spawned** (D25 — for pre-spawn id
> reservation; a session can't start while the Coordinator is wedged/unreachable, §4.4 step 1 / §15 / §20
> R8). Viewer-independent *survival* is still honored (a Coordinator that later dies doesn't stop a running
> session, §15); offline-spawn-then-register is a designed-for v2 relaxation (R8).

- No tiling/pane layout management within a single window (this is not tmux-as-tiler).
- No remote/multi-host transport implemented in v1 (designed-for; see §19 / D9).
- No native GUI viewer in v1 (TUI only).
- No multi-operator collaboration / RBAC. crawmux is **single-operator**; the trust
  boundary is the operating-system user account (§13).
- No bespoke crypto/auth in v1 (local trust = filesystem permissions; remote = SSH later).
- No git-worktree management (crawmux coordinates sessions; worktrees are orthogonal).
- No resuming a Claude *conversation* across a Session Host restart (host death = instance
  `EXITED`); session-to-disk recovery is deferred (§19). **G11 (operator-confirmed, D31):** "remember what
  they are doing" = the operator **tagging an instance with a name + description** (e.g. "redesign crawmux"
  / "Converting the architecture to X/Y/Z") for context-switching, plus an optional note. It is **not**
  recalling/resuming the Claude transcript (deferred).
- No mouse forwarding in v1 (keyboard interaction only; §7.5).
- The neutral cell model does **not** carry OSC-8 hyperlinks, underline-style/color, or
  sixel/images in v1 (§7.3) — a recorded fidelity non-goal.
- No auto-derived session description in v1: `description`/`note` are operator-set; the
  dashboard distinguishes un-described sessions by name+cwd+program (§6.2).
- No viewer scrollback in v1: an attached/observer viewer sees the live screen (and may pan a grid larger
  than its terminal, §6.4), but scrollback-history review is deferred.
- **Viewer-side VT engine (operator-confirmed, D30):** the description names libghostty for *viewer-side
  display*. v1 has the **host** (running libghostty-vt) hold the authoritative grid and ships the viewer a
  neutral cell model — the v1 TUI viewer runs **no** VT engine, rendering cells via ratatui (research
  confirms correct reattach-redraw). A future native GUI viewer may use libghostty's renderer. (D7/§3.2
  item 2.)
- The per-session operator-metadata surface is deliberately minimal (name, description, one
  `note`, one `manual_label`); no broader metadata schema in v1.

---

## 2. Glossary

- **Coordinator** — the central registry/hub process (`crawmux serve`). Tracks all active
  instances and persists their metadata/history. The description's "coordination server."
- **Session Host** (**host**) — the per-instance daemon (`crawmux run <cmd>` starts one)
  that spawns and owns one program in a PTY, maintains its authoritative terminal grid,
  encodes viewer input to PTY bytes, reports status, and serves viewers. The description's
  "a client."
- **Instance** (**session**) — one running program managed by one Session Host. Globally
  keyed by `(host_id, instance_id)`; `instance_id` is locally unique (§4.4); `name` is
  operator-assigned (not unique).
- **Viewer** — the operator-facing app (`crawmux ui`/`attach`; v1 = TUI). Dashboard view +
  attached session view. The description's "operator client" + "viewers" unified.
- **VtBackend** — the internal trait abstracting the terminal/VT engine that turns PTY
  output bytes into a grid of cells and exposes terminal mode flags (§7).
- **Snapshot / Delta** — a full grid frame / an incremental grid update sent host→viewer (§7.4).
- **Hook bundle** — the Claude Code hooks crawmux installs to report status (§8.3).
- **Attention** — a derived property: instances that need the operator vs. those that do not,
  driving dashboard sorting/highlighting (§8.4).
- **Controller / Observer** — the one viewer that may send input + set size vs. read-only
  viewers (§6.4).
- **`start_time`** — a process's kernel start time (Linux: field 22 of `/proc/<pid>/stat`, in clock
  ticks since boot; macOS/BSD: `kinfo_proc.ki_start` via `sysctl`). Paired with `pid` it detects **pid
  reuse** (a recycled pid with a different `start_time` is a different process).
- **`boot_id`** — an **opaque per-boot identifier** that changes on every reboot, so a persisted `pid`/
  `start_time` recorded before a reboot is recognized as stale. Source by platform: **Linux**
  `/proc/sys/kernel/random/boot_id`; **macOS/BSD** an opaque token derived from `kern.boottime` (`sysctl`) —
  the boot time is not secret and the token is compared only for equality, so a plain string form is used
  (no hash needed); **fallback**
  (neither available) a hash of monotonic-vs-wall clock skew at boot, persisted for the session. Treated
  as an opaque equality token — never parsed.

---

## 3. Architecture

### 3.1 Roles and topology (v1, single host)

`$RT` below = the validated runtime root (§10), normally `$XDG_RUNTIME_DIR/crawmux`.

```
                      ┌─────────────────────────────────────────────┐
                      │     Coordinator  (crawmux serve, detached)   │
                      │  • registry keyed by (host_id, instance_id) │
                      │  • SQLite: metadata, notes, status history  │
   reserve/register   │  • one accept loop on coord.sock,           │   subscribe / query / edits
   status/heartbeat ─▶│    demuxed by Hello.channel                  │◀────── (dashboard / attach/kill/ls)
        │             │  socket:  $RT/coord.sock                    │        │
        │             └─────────────────────────────────────────────┘        │
        │                         ▲  (hosts reconnect+re-register on restart)  │
        │                                                                     │
┌───────┴───────────┐   ┌───────────────────┐                       ┌─────────┴─────────┐
│  Session Host A   │   │  Session Host B   │   ...                 │   Viewer (TUI)    │
│ (crawmux run …)   │   │ (crawmux run …)   │                       │ • dashboard view  │
│ • owns PTY master │   │ • owns PTY master │   attach: snapshot+   │ • attached view   │
│ • VtBackend grid  │   │ • VtBackend grid  │   deltas (host→viewer)│ • sends semantic  │
│ • InputEncoder    │   │ • InputEncoder    │◀──InputEvents,────────│   InputEvents      │
│ • status engine   │   │ • status engine   │   resize (controller) │                   │
│ $RT/<idA>.sock    │   │                   │                       │                   │
└───────────────────┘   └───────────────────┘                       └───────────────────┘
        │ (one persistent control connection per host = per instance)
        │ child = its own session leader (slave = controlling tty); host owns the master
        │ child env (CLAUDE only): CRAWMUX_STATUS_SOCK + CRAWMUX_INSTANCE_ID + CRAWMUX_STATUS_TOKEN + --session-id  (generic: none)
        ▼
┌───────────────────┐   hook events (async; JSON on stdin)   §9.4 STATUS channel
│  claude (child)   │──▶ crawmux hook-report ──▶ $RT/<idA>.status.sock ──▶ Session Host A
│  in the PTY       │     (connect-write-close, no ack, token-guarded)      status engine
└───────────────────┘                                                          │
                                                                               ▼ StatusUpdate
                                                                          (up to Coordinator)
```

### 3.2 Key architectural properties

1. **Detached sessions.** `crawmux run` **forks/detaches the Session Host first** (own
   session/process group via `setsid`-style double-fork on POSIX; Windows equivalent deferred,
   §19); the daemon owns the PTY **master** and spawns the program with the child as its **own
   session leader** (the PTY **slave** as its controlling terminal), so the child is in its own
   process group (not the daemon's), the program survives the viewer closing (G1), and teardown
   targets the child's group without signaling the host (§4.5).
2. **Server-holds-grid (D7).** The Session Host parses program output into the authoritative
   grid; viewers receive a full snapshot on attach and deltas after, so attach/reattach yields an
   instant correct repaint (G4, G6). The description places libghostty-vt **in the client** to run
   the program, so host-holds-grid is *faithful* to that placement; the disclosed deviation is that
   the **viewer** no longer runs its own VT engine — it renders a backend-independent neutral cell
   model (which also stabilizes the wire format).
3. **Host encodes input (D13).** Because correct key encoding depends on terminal modes the
   program set (which live in the Host's VT state), viewers send **semantic `InputEvent`s** and the
   Host encodes them to PTY bytes per the §7.5 matrix.
4. **Authoritative status from hooks (D10/D19).** Status comes from a versioned Claude Code hook
   adapter using **plain `async`** hooks, not screen scraping (§8).
5. **Coordinator is a directory, not a data path.** Terminal I/O flows **directly** viewer↔host;
   the Coordinator carries only small control/metadata/status messages, never probes instance attach
   sockets, and can restart without dropping sessions.
6. **Local-now, remote-ready (D9).** v1 uses Unix-domain sockets at fixed discoverable paths and a
   `(host_id, instance_id)` key; the v2 SSH transport forwards those same paths over a multiplexed SSH
   connection and aggregates by `host_id` (§19).
7. **Backend-agnostic VT (D5/D29).** A `VtBackend` trait isolates the terminal engine; v1 ships
   **`libghostty-vt` as the default** (operator-chosen, D29) with `alacritty_terminal`/`vt100` as
   fallback/test backends behind the trait.

### 3.3 Technology choices (rationale; exact versions pinned in the implementation guide)

| Concern | Choice (v1) | Rationale |
|---------|-------------|-----------|
| Language | Rust (D1) | C FFI for libghostty-vt, performance on the PTY→VT→serialize path, mature TUI + async |
| PTY | Raw `nix` `openpty` + `Command` with an async-signal-safe pre-exec, behind a thin trait (D-PTY/ID9) | Cross-platform seam (Unix now, Windows ConPTY later). The **milestone-2 spike rejected `portable-pty`** — its pre-exec is not async-signal-safe (allocates in `close_random_fds`, which also closes Rust's exec-error pipe) and PATH-searches in the child. crawmux's Unix backend: `openpty` → resolve the program to an absolute path *before* fork → `Command` whose `pre_exec` does only `setsid()`+`ioctl(TIOCSCTTY)` (new session leader + controlling tty) with all pty fds `FD_CLOEXEC`. `child_pid` via `Child::id()`, `child_pgid` via `getpgid(child_pid)`, teardown via `killpg` (crate-independent). |
| VT engine | **`libghostty-vt` default** behind `VtBackend` (D29, operator-chosen); `alacritty_terminal`/`vt100` fallback/test backends | The operator hard-committed the named engine; v1 accepts a **Zig 0.15.x build toolchain + a pinned Ghostty commit + an unstable C ABI** (bindgen FFI, CI-gated). The trait keeps the pure-Rust fallbacks if libghostty-vt breaks/regresses. |
| Async + IPC | `tokio` + `tokio::net::UnixListener` + `tokio-util` `LengthDelimitedCodec` (bounded `max_frame_length`) | Standard framed messaging, backpressure via bounded channels |
| Serialization | `serde` + `postcard` (binary); `serde_json` debug mode on the connection-oriented channels (D8) | Compact streaming frames; inspectable when needed |
| TUI viewer | `ratatui` + `crossterm` | Efficient diffed cell rendering; semantic key decoding |
| Persistence | `rusqlite` (embedded SQLite) (D11) | Durable metadata/notes/history; single-file, light |
| CLI / config / logs | `clap` 4 / `figment` (TOML+env) / `tracing` | Conventional; logs to file/socket, never to a TUI-owned stdout |

---

## 4. Component: Session Host (`crawmux run`)

### 4.1 Responsibility
Own exactly one instance: spawn the target program in a PTY, drive a `VtBackend` from its output,
expose the live terminal to viewers, encode viewer input to PTY bytes, detect and report status, and
register with the Coordinator. It is the **authoritative holder** of that instance's terminal state,
and it opens exactly **one persistent control connection** to the Coordinator for its single instance.

### 4.2 Internal structure (units, each independently testable)
- **Supervisor** — process lifecycle: daemonize (own session) then spawn the program in a PTY with the
  child as its own session leader; **reap the direct child**; signal the child's process group on
  teardown; handle exit (→ EXITED); own the instance's runtime files/socket; clean up on shutdown; reap
  only its own prior orphan (cross-instance reconciliation is the Coordinator's Reconciler, §5.2).
- **PtyIo** — async read loop from the PTY master → byte stream; async write of encoded input bytes
  **and VtEngine-emitted query responses** → PTY master; resize the PTY (covers G9's cross-platform PTY
  requirement, §3.3).
- **VtEngine** — wraps a `VtBackend` (§7): `feed_bytes` (which **emits any response bytes** the VT engine
  produces for device queries — DA/DSR/cursor-position-report etc. — that the Supervisor routes back
  through PtyIo to the PTY master so querying TUIs do not hang), `resize`, `snapshot`/`diff` producing the
  neutral grid model, and exposes the current terminal **mode flags** to the InputEncoder.
- **InputEncoder** — converts semantic `InputEvent`s from the controller viewer into VT byte sequences
  using the VtEngine's current mode flags (§7.5), then hands them to PtyIo.
- **ViewerHub** — accepts viewer connections on the instance socket; performs the `Hello` handshake +
  controller/observer arbitration (§6.4); sends a full snapshot then coalesced deltas; receives
  input/resize/detach/snapshot-requests; produces the redaction-aware `status_summary` (§8.4) and the
  host's stall hint; enforces read-only for observers and EXITED instances; enforces the per-viewer
  write deadline (§7.4).
- **StatusEngine** — receives hook events on the status socket (§9.4), validates the per-spawn token,
  runs the versioned status adapter (§8), and pushes status changes to the CoordinatorClient.
- **CoordinatorClient** — reserves the id, registers, sends status updates + heartbeats (incl. while
  EXITED-lingering), deregisters on exit; reconnects with backoff if the Coordinator restarts (§5.5,
  §15); handles Coordinator→Host control (`ApplyMetadata`, `Terminate`, `FinalizeExited`).

### 4.3 Inputs / outputs
- **In:** program output (PTY master), viewer semantic input/resize/detach/snapshot-requests (instance
  socket), hook events (status socket §9.4), Coordinator control.
- **Out:** screen snapshots/deltas to viewers, encoded bytes to the program (PTY),
  reserve/registration/status/heartbeat to the Coordinator.

### 4.4 Startup sequence (`crawmux run [opts] -- <cmd...>`)
1. **Ensure a reachable Coordinator (required pre-spawn, D25/D26):** the launching process connects to
   `$RT/coord.sock`, else runs the auto-start election (§5.4) which spawns a **detached, independent**
   `crawmux serve`. If no Coordinator can be reached (autostart disabled or election fails), `run`
   **fails before spawning** — there is no offline/Coordinator-unreachable spawn path in v1.
2. The launching process **forks/detaches the Session Host daemon** and waits on a private readiness
   channel (§4.5). The daemon validates the runtime dir (§13) and determines `host_id` — the persisted
   stable `host_id` UUID, loaded from `${XDG_STATE_HOME}/crawmux/` or generated on first run — and the
   display-only `host_label` (config override, else the hostname; §10).
3. **Reserve the final id before anything is baked in:** the daemon picks `instance_id` (D14: 8-char
   Crockford base32 from a CSPRNG), sends `ReserveId` and **blocks on a successful `IdResult`** (the
   Coordinator rejects collisions with any live, reserved, or persisted id; the daemon resamples, and
   after a bounded number of resamples — config — `run` fails with an error, though an 8-char CSPRNG space
   makes that practically impossible). A reservation is bound to this control connection (released on EOF/
   abort, promoted by `Register`, bounded TTL — §14). Because reservation precedes spawn, the env-baked
   id is **final and no post-spawn collision is possible**.
4. The daemon generates a per-spawn `CRAWMUX_STATUS_TOKEN`, creates the instance socket (`$RT/<id>.sock`)
   and status socket (`$RT/<id>.status.sock`) via the safe-bind rules of §13 (after validating every
   derived socket path is within the platform AF_UNIX length limit, §13), and writes the descriptor file
   `$RT/<id>.json` **in two phases**: now (pre-spawn) the host fields `host_pid`, `host_start_time`,
   `boot_id`, `host_id`, `instance_id`, program (basename), cwd, `argc`; then, **after step 5 spawns the
   child**, an atomic update fills `child_pid`, `child_pgid`, `child_start_time`. **The descriptor obeys
   `persist-argv` exactly like SQLite (§12/§13): full `argv` is written *only* when `persist-argv` is on;
   when off it carries only program-basename + `argc` (never the argument values)**, so a command-line
   secret never lands on disk in the descriptor — even on the persistent fallback runtime root or after a
   crash. Stale descriptors are unlinked on both normal teardown (§4.5) and by the Reconciler's
   owner+`start_time`+`boot_id`-guarded sweep (§5.2). The Reconciler tolerates a descriptor that has no
   child fields yet (a daemon that died between the two phases — its `host_pid` being dead is enough to
   reconcile it to `EXITED` and unlink).
5. The daemon spawns `<cmd>` in a PTY with the child as its **own session leader** (slave as controlling
   tty), sized from `--size` else `default_size` (80×24). The **child environment** sets a known terminal
   identity — `TERM=xterm-256color` + `COLORTERM=truecolor` matching the VtBackend's emulated capability
   set (so the program emits only sequences the backend/InputEncoder support, bounding the side
   mode-tracker, §7.1). The hook-status env — `CRAWMUX_STATUS_SOCK`, `CRAWMUX_INSTANCE_ID`,
   `CRAWMUX_STATUS_TOKEN` — is set **only for a recognized top-level `claude` with hook status enabled**
   (`ProgramKind::Claude`); a **generic program gets none of it** (so a shell or descendant Claude it spawns
   cannot report into this instance's status socket — consistent with §8.5's `UNKNOWN`/`EXITED`-only model
   and §8.6), and the host does not even bind a status socket for a generic instance. For a Claude child it
   also sets — **only if the per-invocation `--settings`/`--session-id` were actually injected (see below)** —
   `CRAWMUX_INJECTED_HOOKS=1` (for the global-bundle de-dup, §8.3; if injection was skipped the marker is
   **absent** so a configured global bundle still reports). **argv mutation is for a *bare interactive*
   `claude` only**, decided by a **strict allow-list** (not a parse of Claude's full grammar): crawmux injects
   `--session-id <fresh-uuid>` **and** (in per-invocation hook mode) the generated `--settings` (immediately
   after `argv[0]`) **only if** `argv[0]` basename == `claude` (or the configured claude path) **and** every
   token after it is either a **known-safe interactive flag** (a small allow-list pinned per Claude version)
   **or an optional single positional initial prompt** (e.g. `claude "redesign the thing"` — a common
   interactive shape; a non-flag token that is **not** a recognized subcommand). **The two injections are
   decoupled (per §8.6): `--session-id` is added whenever the allow-list permits, *regardless* of hook-
   delivery mode (so the §8.6 enforcement works even under the global bundle); the generated `--settings` is
   added only in per-invocation mode** (a global-bundle-only launch injects `--session-id` but no
   `--settings`). It **skips injection**
   (and logs a "status degraded" warning) for **anything else** — a subcommand (`config`/`mcp`/…), print/
   exec/background modes (`-p`/`--print`/`--exec`/`--bg`), session-affecting flags (`--session-id`/
   `--resume`/`--continue`/`--fork-session`), settings flags (`--settings`/`--setting-sources`), `--bare`,
   or **any unrecognized flag**. (Allow-list, not block-list, so an unknown future flag fails safe to
   "skip" rather than a possibly-conflicting inject.) For any **generic** program, argv after `--` is passed
   **verbatim, unmutated**.
6. The daemon registers with the Coordinator (§9.1; `Register` promotes the reservation to a live
   record), then **signals success** (instance_id + attach socket path) on the readiness channel, or
   signals failure and exits. The launching process, on success, attaches as a **controller** viewer
   (§6) — sending an **initial `Resize`** to its terminal size after `Attached` (§6.4) — and drops the
   operator into the live session (G4); detaching exits the launcher.

Options: `--name`, `--description`, `--cwd`, `--size CxR`, `--no-attach`, `--no-coordinator-autostart`,
`--runtime-dir`, `--host-label`. If `--name` is omitted the **default name** is `<program-basename>-<id>`
(e.g. `claude-a1b2c3d4`), which the operator can rename anytime (the rename is the durable G11 tag, D31).
crawmux does **not** parse a prompt; only `claude`'s flags are inserted
as above.

### 4.5 Daemonization, readiness handshake, child lifetime & teardown
- **Fork-before-runtime invariant (normative — fork in a multi-threaded process is unsafe):** the entire
  `setsid`-style **double-fork + descriptor pre-write + readiness-pipe setup runs single-threaded with NO
  `tokio` runtime and NO spawned threads**. Only the **final** surviving daemon (after the second fork)
  builds the `tokio` runtime and does **any** async I/O (socket binds, PtyIo, etc.). A runtime or thread
  created *before* the fork would leave the child with a broken/duplicated reactor, dead worker threads, and
  locks held by threads that no longer exist (random hangs/panics only on the daemonized path). The
  milestone-2 **daemonize-first** work (checklist M2) must daemonize exactly as production to surface this;
  the separate PTY-**spawn** spike validates only the `openpty`/`setsid`/`TIOCSCTTY` spawn primitive (ID9).
- **Child-spawn fork safety (the *other* dangerous fork — it runs in the now-multithreaded daemon):** the
  PTY child is spawned *after* the runtime exists, so its `fork()`→`exec()` window is in a multi-threaded
  process. Between fork and exec **only async-signal-safe work** may run (`setsid`, `TIOCSCTTY`, `dup2`,
  `execvp` of an absolute path) — no allocation, no mutex, and **no PATH search** (the program is resolved to
  an absolute path in the parent *before* fork; `std`'s `Command` calls `execvp`, but an absolute path makes it
  skip the PATH search — the search is the only async-signal-unsafe part). **Milestone-2
  finding (D-PTY/ID9):** the audited `portable-pty` Unix spawn is **not** async-signal-safe — its pre-exec
  allocates (`close_random_fds` → `read_dir`/`Vec`) and *also* closes Rust's CLOEXEC exec-error pipe (an `exec`
  failure would be misreported as a successful spawn). So crawmux uses the raw `nix`
  `openpty` + `Command`-with-AS-safe-pre-exec (`setsid`+`TIOCSCTTY` only) primitive of §3.3 — the milestone-2
  spike verifies it. All host fds are `FD_CLOEXEC` (§13), so the pre-exec needs **no** fd-close loop and the
  exec-error pipe survives (a missing/unexecutable program is a clean spawn `Err`).
- **Detach + signal isolation:** the Host runs in its own session/process group (`setsid`-style
  double-fork on POSIX), established **before** the PTY child is spawned. The child is then created as
  its **own** session leader, so neither the daemon's nor the launcher's signals reach it.
- **Readiness handshake:** the launcher holds the **read** end of a pipe; the final (post-double-fork)
  daemon holds the **write** end (CLOEXEC-protected through the forks). On success the daemon writes a
  `READY` record; on failure a structured error then closes. The launcher treats `EOF`-without-`READY`
  as "daemon died during startup; see daemon log at `<path>`".
- **Child reaping & teardown (honest contract):** the **authoritative** `EXITED` + `exit_code` come from
  `wait()`/`waitpid` reaping the **direct child** (via `SIGCHLD`). **PTY-master EOF is a separate
  *trigger*** — it ends the PtyIo read loop and prompts a reap, but is not itself the exit signal (the
  child may briefly outlive a PTY EOF, e.g. after closing its tty fd; and `wait()` is what yields the real
  status). A `SessionEnd` hook is advisory only. For `crawmux kill`/`Terminate`, the Supervisor signals the **child's process group**
  (`child_pgid`) with `SIGTERM`, waits a configurable grace (default 5 s, §14), then `SIGKILL`, and
  `wait()`s the direct child with a timeout. Reaping arbitrary re-parented **descendants** (e.g. a
  background tool Claude detached into its own group) is **best-effort only** — PTY-master close and a
  process-group signal do not guarantee every descendant exits; optional Linux `PR_SET_CHILD_SUBREAPER`/
  cgroup (or a platform job object) is noted for fuller descendant reaping but is not a v1 guarantee.
  **Exit reporting & secrets:** the wire/persisted `exit_reason` is a **closed sanitized enum** —
  `exec_failed` | `signal` | `nonzero_exit` | `settings_rejected` | `session_id_rejected` | `other` —
  never free text. For a fast-failing launch the Host *additionally* keeps a bounded initial PTY-output
  ring buffer (stdout+stderr merged through the slave, possibly secret-bearing) **strictly host-local** —
  reviewable only via read-only attach / the final grid (§6.2), **never** sent to the Coordinator or
  logged (§13). **`session_id_rejected` applies only to an *operator-supplied* `--session-id`/`--resume`
  conflict** (a genuine spawn error). A rejected **crawmux-*generated*** `--session-id` does **not**
  hard-fail — per §8.6 the host **relaunches once without it** and runs token-only `hooks-degraded` (the
  primary `claude` path must not break on the status mechanism), so the generated-id case never reaches
  `session_id_rejected`.
- **Crash / `kill -9` orphans:** the Coordinator's **Reconciler** scans descriptor files on startup
  **and periodically** (§14 `reconciler period`); for a descriptor whose `(host_pid, host_start_time,
  boot_id)` is dead, it best-effort terminates the recorded `child_pid`'s group — **only after
  confirming the target pid is owned by `geteuid()`** and validating `(child_start_time, boot_id)` to
  avoid pid reuse — reconciles the instance to `EXITED`, and unlinks stale sockets/descriptors. This
  cross-instance cleanup is performed only by the Reconciler under `coord.lock`; the operations are
  idempotent.

---

## 5. Component: Coordinator (`crawmux serve`)

### 5.1 Responsibility
Be the single directory of truth for **which instances exist and what they're doing**, and the durable
store for **what the operator wants to remember** about them. It does not carry terminal I/O and never
connects to instance attach sockets.

### 5.2 Internal structure
- **Registry** — in-memory authoritative map `(host_id, instance_id) → InstanceRecord`: name,
  description, note, manual_label, host_id, **host_label** (from `Register`), program, `argv_repr` (per
  `persist-argv`, §9.1), cwd, host_pid, status, status_summary, liveness, attention_reason, **exit_code**,
  **exit_reason** (both from `StatusUpdate` when `status = EXITED`; `exit_code` is also persisted in SQLite,
  `exit_reason` is in-memory/diagnostic), `started_at`, `last_activity_at`, `last_status_change_at`
  (in-memory only), attach_endpoint. (Raw `status_detail` is **not** held by the Coordinator — it is strictly host-local,
  §13.) Also holds short-lived **reservations**
  (bound to a host control connection; released on EOF/abort or promoted by `Register`, with a bounded
  TTL — generous enough to cover spawn) so a reserved-but-unregistered id collides like a live one.
  **Late `Register` (reservation TTL already lapsed, COMP-r7):** the Coordinator does **not** blindly reject
  — it re-checks the id: if `(host_id, instance_id)` is **still free** (the lapsed reservation wasn't
  re-taken), it **accepts** the `Register` (re-establishing the record); if it has since been
  **re-reserved/registered by a different host connection**, it replies `Register`-rejected (id collision).
  The host — whose id is already env-baked (D25) and whose **child is already spawned** (step 6 follows
  spawn) — runs the **full teardown** before failing: signal the `child_pgid` `SIGTERM`→grace→`SIGKILL`,
  `wait()`-reap the child, unlink its sockets/descriptor/generated-settings artifacts, then signal startup
  failure on the readiness channel (`exit_reason = other`) — it does **not** leak the child or silently
  double-use the id.
- **Store** — SQLite persistence (§12).
- **One accept loop on `coord.sock`** dispatching by the `Hello.channel` to a **HostHandler**
  (`HOST_COORD`) or **ViewerHandler** (`VIEWER_COORD`) — a single bound listener, not two.
- HostHandler: reserve-id / register / status / heartbeat / deregister. ViewerHandler: subscriptions and
  one-shot queries; dashboard snapshot then deltas; operator metadata edits (persisted) — **name/
  description** edits are pushed to the owning host via `ApplyMetadata` (D17, to prevent a host re-register
  from clobbering a rename); `note`/`manual_label` are **Coordinator-only** and not pushed; routes
  `Dismiss`/`Kill` via `FinalizeExited`/`Terminate`.
- **AttentionModel** — derives the final `attention_reason` from status + liveness + the host-supplied
  stall hint (§8.4); the per-viewer suppression of the session a viewer itself controls is applied
  **viewer-side**.
- **Reconciler** — on startup and periodically, loads/reconciles descriptor files / dead hosts under
  `coord.lock` (§4.5), and runs the restart grace window (§5.5).

### 5.3 Lifecycle
- Auto-started on demand as a **detached, independent daemon** via the election protocol (§5.4), or run
  explicitly (`crawmux serve`; `--replace` to take over from a drained older Coordinator). Single
  Coordinator per operator per host, bound to `$RT/coord.sock`. Its lifetime is **independent** of any
  launching client. Optional config `coordinator_idle_shutdown` (default: never).
- On restart: loads metadata/notes/history but **only `active`/`lingering` instances into the dashboard**
  (`finalized` rows stay tombstoned for id-no-reuse/audit, §12); waits for those hosts to reconnect and
  re-register (matched by `(host_id, instance_id)`); applies the restart grace window before marking
  non-re-registering instances stale.

### 5.4 Auto-start election (D18/D24)
When `run`/`ui` finds no reachable Coordinator it spawns a detached, double-forked `crawmux serve`. **The
`crawmux serve` process itself** acquires an exclusive non-blocking `flock` on `$RT/coord.lock` (passing
the held lock fd through the double-fork, or re-acquiring it post-fork) and **holds it for its entire
lifetime** (the `flock`, not the readiness marker, is the single-Coordinator gate; the launcher never
holds it after spawning). Explicit `crawmux serve` follows the same path; `--replace` is the only
takeover. **Lock metadata is two-phase so a force-replace always has a validated pid to kill:**
**immediately after acquiring the flock** the serve process writes `(pid, start_time, boot_id, state =
starting)` to the lock file; it then unlinks any stale `coord.sock`, binds a temp socket and atomically
`rename()`s it over `coord.sock`, begins its accept loop, **and only then updates `state = ready`** (so a
connectable socket implies an accepting listener, while a `serve` that hangs *after* the flock but *before*
binding still leaves a killable `starting` owner). `--replace --force` (below) validates and kills either a
`starting` or a `ready` owner. If two clients race to spawn `serve`, exactly one acquires the `flock` and the other
exits; clients then poll-connect. The launcher (and **losers**,
and plain clients) poll-connect with bounded backoff; a **post-connect `Hello`/`ReserveId` timeout is
treated like connect-refused** — back off and (if still unreachable) re-enter the election, bounded by a
total attempt cap, all **before** the child spawns. A lock whose `(pid, start_time, boot_id)` is dead is
reclaimable (`flock` auto-releases on process death/reboot). **Wedged-but-alive Coordinator escape hatch
(FEAS-6):** a Coordinator that is *alive* (flock held, lock pid live) but **unresponsive** (e.g. blocked on
a slow fsync) is connectable yet times out `Hello`/`ReserveId`, so `run`/`ui` re-election can't reclaim the
held flock and would fail-before-spawn with no recovery. When a client detects a **live-but-unresponsive**
Coordinator (connectable but past the `Hello` deadline for the attempt cap), it fails with an **actionable
error** pointing to **`crawmux serve --replace --force`**: that command reads `coord.lock`'s recorded pid
(validated by `start_time`+`boot_id`+`geteuid()`-owner), `SIGTERM`→grace→`SIGKILL`s the wedged Coordinator,
then acquires the freed flock and binds. (Plain `--replace` only takes over a drained/exited Coordinator.)

### 5.5 Liveness model (D15)
- Each Session Host opens exactly **one persistent control connection** for its single instance and
  **keeps heartbeating while EXITED-lingering**; a clean socket EOF = the host is gone → deregister (or,
  for an EXITED-lingering host, finalize → `InstanceRemoved`).
- A `Heartbeat` every **5 s** (config) is a half-open detector; the Coordinator sets **`liveness =
  stale`** after **3 missed** heartbeats (~15 s). **`liveness` is a separate field from `status`**
  (§9.2), never a status overwrite, so a terminal `EXITED` status is never clobbered (the dashboard
  shows status + a stale badge). The Coordinator never probes `<id>.sock`; control-connection
  EOF/heartbeat is the sole liveness signal.
- A Coordinator restart does **not** imply instance death: hosts reconnect with backoff and re-register,
  and the Coordinator applies a **10 s restart grace window** before showing previously-persisted
  instances as stale. All intervals are config-overridable.

---

## 6. Component: Viewer (`crawmux ui` / `crawmux attach`)

### 6.1 Responsibility
The operator-facing app. Render the dashboard and the live terminal of an attached instance, capture
operator input as semantic events, and let the operator edit per-instance metadata. v1 is a TUI built on
`ratatui` + `crossterm`; native GUI viewers are deferred (G5, §19) but reuse the same wire protocols.

### 6.2 Internal structure (two views)
- **DashboardClient** — subscribes to the Coordinator (§9.2); renders one row per instance showing
  **name, status (+ liveness/stale badge + `status_summary`), and a truncated description/note** (falling
  back to **name+cwd+program** when description/note are empty), plus host, program, and last-activity
  time (G6, G11). A **detail pane** for the selected row shows the full description/note (and, if enabled,
  recent status history per §12/§11.5). Rows are sorted/highlighted by the attention ranking (§8.4), with
  the session this viewer currently controls de-emphasized. Supports selecting (→ attach), editing
  name/description/note/label, dismissing an EXITED row, and killing a running instance.
- **AttachClient** — connects to one instance's host socket (§9.3); on attach renders the full snapshot,
  then applies deltas; forwards controller input/resize; supports observer **viewport panning** (§6.4);
  handles detach. Renders the neutral grid (§7.3) into a ratatui buffer. The full permission/notification
  text that drives `WAITING_INPUT` is visible **here, in the live grid** (Claude renders the prompt on
  screen) — the dashboard intentionally carries only the redaction-aware `status_summary` (§13). For an
  EXITED instance it attaches read-only and shows the final grid + exit code. **Exit *during* an attached
  session (COMP-r7):** the host sends `Exited { exit_code? }`; the controller/observers transition **in
  place to the read-only final-grid view** (the connection stays open while the instance lingers, §11.4) —
  input is rejected and a "session exited (code N)" banner is shown. **On finalize** (operator `Dismiss`,
  dashboard `x`, or the linger timeout → `FinalizeExited`), the host unlinks its sockets and exits, so any
  still-attached viewers get a clean disconnect and **return to the dashboard** (an `attach`-entry viewer
  exits; a `ui`-entry viewer pops back to the dashboard, which has already received `InstanceRemoved`).

### 6.3 Input handling and detach
- The controller viewer reads `crossterm` key/paste events and **normalizes** them into crawmux's own
  `InputEvent` type (§9.3) — crossterm types never go on the wire. **Normalization rules** (the inverse of
  the §7.5 host matrix; exact crossterm decoding in the implementation guide): a printable key emits
  `Char(grapheme)` carrying the **already-cased** glyph with `Shift` **not** separately set; a control
  combination emits `Char(base) + ctrl` (not a pre-folded control char); `Alt` emits the key + `alt`;
  named/keypad keys map to the corresponding `KeyCode`. It intercepts the **detach prefix chord** (default
  `Ctrl-a` then `d`, configurable — D22) locally; all other events are sent as `Input { event }` to the
  host (§9.3), which encodes them to bytes (§7.5). Observers send no input.
- **Prefix semantics (in `InputEvent` terms — the viewer never emits bytes):** the viewer buffers the
  prefix as a `Key` event; on the recognized chord key (`d`) it consumes both; on an **unrecognized**
  next key it sends the buffered prefix `Key` event followed by that key's event; on a **doubled** prefix
  (`Ctrl-a Ctrl-a`) it sends a single prefix `Key` event; on a short timeout with no following key it
  sends the buffered prefix `Key` event. The host encodes those `Key` events to bytes per §7.5.

### 6.4 Multi-viewer / controller policy
*(Why this exists: G4's `run` auto-attach and G6's `ui` dashboard-attach can target the same instance
concurrently, and the v2 remote-viewer model (G9) implies multiple viewers per instance — so v1 defines
single-controller arbitration now to avoid a v2 redesign. It is mechanism for G4/G6/G9, not new scope.)*
- An instance has **one authoritative size**. The host ships the **full authoritative
  (controller-sized) grid** to every viewer; observers clip/pad locally and may **pan a read-only
  viewport** to read a grid larger than their terminal. Pan is a viewer-local affordance (no wire
  message): default keys `Shift+arrows` (or `H/J/K/L` in a pan mode), initial origin **top-left**, panning
  **clamped** at grid edges, and the origin **re-clamped** when a resize/snapshot shrinks the grid below
  the current offset. A **controller** never pans — it resizes (the "press `S` to steal, then resize"
  hint covers the controller-too-small case). `Attach.viewer_cols/viewer_rows` are **purely advisory/
  informational** — they never block a controller grant and never resize the grid (`ui` requests
  controller iff no controller exists, §6.5). Per-viewer deltas differ only by each connection's
  **last-sent** frame (no ACK message); the per-viewer last-sent baseline advances only after a
  successful write (§7.4).
- Exactly one attached viewer is the **controller** (may send input + `Resize`); others are **observers**
  (read-only). **Arbitration:** `Attach { role }` requests a role; if `controller` is requested while one
  exists, the host replies `Attached { granted_role: observer, reason }` unless `steal` is set, which
  transfers control and notifies the prior controller (`ControllerChanged`). `run`/`attach` request
  `controller`; `ui` attaches as `controller` if free else `observer`. **Every newly-granted controller —
  `run`, `attach`, *and* a `ui`-promoted or handoff/steal-promoted one — MUST send an immediate `Resize
  { cols, rows }` right after it is granted control** (since the host never auto-resizes, §4.4/below), so a
  promoted `ui` controller never inherits a stale grid size.
- **Handoff & resize:** when the controller detaches, the host promotes the **longest-attached
  observer** — ordered by initial `Attach` timestamp on the current connection (tenure resets on
  reconnect) — notifying it via `ControllerChanged { you_are_now, cols, rows }` (the **unchanged**
  authoritative size); if none remain, the instance goes "headless" retaining its last size. The grid is
  **not** auto-resized on attach/handoff/steal — a new controller must send an **explicit** `Resize`
  (the `run`/`attach` initial-Resize is exactly such an explicit action).

### 6.5 Dashboard interaction model (v1 defaults; config-overridable like the detach chord)
| Action | Default key |
|--------|-------------|
| Move selection | ↑/↓ or `k`/`j` |
| Attach to selected (controller, else observer) | `Enter` |
| Steal control of selected | `S` |
| Edit name / description / note / label | `n` / `d` / `t` / `l` (then type; `Enter` commit, `Esc` cancel) |
| Kill selected running instance (confirm; default grace, §14) | `K` |
| Dismiss selected EXITED instance | `x` |
| Toggle detail pane | `Tab` |
| Refresh | `r` |
| Quit viewer | `q` |

(Attached-view keys: the detach chord §6.3 and observer pan §6.4.) Detach semantics differ by entry path:
a viewer launched via `crawmux run`/`crawmux attach` **exits the viewer process** on detach (instance
keeps running); a viewer launched via `crawmux ui` **returns to the dashboard** on detach.

---

## 7. Component: VtBackend & terminal model

### 7.1 The `VtBackend` trait (D5)
`feed_bytes(&[u8]) -> Vec<u8>` (the return is **response bytes** the VT engine generates for device-query
sequences — DA/DSR/cursor-position-report, etc. — which the host writes back to the PTY master via PtyIo;
`libghostty-vt` surfaces these via its `on_pty_write` callback, `alacritty_terminal` as `PtyWrite`
events; **`vt100` (a minimal *test-only* backend) has NO response API — `Parser::process` returns `()` —
so under `vt100` the trait returns an empty `Vec` and a small **host-side query responder** (DA1/DA2/DSR/CPR,
built from the side mode-tracker's state) supplies the replies; `vt100` is therefore never used where a
querying TUI must run, only in unit tests**), `resize(cols,
rows)`, `snapshot()`/diff producing the **neutral grid model** (§7.3), and **exposing terminal mode
flags** (cursor-key/keypad/mouse-tracking + encoding, bracketed-paste, active keyboard protocol) for the
InputEncoder. **Conformance requirement:** a backend must expose the mode flags the InputEncoder needs;
where it cannot, crawmux runs a small **side mode-tracker** that parses the output byte stream for the
relevant SET/RESET sequences (including alt-screen save/restore `DECSET 1049` and `RIS`, so it does not
diverge from the backend). Because the child's `TERM` is pinned (§4.4) the required mode set is bounded.
Milestone 1 (§19) determines, per pinned backend version, whether each required flag is reachable via
stable public API; if not, the side mode-tracker is **mandatory** for that flag (and a CI test fails if
the introspection API moves).

### 7.2 Default backend and fidelity gate (D29/D20)
v1's default is **`libghostty-vt`** (operator-chosen, D29): the Ghostty VT library, consumed from Rust via
bindgen FFI over its C ABI with a Zig-built static lib (the `libghostty-vt` crate or a DIY `build.rs`),
**pinned to a specific Ghostty commit** and **CI-gated** because the ABI is pre-1.0/unstable. It provides
the VT parser + grid/screen model, mode-flag introspection, and a formatter/snapshot path. The `VtBackend`
trait retains `alacritty_terminal` (and the lighter `vt100`) as **fallback/test backends** so an upstream
break can't fully block work and CI can cross-check fidelity. **Milestone 1 (§19) validates libghostty-vt
against a real Claude Code interactive PTY capture**, comparing against a **reference captured from the raw
byte stream / a reference terminal** (not round-tripped through the neutral model), and asserts the
required mode flags are reachable (or the side mode-tracker supplies them). **C-ABI capability audit (a
hard milestone-1 gate):** the Rust host consumes libghostty-vt over its **C ABI** (`include/ghostty/vt.h`)
via bindgen, so milestone 1 must confirm, against the **pinned Ghostty commit**, the exact C symbols that
yield (a) full-grid cell read for **snapshots** (the header exposes `ghostty_terminal_grid_ref` +
`ghostty_grid_ref_cell`/`_style`/`_graphemes` and the `ghostty_formatter_*` snapshot path), (b) each
required mode flag, (c) device-query response bytes (the `on_pty_write` path, D27), and (d) **per-frame
dirty-row / render-state tracking for the live delta loop** — Ghostty's own headers note `grid_ref` is
**not** intended for per-frame render loops and direct renderers at the **render-state dirty tracking** API
(`include/ghostty/vt/render.h`), so the `VtBackend` trait exposes a `dirty_rows()`/render-state accessor
that §7.4 deltas use, reserving full-grid `grid_ref` traversal for snapshots. Milestone 1 also runs
**benchmark gates** (max-grid snapshot build + sustained delta frames within §17 targets) before
libghostty-vt is accepted as default. **Normative (single policy — reconciled with §20 R1): working
libghostty-vt is a HARD v1 release gate for G2** (the description's named engine + D29). `alacritty_terminal`
/`vt100` are **development/test/CI-cross-check backends only**. If (a) grid-read / (c) device-query / (d)
render-state is unreachable on the pinned commit (only (b) mode-flag gaps may use the side mode-tracker),
that is a **v1 release blocker escalated to the operator** (re-pin a newer Ghostty commit, fix the binding,
or explicitly re-scope); an alacritty-backed build is a **non-v1 "degraded preview" excluded from the v1
G2 traceability claim**, never a clean v1 ship. The expectation is that libghostty-vt passes the gate. **Prior art (architecture only):** `coder/boo` runs libghostty-vt host-side, holds
the grid, and rehydrates viewers with no viewer-side parsing — validating the **host-holds-grid
architecture**, though it consumes libghostty-vt's **Zig** API (not the C-ABI/Rust path crawmux uses), so
the C-symbol audit above is what de-risks crawmux's specific binding (`loop/research-viewer-rendering.md`).

### 7.3 Neutral grid model (backend-independent)
- `Cell { glyph: grapheme-cluster string, fg: Color, bg: Color, attrs: bitflags
  (bold/dim/italic/underline/blink/inverse/strike/hidden), width: 0|1|2 }`
- `Cursor { row, col, shape, visible }`
- `Color = Rgb(r,g,b) | Default` — the host **resolves palette indices to concrete RGB** and emits
  `Default` for terminal-default fg/bg. No palette dependency on the wire. **Active palette:** the host
  starts from a built-in **xterm-compatible default 256-color palette** and applies any `OSC 4`/`OSC 10–12`
  palette-set sequences the program emits (the VtBackend tracks these); the same resolution applies to all
  viewers. **Effective defaults on the wire:** because the program can change the terminal default fg/bg/
  cursor color via `OSC 10/11/12`, every `ScreenSnapshot` carries the **effective `default_fg`,
  `default_bg`, and `cursor_color` as concrete `Rgb`** (and a `ScreenDelta` carries them when they change),
  so a viewer renders `Default`-colored cells with the program's chosen default rather than its own terminal
  default. (Absent any OSC override, these are the built-in xterm defaults.)
- Wide cells: the lead column is `width=2` (carries the glyph); the trailing column is `width=0` — a
  **continuation marker** (empty `glyph`, fg/bg/attrs ignored). The `cells` array is **always exactly
  `cols×rows`** (one entry per column incl. every `width=0` trailing slot), so row indexing is positional and
  viewers skip rendering a `width=0` cell. (A `width=1` cell is a normal single-width cell.)
- **Bounds (§14) + frame byte budget:** the authoritative grid is capped at `max_cols`×`max_rows`
  (**default 400×160** — a generous-but-realistic terminal; not 1000×500, whose 32 MB worst-case frame
  would break the §17 interactivity/memory claims) and `max_cells` (default 64 000); a cell's grapheme is
  capped at `max_glyph_bytes` (default 64, though typical cells are 1–4 B). A `Resize` beyond the cap is
  **clamped** to it; a paste beyond `max_paste_bytes` is truncated with a viewer warning (§9.3). The
  `VIEWER_HOST` **`max_frame_length` is *derived*** from these caps — `≈ max_cells × per-cell-worst-case +
  header` — **not** hand-set, and the host **rejects at startup** any config whose derived worst-case
  snapshot would exceed a hard frame ceiling (default 16 MiB) or whose `max_cells` × viewers would breach the
  memory budget. §18 includes a **max-grid multi-viewer stress test** asserting frames stay within budget and
  the §17 targets hold. (With defaults, a worst-case snapshot is a few MB and a typical one tens–hundreds of
  KB; deltas are far smaller.)
- **v1 fidelity non-goal (§1.2):** OSC-8 hyperlinks, underline-style/color, sixel/images are not modeled.

### 7.4 Snapshot / delta model
- `ScreenSnapshot { cols, rows, cells: row-major [Cell], cursor, default_fg, default_bg, cursor_color,
  title?, seq }` — full grid, on attach, **on any authoritative size change (resize)**, and in response to
  `RequestSnapshot`; always carries the authoritative `cols,rows` + the effective default colors (§7.3) and
  resets the per-viewer baseline.
- `ScreenDelta { ops: [DeltaOp], cursor, default_fg?, default_bg?, cursor_color?, title: TitleDelta, seq }`
  (**no `cols,rows`** — a resize is communicated by a fresh `ScreenSnapshot`, never a delta; the default-color
  fields appear only when an `OSC 10/11/12` change occurred). **`title` is a three-state `TitleDelta`
  (`Unchanged` | `Set(Some text)` | `Set(None)`-cleared), NOT a plain `Option`** — so a *cleared* title is
  distinguishable from *unchanged* and a viewer never shows a stale title (the default-color fields stay
  optional because an effective default color is always concrete, never absent). `DeltaOp` ∈ `PutCells { row, col, cells }`,
  `ClearRegion { row, col, rows, cols }`, `Scroll { top, bottom, count }`. `Scroll` is an **optional**
  optimization the host derives from its own successive-grid diff and **must verify against that diff**
  (else emit `PutCells`/`ClearRegion`). Resize is not a delta op. If the dirty fraction exceeds a
  configurable threshold (default ≥ 50%), the host sends a full snapshot.
- **Diff source, coalescing & slow-viewer policy:** the **authoritative** diff basis is **each viewer's own
  last-sent grid**: per connected viewer the host keeps the last frame it sent and computes that viewer's
  delta as `current_grid` − `that_viewer's_baseline`. The `VtBackend`'s **dirty-row / render-state tracking**
  (§7.2(d)) is an **accelerator, not the source of truth**: the host maintains a **rolling union of rows
  dirtied per tick** and, for a viewer **current as of recent ticks**, restricts the compare to that union
  (avoiding a full-grid rescan). A viewer whose baseline predates the tracked dirty-row window (e.g. a slow
  or just-reconnected viewer) is **resynced with a fresh snapshot** rather than an unbounded diff — so
  per-viewer correctness never depends on a single global dirty set, and the compare cost stays bounded.
  Full-grid traversal is otherwise reserved for snapshots. Dirty cells accumulate over the
  fixed-size grid and flush on a ≤ 16.6 ms tick (≤ 60 fps); bursts merge into **at most one pending frame per viewer** (bounded memory).
  A slow viewer just gets a lower frame rate — but a viewer whose socket **write stalls beyond a
  configured write deadline** (§14) is **disconnected** (it reconnects → fresh snapshot); the per-viewer
  last-sent baseline advances only after a successful write, so a stalled write never corrupts the diff
  baseline or pins a frame forever. A rapid drag-resize is also coalesced through the tick, so only the
  **final** size emits a snapshot rather than fanning out one full grid per intermediate size. (Observer
  pan is **live-screen-only**; scrollback is a v1 non-goal, §1.2.) For local interactivity the host **MAY early-flush** a delta before
  the tick when the only dirty change is small (e.g. a cursor/short-run edit), so echo feels instant.
- **Sequencing / resync:** `seq` is a **per-connection** monotonic counter incremented by exactly the
  frames sent. `RequestSnapshot { last_seen_seq? }` is sent on a gap; `last_seen_seq` is **advisory/
  diagnostics only** (logged) — the host always replies with a fresh full snapshot that resets the
  baseline (no incremental catch-up). Over v1's reliable local AF_UNIX stream a gap cannot occur except
  on disconnect (which already forces a snapshot on reconnect); the §18 seq-gap test uses deliberate
  frame-drop injection so the branch v2 (lossy/forwarded) will rely on is covered.

### 7.5 Input encoding (host-side — D13)
| Input | Encoding |
|-------|----------|
| Printable `Char` (no/Shift mods) | the UTF-8 bytes of the (already-cased) grapheme |
| `Alt`+printable | `ESC` (`0x1b`) prefix + the grapheme's UTF-8 |
| `Ctrl`+letter | the C0 control byte (Ctrl-C → `0x03`); `Ctrl-Space`/`Ctrl-@` → `0x00`; `Ctrl-[` → `0x1b`; `Ctrl-\` → `0x1c`; `Ctrl-]` → `0x1d`; `Ctrl-_`·`Ctrl-?` → `0x1f`·`0x7f` (the impl guide §5a table is the authoritative chord list) |
| `Backspace` | `0x7f` (DEL); `Tab` → `0x09`; `Enter` → `0x0d`; `Esc` → `0x1b` |
| Cursor keys (unmodified) | per DECCKM — normal `ESC[A`..`D` vs application `ESC O A`..`D` |
| `Shift+Tab` | `ESC[Z` |
| Modified cursor/named keys | CSI with a modifier parameter, e.g. `Ctrl+Up` → `ESC[1;5A`, `Shift+Home` → `ESC[1;2H` (modifier code = 1 + bitmask of Shift=1/Alt=2/Ctrl=4) |
| Keypad keys | per DECKPAM/DECKPNM |
| Named keys (Home/End/PgUp/PgDn/Ins/Del/F1–F12) | their standard CSI (`ESC[H`, `ESC[3~`, …) / SS3 (`ESC OP`…) sequences |
| `super` modifier | best-effort if the active keyboard protocol encodes it, else **dropped** |
| `kind = repeat` | encoded the same as `press`; `kind = release` **dropped** in v1 (no kitty/modifyOtherKeys negotiation) |
| Paste (`PasteBegin`/`PasteChunk`/`PasteEnd`) | the host wraps the whole logical paste **once** in bracketed-paste markers iff the program enabled bracketed paste |

The exhaustive per-`KeyCode`×modifier byte table and golden conformance tests live in the implementation
guide; unknown active keyboard protocols fall back to this legacy encoding. Because the child `TERM` is
pinned (§4.4), the encodings above match the terminfo the program sees.

---

## 8. Status model (the core Claude integration)

### 8.1 States
| State | Meaning | Needs attention? |
|-------|---------|------------------|
| `STARTING` | Host launched; program spawning; no authoritative signal yet | no |
| `WORKING` | Claude actively processing | no (unless stalled, §8.2) |
| `WAITING_INPUT` | Claude is blocked needing the operator now (permission request/prompt); carries `detail` | **yes (urgent)** |
| `IDLE` | Claude finished its turn (`Stop`); awaiting the next human prompt | **yes** |
| `EXITED` | Program process ended; carries exit code | yes (review/cleanup) |
| `UNKNOWN` | Host alive but no authoritative status signal (non-Claude program, or hooks absent) | maybe |

The **closed enum** used on the wire (`StatusUpdate.status`, `InstanceInfo.status`) and in SQLite. No
`RUNNING` state. Liveness (live/stale) and `attention_reason` are **separate** fields (§9.2), not status
values. **STARTING→UNKNOWN:** a non-Claude program flips to `UNKNOWN` immediately once the child is
running; for `claude` the timeout is long/disabled (config; default 60 s) because the first hook can lag
startup/auth/MCP boot — a late `SessionStart` still transitions cleanly to `IDLE`. If a `claude` session
reaches the STARTING timeout with **no recognized hook ever**, the host emits a `status_summary` of
"hooks not firing — status degraded" plus a degraded stall hint, and the **Coordinator** derives
`attention_reason = degraded` (§8.4) — so a broken hook install is diagnosable rather than a silent
`UNKNOWN`. (The host supplies summaries/hints; the Coordinator owns the derived `attention_reason`.)

### 8.2 Hook → state adapter (versioned, subtype-aware — D19)
Keyed by hook event name (+ subtype). **Ordering (async hooks can race — separate `hook-report` processes
may arrive out of order, and Claude provides no causal source timestamp):** the StatusEngine does **not**
order by the `HookEvent.ts` (which is stamped when the async reporter runs, so it is unreliable as a causal
key — `ts` is diagnostics only). Instead it applies **explicit state-precedence guards**: (a) `SessionStart`
applies only from `STARTING`/`UNKNOWN` (it never demotes an already-active session); (b) **a `Stop`/
`StopFailure` *clears* `WAITING_INPUT`→`IDLE`** — it is **not** ignored: a *manual* permission-dialog denial
or a `deny` permission rule fires **no** `PermissionDenied` hook (that hook only fires for `auto`-mode
classifier denials), so `Stop` is frequently the **only** signal that clears a resolved prompt, and ignoring
it would strand the session as falsely-urgent `WAITING_INPUT` forever. To still defeat a genuinely stale
out-of-order `Stop`, the engine tracks a per-instance **`pending_permission`** flag (set by a
`permission_prompt`, cleared by any `Stop`/`StopFailure`/`UserPromptSubmit`/tool-activity event): a
*subsequent* `permission_prompt` always **re-raises** `WAITING_INPUT`, so a prompt that the stale `Stop`
briefly cleared is restored by the next real event. (c) **`Stop` is *provisional*, with a settle window
(balances two opposite races):** because crawmux's hooks are **async observers** that cannot influence
outcomes (a blocking `Stop` hook elsewhere may force Claude to continue, and events can arrive out of order),
a `Stop`/`StopFailure` moves the session to an ***internal* `PENDING_IDLE`** (NOT in the closed wire/SQLite
`Status` enum, §8.1; it never crosses a `StatusUpdate`). **Explicit wire projection of `PENDING_IDLE`
(resolves the `WAITING_INPUT`+`Stop` case): during the settle window the wire state is `WORKING`** — a
`Stop` from `WAITING_INPUT` **immediately drops the urgency** (the prompt is resolved; the session is no
longer "needs-attention-now") to this **non-urgent provisional `WORKING`** (NOT kept as urgent
`WAITING_INPUT`), and a `Stop` from `WORKING` simply stays `WORKING`. So the `IDLE` wire-emit is **withheld
for the settle window** (§14) — crawmux clears stuck urgency promptly but does **not** prematurely report
"done." If any genuine activity (`UserPromptSubmit`/`PreToolUse`/`PostToolUse`/`PostToolUseFailure`/
`permission_prompt`/`Elicitation`) arrives in the window, the session **stays/returns to
`WORKING`/`WAITING_INPUT`** (the provisional Stop was premature — Claude continued). **Only if the window
elapses with no further event does the StatusEngine emit `IDLE`.** (d) **After settling, the engine
does NOT use any turn-id-less "ignore stale activity" heuristic** (Claude provides no causal turn id, so such
a guess is unsound): a post-settle activity event moves the session back to `WORKING` (prefer "needs
attention"/WORKING over a possibly-wrong IDLE), and the **WORKING-stall timer** is the backstop that re-settles
a session that went quiet again. So: a delayed `SessionStart` can't demote a newer active state, a resolved
prompt always clears, a still-pending prompt is re-raised, a premature Stop never shows false-IDLE, and any
real activity is always surfaced rather than hidden. Mapping (the `Stop`→`IDLE` rows describe the *post-
settle* wire state):

| Claude Code hook event (or subtype) | Transition |
|-------------------------------------|-----------|
| `SessionStart` | → `STARTING`, then `IDLE` (a subsequent `UserPromptSubmit` drives `WORKING`) |
| `UserPromptSubmit` | → `WORKING` |
| `PreToolUse` / `PostToolUse` / `PostToolUseFailure` (a failed/retried tool call; Claude is still working) | → `WORKING` (refresh `last_activity_at`; `PostToolUseFailure` keeps a session that's retrying failing tools from being misread as stalled) |
| `Notification(permission_prompt)` (confirmed) — and `PermissionRequest` *if present* (R3) | → `WAITING_INPUT` (detail = tool/permission text) |
| `Elicitation` (an MCP server requesting mid-task user input via an interactive dialog; R3) | → `WAITING_INPUT` (summary `awaiting-elicitation[:server]`) |
| `ElicitationResult` (the elicitation was answered; R3 — **installed** so this clears the prompt) | → clears `WAITING_INPUT` → `WORKING` (refresh `last_activity_at`) |
| `PermissionDenied` *if present* (R3 — fires **only** for `auto`-mode classifier denials, **not** manual-dialog denials or `deny` rules) | **no status change** (the model may continue/retry); host emits a `denied` stall-hint → Coordinator `attention_reason = denied` |
| `Notification(idle_prompt)` | **refresh `last_activity_at` only — NOT a state transition** |
| `Stop` | → `IDLE` (the authoritative IDLE source; **clears `WAITING_INPUT`** + `pending_permission`; a later `permission_prompt` re-raises if a new prompt appears) |
| `StopFailure` (turn ended with an error; confirmed in 2.1.185) | → `IDLE` (turn ended) + host `error` stall-hint → Coordinator `attention_reason = error` (**not** WAITING_INPUT — Claude is not blocked on a prompt) |
| `SubagentStop` | no top-level change (still `WORKING`); optional note |
| `SessionEnd` | **advisory** hint only; authoritative `EXITED` is the PTY-EOF/`wait()` reap (§4.5) |
| PTY EOF / process reap | → `EXITED` (authoritative; with exit code) |
| any unknown/future event | logged; no state change (forward-compatible) |

**Defensive safeguard (primary backstop for missed-attention cases):** a `WORKING` instance with no
further hook activity for a configurable interval (§14) → the host emits a stall hint and the Coordinator
derives `attention_reason = stalled`.

**Hook-JSON extraction (concrete; R3 verifies against the installed Claude):** `hook-report` reads stdin
JSON and maps `event_name := hook_event_name`, `subtype := notification_type` (for `Notification`),
`detail := the sanitized message / tool fields (tool_name + args summary, permission text)`; `instance_id
:= CRAWMUX_INSTANCE_ID` and `token := CRAWMUX_STATUS_TOKEN` come from the env; the JSON `session_id` is
also extracted and **enforced** against the instance's expected Claude session UUID (§8.6 — an inherited
token alone is not sufficient). Absent fields are dropped. The async hook schema (`async`, the distinct
conversation-injecting `asyncRewake`/`rewakeMessage` to avoid, the seconds-valued `timeout`,
`StopFailure`, and the `permission_prompt`/`idle_prompt` subtypes) was confirmed against Claude 2.1.185.
The operator runs permissions `defaultMode: auto`, so `PermissionDenied` is the common attention signal.

### 8.3 Hook delivery mechanism
Two install modes; **per-invocation injection is the default** (leaves normal Claude usage untouched):

- **Primary — per-invocation injection:** the Host launches Claude (per the §4.4 launch grammar) with a
  generated `--settings` source adding the crawmux hooks for **that invocation only**. Verified against
  Claude 2.1.185: `--settings` **merges** ambient user/project hooks (does not replace), so crawmux's
  hooks coexist and non-crawmux sessions are unaffected. Never `--bare`.
  **Merge-semantics fallback (concrete, buildable):** the host does **not** try to recreate Claude's
  resolved hook-merge (which spans user/project/local/managed/plugin/skill/agent sources and is brittle to
  reimplement). The design separates two checks. **(1) Generic merge confidence** — a **cached probe** runs
  in a fully **isolated, no-side-effect environment** (a throwaway temp `HOME`/project with **only** a
  controlled lower-priority sentinel hook, so the operator's real user/project settings are never read or
  run) via `claude --settings <generated> -p <noop>`, asserting both crawmux's hook and the temp sentinel
  fire — this verifies the **generic `--settings`-merges-arrays semantics** of the installed Claude version
  (NOT the operator's specific hooks), or uses a future Claude settings-inspection command if one exists.
  **(2) Real per-session health** — because (1) cannot safely test the operator's real ambient merge, actual
  hook delivery for a *live* session is detected by the **first-event self-test**: a `claude` session that
  produces **no** recognized crawmux hook within the `STARTING` timeout is marked **`hooks-degraded`** (§8.1
  STARTING→UNKNOWN) — so a real-world merge failure surfaces as a visible degraded badge regardless of the
  probe. The probe is **bounded** (a few seconds; timeout → treat (1) as fail and prefer the global bundle). The result is
  **cached in a host-local file** under `${XDG_STATE_HOME}/crawmux/` (0600), keyed on `(claude --version,
  crawmux version, hash/mtime of the resolved user+project settings)` and **re-run by the launching host only
  when that key changes** (so it does **not** run on every `run`, survives upgrades correctly, and needs **no
  new Coordinator IPC** — the result is content-identical across hosts on the machine). **If it passes**, use the lightweight generated `--settings`. **If it
  fails** (a future Claude changed merge semantics and the sentinel is suppressed): if a **verified global
  bundle is installed**, fall back to it (`hooks-degraded` if it too is uncertain); **otherwise** (no bundle
  and `auto-install-on-first-run` off) **mark `hooks-degraded`, surface an actionable `run \`crawmux init\`
  to enable status reporting` message, and continue** — the session runs normally, only status is degraded.
  Never a fragile hand-rolled merge. `crawmux init --check` surfaces the current probe result + chosen path;
  the chosen path is logged.
- **Fallback — env-gated global bundle:** `crawmux init` installs hooks in **exec form** (each arg passed
  exactly — **never** shell-form `sh -c`, so a binary path with spaces and shell metacharacters are safe and
  the trusted hook path isn't re-tokenized). The generated settings is the **full Claude settings shape** — a
  top-level `hooks` map of **event name → matcher groups → handler array** — installing crawmux's handler on
  **every event the adapter (§8.2) consumes** (`SessionStart`, `UserPromptSubmit`, `PreToolUse`,
  `PostToolUse`, `PostToolUseFailure`, `Notification`, `Stop`, `StopFailure`, `SubagentStop`, `SessionEnd`,
  `Elicitation`, `ElicitationResult`), e.g.:
  `{ "hooks": { "PreToolUse": [ { "matcher": "*", "hooks": [ { "type": "command", "command":
  "<abs/path/to/crawmux>", "args": ["hook-report", "--source", "global"], "async": true, "timeout": 2 } ] } ],
  "Stop": [ { "hooks": [ { …same handler… } ] } ], … } }` (the per-invocation injected settings is the same
  shape with `--source injected`). The reporter is a
  **no-op when `CRAWMUX_STATUS_SOCK` is unset** (it checks the env, then discards stdin — **the deadline is
  authoritative, not the EOF: it reads/discards up to `max_hook_stdin` (a generous cap, well above a large
  `PostToolUse` `tool_input`/`tool_response`) OR until the short timeout, whichever comes first, then exits
  0** — it does NOT promise a full EOF drain for an arbitrarily large/slow stdin; in the common case it
  reaches EOF and the writer sees no broken pipe, and on the rare over-cap/timeout it still exits 0, at most
  a benign Claude-side write notice). `hook-report`
  reads `CRAWMUX_STATUS_SOCK`/
  `CRAWMUX_INSTANCE_ID`/`CRAWMUX_STATUS_TOKEN` **only** from the process environment, never from config/
  figment layering (so an ambient/config value cannot activate it). Install is append-preserving,
  idempotency-marked, refuses a **group/other-writable** settings file, and **records the installed hook
  command + a content hash of the crawmux binary** in the marker so **`crawmux init --check` detects drift/
  replacement** (a moved or swapped binary → failed check, since this is a trusted global hook path);
  `crawmux init --uninstall` removes it. Auto-install on first `run` is opt-in (§14), default off.
- **De-dup when both modes are present (distinct `--source`, D27):** the per-invocation injected hook
  command is `hook-report --source injected` (always reports) and the global-bundle command is
  `hook-report --source global`. crawmux sets `CRAWMUX_INJECTED_HOOKS=1` in the launched Claude's
  environment **only when the per-invocation hooks were actually injected** (not skipped by the §4.4
  allow-list); the **`--source global`**
  invocation **no-ops only when `CRAWMUX_INJECTED_HOOKS` is set** (a per-invocation hook is also present),
  while `--source injected` always reports — so in the **both-modes** case exactly one `HookEvent` is
  delivered per transition, and in **global-only** mode (marker absent) the global hook reports normally.
  The `CRAWMUX_INJECTED_HOOKS` marker is the **primary** de-dup (exactly one of the two hooks reports).
  A socket-side window is only a **conservative backstop**: it suppresses a frame **only** when it is
  near-identical to one just seen — same `(instance_id, event_name, subtype)` **and** an equal payload
  digest — within a very short window (~50 ms, config); genuinely-distinct events (different subtype/
  payload, or the same event-type legitimately recurring later) are **never** merged (when in doubt, keep
  both). It keys on arrival recency, not the unreliable `ts` value (§8.2)
  (asserted in §18, incl. a global-only test).

**Async, non-blocking (D23/D24):** generated/installed crawmux status hooks use the plain `async: true`
flag — **never** `asyncRewake`/`rewakeMessage`. **Non-blocking is guaranteed by `async: true` itself**
(background execution; only `asyncRewake` rewakes on exit 2); the always-exit-0/never-exit-2 rule is
**defense-in-depth** for the global-bundle/any-non-async case. The Claude hook-config `timeout` is in
**seconds** (1–2 s coarse backstop), distinct from hook-report's ~250 ms internal connect+write deadline.

**`hook-report` contract (tested invariants — §18):** always **exit 0** (even on panic); **never emit
exit 2**; **never block** (non-blocking connect+write, ≤ ~250 ms). It uses a **bounded streaming JSON
extractor**, NOT a full parse-into-memory: it reads stdin incrementally, pulls only the small top-level
fields it needs (`session_id`, `hook_event_name`, `notification_type`/subtype, and short tool identifiers
`tool_name` + a truncated args summary), and **never materializes the large `PostToolUse` `tool_response`/
`tool_input`** — **one bounded rule governs every path: read/extract up to `max_hook_stdin` bytes OR the
short timeout, whichever first, then exit 0; an early pipe close is tolerated (not an error)**. crawmux does
**not** promise to fully drain an arbitrarily large/slow stdin or to *never* produce a writer-side broken-
pipe notice — only that a multi-MB tool payload cannot blow the ≤250 ms deadline or the memory bound, and
that representative bounded payloads complete cleanly. Validates `CRAWMUX_STATUS_SOCK` (§13), writes one
`HookEvent` (§9.4); on any error drop/log/exit 0.

### 8.4 Status summary, attention reason & ranking
- **`status_summary` is host-produced via a redaction allowlist:** the **host** (which alone sees raw
  `detail`, never shipped to the Coordinator per §13) maps the hook event/subtype to a **closed enum of
  fixed category labels** — exactly: `starting`, `working`, `awaiting-permission`, `awaiting-elicitation`,
  `denied`, `idle`, `error`, `done`, `exited`, `stalled`, `unknown`, `hooks-degraded` (one per
  status×attention combination the dashboard renders; no open-ended set). An optional **tail** (on
  `awaiting-permission` = the tool name, on `awaiting-elicitation` = the MCP server name — e.g.
  `awaiting-permission:Bash`, `awaiting-elicitation:github`) is the **one** place a instance-derived token
  may appear and is **sanitized + length-capped + restricted to `[A-Za-z0-9_-]`**
  (so a verbose/secret-bearing MCP tool name like `mcp__srv__send_AKIA…` is truncated/stripped) — tool
  **arguments** and raw `detail` are never included. The dashboard string therefore cannot leak a secret
  embedded in a tool argument.
- **`attention_reason` is Coordinator-derived** from `status` + `liveness` + the host-supplied stall
  hint; values: `permission`, `idle`, `error`, `denied`, `exited`, `stalled`, `stale`, `degraded`.
  (`error` annotates an IDLE that ended via `StopFailure`; `denied` is a soft note on a still-`WORKING`
  session whose tool call was auto-denied — neither is `WAITING_INPUT`.)
- **Ranking** (viewers sort/highlight): `WAITING_INPUT` (urgent) > `IDLE(error)` > `IDLE` > `EXITED` >
  `WORKING(stalled)` > `degraded` > `WORKING(denied)` > `UNKNOWN` > `WORKING` > `STARTING`, ties broken by
  `last_activity_at`; a `stale` badge raises attention within a status. The **viewer additionally
  de-emphasizes the session it itself currently controls**. `WAITING_INPUT` (a live permission prompt) is
  the high-confidence "urgent" signal; `IDLE` is best-effort.

### 8.5 Non-Claude programs
For arbitrary programs (no hooks): status is `UNKNOWN` while the process lives, `EXITED` when it ends,
plus an optional **operator-set manual label** (`SetManualLabel`). A PTY output-activity heuristic is an
explicitly **deferred** enhancement, never authoritative for Claude sessions.

### 8.6 Status correlation
The **per-instance status socket is the authoritative routing channel**. The `HookEvent` carries
`CRAWMUX_INSTANCE_ID`, the per-spawn `CRAWMUX_STATUS_TOKEN`, **and the Claude `session_id` from the hook
JSON**. The StatusEngine attributes an event to the instance owning the socket and applies **two enforced
drops**: (1) drop/log any event whose `token` ≠ the live spawn token; (2) **drop/log any event whose JSON
`session_id` ≠ the expected Claude session UUID** recorded for this instance.

The second check is **not** merely a cross-check — it closes a real (non-malicious) confused-deputy: a
**nested** Claude (one launched from a crawmux-managed shell, or any descendant when the global bundle is
active) **inherits** `CRAWMUX_STATUS_SOCK`/`INSTANCE_ID`/`STATUS_TOKEN`, so the token alone matches and its
hooks would corrupt the **parent** instance's status. Each Claude has its **own** `session_id`, so enforcing
the match rejects the nested session's events. To make the expected UUID known, the host **always injects a
freshly-generated `--session-id <uuid>` when launching a recognized top-level Claude with hook status
enabled** (§4.4) and records it as the instance's expected `session_id`. **`--session-id` injection is
independent of the hook-delivery mode** — a crawmux-launched session injects it (and is fully enforced)
**whether its hooks arrive via per-invocation `--settings` or the global bundle**. The **only** ungoverned
case is a launch where injection was **skipped** (the §4.4 skip path — `--resume`/`--continue`/an
operator-supplied `--session-id`/a non-recognized launch — so the UUID is unknown); for it the host
**degrades** hook status (`hooks-degraded`, does not trust hook attribution) rather than risk cross-session
corruption. (So "degraded" tracks *injection-skipped*, **not** "uses the global bundle".) The host also exports the hook env (`CRAWMUX_STATUS_*`) **only**
for the recognized top-level Claude it launches, never broadcasting it. **`--session-id` injection is
*independent* of the hook-delivery mode:** the host injects `--session-id` whenever the §4.4 allow-list
permits, **regardless** of whether hook events will arrive via the per-invocation `--settings` or via the
global bundle — so the expected-UUID enforcement works identically in both modes. Token-only `hooks-degraded`
attribution is used **only** when `--session-id` injection is skipped (operator-supplied session flag),
rejected (acceptance fail-safe), or its echo doesn't match (verbatim fail-safe) — not merely because the
global bundle is the delivery path.

**Distinguishability premise + M0 release gate (FEAS-r5):** the defense assumes a **nested** Claude reports
a **different** `session_id` than its parent. This is the one premise without a fail-safe, so it is an
explicit **M0 release-gate experiment**: launch a crawmux-managed `claude`, have it spawn a *nested* `claude`
(e.g. via a Bash tool call), capture **both** processes' hook JSON, and confirm their `session_id`s differ
(and that the nested one is dropped by the parent instance). If a nested Claude is found to **reuse** the
parent's `session_id` (e.g. via an inherited `CLAUDE_*` env), the `session_id` enforcement cannot
distinguish them and the design **degrades to the token-only same-uid posture** (RC-1: same-uid threats are
out of scope) — documented and flagged, not silently assumed away. The expectation (verified at M0) is that
a nested interactive Claude gets its own fresh session.

**Acceptance dependency + fail-safe (FEAS-1):** injecting `--session-id <fresh-uuid>` assumes the installed
Claude **accepts a brand-new UUID for a fresh interactive session**. This is **verified at M0** (fresh-accept
+ reuse-reject). If the installed Claude does **not** accept a fresh `--session-id` (M0 finds it rejected/
ignored, or a launch returns `session_id_rejected`), the host does **not** hard-fail the primary `claude`
path: it **relaunches without `--session-id`** and runs in **`hooks-degraded` mode** (per the definition
below — `UNKNOWN` + reliable host-reaped `EXITED`, **not** trusted hook states; the operator sees a degraded
badge). Only a deliberate operator-supplied `--session-id`/`--resume` (the §4.4 skip path) keeps
`session_id_rejected` as a genuine spawn error.

**Verbatim-echo dependency + fail-safe (FEAS-2):** drop (2) assumes Claude **echoes the injected
`--session-id` UUID verbatim** in the hook JSON `session_id`. This is **verified at M0/M6** against the
installed Claude (the injected UUID must appear unchanged on `SessionStart`/`UserPromptSubmit`/`Stop`). To
keep a version drift from *silently* dropping **all** status: if the **first** token-valid hook event in the
`STARTING` window carries a `session_id` that does **not** match the injected UUID (so the verbatim-echo
assumption has broken), the host does **not** enter a silent drop-everything state — it falls back to
**`hooks-degraded` mode** (and logs the mismatch), so the operator sees a visible degraded badge rather than
a session stuck with no status.

**What `hooks-degraded`/token-only mode means (HIGH-r8 — it must NOT reintroduce the nested-Claude
corruption that `session_id` enforcement closed):** when `session_id` **cannot** be enforced (injection
skipped/rejected, or echo broken), a *nested* Claude inheriting `CRAWMUX_STATUS_*` could again report into
the parent's socket with a valid `token`. So in this mode the StatusEngine **does NOT trust hook-derived
fine-grained Claude states** (`WORKING`/`WAITING_INPUT`/`IDLE`): the instance is shown **`UNKNOWN` +
`hooks-degraded`**, with the **authoritative `EXITED`** (+ exit code) still coming from the host's own
`wait()` reap (§4.5) — never from a hook. (I.e. verified `--session-id` acceptance+echo is effectively a
**hard gate for claiming G7 hook-status fidelity**; without it the operator gets honest `UNKNOWN`/degraded
+ reliable EXITED, not possibly-corrupted hook states.)

---

## 9. Wire protocols

Four logical channels. Three are connection-oriented over Unix sockets with `LengthDelimitedCodec` (u32
BE length prefix; **per-channel `max_frame_length`** — a few MiB for `coord.sock` channels, and a
`VIEWER_HOST` value sized to the maximum supported grid so a full `ScreenSnapshot` always fits, §7.4;
oversized → typed error/drop), each opening with a single handshake. **The `Hello` prelude is a
fixed-layout, manually-encoded immutable byte header — NOT a postcard/serde struct** (postcard is not
self-describing, so a future incompatible `Hello` shape could fail to decode before it could report a
version mismatch). The prelude is exactly: `magic "CRWX"` (4 B) · `channel_id` (u8) · `proto_major` (u16
BE) · `proto_minor` (u16 BE) · `codec_id` (u8: 0=postcard, 1=json-debug) · `flags`/reserved (u8). Only
**after** the prelude validates does either side send an **always-postcard `HelloAck`** (postcard regardless
of the requested `codec`, so a peer can always decode a rejection — even one rejecting the `codec_id` itself;
the requested codec takes effect only for post-`HelloAck` frames when `ok = true`) — a postcard-stable
shape **`HelloAck { ok, error_code?, peer_role, peer_proto_major, peer_proto_minor, peer_pid,
live_instance_count?, message? }`** so a **rejection** (codec or `proto_major` mismatch) carries actionable
peer diagnostics (the running peer's role/version/pid + a safe live-instance summary for the upgrade
guidance) rather than an opaque close. `HelloAck` **accepts or rejects** the requested `codec`, and both
sides require **exact codec agreement** before any post-handshake frame — so a `--debug-protocol` viewer
and a normal Coordinator cannot silently disagree on JSON-vs-postcard. The `channel` field
(`HOST_COORD` | `VIEWER_COORD` | `VIEWER_HOST`) selects which channel-version the receiver validates and
which message set applies (there is **no `Hello.role`**; `Attach.role` carries controller/observer on
VIEWER_HOST). `HOST_COORD` and `VIEWER_COORD` share `coord.sock`, demuxed by `channel`. The fourth,
**STATUS (§9.4), is connectionless-style** (no `Hello`, postcard-only, a frame version byte). **Peer
credentials are checked at `accept()` before any framing state is allocated** on **all four** sockets
including STATUS (§13); a connection not completing `Hello` within a short deadline is dropped. **Version
policy (v1):** exact per-channel match; a mismatch is rejected at `Hello` with a typed, actionable error.
Against an already-running older Coordinator, the client surfaces the Coordinator's version + pid and the
live-instance set and instructs `crawmux serve --replace` after draining (no election loop); see R7.
Messages are the **contract** (name + fields + semantics); exact Rust types live in the implementation guide.

### 9.1 Session Host ↔ Coordinator (`coord.sock`, channel `HOST_COORD`)
Host → Coordinator: `ReserveId { host_id, instance_id }` (pre-spawn; §4.4 step 3) · `Register { host_id,
host_label, instance_id, name, description, host_pid, program, argv_repr, cwd, started_at, attach_endpoint }`
(`host_label` = the human-readable hostname/label for the dashboard's host column; `host_id` is the stable
UUID key — §10; **`argv_repr` obeys `persist-argv`** — the **full `argv`** vector when `persist-argv=true`,
else just `{ program_basename, argc }` (no argument values); the host builds it once so a command-line secret
never reaches the wire/Registry/Store, §12/§13; promotes the reservation) · `StatusUpdate { instance_id, status, status_summary?, stall_hint?, exit_code?, exit_reason?,
activity_at }` (`exit_code?`/`exit_reason?` are carried when `status = EXITED`, so the **live** EXITED
dashboard row shows the exit code before final `Deregister`; raw hook `detail` is **never** on this frame —
it stays host-local per §13) · `Heartbeat { instance_id, ts }`
· `Deregister { instance_id, exit_code?, reason }`. (`host_id` is bound at
`ReserveId`/`Register`; the single persistent connection is the routing context for subsequent
per-instance messages, so they need not repeat `host_id`. `instance_id` is retained on every message for
the v2 multiplexed-host model.)
Coordinator → Host: `IdResult { ok, resample? }` · `Ack { ok, message? }` · `ApplyMetadata { instance_id,
name?, description? }` (D17) · `Terminate { instance_id, grace_ms, force? }` · `FinalizeExited
{ instance_id }`.

### 9.2 Coordinator ↔ Viewer (dashboard, `coord.sock`, channel `VIEWER_COORD`)
Viewer → Coordinator: `Subscribe {}` (the Coordinator answers with one full `Dashboard { instances }`
snapshot, then streams `InstanceAdded`/`InstanceUpdated`/`InstanceRemoved` deltas on the same connection)
· `Query {}` (one-shot `Dashboard` then close; used by `attach`/`kill`/`ls` to resolve `<name|id>`) ·
`SetName { host_id, instance_id, name }` ·
`SetDescription {…}` · `SetNote {…}` · `SetManualLabel { host_id, instance_id, label }` · `Kill { host_id,
instance_id, force? }` (running → `Terminate`) · `Dismiss { host_id, instance_id }` (EXITED →
`FinalizeExited`) · `GetHistory { host_id, instance_id, limit? }` (for the detail pane) · `Unsubscribe`.
Every **mutating** request (`SetName`/`SetDescription`/`SetNote`/`SetManualLabel`/`Kill`/`Dismiss`) carries
a client `req_id` and is answered with an `Ack` so the viewer can confirm success / surface a failure.
Coordinator → Viewer: `Ack { req_id, ok, message? }` · `History { host_id, instance_id, events:
[{ ts, status }] }` (straight from the `status_events` table, §12 — the redaction-aware `status_summary` is
a current-state-only label, §8.4, not stored per historical event) · `Dashboard { instances: [InstanceInfo] }` · `InstanceAdded { info }` /
`InstanceUpdated { info }` / `InstanceRemoved { host_id, instance_id }`, where `InstanceInfo = { host_id, host_label, instance_id, name,
description, note?, manual_label?, program, cwd, status, liveness: live|stale, status_summary?,
attention_reason?, exit_code?, last_activity_at, started_at, attach_endpoint }`. **`InstanceAdded`/
`InstanceUpdated` carry the *full* `InstanceInfo`** (rows are small; no field-level patching). An
`InstanceUpdated` is emitted whenever any rendered/sort-affecting field changes — `status`, `liveness`,
`status_summary`, `attention_reason`, `name`, `description`, `note`, `manual_label`, `last_activity_at`,
or `exit_code` — and is **coalesced** on the Coordinator's dashboard tick (a burst of changes to one
instance collapses to one `InstanceUpdated` carrying the latest state; `last_activity_at`-only churn is
rate-limited). `status_summary` is the host-produced
allowlist label (§8.4), never raw detail; `argv_repr` (full `argv` only when `persist-argv=true`, else
basename+argc — §9.1) is retained in the Registry/Store but not projected into the dashboard row.
`attach_endpoint` realizes the description's "information on how to connect to that instance".

### 9.3 Viewer ↔ Session Host (attach/session, `<id>.sock`, channel `VIEWER_HOST`)
Viewer → Host: `Attach { role: controller|observer, steal?: bool, viewer_cols, viewer_rows }` · `Input
{ event: InputEvent }` (controller only; §7.5) · `Resize { cols, rows }` (controller only) ·
`RequestSnapshot { last_seen_seq? }` · `Detach {}` · `RequestNewWindow {}` (reserved for G10).
Host → Viewer: `Attached { granted_role, reason?, cols, rows, seq }` · `ScreenSnapshot {…}` · `ScreenDelta
{…}` (§7.4) · `Bell {}` · `ControllerChanged { you_are_now, cols, rows }` · `Exited { exit_code? }` ·
`Denied { reason }`. (The authoritative `cols,rows` are carried **only** inside `ScreenSnapshot` (a resize
is always a fresh snapshot, never a delta); `title` may appear in either `ScreenSnapshot` or `ScreenDelta`.
The snapshot is authoritative on any disagreement — there are no standalone `Title`/`Resized` messages,
D24/D27.)

`Bell {}` is emitted on a program BEL; the **attached** viewer renders a local audible/visual bell (config)
but it does **not** change `status`/attention in v1 (attention stays hook-driven, §8.4). `Denied { reason }`
is sent when an attach/request is refused — an attach to an unknown/finalized instance, a post-`Hello`
authorization failure, or `RequestNewWindow` in v1 (`reason: "unsupported"`, satisfying G10's reserved
reply). Observer pan is viewer-local (no message). `InputEvent` (crawmux-owned): `Key
{ code: KeyCode, mods: Modifiers, kind: press|repeat|release }`, `KeyCode` ∈ {`Char(grapheme)`, `Enter`,
`Tab`, `Backspace`, `Esc`, arrows, `Home`/`End`/`PageUp`/`PageDown`, `Insert`/`Delete`, `F1..F12`, keypad
keys}; `Modifiers` = {`ctrl`,`alt`,`shift`,`super`}; **paste framing** `PasteBegin`/`PasteChunk { text }`/
`PasteEnd` (host wraps in one bracketed-paste stream; over-cap truncated with a viewer warning). Mouse deferred.

### 9.4 hook-report → Session Host (status, `<id>.status.sock`, channel `STATUS`)
A minimal fire-and-forget channel matching `hook-report`'s tight deadline (§8.3): one **connection per
hook event**, **connect → write one frame → close**, **no `Hello`, no ack**. To prevent codec/version
skew (reporter and host can be different crawmux binaries after a global-bundle upgrade), the STATUS frame
**always uses postcard**. **Exact wire framing:** `u32` BE length prefix, then a `u8 frame_version`, then
the postcard-encoded `HookEvent { instance_id, token, session_id?, event_name, subtype?, detail?, ts }`
(`session_id` = the Claude session UUID from the hook JSON, required for the §8.6 enforced drop) — the total
bounded by a small `max_frame_length` (oversized → drop). The StatusEngine logs (distinctly from malformed)
and drops a version-skewed frame. The StatusEngine validates the per-spawn `token` **and the `session_id`**
(§8.6), applies the adapter (§8.2), and drops malformed/oversized/wrong-token/wrong-`session_id` frames.
The listener performs the **same `accept()`-time peer-cred rejection** as the other sockets (§13) **before
reading the frame** — the "no Hello" property does not exempt the cross-uid check; the token guard is for
the same-uid confused-deputy.

---

## 10. Socket & filesystem layout (v2 SSH-ready — D9)

Runtime root `$RT` is resolved and validated per §13; normally `$XDG_RUNTIME_DIR/crawmux`. Mode `0700`;
all sockets owner-only. **Every derived socket path is validated at startup against the platform AF_UNIX
length limit (~104–108 bytes); an overflow fails with an actionable error recommending a shorter
`--runtime-dir`** (the 8-char `instance_id` keeps this slack, but a long `$HOME`/`--runtime-dir` can still
overflow).

```
$RT/                          # validated, 0700, owned by the operator
├── coord.sock                # Coordinator control + dashboard socket
├── coord.lock                # election lock + readiness (pid, start_time, boot_id); mode 0600, O_NOFOLLOW
├── <instance_id>.sock        # per-instance viewer attach socket  (forwardable over SSH in v2)
├── <instance_id>.status.sock # per-instance hook status socket    (host-local; §9.4)
└── <instance_id>.json        # descriptor: host_pid, host_start_time, boot_id, child_pid, child_pgid,
                              #   child_start_time, host_id, instance_id, program, argv_repr (per persist-argv), cwd, argc
```

- **Persistence root** (config, SQLite DB, logs) lives under `${XDG_STATE_HOME:-~/.local/state}/crawmux/`
  (dir 0700, DB 0600 — §13) and `${XDG_CONFIG_HOME:-~/.config}/crawmux/`.
- **`host_id`** = a **stable `host_uuid`** generated once and persisted under `${XDG_STATE_HOME}/crawmux/`
  on first run (so a hostname change or duplicate hostname never strands persisted notes/history or merges
  unrelated hosts). The hostname / `host_label` is **display metadata only** (operator-overridable).
  `host_id` is the persistence/aggregation key `(host_id, instance_id)`. **Machine-binding (guards a state
  dir shared over NFS / a cloned home — important for the v2 multi-host key):** a **machine fingerprint**
  (e.g. `/etc/machine-id` / `gethostid`, hashed) is stored beside the UUID; on load, if the current
  machine's fingerprint **differs**, the host **regenerates a fresh `host_uuid`** (and logs it) rather than
  reusing one that would let two physical machines collide on the same `(host_id, instance_id)`.
- **`attach_endpoint`** is a **tagged value** — `LocalSocket(path)` in v1, generalizing to `Forwarded(...)`
  in v2 — so its validation rule can vary by transport (§13).
- **v2 mapping (not built in v1):** a remote `<instance_id>.sock` is forwarded via `ssh -O forward -L
  <local>:<remote>` over a `ControlMaster`-multiplexed connection; the Coordinator aggregates by
  `(host_id, instance_id)`.

---

## 11. Lifecycle & sessions

### 11.1 Start a Coordinator
`crawmux serve` (explicit; `--replace` to take over from a drained/exited older Coordinator; `--replace
--force` to forcibly take over a **wedged-but-alive** Coordinator, §5.4) or auto-start election spawning a
detached daemon (§5.4). Binds `coord.sock`, loads SQLite, runs reconciliation, listens.

### 11.2 Start an instance and attach
`crawmux run … -- <cmd…>` per §4.4; the run-process attaches as a controller viewer (with an initial
`Resize`) after the readiness handshake (§4.5) (G4). Detaching exits the run viewer.

### 11.3 Attach / detach / resolution
`crawmux attach <name|id>` and `crawmux kill <name|id> [--grace <s>] [--force]` resolve `<name|id>` by
issuing a `Query` to the Coordinator (the single directory of truth; descriptor files lack `name`/status),
matching first an exact `instance_id` (or unique id-prefix) then an exact `name`; a `name` matching
multiple instances is an error listing candidates as `host_id` + `instance_id` + `name`. An optional
`host_id:name|id` selector is reserved (parsed trivially in single-host v1). Names are case-sensitive. If
the Coordinator is unreachable these commands fail with an actionable error. `attach` connects a controller
viewer (downgraded to observer if a controller exists, unless `--steal`); detach exits the viewer.

### 11.4 Terminate & EXITED lifecycle (D16)
`crawmux kill` (or dashboard `K`, with a confirm prompt showing name/program/cwd) terminates a running
instance: viewer `Kill` → Coordinator `Terminate { grace_ms, force? }` → host §4.5 process-group teardown
(default grace 5 s, §14; re-issuing `Kill`/`K` during the grace escalates to `force=true` → immediate
SIGKILL) → reports `EXITED`. On any child exit the Host transitions to `EXITED`, keeps the final grid +
instance socket alive **read-only attachable**, and reports `EXITED` + exit code. The Coordinator keeps the
row until the operator **dismisses** it (`Dismiss` → `FinalizeExited`) or a configurable **linger timeout**
elapses (default: keep until dismissed; operators running many sessions may set a finite timeout to bound
the per-lingering-session daemon cost). **The Coordinator owns the linger timer** (it holds the EXITED row +
the timeout config): on expiry it **issues `FinalizeExited` to the owning host exactly as a `Dismiss`
would**. On dismissal/timeout the Host unlinks sockets/descriptor and exits; the Coordinator emits
`InstanceRemoved`.

### 11.5 `crawmux ls`
Resolves via a Coordinator `Query` and prints the dashboard contents non-interactively (`--json`;
`--history <id>` reads back status-event history).

### 11.6 Open a new window in the same context (G10 — reserved in v1)
A **viewer-initiated, local** convenience, deferred purely as effort-scoping (it does not depend on any v2
transport). v1 defines the viewer→host message (`RequestNewWindow`, §9.3) and the concept (a second
PTY/shell in the instance's working context) but does not implement it; the host replies `Denied
{ reason: "unsupported" }`. Scheduled in the §19 **v1.x** line.

---

## 12. Persistence (Coordinator SQLite — D11)

Embedded SQLite at `${XDG_STATE_HOME:-~/.local/state}/crawmux/crawmux.db` (file mode 0600; parent dir
0700 — §13). **Field mapping** (Registry ↔ wire ↔ SQLite): `started_at` = `first_seen`; `last_activity_at`
= `last_seen`; `status` = `last_status`; `last_status_change_at` is **in-memory only** (not persisted/
projected). **Clock domains:** the **authoritative** displayed timestamps (`first_seen`/`last_seen`/
status-history `ts`) are stamped by the **Coordinator's wall clock** at message receipt (one clock for the
whole dashboard). Any host-authored timestamp on the wire (`Register.started_at`, `StatusUpdate.activity_at`)
is **diagnostics-only** and never displayed/ordered-on — so a skewed host clock (and the deferred multi-host
case) cannot corrupt the dashboard's time view. The status-adapter
does **not** order by timestamps — it uses **state-precedence guards** (§8.2); `HookEvent.ts` is
diagnostics-only, never a causal key and never displayed.
- `instances(host_id, instance_id, name, description, manual_label, program, argv_repr, cwd, first_seen,
  last_seen, last_status, exit_code, **`lifecycle` (`active` | `lingering` | `finalized`), `finalized_at?`**,
  PRIMARY KEY (host_id, instance_id))` — `argv_repr` holds the **full
  argv only when `persist-argv=true`**, else basename+argc (§9.1), so a disabled-persistence install never
  writes argument values to SQLite. **No `last_status_detail`** by
  default (live detail is in-memory only; `persist-detail` adds a nullable, length-capped column).
  **`persist-argv` defaults to OFF (D37):** since D31 scopes G11 to name+description (argv is **not** needed
  for it) and command-line args / initial prompts can carry secrets, the durable `argv_repr` stores only
  basename+argc by default; an operator who wants full argv retained opts in (`persist-argv=true`). This is
  the SQLite persistence switch only — argv values are **never** in logs/debug/diag regardless (§13).
- `notes(host_id, instance_id, note, updated_at)` — operator's free-form memory (G11).
- `status_events(id PK, host_id, instance_id, ts, status)` — append-only state/timestamp history; event
  `detail` is not persisted by default (§13), opt-in persistence is length-capped.

Live state is authoritative in memory; SQLite is the durable record. **Lifecycle marker (prevents
finalized-session resurrection on restart, HIGH-r7):** `FinalizeExited` (operator `Dismiss`, dashboard `x`,
or linger timeout — §11.4) sets `lifecycle = finalized` + `finalized_at`. **On restart the Coordinator
loads only `active`/`lingering` rows into the dashboard** (and waits for their hosts to re-register, marking
non-re-registering ones stale); **`finalized` rows are retained *solely* for id-no-reuse + audit/history and
are NEVER shown or re-staled.** (A row also no-reuse-protects its `instance_id` regardless of lifecycle.)
metadata/notes are restored and matched by `(host_id, instance_id)`. **Precedence (D17):** operator edits are authoritative; a
host's `Register` seeds only first-seen instances, and for an instance with persisted operator metadata the
persisted value wins and is pushed back via `ApplyMetadata`. History retention configurable (default: keep
N days / M events per instance).

---

## 13. Security & trust model

**Trust boundary (D4/§1.2):** the operating-system **user account**. crawmux is single-operator; all v1
endpoints are Unix-domain sockets confined to the operator's own private runtime directory. Threats from a
**same-uid** process (including a tool Claude spawns) are **out of scope** (RC-1). v1 opens **no network
listeners**. The protections below defend against **other local users** (different uid).

**Descriptor hygiene — all host fds are `CLOEXEC` (normative; SEC/§4.5 spawn-safety invariant):** every
host-internal file descriptor — listening + accepted sockets, the SQLite handle, descriptor/lock files, log
files, pipes, and the pty **master** — is opened/created close-on-exec (`O_CLOEXEC`/`SOCK_CLOEXEC`/`pipe2`/
`accept4`, or `FD_CLOEXEC` set immediately after creation). This is what lets the PTY child spawn (§4.5/ID9)
omit an async-signal-unsafe post-`fork` fd-close loop: the only descriptors the execed program inherits are
the three it should (stdin/stdout/stderr → the pty slave). A non-`CLOEXEC` host fd would leak into the child
and (if it is the pty slave) defeat the master-EOF teardown — so new fd-creation sites must uphold this.

**Runtime-dir validation & creation (D22/D25/D26; SEC-1/SEC-R3):** resolution order `--runtime-dir` >
`CRAWMUX_RUNTIME_DIR` > config > `$XDG_RUNTIME_DIR` > a private `${XDG_STATE_HOME:-~/.local/state}/crawmux/
run` (never silently `/run/user/$uid`). The `crawmux` leaf is **created with `mkdir(0700)`
umask-independently** (never chmod-after-create); a pre-existing path is opened `O_NOFOLLOW` and must
already satisfy the invariant or crawmux fails closed. Validation: the resolved runtime dir must be a real
directory, owned by `geteuid()`, mode 0700. For the standard `$XDG_RUNTIME_DIR` case, root-owned
non-group/other-writable ancestors (`/run`, `/run/user`) are accepted. For a user-supplied/custom root, the
full chain from `$HOME`/a trusted root down is validated per-component (`O_NOFOLLOW`) as uid-owned and not
group/other-writable. **The non-XDG fallback is on persistent disk:** its mode-based guarantee assumes a
**local filesystem** — on a network home (NFS/CIFS) mode bits may not be honored, and unlike the sockets
(local-kernel AF_UNIX objects, peer-cred-protected, unreachable from another NFS client) the **durable
0600 files** (descriptors, SQLite DB, notes, status_events, argv) have **no peer-cred backstop**, so their
confidentiality is only as strong as that FS honors mode bits; crawmux `statfs()`-detects a network FS and
emits a startup warning (and may refuse `persist-argv`/`persist-detail`). Stale sockets/locks/descriptors
on the fallback are swept on startup (boot-aware via `boot_id`).
- **Persistence & config roots get the same validation (SEC-r5):** the SQLite/`host_uuid` persistence root
  (`$XDG_STATE_HOME/crawmux`, default `$HOME/.local/state/crawmux`) and the config root
  (`$XDG_CONFIG_HOME/crawmux`) are resolved and validated with the **same per-component `O_NOFOLLOW`
  anchor walk** (uid-owned, not group/other-writable, real directory, created 0700 umask-independently) as a
  custom runtime root — not a weaker check. Config files are read `O_NOFOLLOW` and **ignored if
  group/other-writable** (a tampered config must not silently redirect sockets/paths).

**Peer credentials (D22; SEC-2/SEC-3):** on every `accept()` — **before allocating framing/codec state**,
on **all four** sockets (incl. the no-`Hello` STATUS socket, before reading its single frame) — the
listener retrieves the peer uid (`SO_PEERCRED` Linux, `LOCAL_PEERCRED`/`getpeereid` macOS/BSD; a
connect-time snapshot) and rejects unless it equals `geteuid()`. Socket-file ownership and peer-uid are
**both** required; **gid is intentionally not part of the boundary** (single-uid model, §1.2 — no
group-ACL half-measure). If peer credentials cannot be determined, crawmux **fails closed**. A connection
not completing `Hello` within a short deadline is dropped (§9). **Per-platform peer-cred correctness is a
HARD v1 release gate** (it is the *entire* cross-uid defense, so it is treated like the libghostty M0/M1
gates — not a soft §20 R-item): an automated **§18 cross-uid test** runs on each supported OS in which a
**second uid** attempts to connect to every socket (viewer, status, coord, debug) and **must be rejected**;
the gate also asserts the macOS `LOCAL_PEERCRED` effective-uid/connect-time semantics behave as assumed. A
platform where this cannot be guaranteed is **not a supported v1 target**.

**Generated Claude `--settings` artifact (SEC-1):** crawmux passes the per-invocation hook settings
**inline as a JSON string** where Claude accepts it (no file on disk). If a file is required it is created
inside the validated 0700 `$RT` as `$RT/<id>.settings.json` with `O_CREAT|O_EXCL|O_NOFOLLOW` mode 0600
(umask-independent) — **never** in a shared/predictable temp dir — and unlinked on teardown.

**Safe (re)bind & lock (D22/D26; SEC-6/SEC-2):** sockets are bound to a temp path then atomically
`rename()`d over the well-known name. **Descriptor files** are created `O_CREAT|O_EXCL|O_NOFOLLOW` mode
0600 inside the validated 0700 dir. **`coord.lock`** (a persistent, reclaimable lock/readiness file) is
instead opened `O_CREAT|O_NOFOLLOW` mode 0600 **without `O_EXCL`** (it may legitimately already exist from
a prior Coordinator); the opener then `fstat`s owner/mode, acquires the exclusive `flock`, and only while
holding the lock truncates/rewrites the `(pid, start_time, boot_id)` readiness marker. The SQLite DB is created/opened mode 0600
(umask-independent) and `${XDG_STATE_HOME}/crawmux` is 0700; a startup check refuses group/other access on
the DB or its parent. The `coord.lock` readiness marker records `(pid, start_time, boot_id)`. The
Reconciler treats descriptor/lock content as advisory: it re-validates `(child_start_time, boot_id)`
against the OS **and confirms the target pid is owned by `geteuid()`** before signaling its group, so a
poisoned descriptor cannot direct a signal at a process the operator does not own.

**Hook reporter (SEC-3/SEC-4/SEC-L1/SEC-R5):** `hook-report` uses only Host-injected env
(`CRAWMUX_STATUS_SOCK`, `CRAWMUX_INSTANCE_ID`, `CRAWMUX_STATUS_TOKEN`) — **strictly the process
environment, never config/figment** — and does not re-resolve the runtime dir. It canonicalizes
`CRAWMUX_STATUS_SOCK` (`realpath`/`O_NOFOLLOW`) and checks structurally (a socket inside a 0700
`geteuid()`-owned dir, basename `<CRAWMUX_INSTANCE_ID>.status.sock`), else drops + exits 0 — **a
defensive-coding/correctness measure, not a cross-user isolation boundary** (isolation is the 0700 dir +
listener peer-cred). These validation syscalls are bounded by the same ~250 ms deadline (the status socket
is a host-local AF_UNIX object so `realpath` stays on local FS even on the network-home fallback; a slow
stat → drop + exit 0). The StatusEngine drops events whose per-spawn `token` does not match the live spawn
token. The global bundle command is an absolute path with a recorded content hash (`--check`); `crawmux
init` refuses a group/other-writable settings file. (Same-uid forging is out of scope, RC-1.)

**Untrusted text & secrets (D21; SEC-5/SEC-A1/SEC-L6):** all program/hook-sourced strings rendered in the
TUI are sanitized to printable text (control/escape bytes stripped/escaped) and length-capped. Hook
`detail` can contain secrets, so it is **not persisted by default** (§12) and **never shipped to the
Coordinator**; the dashboard carries only the **host-produced allowlist `status_summary`** (§8.4); full
live detail appears only in the live attached grid (Claude renders the prompt). Log files are mode 0600;
the optional debug log socket lives under the 0700 runtime dir with the same peer-cred check. Raw PTY
output, typed input bytes, snapshot cell contents, the operator-supplied **`argv`** (which may carry a
prompt/secret — persisted to the 0600 DB by design under `persist-argv`, but **never** written to tracing
logs), and the per-spawn `CRAWMUX_STATUS_TOKEN`/`HookEvent.token` are **never** logged (even at trace; a
token-mismatch diagnostic logs a fixed placeholder or a non-reversible short hash, never the token), and
`--debug-protocol` redacts
`Input`/`ScreenSnapshot`/`ScreenDelta`/`HookEvent` payloads (sizes/metadata only).

**Viewer-side `attach_endpoint` validation (SEC-r7):** the `attach_endpoint` the viewer receives comes from
the Coordinator (trusted, same-uid) but the viewer **does not connect blindly** — for a v1 `LocalSocket(path)`
it **re-validates the path** with the same rule it would apply to any socket it opens: the path must resolve
(`realpath`/`O_NOFOLLOW`) to a socket **inside the operator's own 0700 runtime dir** owned by `geteuid()`,
else it refuses. (The connect itself is still backstopped by the host's `accept()`-time peer-cred check.)
**v1/v2 reconciliation (SEC-7/SEC-L5):** v1's peer-uid==owner check is satisfied for the v2 SSH transport
because an SSH local-forwarded Unix socket terminates on the remote host connected by the remote `sshd` as
the operator's own uid. The `attach_endpoint` tagged enum (§10) reserves a seam so a forwarded endpoint is
validated by a transport-specific policy rather than the local 0700-ancestor walk.

---

## 14. Configuration

`figment`-layered: built-in defaults < `${XDG_CONFIG_HOME:-~/.config}/crawmux/config.toml` < environment
(`CRAWMUX_*`) < command-line flags (a negative flag like `--no-coordinator-autostart` overrides the
positive config key). Notable keys: runtime-dir override (resolution per §13), `host_label`, default
program (`claude`), `default_size` (80×24), coordinator auto-start (on/off) and `coordinator_idle_shutdown`
(default never), **hook install mode** (per-invocation | global-bundle) and **auto-install-on-first-run**
(default off), log level/targets, status-history retention, **persist-detail** (default off),
**persist-argv** (default **off**, D37), EXITED linger timeout (default: keep until dismissed), liveness intervals
(heartbeat 5 s, missed threshold 3, restart grace 10 s), STARTING→UNKNOWN timeouts (claude 60 s /
non-claude immediate), WORKING-stall interval (default 120 s), reconciler period (default 30 s),
**ReserveId TTL** (default 30 s — comfortably greater than worst-case Register latency), **Hello-completion
deadline** (default 5 s), **generated-`--session-id` rejection window** (`session_reject_window_ms`, default
500 ms; `0` disables — the §4.5/§8.6 pre-readiness probe for a fast startup rejection of an injected
`--session-id`, triggering the one relaunch without it), **election attempt cap / poll backoff** (default ~10 attempts over ~5 s),
delta dirty-fraction threshold (0.5), **kill grace window** (5 s), **per-viewer write deadline** (default
5 s), per-channel `max_frame_length` (**derived** from the grid caps for `VIEWER_HOST`, §7.3; a few MiB for
`coord.sock` channels) + the **hard frame ceiling** (default 16 MiB), **grid caps** (`max_cols` **400** /
`max_rows` **160** / `max_cells` **64 000** / `max_glyph_bytes` 64 / `max_paste_bytes`; configs whose derived
worst-case frame exceeds the ceiling are **rejected at startup**, §7.3), `working-stall` interval
(default 120 s), **`pending-idle` settle window** (default ~1.5 s, §8.2), `auto-install-on-first-run`
(default off), `persist-detail` (default off), observer pan keys, `--debug-protocol` toggle, and VtBackend
selection (`ghostty-vt` **default** | `alacritty` | `vt100` fallbacks). Keybindings (detach chord, dashboard keymap, pan) are
config-overridable.

---

## 15. Error handling & resilience

- **Coordinator down (cold start):** `run` requires a reachable Coordinator and **fails before spawning**
  if none can be started (§4.4). For an already-running instance, a Coordinator that later goes down does
  not stop it (terminal I/O bypasses the Coordinator); the host's CoordinatorClient retries with backoff;
  viewers show "coordinator unavailable" and reconnect; `attach`/`kill`/`ls` fail with an actionable error.
  A dropped host↔coordinator connection during a Coordinator restart does **not** mark the instance dead
  (§5.5). A **wedged-but-alive** Coordinator (connectable but unresponsive past the `Hello` deadline) makes
  `run`/`ui` fail-before-spawn with an error pointing to `crawmux serve --replace --force` (§5.4).
- **Session Host crash:** the direct child is HUP'd by PTY-master close (descendants in other groups are
  best-effort, §4.5); the Coordinator sets `liveness = stale` on missed heartbeats; `kill -9` orphans are
  reconciled to `EXITED` by the Reconciler (startup **and** periodic) with `(child_start_time, boot_id)` +
  `geteuid()`-owner guards. Other instances unaffected.
- **Viewer disconnect / stall:** a disconnect frees that viewer's buffers; on reconnect a fresh snapshot
  (§7.4). A viewer whose write stalls beyond the deadline is disconnected (§7.4). Controller detach triggers
  handoff (§6.4). A viewer that cannot reach a stale `attach_endpoint` reports "host unreachable".
- **Backpressure:** bounded `mpsc` channels and per-viewer delta coalescing (≤ one pending frame) prevent
  a slow viewer from stalling the PTY read loop; per-viewer memory stays bounded (§7.4).
- **Protocol mismatch:** rejected at `Hello` with a typed, actionable error (§9); the upgrade path is
  surfaced rather than looped (R7).
- **Socket cleanup:** stale sockets/descriptors removed under `coord.lock` by the Reconciler on startup and
  periodically (§4.5, §5.4, §13).

---

## 16. Observability

`tracing` with an env-filter; logs go to per-process files (mode 0600) under `${XDG_STATE_HOME}/crawmux/
logs/` (and/or an optional debug socket under the 0700 runtime dir with the same peer-cred check) —
**never** to a stdout owned by the TUI. Each line is tagged with `host_id`/`instance_id`/role. Per §13, raw
session content is never logged. `crawmux ls --json` and a Coordinator diagnostics command aid inspection.

---

## 17. Performance targets (v1, local)

- **Scalability envelope (the core "many sessions" goal — v1 acceptance target):** **≥ 50 concurrent active
  sessions** on one host with one dashboard viewer + one attached session, within bounded **crawmux
  overhead** — the budget is measured **excluding the managed child processes** (the child Claude/program
  RSS is the child's, not crawmux's): a per-instance **crawmux** budget of roughly **< ~30 MB RSS** (host
  daemon + VT grid + ring buffer), **a small constant FD count** (PTY + ≤ a few sockets), and **near-zero
  idle CPU** (a 5 s heartbeat, no busy-polling); the Coordinator's dashboard fan-out stays within the §17
  cadence at this count. **Two gates (the stub test alone does not prove the *Claude* load the product is
  for):** (i) a **50× *stub*-PTY** test measures **crawmux overhead** (RSS/CPU/FD excluding the managed
  children) — it isolates the daemon/coalescing cost, and is *labeled as such*, not as the Claude-scale
  proof; (ii) a **smaller required real-Claude scale gate** (e.g. **≥10 concurrent real `claude` sessions**)
  exercises the actual hook/VT/interaction load end-to-end (status churn correct, dashboard responsive, no
  hook backlog) — this is the representative "many sessions" validation. (Counts beyond these are a tuning
  concern, not a v1 gate.)
- Keystroke-to-PTY latency: target < ~5 ms locally.
- **End-to-end echo (typed-char-to-redraw):** ≈ input path (< ~5 ms) + up to one delta tick (≤ 16.6 ms);
  the host's small-diff **early-flush** (§7.4) shortens this for single-key edits so echo feels instant.
- Per-turn status-hook overhead (success path): target < ~10 ms; because hooks are `async` (§8.3) it must
  not gate the turn at all; a deliberately-stalled StatusEngine must not extend a turn beyond the
  (seconds-granularity) hook `timeout`.
- Screen update cadence: deltas coalesced to ≤ 60 fps per viewer; full snapshots only on
  attach/resize/`RequestSnapshot`/dirty-threshold. Per-tick diff CPU is O(grid × viewers), acceptable for
  the single-operator/few-viewers v1 scope.
- Throughput: sustain high-volume output without unbounded memory growth — the **host's VtBackend** caps
  its internal scrollback buffer (a memory bound; this is distinct from the §1.2 non-goal, which is that
  **viewers** do not expose scrollback *navigation* — the snapshot/delta carries only the visible grid) +
  ≤ one pending frame per viewer; memory O(grid × viewers). Each EXITED-lingering session keeps a resident host
  daemon (process + a few FDs + a 5 s heartbeat); bound via the EXITED linger timeout (§11.4).

Targets, validated by §18, not hard real-time guarantees.

---

## 18. Testing strategy

- **Unit:** status adapter (idle_prompt refresh-only, `Stop`→IDLE, `StopFailure`→attention, **`Stop`/
  `StopFailure` clears a resolved `WAITING_INPUT` (manual-deny path) while a *subsequent* `permission_prompt`
  re-raises it**, late-`SessionStart` recovery, WORKING-stall, STARTING→UNKNOWN claude-vs-non-claude +
  hooks-degraded); **`session_id` enforcement (a hook event with an inherited/matching token but a
  non-matching `session_id` — the nested-Claude case — is dropped; degrade-when-`--session-id`-skipped)**;
  attention ranking incl. liveness badge + viewer-side attached-controller suppression; `status_summary`
  allowlist (no instance bytes echoed); config layering/precedence; `instance_id` reserve/collision;
  runtime-dir resolution/creation/anchor validation + AF_UNIX path-length overflow; `<name|id>` resolution;
  `InputEvent`→bytes matrix + paste framing; Claude launch grammar (recognition, flag-collision no-inject,
  insert-after-argv0, generic argv unmutated); hook-JSON extraction (`hook_event_name`/`notification_type`/
  tool fields; env-only ids).
- **VtBackend golden snapshots:** recorded PTY streams → neutral grid (cells/attrs/cursor/wide/RGB+Default)
  via `insta`; **`OSC 10/11/12` default-color golden** (effective `default_fg`/`default_bg`/`cursor_color`
  carried as concrete RGB on the wire). **Milestone-1 gate (D20):** real Claude capture vs. a raw-byte/
  reference-terminal reference + per-version mode-flag reachability + **render-state dirty-row delta path +
  benchmark gates** (§7.2(d)); scroll-heavy reconstructs bit-identically.
- **Performance / budget:** a **max-grid multi-viewer stress test** (worst-case `ScreenSnapshot` × N viewers
  stays within the derived `max_frame_length`/frame ceiling and the §17 targets; an over-budget config is
  rejected at startup); a **≥50-session scalability stress test** (§17 — spawn 50, drive status churn, attach
  one + one dashboard; assert aggregate RSS/CPU/FD within budget and the dashboard stays responsive).
- **Wire codec:** round-trip every message on all channels; `Hello` postcard-always then codec switch;
  **codec-mismatch rejection** (a `json-debug` `Hello` to a postcard-only peer is rejected at `HelloAck`,
  not silently mis-decoded); postcard/JSON equivalence post-`HelloAck`; STATUS postcard-only + frame-version
  skew detection; version mismatch; per-channel `max_frame_length` overflow (incl. a max-grid `ScreenSnapshot`
  fitting `VIEWER_HOST`); delta-op application; **seq-gap test via deliberate frame-drop injection**; paste
  reassembly; `HookEvent` token validation.
- **PTY integration:** trivial programs; grid/resize/EOF→`EXITED`; a **device-query** (cursor-position-
  report / primary-DA) gets the VtBackend-emitted response written back to the PTY master (§7.1); fast
  non-zero exit → a closed `exit_reason` enum on the wire while the raw PTY ring buffer stays host-local
  (not shipped/logged); the child's `TERM`/`COLORTERM` is
  the pinned identity (§4.4).
- **Hook integration:** Claude hook JSON → `hook-report` → §9.4 → StatusEngine; transitions; wrong/absent
  token drop; **a hook event whose `session_id` ≠ the instance's expected Claude UUID (nested-Claude /
  inherited-token confused-deputy) is dropped (§8.6)**; `hook-report` no-ops without `CRAWMUX_STATUS_SOCK`, **and an ambient/config-sourced
  `CRAWMUX_STATUS_SOCK` does NOT activate it** (env-only); always exits 0 (panic; socket absent/refusing/
  non-reading) within the deadline; never exits 2; rejects a wrong basename; the no-op path applies the
  **one bounded read rule** (≤`max_hook_stdin` bytes or timeout, early pipe-close tolerated, §8.3) and exits 0
  — tested only that a **representative bounded payload** completes without broken-pipe noise (no unconditional
  full-drain guarantee); generated hooks use plain `async` (no `asyncRewake`/`rewakeMessage`)
  + seconds `timeout`; **exactly one** HookEvent per transition when both install modes present (the
  `--source global` hook no-ops under `CRAWMUX_INJECTED_HOOKS` while `--source injected` reports), incl. a
  **global-only** mode test asserting the global hook reports when no marker is set.
- **Settings merge:** installed claude + crawmux `--settings` + a sentinel ambient hook → **both** fire
  (milestone-6 gate).
- **Daemonization/handoff/teardown:** daemon detached before child spawns; child is its own session leader;
  terminal close kills only the viewer; readiness reports success/failure/EOF-only; `Terminate` escalates
  SIGTERM→grace→SIGKILL on the child's group and `wait()`s the direct child (descendant reaping best-effort);
  `kill -9` orphan reconciled by a periodic Reconciler (owner + boot_id guards).
- **Concurrency:** two simultaneous `crawmux run` elect exactly one **detached** Coordinator (incl.
  winner-dies-mid-bind re-election, post-connect Hello-timeout re-entry); quitting the launching client
  does not stop the Coordinator; reservation prevents a duplicate id; controller arbitration grants exactly
  one controller; handoff promotes the longest-attached observer.
- **Security:** runtime-dir creation/anchor validation accepts standard `$XDG_RUNTIME_DIR` but refuses
  group/other-writable custom roots / non-dir leaves; DB/state dir + `coord.lock` 0600/0700; peer-cred fails
  closed on all four sockets; `init` refuses a group/other-writable settings file; boot_id guards across a
  simulated reboot; slow-viewer write-deadline disconnect; observer pan clamping.
- **End-to-end:** Coordinator + Host + headless viewer; Hello → reserve → register → status updates (incl.
  liveness/attention_reason/status_summary) → attach (initial Resize) snapshot/deltas → metadata edit
  precedence → kill/Terminate (grace→force) → EXITED-linger → dismiss/`InstanceRemoved`.

---

## 19. Phasing / roadmap

**v1 (this spec) — local, single-host, TUI.** Coordinator + Session Host + TUI viewer over Unix sockets;
Claude-hook status; SQLite persistence; **`libghostty-vt` VtBackend** (validated; `alacritty_terminal`
fallback). Delivers G1, G3–G7 and
the operator-confirmed G11 slice (name+description, D31), **G2 via the host-side `libghostty-vt` VtBackend** (operator-chosen default, D29;
`alacritty_terminal`/`vt100` as fallback/test backends) with the operator-confirmed viewer neutral-cell
rendering (D30), and G8 for the local trust boundary; G9/G10 designed-for
but not built.

Suggested v1 internal milestones (detailed in the implementation guide):
1. `VtBackend` trait + **`libghostty-vt` backend** (Zig build of a pinned Ghostty commit + bindgen FFI,
   CI-gated) with `alacritty_terminal`/`vt100` fallbacks + per-version mode-flag conformance + **real-Claude
   raw-byte fidelity gate (D20/D29)** + golden snapshots (scroll-heavy + RGB/Default + query-response).
2. PTY backend spike (**outcome: raw `nix` `openpty` + async-signal-safe pre-exec — `portable-pty` rejected,
   ID9**) + Session Host supervisor (daemonize-first / readiness pipe / process-group teardown / direct-child
   reap / orphan-reap) — headless.
3. Wire protocol + codec + `Hello` (postcard-prelude) on the three connection channels + §9.4 STATUS
   (postcard + version byte + token), `InputEvent`, paste framing, delta ops, `max_frame_length`,
   AF_UNIX path-length validation.
4. Coordinator (detached auto-start, election, ReserveId, liveness incl. `liveness`/`attention_reason`) +
   registry `(host_id, instance_id)` + SQLite (0600) + dashboard fan-out + `Query`.
5. TUI viewer: dashboard (description/note + detail pane + keymap incl. kill + liveness badge) + attached
   view (+ observer pan) + host-side input encoding.
6. Status: hook adapter + `hook-report` (async, token, de-dup, env-only) + StatusEngine + status_summary
   allowlist + attention model + install modes + Claude launch grammar + settings-merge acceptance test.
7. `crawmux run` auto-attach (initial Resize) + kill/EXITED lifecycle + end-to-end glue + tests.

**v1.x (local, no transport work):** `RequestNewWindow` implementation (G10) — a second PTY/shell in the
instance context.

**v2+ (deferred, designed-for):**
- Remote/multi-host over SSH (ControlMaster multiplexing; `direct-streamlocal` forwarding of §10 sockets;
  cross-host aggregation by `host_id`) — completing the remote half of G8/G9. **Registration/discovery
  sketch (so "designed-for" is substantiated, not just reserved):** the local Coordinator gains a
  **remote-import bridge** — for each configured remote, it opens an SSH-forwarded connection to that host's
  `coord.sock` (a `HOST_COORD`-like *aggregation* channel), pulls its instance set + status stream, and
  merges them into the dashboard keyed by `(host_id, instance_id)`; metadata edits / `Kill` / attach are
  routed back over the same forwarded channel (attach additionally forwards the per-`<instance_id>.sock`).
  No central registry/discovery service is required — the operator's SSH config *is* the host list.
- libghostty-vt is **already the v1 default** VtBackend (D29); the only v2 work here is relaxing/unpinning
  its CI gate (§7.2 milestone-1 C-symbol audit) once a stable tagged C ABI ships.
- Native GUI viewers (Linux/macOS/Windows); Windows ConPTY support for hosts.
- Optional mutual-TLS transport; session-to-disk recovery across reboots (incl. Claude `--resume`); mouse
  forwarding; OSC-8/underline-style/image fidelity; cross-channel protocol-version compatibility.

---

## 20. Risks & open questions

- **R1 — libghostty-vt maturity (operator-accepted, D29):** the operator chose libghostty-vt as the v1
  default, accepting its pre-1.0 unstable C ABI + Zig build toolchain + pinned-Ghostty-commit cost. Mitigated
  by pinning + CI-gating the ABI. **libghostty-vt working is a HARD v1 release gate for G2** (§7.2): the
  `VtBackend` trait keeps `alacritty_terminal`/`vt100` **only for development/test cross-checks and a
  *degraded-preview* build that is explicitly flagged "G2 not met"** — they are **not** a clean v1 ship.
  If the §7.2 milestone-1 **C-symbol audit** finds grid-read/render-state unreachable on the pinned commit,
  that is a **v1 blocker** escalated to the operator (re-pin a newer Ghostty commit, fix the binding, or
  explicitly re-scope), not a silent fallback ship. (`coder/boo` demonstrates the host-holds-grid
  **architecture** on libghostty-vt — via its Zig API, not the C-ABI/Rust path crawmux uses — so the
  C-symbol audit is what de-risks crawmux's specific binding.)
- **R2 — hook contract stability:** event names/`Notification` subtypes/permission-mode behavior and
  notification suppression may evolve; mitigated by the versioned adapter (§8.2), the WORKING-stall
  safeguard, and implementation-time verification.
- **R3 — Claude flag/field verification (milestone-6 gates):** `--session-id` (and rejection-on-reuse),
  `--settings` hooks-merge, `--resume`/`--fork-session`, the plain `async` field (vs `asyncRewake`), the
  hook `timeout` unit (seconds), `StopFailure`, and the hook-JSON field names must be re-verified against
  the installed Claude (the async schema + `StopFailure` were confirmed against 2.1.185).
- **R4 — VtBackend fidelity (gated by D20/D29):** `libghostty-vt` must reproduce Claude's alternate-screen
  TUI and expose the needed mode flags (else the side mode-tracker); milestone 1 validates against a raw-byte
  reference; the pinned Ghostty commit + the FFI bindings are CI-guarded against ABI movement, with
  `alacritty_terminal` as the cross-check/fallback.
- **R5 — Multi-viewer semantics:** v1 fixes single-controller arbitration + handoff + observer read-only pan
  (§6.4); multi-controller co-editing is out of scope.
- **R6 — IDLE precision:** no "human is typing" hook, so `IDLE` is best-effort; mitigated by ranking
  `WAITING_INPUT` above it and viewer-side suppression of the attached-controller session (§8.4).
- **R7 — Upgrades:** exact per-channel version match means adopting a new crawmux version may require
  draining sessions; a mismatch surfaces the running Coordinator's version/pid and instructs `crawmux serve
  --replace` (no election loop). The STATUS frame version byte makes a hook-report/host skew diagnosable.
- **R8 — Coordinator is a start-time single point of failure (mitigated):** a reachable Coordinator is
  required before spawn (D25), so a *wedged-but-alive* Coordinator blocks new sessions; mitigated by the
  `crawmux serve --replace --force` escape hatch (§5.4) + a clear actionable error (running instances and
  their viewers are unaffected — terminal I/O bypasses the Coordinator). A future option could relax to an
  offline-spawn-then-register mode if this proves painful.

---

## 21. Traceability summary

Every description goal G1–G11 maps to a section (§1.1 table). **v1 fully delivers G1, G3–G7, and the
operator-confirmed G11 slice** (name+description tagging; status-history is an optional audit aid and
transcript recall is de-scoped, D31) on a single host. **G2 is delivered host-side and substituted viewer-side (D30):** the **host runs
`libghostty-vt`** (the named engine, v1 default, operator-confirmed D29) to maintain the authoritative
grid — faithful to the description's client-side "use libghostty-vt to run the program". For the
description's viewer-side "use libghostty to display", the
**operator confirmed (D30)** that the v1 viewer renders the host's neutral cell model via ratatui (no
viewer VT engine) — research-validated (`coder/boo`, tmux/WezTerm/mosh) as giving correct reattach-redraw —
with a future native GUI viewer able to use libghostty's renderer. G7's "working/waiting/done" is realized as WORKING / WAITING_INPUT / (IDLE + EXITED) plus
STARTING/UNKNOWN robustness states, with liveness/attention as separate fields. **G8 is delivered for v1's
local trust boundary** (named Unix sockets + filesystem permissions + fail-closed peer-credential checks),
with the description's **SSH-secured *remote* connection being the v2 portion of G8 (= G9)**. **G9
(multi-host)** is v2; **G10 (viewer-initiated, local new-window-in-context)** is a local v1.x feature
deferred purely as effort-scoping (not gated on v2). Protocol/socket affordances are reserved (the
`(host_id, instance_id)` key, `attach_endpoint` enum, and `RequestNewWindow` message) so the deferred goals
require no redesign. Foundational and author-chosen decisions are in `loop/spec-decisions.md`; rejected
review concerns in `loop/spec-concerns-rejected.md`.
