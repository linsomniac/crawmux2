# Changelog

All notable changes to crawmux are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] — 2026-07-06

First release: **crawmux v1 — the local, single-host TUI.** One operator can
launch, watch, attach to, and remember many [Claude Code](https://claude.com/claude-code)
sessions from a single terminal dashboard, with per-session status mirroring
Claude's working / waiting-for-input / done states so the session that needs
attention is easy to find.

The trust boundary for v1 is the OS user: all IPC is over Unix-domain sockets
with peer-credential checks and `0700`/`0600` runtime files; there is no network
surface. Multi-host / cross-OS coordination is designed-for but deferred to v2.

### Added

- **Session Host** (`crawmux run`) — launches a program under a raw-`openpty`
  PTY with an async-signal-safe pre-exec spawn, daemonizes, and supervises the
  child; the VT engine reconstructs a backend-neutral grid model.
- **VT backends** — a `VtBackend` trait with the pinned **libghostty-vt** crate as
  the v1 runtime default, plus `alacritty_terminal` and `vt100`, cross-checked by a
  backend-matrix golden so the backends agree on the reconstructed neutral grid.
- **Coordinator** (`crawmux serve`) — an in-process registry with a SQLite store
  (metadata, notes, and status history with retention), an attention model, and
  leader election with force-replace and orphan reconciliation.
- **TUI viewer** (`crawmux ui` / `crawmux attach`) — a `ratatui` dashboard of the
  four per-session fields with session swap and attention highlighting, plus an
  attached full-screen view with input forwarding.
- **Status pipeline** — Claude Code status hooks feed a per-instance status
  engine (working / waiting-for-input / idle / exited), with a summary allowlist,
  stall-hint diagnostics, a WORKING-stall backstop, and a STARTING→UNKNOWN
  hooks-degraded path.
- **Wire protocol** — length-delimited framing with postcard (default) and a
  JSON debug codec; six index-pinned channel enums across the host, coordinator,
  and viewer.
- **Session metadata** — name + description + note tagging for fast context
  switching, with operator-edit precedence that survives restarts.
- **Headless survival** — a running session survives a permanent Coordinator
  outage: the host keeps serving and retries reconnection, ending only when the
  child itself exits.
- **CLI** — `run`, `attach`, `ls`, `kill`, `ui`, `serve`, `init`, `diag`, and the
  internal `hook-report` fast path; `crawmux init` installs/verifies the Claude
  hook bundle.

### Security

- Peer-credential (`SO_PEERCRED` / `getpeereid`) trust boundary on every accept
  path — a connection from another OS user is refused; verified by a real
  cross-uid integration gate.
- Secrets (tokens, raw argv, session-id values, tool names) are never logged;
  optional argv/detail persistence is off by default and auto-disabled on a
  network filesystem.

### Not yet included

- **v1.x** — new-window requests (`RequestNewWindow`, G10; currently answered
  `Denied{unsupported}`).
- **v2** — multi-host / remote-over-SSH coordination (G9), native GUI viewers,
  mutual-TLS, and session recovery.

[0.1.0]: https://github.com/linsomniac/crawmux2/releases/tag/v0.1.0
