# crawmux

A client–server terminal **session coordinator** for running many [Claude Code](https://claude.com/claude-code)
processes: one operator can control, interact with, and remember many sessions from a single TUI; session
status mirrors Claude's working / waiting-for-input / done states so it's easy to find the session that needs
attention.

v1 is local single-host (Unix-domain sockets, peer-credential trust boundary = OS user), with a `ratatui`
TUI viewer and status sourced from Claude Code hooks. Multi-host / cross-OS coordination is designed-for but
deferred to v2.

> **Status: v1 complete — [`0.1.0`](CHANGELOG.md).** Every milestone and cross-cutting gate on
> [`loop/checklist.md`](loop/checklist.md) is done and the full workspace suite (including the
> `libghostty-vt` backend) is green. The design lives in [`loop/`](loop/) — start with
> [`loop/toc.md`](loop/toc.md); the release notes are in [`CHANGELOG.md`](CHANGELOG.md).

## Build prerequisites

- **Rust** — pinned by [`rust-toolchain.toml`](rust-toolchain.toml) (1.94.1 + `rustfmt`, `clippy`). With
  `rustup` installed, the toolchain is selected automatically.
- **Zig 0.15.x** — required only for the `libghostty-vt` VT backend (the v1 runtime default). It is **not**
  needed for the default build: the `ghostty-vt` Cargo feature is off by default, so a clean checkout builds
  and lints over the pure-Rust path (`alacritty_terminal` / `vt100`) with no Zig. The exact Zig version and
  pinned Ghostty commit are recorded in [`loop/impl-guide.md`](loop/impl-guide.md) §3.

## Build & test

```sh
cargo build --workspace            # pure-Rust path (no Zig)
cargo test  --workspace --locked
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo deny check                   # supply-chain (needs cargo-deny)
```

Install the CLI locally with `cargo install --path crawmux` (add `--features ghostty-vt` for the
libghostty-vt backend, which needs Zig).

## Usage

`crawmux` is a multi-call CLI. The common commands are below; each of these takes `--help`
(e.g. `crawmux run --help`) for its detailed options.

```sh
crawmux init                       # install the Claude status-hook bundle (once)
crawmux run -- claude              # launch a session under the Coordinator and attach
crawmux ui                         # open the interactive dashboard of all sessions
crawmux ls                         # list sessions (add --json, or --history <id>)
crawmux attach <name|id>           # attach a controller viewer to a session
crawmux kill <name|id>             # terminate a session (--grace <s>, --force)
```

The Coordinator starts on demand; `crawmux serve` runs it explicitly (detached), and `crawmux diag`
dumps its diagnostics as JSON. All IPC is over `0700`/`0600` Unix-domain sockets in a private per-user
runtime directory (`$XDG_RUNTIME_DIR`, falling back to `$XDG_STATE_HOME`), gated by a peer-credential
(same-OS-user) check — there is no network surface.

## Workspace layout

| Crate | Role |
|---|---|
| `crawmux-core` | shared types: ids, config, the neutral grid model + all wire payload bodies, status enums, errors, runtime-dir validation |
| `crawmux-proto` | the wire layer: `Hello`/`HelloAck`, length-delimited framing, codec selection |
| `crawmux-vt` | the `VtBackend` trait + backends (`libghostty-vt` default; `alacritty_terminal`/`vt100`) |
| `crawmux-host` | the Session Host (PTY + VT engine + status + coordinator client) |
| `crawmux-coord` | the Coordinator (registry, SQLite store, attention model) |
| `crawmux-viewer` | the TUI viewer (dashboard + attached views) |
| `crawmux` | the multi-call CLI binary |
| `xtask` | build/dev helpers |

## License

Released into the public domain under [CC0 1.0 Universal](LICENSE). To the extent possible under law,
the author has waived all copyright and related or neighboring rights to crawmux.
