# crawmux

A client–server terminal **session coordinator** for running many [Claude Code](https://claude.com/claude-code)
processes: one operator can control, interact with, and remember many sessions from a single TUI; session
status mirrors Claude's working / waiting-for-input / done states so it's easy to find the session that needs
attention.

v1 is local single-host (Unix-domain sockets, peer-credential trust boundary = OS user), with a `ratatui`
TUI viewer and status sourced from Claude Code hooks. Multi-host / cross-OS coordination is designed-for but
deferred to v2.

> **Status: under construction.** The design is in [`loop/`](loop/) — start with [`loop/toc.md`](loop/toc.md).
> Implementation is proceeding milestone-by-milestone against [`loop/checklist.md`](loop/checklist.md).

## Build prerequisites

- **Rust** — pinned by [`rust-toolchain.toml`](rust-toolchain.toml) (1.94.1 + `rustfmt`, `clippy`). With
  `rustup` installed, the toolchain is selected automatically.
- **Zig 0.15.x** — required only for the `libghostty-vt` VT backend (the v1 runtime default, built from M1
  onward). It is **not** needed for the P0/P1 build: the `ghostty-vt` Cargo feature is off by default, so a
  clean checkout builds and lints over the pure-Rust path (`alacritty_terminal` / `vt100`) with no Zig. The
  exact Zig version and pinned Ghostty commit are recorded at the M0 spike (see
  [`loop/impl-guide.md`](loop/impl-guide.md) §3).

## Build & test

```sh
cargo build --workspace            # pure-Rust path (no Zig)
cargo test  --workspace --locked
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo deny check                   # supply-chain (needs cargo-deny)
```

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

Licensed under either of MIT or Apache-2.0 at your option.
