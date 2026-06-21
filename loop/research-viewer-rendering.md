# Research note — Can a viewer render terminal contents without embedding libghostty?

**Context:** During the spec review gate (round 9), the operator asked: *"if libghostty-vt can drive the
viewer over a socket on the remote machine, including redrawing the window after a disconnect/reconnect,
that sounds like the right answer. You'll need to research if the viewers can render terminal contents to
the operator without the viewer embedding libghostty."* This note records the research that backs decision
**D30** (host-holds-grid; viewer renders a neutral cell model with no viewer VT engine).

## Findings (all verified against current sources, mid-2026)

1. **A Rust TUI viewer can render an arbitrary terminal grid WITHOUT its own VT parser — YES.**
   `ratatui`'s `Buffer`/`Cell` model carries a grapheme symbol + fg/bg color (incl. 24-bit truecolor) +
   modifiers (bold/italic/underline/inverse/…); it diffs the buffer and emits only changed cells to the
   operator's terminal via `crossterm`. No VT *parsing* happens in the viewer. The `tui-term` crate is
   direct prior art (it renders a parsed terminal `Screen` as a ratatui widget); its rendering layer is
   reusable when the parsing happens host-side.

2. **Server-holds-grid + snapshot-on-attach gives a correct, instant redraw on disconnect/reconnect — YES.**
   The viewer does not need to have followed the byte stream; on (re)attach it receives the latest full
   grid snapshot and renders it immediately. This is exactly how **tmux** (server holds pane buffers;
   `capture-pane`), **WezTerm mux** (persistent domains; auto-reconnect), **Zellij** (server-side session/
   pane state), and **mosh** (State Synchronization Protocol syncs *screen state*, not bytes) all work.

3. **Holds over a REMOTE connection (SSH / different machine) — YES.** The host still holds the grid and
   ships the cell model / snapshot over the link; the remote viewer renders without a VT engine. Snapshots
   are bounded (crawmux caps the grid at 1000×500 + per-cell limits, §7.3) and deltas are incremental, so
   this is efficient even over latency. mosh is the reference that state-sync (not byte-relay) is what
   makes remote terminals feel instant.

4. **A viewer needs a VT engine ONLY if the host ships raw bytes; not if the host ships parsed cells.**
   - (a) host parses + ships cells (crawmux's design): viewer has **no** VT engine; reattach is
     `O(grid_cells)` — instant, no replay.
   - (b) host relays raw bytes + viewer parses: viewer **must** embed a VT engine; reattach is
     `O(history_bytes)` to replay/rebuild, with desync risk if history is truncated.
   tmux/WezTerm/Zellij/mosh all use (a).

5. **Direct prior art on libghostty-vt: `boo` (github.com/coder/boo).** A GNU-screen alternative built on
   libghostty-vt that does precisely crawmux's architecture: *"Every session's output is parsed through
   libghostty-vt … the multiplexer always knows the exact screen state (contents, styles, cursor,
   scrollback, terminal modes) … that state is used to rehydrate terminals on attach"* — with no viewer-side
   parsing. This validates the **architecture** (libghostty-vt host-side + host-holds-grid + viewers render
   cells + reattach via snapshot) as a proven, current design. **Caveat:** boo is a Zig program consuming
   libghostty-vt's **native Zig API**, *not* the **C ABI** (`include/ghostty/vt.h`) that crawmux's Rust host
   uses via bindgen — so boo validates the architecture, not crawmux's specific binding path. The C-ABI
   capability surface crawmux depends on (full-grid read via `ghostty_terminal_grid_ref`/`ghostty_grid_ref_*`,
   the `ghostty_formatter_*` snapshot, and `on_pty_write` query-response egress) is exposed by the published
   `vt.h` header and wrapped by the third-party `uzaaft/libghostty-vt` Rust crate; crawmux **audits the exact
   C symbols against its pinned Ghostty commit at milestone 1** (§7.2), falling back to `alacritty_terminal`
   if grid-read is unreachable.

6. **Future native GUI viewer:** "viewers use libghostty to display" is most naturally satisfied by a
   *native* GUI viewer that uses **libghostty's own renderer** (Ghostty's GPU render layer / the libghostty
   render-state API) to draw the grid, reusing the same Cell wire protocol. The v1 **TUI** viewer draws
   cells via ratatui (CPU); no redesign needed to add a libghostty-rendered native viewer later.

## Conclusion / decision (D30)

The viewer can faithfully render terminal contents to the operator **without embedding libghostty**, with a
correct instant redraw on disconnect/reconnect, locally and remotely. crawmux's host-holds-grid + neutral
cell model + ratatui-rendered v1 TUI viewer is the right approach and matches what `boo`/tmux/WezTerm/
Zellij/mosh do. libghostty(-vt) lives **host-side** (parsing/grid, the v1 default backend per D29) and may
later also power a **native GUI viewer's renderer**.

## Sources
- ratatui Buffer/Cell/Style: docs.rs/ratatui (Buffer, Cell), ratatui.rs render recipes
- `tui-term`: github.com/ratatui (awesome-ratatui)
- tmux capture-pane / reattach: man7.org tmux(1)
- WezTerm multiplexing: wezterm.org/multiplexing.html
- Zellij sessions (2026): petronellatech.com zellij guide
- mosh SSP state sync: hoop.dev mosh+tmux article; mosh.org
- **boo on libghostty-vt:** github.com/coder/boo
- libghostty-vt C API / render state: libghostty.tip.ghostty.org ; github.com/ghostty-org/ghostty include/ghostty/vt.h
- Mitchell Hashimoto, "Libghostty Is Coming": mitchellh.com/writing/libghostty-is-coming
