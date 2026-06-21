# crawmux — `loop/` document index

This directory holds the design + build artifacts for **crawmux**, a Rust client-server terminal
session coordinator for running many Claude Code processes (one operator controls, interacts with, and
remembers many sessions; status mirrors Claude's working/waiting/done states). v1 = local single-host,
TUI viewer, Unix-domain sockets, status from Claude Code hooks, `libghostty-vt` default VT backend.

## The source-of-truth documents (read these to build the software)

- **`spec.md`** — the **design specification** (the contract / *what* to build). 21 sections: overview +
  goals traceability (G1–G11), architecture, Session Host / Coordinator / Viewer, VtBackend & terminal
  model, status model, the four wire protocols, socket/filesystem layout, lifecycle, persistence (SQLite),
  security, configuration, error handling, observability, performance, testing strategy, phasing/roadmap,
  risks, traceability.
- **`impl-guide.md`** — the **implementation guide** (the *how*). Workspace/crate layout, pinned
  dependencies, cross-cutting foundations, and the milestone build order **P0 → P1 → M0–M7** each with a
  Definition of Done. References spec sections (`§N`) and decisions (`D29`, `ID1`).
- **`checklist.md`** — the **live to-do checklist / project status**. Granular, milestone-ordered items;
  check an item only when its code + tests are green and its spec §18 assertions pass. **This is the build
  tracker** — the build loop implements the next unchecked item.

## Supporting / rationale documents

- **`spec-decisions.md`** — every design decision with rationale (D1–D42), incl. operator-confirmed
  decisions (D29 libghostty-vt default, D30 viewer neutral-cell render, D31 G11 = name+description).
- **`impl-decisions.md`** — how-level build decisions (ID1–ID5: workspace layout, libghostty-vt acquisition,
  TDD/milestone order, pinning, M0 gating).
- **`spec-concerns-rejected.md`** / **`impl-concerns-rejected.md`** — review concerns deliberately rejected,
  with rationale (so they are not re-raised).
- **`research-viewer-rendering.md`** — research backing D30 (viewers render a neutral cell model without a
  viewer-side VT engine; prior art `coder/boo`, tmux, mosh).
- **`description`** — the original project description (north star).

## Process prompts (how this project was/should be driven)

- **`prompt-1-design`** — produced `spec.md` + decisions (design + review loop).
- **`prompt-2-implguide`** — produced `impl-guide.md` + `checklist.md` (design + review loop).
- **`prompt-3-build`** — the build phase: loop over `checklist.md`, implement the next item with Codex +
  internal review until both pass, ensure correctness/robustness, mark the item off, commit each step.
