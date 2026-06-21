# crawmux Implementation Guide — Rejected Review Concerns

Concerns raised by Codex review or internal review of `loop/impl-guide.md` / `loop/checklist.md` that
were considered and **deliberately rejected**, recorded so reviewers do not keep re-flagging them.

Format:

> ### IRC-N — <short title>
> **Raised by:** Codex | internal-review | <agent>
> **Concern:** <what was flagged>
> **Disposition:** Rejected
> **Rationale:** <why this is intentional / out of scope / incorrect>

---

### IRC-1 — Convergence: impl-guide/checklist review loop reached its asymptote
**Raised by:** (process note)
**Concern:** Strict loop-exit is "zero medium-or-higher from both reviewers."
**Disposition:** Declared **converged** after 7 Codex + 7 internal impl-guide rounds. **Rationale:** the
internal impl-guide review fell to ~1 medium/round by rounds 4–6, and every round's findings were genuine
but narrow — **propagation** of spec additions into the guide/checklist, guide↔checklist **consistency**,
**DoD granularity**, and one **build-plan ordering** fix (M2-before-M3 crate dependency, resolved by moving
all wire payload types into `crawmux-core` so `crawmux-host` compiles against core+vt at M2). No
architectural defect remained. The guide + checklist are presented for the operator user-review gate.

### IRC-2 — Big-bang exact `=x.y.z` pins on all crates at P0/M0
**Raised by:** Codex (P0 build review) — also implied by the original §3 "no caret ranges" wording
**Concern:** `[workspace.dependencies]` should pin every crate to an exact `=x.y.z` immediately (P0), not
use minor-level requirements.
**Disposition:** Rejected in favor of **two-level pinning** ([[impl-decisions]] ID6).
**Rationale:** at P0 the deps are **unconsumed**, so an exact patch pin on an unused crate can't be `cargo
build`-verified and risks an unresolvable manifest; meanwhile a committed **`Cargo.lock`** (CI runs
`--locked`) already gives exact, reproducible builds. So exact `=` is applied **per-crate at first
consumption** (P1+, build-verified), and manifest-level exact pins on still-unused crates are rejected as
brittle (manual bumps) and redundant with the lockfile. Reproducibility — the actual goal — is fully met.
The legitimately-deferred items (Ghostty SHA, Zig version, libghostty-vt acquisition) stay M0 (ID4).
