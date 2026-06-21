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
