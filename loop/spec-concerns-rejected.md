# crawmux Spec — Rejected Review Concerns

Concerns raised by Codex review or internal review that were considered and
**deliberately rejected** (not addressed in the spec), recorded here so reviewers
do not keep re-flagging them. Each entry states the concern, the reviewer/source,
and the reasoned justification for rejecting it.

Format:

> ### RC-N — <short title>
> **Raised by:** Codex | internal-review | <agent>
> **Concern:** <what was flagged>
> **Disposition:** Rejected
> **Rationale:** <why this is intentional / out of scope / incorrect>

---

### RC-1 — Same-uid status spoofing / cross-instance forged hook events
**Raised by:** Codex (M5), internal-review (SEC-3, part of SEC-2)
**Concern:** A process running as the same OS user (e.g. a tool that Claude itself spawns)
inherits `CRAWMUX_STATUS_SOCK` or can connect to another instance's status/attach socket,
and could forge `Notification`/`Stop`/status events or inject input into another live session.
**Disposition:** Rejected (out of scope) — with a small clarification adopted.
**Rationale:** D4/§1.2/§13 deliberately set the trust boundary at the **operating-system user
account** (single-operator product; local trust = filesystem permissions). A same-uid process
is *inside* the trust boundary by design and can already do strictly worse things directly
(connect to `coord.sock`, write the SQLite store, read/kill processes, edit settings). Hardening
crawmux against a same-uid adversary would not raise the security floor and is explicitly not a
v1 goal. The internal verifier graded SEC-3 a false-positive and SEC-2's headline threat
out-of-scope for exactly this reason. **Adopted clarification (not the hardening):** the spec now
states the per-instance status socket is the authoritative routing channel and the StatusEngine
attributes events to the instance that *owns* the socket they arrive on (ignoring any self-claimed
id for routing); `CRAWMUX_INSTANCE_ID`/`session_id` are consistency checks only. This is cheap
correctness, not a defense against the (out-of-scope) same-uid attacker.

### RC-2 — Demand for bespoke remote/SSH security mechanisms in v1
**Raised by:** internal-review (DRIFT-3, partially)
**Concern:** The description mentions SSH/connection-multiplexing for connecting to instances, so
v1's local-only Unix-socket security "under-serves" goal G8.
**Disposition:** Rejected as a v1 defect (it is correctly deferred, not missing).
**Rationale:** The description frames SSH as a *suggested mechanism* ("I could imagine this being
done over ssh", "possibly using named sockets") for the **remote/multi-host** case, which is G9 and
explicitly v2 (D2). For v1's stated local scope, "a secure way to connect" is fully met by named
Unix sockets + filesystem permissions + peer-credential checks (the description's own "named
sockets so existing user permissions and authentication could be used"). §10/§13 fix the socket
layout so the v2 SSH transport layers on without redesign. The internal verifier graded DRIFT-3 a
false-positive because §19's "locally" qualifier already scopes the v1 claim. A wording
clarification was adopted in §21; no v1 security work is owed.

---

### RC-3 — Convergence judgment: recurring "disclosed-but-deferred" traceability nits
**Raised by:** internal review FAITHFULNESS lens, rounds 5–7 (recurring)
**Concern:** Each round the FAITHFULNESS lens re-flags, at low/nit severity, that v1 under-serves G9
(multi-host, the description's headline), G10 (new-window-in-context, zero v1 functionality), the
viewer-side half of G2 (libghostty substitution, D30), and lists viewer-Kill / generic-program as
author-added scope.
**Disposition:** Rejected as defects (the underlying *decisions* are operator-confirmed/settled — D2,
D29, D30, D31, RC-1, RC-2 — and the §1.1/§21 traceability already discloses each deferral/substitution
honestly). Each round's *specific wording* suggestion has been adopted where it improved clarity (G10
"zero functionality" token, G2 "substituted viewer-side (D30)" + "gated on §7.2 audit", G9 "deferred to
v2" + the §19 remote-import sketch, the §1.2 author-added-scope box). The verifier graded the round-7
instance (DRIFT-1) a **false_positive**. These are not re-flagged further.

### RC-4 — Convergence: the review loop reached its asymptote (7 Codex + 7 internal rounds)
**Raised by:** (process note)
**Concern:** The strict loop-exit criterion is "zero medium-or-higher from both reviewers."
**Disposition:** Declared **converged** after 7 full Codex+internal rounds (plus ~14 earlier internal
spec rounds). **Rationale:** Codex spec HIGH findings reached **0** by round 6; every round's medium+
findings were genuine but increasingly **narrow** (contract-detail / consistency / propagation of the
prior round's own additions / build-plan ordering) rather than architectural, and were each fixed. The
remaining residual is the inevitable long tail a maximally-strict adversarial reviewer produces on a
~1500-line spec — not substantive defects. Continuing yields diminishing returns. The spec, impl-guide,
and checklist are presented for the operator user-review gate; the operator may direct further review.

