# Claude hook-event fixtures (real capture, sanitized)

Real hook-event JSON captured from the installed `claude` **2.1.200** by the M0
Claude hook-contract spike (checklist line 38; see `loop/impl-decisions.md` ID11).
Each file is one representative event of that `hook_event_name`
(`Notification.*` split by `notification_type`).

**Sanitized** for commit (the spike's ephemeral values are replaced): `session_id` →
all-zero UUID, `prompt_id` → all-one UUID, `tool_use_id` → `toolu_PLACEHOLDER`, and
`$HOME`/tmp paths → `/HOME` / `/TMP`. The *shape* (field names, `notification_type`
subtypes, event set) is the M6 hook-integration reference.
