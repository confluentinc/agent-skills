# Updating evals alongside a skill

`evals/evals.json` is the contract. See `CLAUDE.md` § Evals are the contract.

## Shape

Top-level `skill_name` and `evals[]`. Each eval has `id`, `prompt`, `expected_output`, `files`, and `assertions` (a list of strings). Use `assertions` strings, which is the shape `confluent-skill-reviewer`'s `check_eval_schema.py` enforces. If the existing file still uses the legacy `expectations` key or object entries, tell the user and propose migrating it as a separate plan item rather than silently doing so. If `CLAUDE.md` and the checker disagree on the key name, follow the existing file and checker and mention the discrepancy.

## What to change

| Skill change | Eval change |
|---|---|
| Behavior or API corrected | Edit assertions that encoded the old behavior. Never delete a regression assertion unless the behavior it tested was intentionally removed. Say so in the plan. |
| New feature, mode, or reference | Add at least one new eval with the next unused integer `id`, covering it end to end |
| Deprecated or removed API | Add a `NOT` assertion (e.g. "does NOT use `X`, removed in version Y") |
| Reworded description or triggers | Add or adjust trigger-style evals, including a negative prompt for the new anti-trigger |
| Wording only (PATCH) | Usually no eval change; state that explicitly in the plan |

## Writing good assertions

- Concrete and checkable: name the class, config key, file path, command, or flag.
- Include a version or API name where the update depends on it.
- Use `NOT` clauses for known failure modes.
- Prompts are realistic user phrasing (40+ characters), not "Build me an X".
- Synthetic data only.

## Fixtures

If an eval's `files` entries point at `evals/mock-repos/` or `evals/mock-skills/`, update fixtures when the change makes them stale, and keep paths resolvable.

## Before finishing

- IDs unique, JSON valid.
- Every behavioral change in the plan maps to an eval change (or an explicit "no eval needed" reason).
- Run `check_eval_schema.py` on the file.
