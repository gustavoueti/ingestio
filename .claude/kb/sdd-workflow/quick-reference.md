# Development workflow: quick reference

> Distilled from `docs/workflow.md` and `AGENTS.md`. If this file disagrees with them, they
> win: fix this file.

Every change to `src/`: planning → tests → documentation → implementation → validation.

| Stage | Agent | Starts at | Ends at | Writes to |
|---|---|---|---|---|
| Planning | planner | new or `draft` | `draft` (+ maintainer approval → `approved`) | `specs/` |
| Tests | test-writer | `approved` | `tested` | `tests/` |
| Documentation | doc-keeper | `tested` | `documented` | `docs/`, `.claude/kb/` |
| Implementation | implementer | `documented` | `implemented` | `src/` |
| Validation | acceptance-validator | `implemented` | `validated` | nothing |

- Only the maintainer approves a spec. No other stage needs approval.
- Agents report; the main session writes the status and the History entry.
- Returns: implementer → test-writer (test vs spec), implementer → doc-keeper (docs wrong or
  not feasible), anyone → planner (spec ambiguous or wrong, re-approval needed), validator →
  the stage it names. The spec goes back to the status before the receiving stage
  (planner `draft`, test-writer `approved`, doc-keeper `tested`, implementer `documented`).
- Nobody fixes another stage's problem.
- Opt-in criteria: a criterion whose tests the spec makes opt-in, and which are skipped where the
  stage runs, is reported as not run and does not fail the validation. CI runs it after the
  maintainer pushes; a failure there returns the change to the stage it names. Test-writer: show
  they are collected and skipped for the spec's reason. Implementer: they do not count as passing.
- At `validated`: the main session gives the summary and a suggested Conventional Commits
  message, no co-author trailers, and flags `README.md` impact.
- Stopped before `validated`: warn the maintainer, the docs may describe something that does
  not exist. Never discard changes.
- The planner and the test-writer report their progress every five minutes in
  `.claude/progress/<agent>.md`, the only place they write outside their stage's directory.
  `.claude/hooks/progress_timer.py` keeps their clock.
- No agent writes to git or GitHub. Enforced by `.claude/hooks/guard_git_writes.py`; write
  scopes by `.claude/hooks/restrict_writes.py`.
