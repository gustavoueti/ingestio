# Testing: quick reference

> Distilled from `CONTRIBUTING.md`, section Tests, and `docs/workflow.md`, section Tests. If
> this file disagrees with them, they win: fix this file.

- Plain pytest functions, no test classes; one file per area; module docstring.
- Names are behaviour sentences: `test_cancel_step_skips_the_rest_of_the_step_but_continues_the_process`.
- Acceptance criteria: `AT-001` of spec `<slug>` is covered by `test_at001_<description>` in
  `tests/test_<slug>.py`. Every criterion has at least one test.
- New tests are written before the implementation and must fail because the feature is
  missing, not because of the test.
- Fully typed: mypy strict covers `tests/`.
- Test doubles in the file that uses them, underscore-prefixed (`_StubReader`, `_StubWriter`).
- Real local resources over mocks: fixture `api_url` serves `PAYLOAD` from a local HTTP
  server (`/boom` answers 500); fixture `payload` returns a copy of the records.
- `tmp_path` for files, `caplog` for logs, `pytest.raises(..., match=...)` for errors.
- `@pytest.mark.integration` for tests that touch an external resource.
- Documentation examples: every `python` block in `docs/` runs in an empty directory through
  `tests/test_docs_examples.py`; `<!-- example: skip -->` above the fence excludes one.

Run: `uv run pytest -q`, or one file with `uv run pytest tests/test_<slug>.py -v`.
