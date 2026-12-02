# Code conventions: quick reference

> Distilled from `CONTRIBUTING.md`, sections Code and Dependencies. If this file disagrees with
> it, `CONTRIBUTING.md` wins: fix this file.

- Module docstring and explicit sorted `__all__` in every module.
- `from __future__ import annotations` in modules with logic.
- Abstractions in `<subpackage>/core.py`; implementations named after their medium
  (`http.py`, `local.py`); `<subpackage>/all.py` is the import surface; subpackage
  `__init__.py` holds only a docstring.
- Google docstrings; constructor arguments under `Args:` in the class docstring.
- Comments say why, not what.
- Required arguments positional, options keyword-only after `*`.
- Validate at construction: `ValueError("lowercase message, no trailing period")`.
- Connectors define `__repr__` with what identifies them: `JsonApiReader(url='...')`.
- Tuples and frozen dataclasses over mutable structures.
- `datetime.now(UTC)`, never naive datetimes. `pathlib`, never `os.path`.
- Line length 100; `ruff format` decides layout.
- Full annotations, mypy strict; payloads are `Any`; protocol type variables `T_co`,
  `T_contra`.
- Logging: `logger = logging.getLogger(__name__)`, `%`-style arguments, `[run_id]` prefix,
  never `print`.
- Core dependencies: none. A third-party package goes into an extra, with an approved spec.

Checks: `uv run ruff check .`, `uv run ruff format --check .`, `uv run mypy`,
`uv run pytest -q`.
