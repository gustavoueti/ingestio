#!/usr/bin/env python3
"""PreToolUse hook for the workflow agents: file edits stay inside the stage's directories.

Each agent of the development flow (docs/workflow.md) registers this hook in its frontmatter,
followed by the directories its stage may write, relative to the project root:

    command: python3 "$CLAUDE_PROJECT_DIR/.claude/hooks/restrict_writes.py" tests

Write, Edit and NotebookEdit calls outside those directories exit with code 2, which blocks
the call and hands stderr to the agent. Any unexpected error blocks too. Shell commands are
not covered: a redirect in Bash can still write anywhere.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

MESSAGE = (
    "Blocked by .claude/hooks/restrict_writes.py: {reason}. This stage of the development flow "
    "writes only to {allowed}. Report the problem instead: the file belongs to another stage "
    "(docs/workflow.md)."
)


def check(event: dict[str, object], allowed: list[str]) -> str | None:
    """Return why the edit is blocked, or None when the file is inside an allowed directory."""
    tool_input = event.get("tool_input")
    target = None
    if isinstance(tool_input, dict):
        target = tool_input.get("file_path") or tool_input.get("notebook_path")
    if not isinstance(target, str) or not target:
        return "the call names no file to check"
    root = Path(os.environ.get("CLAUDE_PROJECT_DIR") or str(event.get("cwd") or ".")).resolve()
    # resolve() folds `..` and symlinks, so `tests/../src/x.py` is seen as `src/x.py`.
    path = (root / target).resolve()
    if any(path.is_relative_to((root / directory).resolve()) for directory in allowed):
        return None
    return f"{path} is outside the allowed directories"


def main() -> int:
    """Read the tool call from stdin and exit 2 when the edit must be blocked."""
    allowed = sys.argv[1:]
    try:
        reason = check(json.load(sys.stdin), allowed) if allowed else "no directory is allowed"
    except Exception as exc:
        reason = f"the hook could not inspect this call ({type(exc).__name__}: {exc})"
    if reason is None:
        return 0
    shown = ", ".join(f"{directory}/" for directory in allowed) or "nothing"
    print(MESSAGE.format(reason=reason, allowed=shown), file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
