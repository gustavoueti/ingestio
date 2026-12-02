#!/usr/bin/env python3
"""PostToolUse and Stop hook: the clock behind the progress reports of the workflow agents.

The planner and the test-writer report their progress every five minutes in
`.claude/progress/<agent>.md`, which the maintainer follows while they run. An agent has no
clock, so this hook keeps one for it. Each agent registers it in its frontmatter, for both
events, followed by its own name:

    command: python3 "$CLAUDE_PROJECT_DIR/.claude/hooks/progress_timer.py" planner

After every tool call the hook checks when the agent last wrote its progress file. Once five
minutes have passed since that report, or since the last reminder, it hands the agent a
reminder with the minutes elapsed since the pass began. When the agent stops, the hook appends
the duration of the pass to the progress file and forgets the pass, so that the next one, a
resumed agent included, starts its own clock. A pass idle for thirty minutes is treated as
over too, in case the stop was never seen.

A reminder that fails must not stop the work: any error exits 0 silently.
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import Any

INTERVAL = 5 * 60
IDLE = 30 * 60
REMINDER = (
    "Progress report due: {since} min since your last report, {elapsed} min since this pass "
    "began. Before your next step, add a row to {path} with min = {elapsed}, as your "
    "definition describes under Progress report."
)


def handle(event: dict[str, Any], agent: str, now: float) -> str | None:
    """Update the agent's clock and return the reminder when a report is due."""
    root = Path(os.environ.get("CLAUDE_PROJECT_DIR") or str(event.get("cwd") or ".")).resolve()
    progress = root / ".claude" / "progress" / f"{agent}.md"
    state_path = progress.with_name(f".{agent}.json")
    state = load(state_path)

    if event.get("hook_event_name") in {"Stop", "SubagentStop"}:
        if state is not None and progress.exists():
            minutes = round((now - state["started"]) / 60)
            with progress.open("a", encoding="utf-8") as handle:
                handle.write(f"\nPass finished after {minutes} min.\n")
        state_path.unlink(missing_ok=True)
        return None

    run = event.get("agent_id")
    if (
        state is None
        or now - state["seen"] > IDLE
        or (run and state.get("run") and run != state["run"])
    ):
        state = {"run": run, "started": now, "reported": now, "reminded": now}
    state["seen"] = now
    if writes_to(event, root, progress):
        state["reported"] = state["reminded"] = now

    reminder = None
    if now - max(state["reported"], state["reminded"]) >= INTERVAL:
        state["reminded"] = now
        reminder = REMINDER.format(
            since=int((now - state["reported"]) // 60),
            elapsed=int((now - state["started"]) // 60),
            path=progress.relative_to(root).as_posix(),
        )
    save(state_path, state)
    return reminder


def writes_to(event: dict[str, Any], root: Path, progress: Path) -> bool:
    """Whether the tool call wrote the progress file."""
    tool_input = event.get("tool_input")
    if event.get("tool_name") not in {"Write", "Edit"} or not isinstance(tool_input, dict):
        return False
    target = tool_input.get("file_path")
    return isinstance(target, str) and (root / target).resolve() == progress


def load(path: Path) -> dict[str, Any] | None:
    """Read the clock of the current pass, or None when there is none."""
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return state if isinstance(state, dict) else None


def save(path: Path, state: dict[str, Any]) -> None:
    """Write the clock atomically: tool calls in parallel run the hook at the same time."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(state), encoding="utf-8")
    temporary.replace(path)


def main() -> int:
    """Read the hook event from stdin and print the reminder when a report is due."""
    try:
        agent = sys.argv[1]
        if Path(agent).name != agent:
            return 0
        reminder = handle(json.load(sys.stdin), agent, time.time())
    except Exception:
        return 0
    if reminder:
        output = {"hookEventName": "PostToolUse", "additionalContext": reminder}
        print(json.dumps({"hookSpecificOutput": output}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
