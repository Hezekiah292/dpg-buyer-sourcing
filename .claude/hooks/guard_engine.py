#!/usr/bin/env python3
"""PreToolUse hook: while engine.lock exists, deny edits to engine.py, config.json and APPROVED.

Reads the hook JSON from stdin. Prints a deny decision and exits 0, or exits 0 with no output.
The repo root is found from this script's own location (<repo>/.claude/hooks/guard_engine.py).
"""
import json
import os
import sys

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
GUARDED = ("engine.py", "config.json", "APPROVED")


def main():
    try:
        data = json.load(sys.stdin)
    except ValueError:
        return
    tool_input = data.get("tool_input") if isinstance(data, dict) else None
    tool_input = tool_input if isinstance(tool_input, dict) else {}
    path = str(tool_input.get("file_path") or tool_input.get("notebook_path") or "")
    if os.path.exists(os.path.join(REPO, "engine.lock")) and os.path.basename(path) in GUARDED:
        print(json.dumps({"hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": "deny",
            "permissionDecisionReason": "engine is running; edits need user approval"}}))


if __name__ == "__main__":
    main()
    sys.exit(0)
