#!/usr/bin/env python3
"""PreToolUse hook: while engine.lock exists, deny changes to engine.py, config.json and APPROVED.

Reads the hook JSON from stdin. Prints a deny decision and exits 0, or exits 0 with no output.
The repo root is found from this script's own location (<repo>/.claude/hooks/guard_engine.py).

Edit / Write / NotebookEdit: denied when the file is one of the three guarded files.
Bash: denied when the command names a guarded file together with something that writes, deletes
or approves (sed -i, > or >>, tee, mv, cp, rm, truncate, git checkout/restore/stash,
"engine.py approve", open(..., 'w')). Reading (cat, grep, python3 -m unittest ...) stays allowed.
"""
import json
import os
import re
import sys

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
GUARDED = ("engine.py", "config.json", "APPROVED")
NAMES = re.compile(r"(?<![\w.-])(engine\.py|config\.json|APPROVED)(?![\w.-])")
WRITES = re.compile(
    r"\bsed\b[^|;&]*\s-[a-zA-Z]*i"            # sed -i
    r"|(?<![0-9&<>-])>>?(?![&>])"             # > or >> (not 2>&1, not ->)
    r"|\b(tee|mv|cp|rm|truncate|dd|chmod|ln|install|patch)\b"
    r"|\bgit\s+(checkout|restore|stash|reset|apply|clean|rm|mv)\b"
    r"|engine\.py['\"]?\s+approve"
    r"|open\s*\([^)]*,\s*['\"][wax+]"         # open(..., 'w')
    r"|write_text|write_bytes|os\.(remove|unlink|rename|replace)|shutil\.")


def should_deny(data):
    if not os.path.exists(os.path.join(REPO, "engine.lock")):
        return False
    tool_input = data.get("tool_input") if isinstance(data, dict) else None
    tool_input = tool_input if isinstance(tool_input, dict) else {}
    path = str(tool_input.get("file_path") or tool_input.get("notebook_path") or "")
    if path and os.path.basename(path) in GUARDED:
        return True
    command = str(tool_input.get("command") or "")
    return bool(command and NAMES.search(command) and WRITES.search(command))


def main():
    try:
        data = json.load(sys.stdin)
    except ValueError:
        return
    if should_deny(data):
        print(json.dumps({"hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": "deny",
            "permissionDecisionReason": "engine is running; edits need user approval"}}))


if __name__ == "__main__":
    main()
    sys.exit(0)
