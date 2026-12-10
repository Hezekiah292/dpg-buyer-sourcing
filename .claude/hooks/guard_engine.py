#!/usr/bin/env python3
"""PreToolUse hook: while engine.lock exists, deny changes to engine.py, config.json and APPROVED.

Reads the hook JSON from stdin. Prints a deny decision and exits 0, or exits 0 with no output.
The repo root is found from this script's own location (<repo>/.claude/hooks/guard_engine.py).

Edit / Write / NotebookEdit: denied when the file is one of the three guarded files.
Bash, simple and strict:
  - a command that mentions engine (the file or the module), config.json or anything with "approv" in it
    is denied, UNLESS the whole command is read-only: one command from the allowlist below (or a pipe
    of them), with no -i, and no redirection into a guarded file;
  - a command that runs inline code (python -c, perl -e / -pi, sh -c, a heredoc into an interpreter,
    eval) is denied whatever it mentions, because inline code can build a guarded name from pieces.
"""
import json
import os
import re
import sys

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
GUARDED = ("engine.py", "config.json", "approved")
MENTIONS = re.compile(r"(?<![a-z0-9_])engine(?![a-z0-9_])|config\.json|approv", re.I)
READ_ONLY = re.compile(r"(cat|head|tail|grep|rg|wc|diff|less|ls)\b|sed\s+-n\b|git\s+(diff|log|show)\b"
                       r"|python3?\s+-m\s+unittest\b")
INLINE_CODE = re.compile(
    r"\b(python[\d.]*|perl|ruby|node|php)\b[^|;&\n]*\s-[A-Za-z]*[ce]\b"      # python -c, perl -e, perl -pi -e
    r"|\b(python[\d.]*|perl|ruby|node|php|bash|sh|zsh)\b[^|;&\n]*<<"          # heredoc into an interpreter
    r"|\b(bash|sh|zsh)\s+-c\b|\beval\b|\bimport\s+engine\b|engine\.cmd_", re.I)


def is_read_only(command):
    """True if the whole command is one allowlisted read-only command, or a pipe of them."""
    if re.search(r"[;&`\n]|\$\(|\|\||\s-i\b|--in-place|--output", command.replace("2>&1", "")):
        return False
    for target in re.findall(r">>?\s*([^\s|>]+)", command.replace("2>&1", "")):
        if os.path.basename(target.strip("'\"")).lower() in GUARDED:
            return False
    return all(READ_ONLY.match(part.strip()) for part in command.replace("2>&1", "").split("|"))


def should_deny(data):
    if not os.path.exists(os.path.join(REPO, "engine.lock")):
        return False
    tool_input = data.get("tool_input") if isinstance(data, dict) else None
    tool_input = tool_input if isinstance(tool_input, dict) else {}
    path = str(tool_input.get("file_path") or tool_input.get("notebook_path") or "")
    if path and os.path.basename(path).lower() in GUARDED:
        return True
    command = str(tool_input.get("command") or "")
    if INLINE_CODE.search(command):
        return True
    return bool(MENTIONS.search(command)) and not is_read_only(command)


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
