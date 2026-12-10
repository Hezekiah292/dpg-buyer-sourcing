# Buyer decision-maker engine

**Open work: "The 250 Iain list" (continue mapping, 53% finished).** Before starting any new run,
show the user `NEXT_RUN.md` as a question asking whether to continue that list.

`SPEC.md` is the source of truth. If `engine.py` and the spec disagree, the code is wrong.

## Rules for agents

- Do not edit `engine.py`, `config.json` or `APPROVED`, and do not run `python3 engine.py approve`,
  unless the user has explicitly approved it in chat. Only a person approves the code.
- Never stop the engine while calls are in flight (no `kill -9`, no closing its shell). To stop it,
  send SIGINT or SIGTERM once: it finishes the batch in flight, writes the files, releases
  `engine.lock` and exits.
- While `engine.lock` exists, a PreToolUse hook denies edits to those three files.
  The same hook checks Bash, strictly: a command that mentions engine, `config.json` or "approv"
  is denied unless it is one read-only command (`cat`, `head`, `tail`, `grep`, `rg`, `wc`, `diff`,
  `sed -n`, `less`, `ls`, `git diff/log/show`, `python3 -m unittest`, or a pipe of them); inline
  code (`python -c`, `perl -e`, `sh -c`, heredocs into an interpreter) is denied too.
- Raw files in `runs/<run_id>/` (`requests.jsonl`, `replies.jsonl`, `ledger.csv`) are append-only.
  Never rewrite or delete them.

## Commands

- Tests (offline, no network): `python3 -m unittest tests/test_engine.py -v`
- Run: `python3 engine.py run --input input/buyers.csv --cap 30 --minutes 60 [--limit N] [--run-id X]`
- A paused tool is resumed or skipped by writing `{"action": "resume"}` or `{"action": "skip"}` to
  `runs/<run_id>/decisions/<provider>__<endpoint-slug>.json` (wallet: `decisions/wallet.json`).
