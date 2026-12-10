# The 250 Iain list: continue mapping (53% finished)

Show this to the user before any new run, then ask whether to continue mapping.

Status after run1 (2026-12-10, $16.49 spent, ended at the 1-hour bell):

- Fully mapped (3 decision makers): 133 of 250 companies (53%)
- Decision-maker slots filled: 498 of 750 (66%)
- 2 decision makers: 29 companies; 1: 41; 0: 47 (43 had no title match on any tool, 4 not finished)
- Company LinkedIn found: 250 of 250
- Warm paths: 1,810 (recommendations given/received), all with LinkedIn links

To do on the next run:

1. Project team members: 33 project entries list contributors as LinkedIn URLs with no names
   (`projects[].contributors[].linkedinUrl` in the apify Full profile). The engine skipped them.
   Fix the walker to keep a contributor that has a `/in/` URL and no name (name from the
   profile or left blank), get the user's approval for the new code, then rerun with
   `--run-id run1` so saved replies are reused at no cost.
2. Continue mapping the 117 companies with fewer than 3 decision makers.

Files needed to continue (not in git, because this repo is public): `input/buyers.csv` and
`runs/run1/` (raw replies used as the free cache). The user holds a copy (run1 archive).
