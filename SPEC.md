# Buyer decision-maker engine: spec

This file is the source of truth for `engine.py`. If the code and this file
disagree, the code is wrong.

## Goal

Input: a CSV/TSV (or `.xlsx` when `openpyxl` can be imported) of ~250 UK companies. Needed
columns: the company name (`Account` or `Company name`) and `Domain`. Any other columns
(`Industry`, `UK HQ city`, `Employees`, intent data, ...) are kept as they are: every input column
is carried through to `buyers_final.csv`, unchanged, under its original header.

Output (two files per run):
1. `buyers_final.csv`: up to 3 decision makers per company, ranked top-down
   by tier then by title order (below), with every detail we hold.
2. `warm_paths.csv`: every person linked to each decision maker through their
   LinkedIn recommendations (given and received), publications (co-authors),
   patents (co-inventors), projects (team members) and honors & awards (other
   people named), with the exact, full context of the link and that person's
   LinkedIn URL where we can find it.

All calls go through Monid: `POST https://api.monid.ai/v1/run` and, for async
runs, `GET https://api.monid.ai/v1/runs/{runId}`. If env `MONID_API_KEY` is set,
send `Authorization: Bearer <key>`; otherwise send no auth header (a proxy
injects it). Use only the Python standard library (urllib, threading,
concurrent.futures, json, csv, hashlib, re, ssl, base64). Python 3.11+. (`openpyxl` is optional,
only for `.xlsx` input.)

Time is used for three things only: the bell (`--minutes`: no new batch after it), the tool
timeout (no reply by then = stuck, retried 60 s later) and rate-limit breaks. Nothing else plans,
orders, shortens or skips work by time or by tool speed.

## Decision-maker titles (ranking order, top first)

Tier 1, Primary: Head of Privacy; Data Protection Officer (DPO); Privacy Counsel;
Director of Data Protection.

Tier 2, Technical: Privacy Engineering Lead; Head of GRC; CISO; IT Director.

Tier 3, Department-specific: Head of Digital; Marketing Operations
Director/Manager; MarTech Lead; Ecommerce Director; Head of AI Governance;
Chief Data Officer (CDO); General Counsel.

Ranking: a candidate's rank key is `(tier, family_index, seniority_index)`. Fill
the 3 slots top-down: all tier-1 matches first (in family order), then tier 2,
then tier 3. Never pick a candidate whose title matches no family. Seniority
index: chief/cxo=0, vp/svp/evp=1, head/director=2, lead/principal=3,
manager/officer/counsel=4, else 5. Ties keep the order the provider returned.

Title families (case-insensitive regex on the current job title; first family
that matches wins; a title is rejected if it matches the JUNIOR regex
`\b(intern|graduate|apprentice|trainee|assistant|analyst|coordinator|administrator|specialist|associate|executive assistant)\b`
unless it also matches the DPO family):

| tier | family | regex |
|---|---|---|
| 1 | Head of Privacy | `privacy` AND `\b(head|director|vp|vice president|chief|lead|global|group)\b` AND NOT `engineer` |
| 1 | Data Protection Officer | `data protection officer|\bdpo\b` |
| 1 | Privacy Counsel | `privacy` AND `\b(counsel|lawyer|solicitor|legal|attorney)\b` |
| 1 | Director of Data Protection | `data protection` AND `\b(head|director|lead|manager|chief|vp)\b` |
| 2 | Privacy Engineering Lead | `privacy` AND `engineer` |
| 2 | Head of GRC | `\bgrc\b|governance,? risk|risk (and|&) compliance` AND `\b(head|director|lead|chief|vp|manager)\b` |
| 2 | CISO | `\bciso\b|chief information security|chief security officer|(head|director|vp) of (information |cyber ?)?security|(information|cyber) security (director|lead|head)` |
| 2 | IT Director | `\bit director\b|director of (it|information technology|technology)\b|head of (it|information technology)\b|\bcio\b|chief information officer|\bcto\b|chief technology officer` |
| 3 | Head of Digital | `head of digital|digital director|director of digital|chief digital|\bcdio\b|vp,? digital` |
| 3 | Marketing Operations Director / Manager | `marketing operations|marketing ops` |
| 3 | MarTech Lead | `martech|marketing technology` |
| 3 | Ecommerce Director | `e-?commerce` AND `\b(head|director|chief|vp|lead)\b` |
| 3 | Head of AI Governance | `ai governance|responsible ai|ai ethics|ai risk` |
| 3 | Chief Data Officer | `chief data officer|\bcdo\b|chief data` |
| 3 | General Counsel | `general counsel|chief legal officer|\bclo\b|head of legal|legal director|director of legal` |

## The four steps (per item, each step independent)

Every company and every decision maker is an item with its own state. An item
moves to its next step as soon as its own reply is processed. No item ever
waits on another item. No step ever waits on another step except for its own
item's previous output. If an output already exists (from the item's earlier
reply or from the raw cache, below), the step uses it without a call.

Each step has a chain of tools. The engine tries the first. It moves to the next
tool only when the current tool cannot give the exact output (see Errors).

### Step 1: company → company LinkedIn URL

The website (Domain) is the base of step 1.

1a. `outbound.dev` `/companies/resolve` (free), by domain, always first
    input: `{"body": {"domain": "<Domain>"}}`
    accept if `output.status == "found"` and `name_match(output.company.name, Company name)`.
    The name check is a guard and is never waived: even when `output.company.domain` equals the
    input Domain, a result whose name does not match is rejected (tesco.com once resolved to
    "F&F Clothing store").
    company LinkedIn = `output.company.linkedinUrl` (normalize, below).
1b. `outbound.dev` `/companies/resolve`
    input: `{"body": {"name": "<Company name>"}}`
    accept if found and (`same_domain(output.company.domain, Domain)` or name_match).
1c. `mrscraper` `/serp/google` ($0.001)
    input: `{"body": {"query": "\"<Domain>\" site:linkedin.com/company", "region": "gb", "language": "en"}}`
    (the domain in quotes, not the name; skipped when there is no domain)
    take the first `output.organic[]` whose `link` is a `linkedin.com/company/` page and whose
    `title` name_matches OR whose `description` contains the domain. URL becomes
    `https://www.linkedin.com/company/<slug>`.
If all fail: step 1 = failed. The company still goes to step 2 using its domain.

`name_match(a, b)`: lowercase; replace `&` with `and`; drop a possessive `'s`; strip punctuation;
drop the tokens {ltd, limited, plc, llp, group, holdings, uk, the, co, company, inc,
international, services}; drop a final plural `s` from tokens longer than 3 letters. True if the
tokens of one name appear, whole and in order, inside the other (token-sequence containment,
never a character substring: "EE" does not match "Three UK", "Boots" does not match "Bootstrap
Labs", "BT Group" matches "BT", "Sainsbury's" matches "J Sainsbury plc"), or token Jaccard >= 0.5.
`same_domain`: compare registrable domains after stripping scheme, `www.` and path.

### Step 2: company → decision makers (top 3)

Tiers are searched in order, one call per tier, until 3 family-matched
candidates are held or all 3 tiers are done. The candidate pool accumulates
across tiers (dedupe by normalized LinkedIn URL, else by lowercase full name).
After each tier reply, re-rank the pool. If >= 3 candidates exist with tier <= the
tier just searched, stop: the remaining tiers can't outrank them.

2a. `outbound.dev` `/companies/people` ($0.001 per person returned)
    input: `{"body": {"company": <C>, "filters": {"keywords": <KW[tier]>, "job_title_levels": <LV[tier]>}, "limit": 25}}`
    where `<C>` = `{"linkedinUrl": "<step1 url>"}` if step 1 succeeded, else
    `{"domain": "<Domain>", "name": "<Company name>"}`.
    Omit `job_title_levels` for tier 1. An empty domain or name is left out of `<C>`, never sent
    as `""`; if nothing is left, 2a is skipped.
    `KW[1]` = ["privacy","data protection","dpo","data protection officer"]
    `KW[2]` = ["privacy engineering","grc","governance risk","risk and compliance","ciso","chief information security","information security","cyber security","it director","chief information officer","cio","cto","chief technology officer"]
    `KW[3]` = ["head of digital","digital director","marketing operations","martech","marketing technology","ecommerce","e-commerce","ai governance","responsible ai","chief data officer","general counsel","chief legal officer","head of legal"]
    `LV[2]` = `LV[3]` = ["cxo","vp","director","manager","owner","partner"]
    Read `output.data[]`: `full_name, first_name, last_name, job_title,
    linkedin_url, location_name, summary, job_company_name,
    job_company_linkedin_url, job_title_levels`. If step 1 failed and
    `output.company.linkedinUrl` exists and its `output.company.name`
    name_matches, store it as the company LinkedIn (source "outbound_people").
    If `output.status != "found"` or the reply errors, tier result = empty and
    the fallback below applies.
2b. Fallback, only for a company where 2a gave zero family-matched candidates
    after all 3 tiers (or 2a errored for every tier). 2b runs only after EVERY 2a tier has a real
    reply or a real error. A pause, a rate limit or a pending decision on 2a is never a reason to
    use 2b; a task waiting on a paused 2a tool waits. `anyapi`
    `/linkedin.search_leads` ($0.06), one call per tier, same stop rule:
    input: `{"body": {"query": <Q[tier]>, "currentCompanies": ["<Company name with commas removed>"], "max_cost_usd": 0.06}}`
    `Q[1]` = `privacy OR "data protection" OR DPO`
    `Q[2]` = `CISO OR "information security" OR GRC OR "IT director" OR CIO OR CTO`
    `Q[3]` = `"head of digital" OR "marketing operations" OR martech OR ecommerce OR "AI governance" OR "chief data officer" OR "general counsel"`
    Read `output.data.items[]`: `firstName, lastName, currentPositions[0].title,
    url, location, about`.

The top 3 ranked candidates become decision makers (DMs). Each DM is a new item
that starts step 3 right away.

### Step 3: DM → full LinkedIn profile sections

The DM's first name, last name and company LinkedIn URL come from step 2. If a
DM has no first/last name, split `full_name` on the first space. (anyapi
`/linkedin.profile` is used only when step 2 gave no usable name, and then only
for `firstName`/`lastName`; no warm-path names are taken from it at this point.)

3a. `apify` `/harvestapi/linkedin-profile-search-by-name` ($0.008 per result, ASYNC)
    input: `{"body": {"profileScraperMode": "Full", "firstName": F, "lastName": L, "currentCompanies": ["<company linkedin https URL>"], "strictSearch": true, "maxItems": 3}}`
    Skip 3a if no company LinkedIn URL.
3b. Same without `currentCompanies`, `"maxItems": 5`.
    A DM with no LinkedIn URL skips 3a, 3b, 3c and 3d: no result could be matched to them, so
    nothing is paid for. Step 3 is then `failed` (DM row, no warm paths).
    In 3a/3b, the DM's LinkedIn URL decides which result is them:
    `slug(result.linkedinUrl) == slug(dm.linkedin_url)` or
    `result.publicIdentifier == slug(dm.linkedin_url)`. If the DM URL is a
    member-id URL (slug starts with `ACw`) and exactly one result has matching
    first+last name (case-insensitive), accept it. No match means try the next tool.
3c. `everyinfra` `/linkedin/person_profile` (hold $0.005)
    input: `{"body": {"username": "<dm linkedin url>", "full_profile": true}}`
    accept if a reply has a non-empty profile.
3d. `anyapi` `/linkedin.profile` ($0.0015 hold)
    input: `{"body": {"url": "<dm linkedin url>", "max_cost_usd": 0.0015}}`
    profile = `output.data`.

Warm-path extraction from the accepted profile (any of these keys, whichever
the tool returns): `givenRecommendations`, `receivedRecommendations`,
`recommendations`, `publications`, `patents`, `projects`, `honorsAndAwards`,
`honors`.

- `givenRecommendations[]`: person = `givenTo`, link = `givenToLink`, headline
  = `givenToHeadline`, date = `givenAt`, context = `description` (full text).
  relationship_type `recommendation_given`, sentence "<DM> wrote a
  recommendation for <person>".
- `receivedRecommendations[]`: the same with `givenBy` / `givenByLink` /
  `givenByHeadline` (or whatever person/link keys the generic walker finds).
  relationship_type `recommendation_received`.
- publications → `publication_coauthor`, patents → `patent_coinventor`,
  projects → `project_member`, honors → `award_co_recipient`.
  Use the generic walker on each item.
  Item context: title/name, date (any key whose name contains `date`, `At`,
  `issued`, `published`), publisher/issuer, description, url, plus the whole
  item as compact JSON in `item_extra`.

Generic walker: recurse through the item and emit ONLY people. A person is:
(a) a recommendation's `givenTo` / `givenBy`;
(b) an entry in a list under a people key (key matching
    `author|inventor|member|contributor|collaborator|recipient|people`, e.g. authors, coAuthors,
    inventors, coInventors, members, teamMembers, contributors, collaborators, recipients,
    people): a name string, or a dict with `name` / `fullName` / `full_name` /
    `firstName`+`lastName`;
(c) any dict that holds a `/in/` or `/pub/` LinkedIn URL and a name.
Never a person: anything under a key matching
`company|organi[sz]ation|publisher|issuer|school|logo|associated|institution`, a dict whose only
LinkedIn link is `/company/`, `/school/` or `/showcase/`, or the item's own title/name.
Names from (b) and (c) must look like a person: 2-5 words, no digits, not all capitals, and none
of the words Ltd, Limited, plc, Inc, LLC, Group, University, Institute, Association, Council,
Awards, Society, Press, Journal, IEEE, Foundation, Company, Corporation, Bank, Agency, Partners.
A person's link is the `/in/` or `/pub/` URL in their own dict. Never emit the DM themselves
(same slug, or same normalized full name). Dedupe per (DM, relationship_type, person, item_title).

### Step 4: resolve LinkedIn URLs for warm-path people without one

4-raw (always first, free). Look the person up in the raw-reply index (below).
If exactly one LinkedIn `/in/` URL is indexed for their normalized full name,
use it (source `raw_reply`). If more than one, prefer the one whose indexed
context shares a token with the person's headline or item context; otherwise
the person is still unresolved.

Then the paid chain, in this order, stopping at the first confident match. "Ctx"
= company/organization words from the person's headline, or else the DM's
company name. Confident = the result's name equals the person's name
(normalized) AND (only one such result OR the result's headline/text shares a
non-stopword token with Ctx). Name tests are exact: normalized full-name equality, never
"starts with" or a substring. For a SERP title "Name - Role - Company | LinkedIn" the name part is
compared; in a fetched page, a piece of the text next to the link (link text, line, sentence part)
must BE the name. Dots are dropped before comparing, so "J. R. Smith" equals "J R Smith".

4a. `apify` `/harvestapi/linkedin-profile-search-by-name`
    `{"body": {"profileScraperMode": "Short", "firstName": F, "lastName": L, "strictSearch": true, "maxItems": 3}}`
4b. `litescrape` `/web/fetch` ($0.00015)
    `{"body": {"url": "https://html.duckduckgo.com/html/?q=<urlencoded: \"<Full Name>\" <Ctx> site:linkedin.com/in>"}, "queryParams": {"timeout": 50}}`
    Parse every LinkedIn person URL in the returned content (URL-decoded; DuckDuckGo `uddg=` and
    Bing `u=` redirect wrappers opened); a piece of the link text or nearby text must be the full
    name.
4c. `anyapi` `/linkedin.search_leads` ($0.06)
    `{"body": {"query": "<Full Name>", "firstNames": [F], "lastNames": [L], "max_cost_usd": 0.06}}`
4d. `mrscraper` `/serp/google` ($0.001)
    `{"body": {"query": "\"<Full Name>\" <Ctx> site:linkedin.com/in", "region": "gb", "language": "en"}}`
    `output.organic[]`: `link`, `title` (title starts with the name).
4e. `everyinfra` `/linkedin/person_profile` (hold $0.005)
    `{"body": {"username": "<first>-<last> lowercase, non-letters removed>"}}`
    Accept only if the returned name matches and Ctx overlaps.
4f. `dataforseo` `/onpage/content-parsing` ($0.00015)
    `{"body": {"url": "https://www.bing.com/search?q=<urlencoded: \"<Full Name>\" <Ctx> site:linkedin.com/in>", "markdown_view": true}}`
    Parse `linkedin.com/in/` URLs with the name nearby.
If all fail: the person stays in warm_paths.csv with an empty URL and
`connection_linkedin_source = "unresolved"`. If step 4 did not finish for a person (bell, pause,
decision) the source is `not_finished`; if the spend cap stopped it, `cap_reached`.

LinkedIn URLs: ONE regex, used everywhere.
- scheme optional (`https://`, `http://` or none); host `linkedin.com`, `www.`, `m.`, `mobile.`
  or any 2-letter country subdomain (`uk.`, `de.`, `ca.` ...). A bare path (`/in/x`) is accepted
  when it is the whole value.
- person paths: `/in/<slug>` and the old `/pub/<name>/<a>/<b>/<c>` (kept whole as the person key).
- organisation paths: `/company/<slug>`, `/showcase/<slug>`, `/school/<slug>`, each kept as its
  own path type. Only `/company/` counts as a company LinkedIn page.
- the text is URL-decoded first (so `https%3A%2F%2Fuk.linkedin.com%2Fin%2Fname` and
  percent-encoded UTF-8 slugs work) and DuckDuckGo `uddg=` / Bing `u=a1<base64>` wrappers are opened.
- slug characters: letters, digits, hyphen, underscore. The slug ends at the first other
  character (`/ ? # & ; = " ' < > )`, whitespace, or the end). Trailing segments such as `/en`
  or `/?originalSubdomain=uk` are dropped.
Normalized form: `https://www.linkedin.com/in/<slug>` (lowercase, decoded; member ids such as
`ACwAAA...` / `ACoAAA...` keep their case), `https://www.linkedin.com/pub/<name>/<a>/<b>/<c>`,
or `https://www.linkedin.com/company/<slug>`. `slug()` returns the part after `/in/`, `/pub/`
or `/company/`.

## Call engine rules (strict)

1. **Batches of at most 600 calls**, all endpoints combined. A batch is built
   from every ready task across all steps, in step order (4, 3, 2, 1, so work in
   flight finishes first), capped at 600. The batch is sent at once (a thread per
   call). The engine waits until EVERY call in the batch has a final reply or has
   timed out, then builds the next batch. Polls of async runs
   (`GET /v1/runs/{id}`) happen inside the same call's thread, so at most 600
   HTTP connections are open at once. Polls are not new calls and cost nothing.
   Batch building does no time planning: a task is in if it is ready, fits in the 600 and fits
   under the cap.
2. **Raw replies are never dropped.** Before sending, append the request line to
   `runs/<run_id>/requests.jsonl`. Every HTTP response is appended to
   `runs/<run_id>/replies.jsonl` as RAW TEXT (bytes decoded as UTF-8 with replacement), then
   flushed and fsync'd, BEFORE it is JSON-decoded or classified. Line kinds:
   - `reply`: the response to a POST. `poll`: a 202 accepted body, and everything a poll
     returned (final reply, 429, error). Fields: ts, run_id, kind, batch, task_id, item_id, step,
     stage, tool, provider, endpoint, idempotency_key, request_key, request input, http_status,
     Retry-After header, monid runId, response (raw text), error.
   - `outcome`: one per call, written when the call is over: the same ids plus outcome,
     monid runId, retry_after, error and `reply_line` (the line number of the final raw reply,
     null when there was none).
   `ledger.csv` is flushed and fsync'd after every batch. Raw files are only appended, never
   rewritten or deleted.
3. **Raw cache (no waiting when output exists).** On start, read every
   `runs/*/replies.jsonl`. Index each successful reply (outcome `ok`) by
   `request_key = sha256(provider + endpoint + canonical JSON of input)`. A task
   whose request_key is in the cache uses the cached reply: no call, cost 0, and
   it doesn't count toward the 600. `is_rate_limited` (rule 8) is run again on every stored
   reply at start, BEFORE it is cached or indexed, and the ones that match are dropped, so an old
   bad reply is never reused. Successful replies of the current run join the cache too. If a
   task leaves a tool while a stuck call's hold is still reserved, the hold is settled (booked as
   spent, ledger row `stuck_settled`), never left reserved.
4. **Raw-reply people index** (for step 4-raw): walk every reply JSON (cache and
   new; not rate-limited replies). For every dict holding a value that is a LinkedIn person URL, index
   normalized-name → URL for each name-ish value in the same dict (`name`,
   `fullName`, `full_name`, `givenTo`, `givenBy`, `title` of a SERP result,
   `firstName`+`lastName`, `first_name`+`last_name`), storing a short context
   string (headline/title/description, first 200 chars).
5. **Spend cap** (`--cap`, dollars). Each tool has a hold (worst-case cost per
   call, in config). A call goes into a batch only if
   `spent + carried + held_in_batch + hold <= cap`, where `carried` is the holds of stuck calls
   still waiting for their second try. Every run request sends
   `"maxCost": hold`. After a reply, actual cost = `billing.reportedCost` (value
   converted from unit MICRO_DOLLAR / CENT / DOLLAR), else `cost.value`. "Charged" always comes from a real
   receipt: if a final reply has a runId but no receipt, the same call thread does ONE free
   `GET /v1/runs/{runId}` (raw line kind `receipt`) and uses its receipt. Still no receipt: 0 for
   a rate-limited or wallet reply, for an Error reply with no runId (no run exists) and for a run
   whose status is FAILED, TIMED_OUT, STOPPED or BLOCKED (not charged); a COMPLETED run with no
   receipt is booked at the hold (conservative) and counts as charged. Ledger line per call to `runs/<run_id>/ledger.csv`.
   The Monid wallet is never read. The summary reports carried holds separately from spent.
   **cap_reached:** when `spent + hold > cap` for an item's next call, the call can never fit:
   the item's step is marked `cap_reached` (shown in the notes / the connection source) and no
   more calls are built for that item. Nothing is parked silently; the run ends normally when
   nothing more fits.
6. **Time bell** (`--minutes`). After the deadline no new batch starts. A batch in
   flight always finishes (the engine never abandons calls in flight). Then the
   final files are written. Final files are also rewritten after every batch,
   so a file is always there.
7. **One paid call, and stuck calls.** Each request (provider + endpoint + input) is made ONCE.
   It may be made a second time only if the first try got no reply (stuck) or was not charged.
   Never a third time: after two tries the task moves to the next tool. A reply that was charged
   (cost > 0) is final, whatever it contains, a rate limit included: it is never re-called. The
   whole rule is one function, `next_action(req, outcome, charged)`, which checks `charged` before
   anything else but ok. The attempt number, the tries, the retry wait and the reserved hold are
   kept ONCE per request (`state["requests"][request_key]`) and shared by every job that needs the
   request, so two jobs never send the same key for different tries, and a request that is over
   is never sent again by any job.
   - Stuck = no final reply by the tool's timeout (in config; the timeout covers the whole call,
     connect + send + read), or the connection broke. The second try runs 60 s later: if the POST
     returned a Monid runId it only polls that runId; otherwise it re-POSTs with the SAME
     `idempotency-key`, so Monid returns the same run and charges nothing twice. The hold of a
     stuck call stays reserved against the cap until then. A second stuck try books the hold.
   - A reply that says the run failed (5xx, `FAILED`, `TIMED_OUT`/408) and was not charged gets
     one more try 60 s later with a NEW key.
   - Rate limits and wallet stops (rules 8, 9) are not tries.
8. **Rate limits.** `is_rate_limited(reply)` is run on EVERY reply before the ok branch. It is
   true if ANY of: HTTP 429; `providerResponse.httpStatus == 429`; `errorCode == RATE_LIMITED`;
   a key named `retryAfter` / `retryAfterSeconds` / `retry_after` anywhere in the output;
   `output.status` or the error text matching
   `(?i)rate.?limit|too many requests|quota exceeded|throttl`. Such a reply is never data, never
   cached and never booked at the hold; if it has a `runId` but no receipt, the one free receipt
   GET of rule 5 is made (a gateway 429 has no `runId`, so no GET). It pauses that tool
   (provider+endpoint) for `retry_after + 60` s; with no number given, 60 + 60 s.
   If it was charged (it carries a receipt > 0) it is final (rule 7): the task moves to the next
   tool. If it was not charged it does not count as a try: the task stays on that tool and runs
   after the break. A rate limit inside a run body (it has a `runId`, so Monid stored it under the
   key) is sent again with a NEW idempotency key, at most 5 times per request, then the next tool. A gateway 429 (Error body, no `runId`, nothing
   stored) is sent again with the SAME key and the same attempt; if that key belonged to a stuck
   try, its hold stays reserved until the key returns a final reply.
   If `retry_after > 300` s: the tool is paused until a decision,
   `runs/<run_id>/needs_decision.json` is written (tool, retry_after, time,
   queued task count), and a line is printed to stdout starting
   `NEEDS_DECISION`. Meanwhile, tasks whose step has a next tool switch to it,
   but never into a fallback whose precondition is not met (2b): those tasks wait.
   The engine keeps running. The decision is read from
   `runs/<run_id>/decisions/<provider>__<endpoint-slug>.json`, with
   `{"action": "resume"}` or `{"action": "skip"}` (skip = treat the tool as failed
   for this run).
   Gateway pause: if any call of a batch gets a Monid GATEWAY 429 (Error body, no `runId`), no new batch starts after it. `needs_decision.json` (tool `gateway_rate_limit`, batch, calls sent, gateway 429 count, `Ratelimit-Limit`/`Ratelimit-Reset` seen) is written, a line starting `NEEDS_DECISION tool=gateway_rate_limit` is printed, and the engine checks every 5 s for `decisions/gateway_rate_limit.json`:
   `{"action":"resume"}`, optionally with `"max_in_flight": N` (1..600, used from the next batch on, shown in `status.json`) and `"dont_ask_again": true` (later gateway 429s do not pause again). The bell and SIGINT still end the run while it waits.
9. **Other errors.**
   - 402, `WALLET_INSUFFICIENT_FUNDS` or `status == BLOCKED` (a workspace budget / wallet
     control refused the run): pause ALL new calls, write needs_decision (tool `wallet`), keep
     finishing the batch in flight. It does not cascade through the tools.
     `{"action":"resume"}` in `decisions/wallet.json` resumes; the task retries with the same key
     after a 402 (nothing was stored) and a new key after a BLOCKED run (same rule as rule 8).
   - 400 (incl. `MAX_COST_EXCEEDED`), 404, 410, 422, or a
     provider 4xx other than 429: the tool can't give this output, so move to the
     next tool.
   - 5xx, `FAILED`, `TIMED_OUT`/408: if the reply was not charged, one more try on the same tool
     after 60 s with a NEW idempotency key, then the next tool (rule 7). A network error is
     "no reply": one more try with the SAME key (rule 7). A 409 `IDEMPOTENCY_KEY_IN_USE` is not a
     try: the same key is sent again 60 s later. A reply with no `runId` (any gateway Error) cannot
     settle a stuck try's reserved hold: the hold stays reserved and is booked as spent
     (`stuck_settled`) when the request ends.
   - A chain that runs out of tools ends that step as `failed` for that item. The
     item still goes on where it can (step 1 fail leads to step 2 by domain;
     step 3 fail leads to the DM row with no warm paths).
10. **Async runs.** A 202 reply holds `runId`. Poll `GET /v1/runs/{runId}` every
    10 s (the Monid gateway allows about 300 requests per 31 s) until status is in
    {COMPLETED, FAILED, BLOCKED, STOPPED, TIMED_OUT} or the tool timeout ends. The timeout counts
    from the POST. A 429 on a poll means wait `Retry-After` and keep polling (no new charge);
    that wait is added to the timeout, up to one more tool timeout in total. After that the call
    is stuck (rule 7: the second try polls the same run), so the batch always ends.
    A failed poll is logged and polling goes on.
11. **Idempotency.** Every POST sends header
    `idempotency-key: <run_id>:<request_key[:40]>:<attempt>` and `"tag": "<run_id>"` in the body,
    where `request_key` is the cache key of rule 3 (sha256 of provider + endpoint + canonical input).
    The same request in the same run always has the same key, and different requests never collide.
    `attempt` is one counter per request, shared by all jobs. It changes on every "new key" retry:
    after an uncharged failure (rule 7) and after an uncharged rate limit or BLOCKED reply that
    came inside a run body (rules 8, 9). A stuck call and a gateway refusal keep their key.
    A rerun with the same `--run-id` (after a crash or a stop) goes on where the run stopped:
    `spent` is seeded from the outcome lines of this run's `replies.jsonl` (they carry `cost_micro`
    and `cost_source` and are on disk before a reply is processed; each charged key counts once)
    plus the stuck holds booked in `ledger.csv` (the cap covers the whole run, not the process),
    ok replies come from the raw cache with no call, and for every other request the engine reads
    this run's `requests.jsonl` and `replies.jsonl` and goes on from the highest attempt already
    used: the SAME attempt if that call never ended (Monid returns the stored run, no second
    charge), the NEXT attempt if its stored reply was an uncharged rate limit, BLOCKED run or
    failure. A request whose reply was charged, that the tool can't answer, or that used both tries
    is over: no call, the task moves to the next tool. A key is booked once: a replay of a key
    whose cost (> 0) is already booked, in this process or in this run's ledger, is booked at 0.
12. **Code lock.** `engine.py run` refuses to start unless
    `sha256(engine.py bytes + config.json bytes)` equals the hash in `APPROVED`.
    `engine.py approve` writes that hash. Only a person approves: agents run
    `approve` only after the user approves in chat. While running, the engine
    holds `engine.lock` (pid, run_id, start time), created with `O_CREAT|O_EXCL`. It refuses to
    start if a live pid holds the lock, and removes the lock on exit (in a `finally`, also when
    the engine raises). The signal handlers are installed before the lock is taken. A PreToolUse
    hook in `.claude/settings.json` denies Edit/Write/NotebookEdit to `engine.py`, `config.json`,
    `APPROVED` while `engine.lock` exists. Bash is simple and strict while the lock exists: a
    command that mentions engine (file or module), `config.json` or anything containing "approv"
    (case-insensitive) is denied UNLESS the whole command is read-only: one command from the
    allowlist (`cat`, `head`, `tail`, `grep`, `rg`, `wc`, `diff`, `sed -n`, `less`, `ls`,
    `git diff`, `git log`, `git show`, `python3 -m unittest`), or a pipe of them, with no `-i`
    and no redirection into one of the three files. A command that runs inline code
    (`python -c`, `perl -e`/`-pi`, `sh -c`, a heredoc into an interpreter, `eval`,
    `import engine`, `engine.cmd_`) is denied whatever it mentions.
13. **Never stop mid-flight.** SIGINT/SIGTERM set a flag: no new batch, finish
    the batch in flight, write the files, release the lock, exit.
14. **Progress.** After each batch, print one line: batch n, calls, ok/failed/
    stuck/rate-limited, spent $, held $ (carried holds), elapsed time, items per step state.
    No ETA and no "time left".
    Also write `runs/<run_id>/status.json`.

## Files

```
engine.py            the engine (single file, stdlib only)
config.json          prices/holds, timeouts, chains, max_in_flight=600
APPROVED             sha256 approved by the user
input/buyers.csv     the buyer list (not committed)
runs/<run_id>/       requests.jsonl, replies.jsonl, ledger.csv, status.json,
                     needs_decision.json, decisions/, buyers_final.csv,
                     warm_paths.csv, summary.json
tests/test_engine.py offline tests (no network): fake transport + synthetic fixtures
```

CLI:
- `python3 engine.py run --input input/buyers.csv --cap 30 --minutes 60 [--limit N] [--run-id X]`
- `python3 engine.py approve`
- `python3 -m unittest tests/test_engine.py`

## Output columns

`buyers_final.csv`: eng_run_id, then EVERY input column unchanged under its original header
(`Account`, `Domain`, `Industry`, `UK HQ city`, `Employees`, ...), then
eng_company_linkedin_url, eng_company_linkedin_source, dm_rank (1-3), dm_tier,
dm_tier_name, dm_title_family, dm_full_name, dm_first_name, dm_last_name, dm_title,
dm_linkedin_url, dm_location, dm_headline, dm_summary, dm_found_by,
dm_profile_found_by, dm_warm_path_count, eng_notes. Every column the engine adds starts with
`eng_` or `dm_`; if an input header has one of these exact names the run refuses to start and
names it. Rows are in input order, then dm_rank. A company with
no DM found still gets one row with blank DM fields and a note saying why (including
`step N cap_reached` and `step N not finished`).

`warm_paths.csv`: run_id, company_name, company_linkedin_url, dm_rank,
dm_full_name, dm_title, dm_linkedin_url, relationship_type, relationship
(plain sentence), connection_full_name, connection_headline,
connection_linkedin_url, connection_linkedin_source (profile_link | raw_reply |
apify | litescrape | anyapi | mrscraper | everyinfra | dataforseo | unresolved |
not_finished | cap_reached),
item_section, item_title, item_date, item_publisher_or_issuer,
item_description (full, untruncated), item_url, item_extra (compact JSON),
evidence (replies.jsonl line ref of the reply it came from).

## Prices and holds (config.json; receipts in replies override)

| tool | provider endpoint | price | hold per call |
|---|---|---|---|
| ob_resolve | outbound.dev /companies/resolve | $0 | 0.0 |
| ob_people | outbound.dev /companies/people | $0.001/person, limit 25 | 0.025 |
| apify_full_co | apify harvestapi search-by-name Full, maxItems 3 | $0.008/result | 0.024 |
| apify_full_name | same, maxItems 5 | $0.008/result | 0.04 |
| apify_short | same Short, maxItems 3 | $0.008/result | 0.024 |
| litescrape | litescrape /web/fetch | $0.00015 | 0.00015 |
| anyapi_leads | anyapi /linkedin.search_leads | $0.06 (user listed $0.05998) | 0.06 |
| anyapi_profile | anyapi /linkedin.profile | $0.0013-0.0015 | 0.0015 |
| mrscraper | mrscraper /serp/google | $0.001 | 0.001 |
| everyinfra | everyinfra /linkedin/person_profile | $0.000778 (full_profile differs) | 0.005 |
| dataforseo | dataforseo /onpage/content-parsing | $0.00015 | 0.00015 |

Timeouts (expected reply time, s): ob_* 30, mrscraper 90, litescrape 60,
dataforseo 60, anyapi_leads 120, anyapi_profile 60, everyinfra 90, apify_* 330.
