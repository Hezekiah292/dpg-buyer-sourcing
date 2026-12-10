#!/usr/bin/env python3
"""Buyer decision-maker engine. SPEC.md is the source of truth for this file.

Layout (read top to bottom):
  1. config + tiny helpers
  2. names, domains, LinkedIn URLs
  3. title families and ranking
  4. raw files, raw cache, raw-reply people index
  5. HTTP: transport(), one call (POST + polls), outcome + cost
  6. input builders, one per endpoint use (exact bodies in the comments)
  7. reply handlers, one per endpoint use
  8. warm-path extraction (generic walker)
  9. step ends (what an item does when a step is over)
 10. scheduler: jobs, batches of <= 600, pauses, decisions
 11. output files
 12. main loop, lock, CLI

Words used below:
  item  = a company, a decision maker (DM) or a warm-path person
  job   = one step for one item (holds the chain of stages and where it is)
  stage = one tool of the step's chain (e.g. "1a"); task_id = <item_id>.<stage>
  call  = one HTTP POST (plus its polls) made in a batch

Time is used for three things only: the bell (--minutes: no new batch after it), the tool timeout
(a call with no reply by then is stuck, retried 60 s later) and rate-limit breaks. Nothing else in
this file plans, orders or skips work by time.
"""
import argparse
import base64
import concurrent.futures
import csv
import hashlib
import json
import os
import re
import signal
import ssl
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE_DIR, "config.json")
ENGINE_PATH = os.path.join(BASE_DIR, "engine.py")
APPROVED_PATH = os.path.join(BASE_DIR, "APPROVED")
LOCK_PATH = os.path.join(BASE_DIR, "engine.lock")
RUNS_DIR = os.path.join(BASE_DIR, "runs")

# ---------------------------------------------------------------- 1. config + tiny helpers

with open(CONFIG_PATH, encoding="utf-8") as _f:
    CFG = json.load(_f)


def now_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def canonical(obj):
    """Canonical JSON: sorted keys, no spaces."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def compact(obj):
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False)


def to_micro(usd):
    """Dollars -> integer micro-dollars. All money is counted in integers."""
    return int(round(float(usd) * 1_000_000))


def usd(micro):
    return micro / 1_000_000


def as_text(v):
    if v is None:
        return ""
    if isinstance(v, str):
        return v.strip()
    if isinstance(v, dict):
        return as_text(v.get("text")) or compact(v)
    if isinstance(v, list):
        return compact(v)
    return str(v)


def first_text(d, keys):
    for k in keys:
        if as_text(d.get(k)):
            return as_text(d.get(k))
    return ""


# ---------------------------------------------------------------- 2. names, domains, LinkedIn URLs

def norm_name(s):
    """Lowercase, '&' -> 'and', punctuation stripped, spaces collapsed."""
    s = (s or "").lower().replace("&", " and ")
    s = re.sub(r"['’`]", "", s)
    s = re.sub(r"[^\w\s]|_", " ", s)
    return " ".join(s.split())


def match_tokens(s):
    """Tokens for name_match: possessive 's and a final plural s dropped, filler tokens dropped."""
    s = re.sub(r"['\u2019`]s\b", "", (s or "").lower())
    drop = set(CFG["name_match_drop_tokens"])
    tokens = [t for t in norm_name(s).split() if t not in drop]
    return [t[:-1] if len(t) > 3 and t.endswith("s") else t for t in tokens]


def name_match(a, b):
    """True if one name's tokens appear, in order and whole, inside the other's, or token Jaccard >= 0.5.
    Whole tokens only: "EE" does not match "Three UK", "Boots" does not match "Bootstrap Labs"."""
    ta, tb = match_tokens(a), match_tokens(b)
    if not ta or not tb:
        return False
    sa, sb = " %s " % " ".join(ta), " %s " % " ".join(tb)
    if sa in sb or sb in sa:
        return True
    union = set(ta) | set(tb)
    return len(set(ta) & set(tb)) / len(union) >= CFG["name_match_jaccard"]


def registrable_domain(d):
    d = (d or "").strip().lower()
    d = re.sub(r"^[a-z]+://", "", d)
    d = d.split("/")[0].split("?")[0].split("#")[0].split(":")[0]
    if d.startswith("www."):
        d = d[4:]
    parts = [p for p in d.split(".") if p]
    if len(parts) >= 3 and len(parts[-1]) == 2 and parts[-2] in CFG["second_level_suffixes"]:
        return ".".join(parts[-3:])
    return ".".join(parts[-2:])


def same_domain(a, b):
    ra, rb = registrable_domain(a), registrable_domain(b)
    return bool(ra) and ra == rb


# The one LinkedIn URL shape, used everywhere:
#   scheme   https:// or http:// or none
#   host     linkedin.com, www. / m. / mobile. / any 2-letter country subdomain (uk. de. ca. ...)
#   person   /in/<slug>  or the old /pub/<name>/<a>/<b>/<c>
#   company  /company/<slug>, /showcase/<slug>, /school/<slug>
#   slug     letters, digits, hyphen, underscore (text is URL-decoded first); it ends at the first other
#            character ( / ? # & ; = " ' < > ) whitespace or the end ). /in/name/en keeps only "name".
LINKEDIN_RE = re.compile(
    r"(?<![\w.-])(?:https?://)?(?:(?:www|m|mobile|[a-z]{2})\.)?linkedin\.com"
    r"/(in|pub|company|showcase|school)/([\w%-]+(?:/[\w%-]+){0,3})", re.I)


def open_links(text):
    """URL-decode a text and open redirect wrappers, so wrapped LinkedIn URLs become plain:
    DuckDuckGo uddg=https%3A%2F%2F... (decoding is enough) and Bing u=a1<base64 of the URL>."""
    def bing(m):
        try:
            return "u=" + base64.urlsafe_b64decode(m.group(1) + "=" * (-len(m.group(1)) % 4)).decode("utf-8", "replace")
        except ValueError:
            return m.group(0)
    return re.sub(r"\bu=a1([A-Za-z0-9_-]{8,})", bing, urllib.parse.unquote(text or ""))


def linkedin_from_match(m):
    kind, parts = m.group(1).lower(), m.group(2).split("/")
    if kind == "pub":
        return "https://www.linkedin.com/pub/" + "/".join(parts[:4]).lower()
    seg = parts[0] if is_member_id(parts[0]) else parts[0].lower()
    return "https://www.linkedin.com/%s/%s" % (kind, seg)   # in, company, showcase or school: kept as it is


def normalize_linkedin(url):
    """-> https://www.linkedin.com/in/<slug> (lowercase unless a member id), .../pub/<name>/<a>/<b>/<c>,
    .../company/<slug>, .../showcase/<slug> or .../school/<slug>; '' if it is not a LinkedIn URL of these
    kinds. A bare path (/in/x) is accepted. Only /company/ counts as a company page."""
    text = open_links(url).strip()
    if text.startswith("/"):
        text = "linkedin.com" + text
    m = LINKEDIN_RE.search(text)
    return linkedin_from_match(m) if m else ""


def is_person_url(normalized):
    return normalized.startswith(("https://www.linkedin.com/in/", "https://www.linkedin.com/pub/"))


def person_url(value):
    """The normalized person URL (/in/ or /pub/) in a string value, else ''."""
    n = normalize_linkedin(value) if isinstance(value, str) else ""
    return n if is_person_url(n) else ""


def slug(url):
    """The person/company key of a LinkedIn URL: the decoded, lowercased slug (member ids keep their case);
    for an old /pub/ URL the full path name/a/b/c."""
    n = normalize_linkedin(url)
    return n.split("/", 4)[4] if n else ""


def is_member_id(seg):
    return any(seg.startswith(p) for p in CFG["member_id_prefixes"])


def split_name(full):
    """Split on the first space -> (first, last)."""
    parts = (full or "").strip().split(None, 1)
    return (parts[0] if parts else "", parts[1].strip() if len(parts) > 1 else "")


def content_tokens(text):
    stop = set(CFG["stopwords"])
    return {t for t in norm_name(text).split() if len(t) > 1 and t not in stop}


def shares_token(a, b):
    return bool(content_tokens(a) & content_tokens(b))


# ---------------------------------------------------------------- 3. title families and ranking

def match_family(title):
    """-> (tier, family_index, family_name) for the first family that matches, else None."""
    t = (title or "").lower()
    if not t:
        return None

    def matches(fam):
        return all(re.search(rx, t) for rx in fam["all"]) and not any(re.search(rx, t) for rx in fam["none"])

    if re.search(CFG["junior_regex"], t):
        exempt = [f for f in CFG["title_families"] if f["name"] == CFG["junior_exempt_family"]]
        if not any(matches(f) for f in exempt):
            return None
    for i, fam in enumerate(CFG["title_families"]):
        if matches(fam):
            return (fam["tier"], i, fam["name"])
    return None


def seniority_index(title):
    t = (title or "").lower()
    for i, rx in enumerate(CFG["seniority_regexes"]):
        if re.search(rx, t):
            return i
    return CFG["seniority_else"]


def add_candidates(pool, people):
    """Add family-matched people to the pool (dedupe by LinkedIn slug, else lowercase full name)."""
    for p in people:
        fam = match_family(p.get("title"))
        if not fam:
            continue
        key = slug(p.get("linkedin_url")) or (p.get("full_name") or "").lower().strip()
        if not key or any(c["key"] == key for c in pool):
            continue
        p.update(key=key, tier=fam[0], family_index=fam[1], family=fam[2],
                 seniority=seniority_index(p.get("title")), order=len(pool))
        pool.append(p)


def rank(pool):
    """Rank key (tier, family_index, seniority_index); ties keep the provider's order."""
    return sorted(pool, key=lambda c: (c["tier"], c["family_index"], c["seniority"], c["order"]))


# ---------------------------------------------------------------- 4. raw files, cache, people index

def request_key(provider, endpoint, inp):
    return hashlib.sha256((provider + endpoint + canonical(inp)).encode("utf-8")).hexdigest()


def append_line(state, name, obj):
    """Append one JSON line to a raw file, flush and fsync. Returns the 1-based line number."""
    with state["file_lock"]:
        f = state["files"][name]
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())
        state["line_no"][name] += 1
        return state["line_no"][name]


def parse_json(text):
    try:
        return json.loads(text) if isinstance(text, str) else None
    except ValueError:
        return None


def load_raw_cache(state):
    """Read every runs/*/replies.jsonl. Raw lines (kind reply/poll) hold the response text; an "outcome"
    line says how the call ended and which raw line is its final reply. Outcome ok -> cache.
    Every reply JSON -> people index."""
    if not os.path.isdir(state["runs_dir"]):
        return
    for rid in sorted(os.listdir(state["runs_dir"])):
        path = os.path.join(state["runs_dir"], rid, "replies.jsonl")
        if not os.path.isfile(path):
            continue
        bodies = {}
        with open(path, encoding="utf-8") as f:
            for n, raw in enumerate(f, 1):
                line = parse_json(raw)
                if not isinstance(line, dict):
                    continue
                if line.get("kind") == "outcome":
                    body = bodies.get(line.get("reply_line"))
                    if line.get("outcome") == "ok" and isinstance(body, dict):
                        rk = request_key(line.get("provider", ""), line.get("endpoint", ""), line.get("input"))
                        state["cache"][rk] = (body, "%s/replies.jsonl:%d" % (rid, line["reply_line"]))
                    continue
                body = parse_json(line.get("response"))
                if is_rate_limited({"http_status": line.get("http_status"), "body": body}):
                    continue                           # a rate-limit reply is never data: not cached, not indexed
                if isinstance(body, (dict, list)):
                    bodies[n] = body
                    index_people(state, body)


def url_values(d):
    """Person URLs held directly by a dict (values that ARE a URL, not prose that mentions one)."""
    return [person_url(v) for v in d.values()
            if isinstance(v, str) and len(v) < 500 and " " not in v.strip() and person_url(v)]


def index_people(state, node):
    """Rule 4: for every dict holding a linkedin.com/in/ URL, index normalized name -> URL (+ short context)."""
    if isinstance(node, list):
        for x in node:
            index_people(state, x)
        return
    if not isinstance(node, dict):
        return
    urls = url_values(node)
    if urls:
        names = []
        for k in CFG["index_name_keys"]:
            v = node.get(k)
            if isinstance(v, str) and v.strip():
                # a SERP title looks like "Name - Role - Company | LinkedIn": the name is the first part
                names.append(name_part(v) if k == "title" else v)
        for a, b in CFG["index_name_pairs"]:
            if isinstance(node.get(a), str) and isinstance(node.get(b), str):
                names.append(node[a] + " " + node[b])
        context = " ".join(as_text(node.get(k)) for k in CFG["index_context_keys"] if isinstance(node.get(k), str))
        context = context[:CFG["index_context_chars"]]
        for name in names:
            key = norm_name(name)
            if key:
                for u in urls:
                    state["people_index"].setdefault(key, {}).setdefault(u, context)
    for v in node.values():
        if isinstance(v, (dict, list)):
            index_people(state, v)


def resolve_from_raw(state, person):
    """Step 4-raw: one indexed URL -> use it; several -> the only one whose context shares a token; else ''."""
    found = state["people_index"].get(norm_name(person["name"]), {})
    by_slug = {}
    for u, context in found.items():
        by_slug.setdefault(slug(u), (u, context))
    if len(by_slug) == 1:
        return list(by_slug.values())[0][0]
    hint = person["headline"] + " " + person["item_context"]
    good = [u for u, context in by_slug.values() if shares_token(context, hint)]
    return good[0] if len(good) == 1 else ""


# ---------------------------------------------------------------- 5. HTTP

SSL_CONTEXT = ssl.create_default_context()


def read_by_deadline(resp, deadline, monotonic=time.monotonic):
    """Read the whole body, but never past the total deadline of the call (connect + POST + read)."""
    chunks = []
    while True:
        left = deadline - monotonic()
        if left <= 0:
            raise TimeoutError("no full reply by the call deadline")
        try:
            resp.fp.raw._sock.settimeout(left)     # CPython detail; without it the per-socket timeout still applies
        except Exception:
            pass
        chunk = resp.read(65536)
        if not chunk:
            return b"".join(chunks)
        chunks.append(chunk)


def transport(method, url, headers, body_bytes, timeout):
    """The only place that touches the network. Tests replace it with a fake.
    `timeout` is the total time for the whole call (connect, send, read), not only per socket wait.
    Returns (status, headers_dict, body_bytes). Raises TimeoutError / OSError on network trouble."""
    deadline = time.monotonic() + timeout
    req = urllib.request.Request(url, data=body_bytes, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=SSL_CONTEXT) as r:
            return r.status, dict(r.headers.items()), read_by_deadline(r, deadline)
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers.items()), read_by_deadline(e, deadline)


def header(headers, name):
    for k, v in (headers or {}).items():
        if k.lower() == name.lower():
            return v
    return None


def seconds(v):
    """'30' / 30 / 30.0 -> 30.0; anything else -> None."""
    try:
        return max(0.0, float(v))
    except (TypeError, ValueError):
        return None


def base_headers():
    h = {"Accept": "application/json", "User-Agent": "buyer-engine/1"}
    if os.environ.get("MONID_API_KEY"):
        h["Authorization"] = "Bearer " + os.environ["MONID_API_KEY"]
    return h





def request_state(state, rk):
    """The ONE record of a request (provider + endpoint + input) in this run, shared by every job that
    needs it: which attempt its key carries, how many tries are used, whether it is over."""
    return state["requests"].setdefault(rk, {"attempt": 1, "tries": 0, "final": False, "not_before": 0.0,
                                             "run_id": None, "carry": 0})


def load_prior_run(state):
    """A rerun with the same --run-id goes on where the run stopped. Spent is seeded from the outcome lines
    of this run's replies.jsonl (written before a reply is processed, so a crash loses nothing) plus the
    stuck holds in ledger.csv, so the cap covers the whole run. Keys are stable, so per request we go on from the highest
    attempt in requests.jsonl:
      same attempt  the call never ended (crash, stuck) or a gateway refused it: Monid returns the stored run
      next attempt  the stored reply is an uncharged rate limit / wallet refusal / failed run
      final         the reply was charged, the tool can't give this output, or both tries are used"""
    for row in read_lines(os.path.join(state["run_dir"], "requests.jsonl")):
        rk, attempt = row.get("request_key"), key_attempt(row.get("idempotency_key"))
        if rk and attempt:
            req = request_state(state, rk)
            req["attempt"] = max(req["attempt"], attempt)
    last = {}
    for row in read_lines(os.path.join(state["run_dir"], "replies.jsonl")):
        rk = row.get("request_key")
        if row.get("kind") == "outcome" and rk in state["requests"]:
            if row.get("outcome") not in ("rate_limited", "wallet", "in_use"):
                state["requests"][rk]["tries"] += 1
            cost, key = row.get("cost_micro") or 0, row.get("idempotency_key")
            if cost > 0 and key not in state["booked"]:    # crash-safe: the outcome line is on disk before the
                state["spent"] += cost                     # ledger row; each charged key is counted once
                state["booked"].add(key)
            last[(rk, key_attempt(row.get("idempotency_key")))] = row
    for rk, req in state["requests"].items():
        end = last.get((rk, req["attempt"]), {})
        outcome, refused = end.get("outcome"), end.get("outcome") in ("rate_limited", "wallet")
        if outcome == "ok":
            continue                                   # its reply is in the raw cache
        req["final"] = bool(end.get("charged")) or outcome == "cant" or req["tries"] >= CFG["max_tries"]
        if not req["final"] and (outcome == "error" or (refused and end.get("monid_run_id"))):
            req["attempt"] += 1
    ledger = os.path.join(state["run_dir"], "ledger.csv")
    if os.path.isfile(ledger):
        with open(ledger, newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):                # plus the holds booked for stuck calls (no reply, no receipt)
                if r.get("outcome") in ("stuck", "stuck_settled"):
                    state["spent"] += to_micro(float(r.get("cost_usd") or 0))


def read_lines(path):
    """The JSON objects of a .jsonl file (missing file -> none; broken lines are skipped)."""
    if not os.path.isfile(path):
        return []
    with open(path, encoding="utf-8") as f:
        return [x for x in (parse_json(raw) for raw in f) if isinstance(x, dict)]


def key_attempt(key):
    """The attempt number at the end of an idempotency key. -> int or None"""
    tail = str(key or "").rsplit(":", 1)[-1]
    return int(tail) if tail.isdigit() else None


def is_final(body):
    return isinstance(body, dict) and body.get("status") in CFG["final_statuses"]


def log_raw(state, call, kind, status, headers, raw, error=""):
    """Append what came back, as raw text, BEFORE it is JSON-decoded or classified. -> (line number, text)
    kind "reply" = the reply to a POST; kind "poll" = a 202 accepted body or anything a poll returned."""
    text = raw.decode("utf-8", "replace") if isinstance(raw, (bytes, bytearray)) else str(raw or "")
    line = append_line(state, "replies", {
        "ts": now_iso(), "run_id": state["run_id"], "kind": kind, "batch": call["batch"],
        "task_id": call["task_id"], "item_id": call["item_id"], "step": call["step"], "stage": call["stage"],
        "tool": call["tool"], "provider": call["provider"], "endpoint": call["endpoint"],
        "idempotency_key": call["idempotency_key"], "request_key": call["request_key"], "input": call["input"],
        "http_status": status, "retry_after_header": header(headers, "Retry-After"),
        "monid_run_id": call["monid_run_id"], "response": text, "error": error})
    return line, text


def poll_run(state, call, res, deadline, wait):
    """Rule 10: GET /v1/runs/{runId} every 10 s until a final status or the tool timeout. Polls cost nothing.
    The timeout counts from the POST; time spent waiting on a gateway 429 is added to it, up to one more
    timeout in total. After that the call is stuck (second try: poll the same run)."""
    url = "%s/v1/runs/%s" % (CFG["api_base"], urllib.parse.quote(res["monid_run_id"], safe=""))
    timeout = CFG["tools"][call["tool"]]["timeout_s"]
    extra = timeout                                    # all poll-429 waits together may add one timeout, no more
    while True:
        if wait:
            state["sleep"](wait)
        if state["clock"]() >= deadline:
            res["error"] = "timeout"
            return
        wait = CFG["poll_interval_s"]
        try:
            status, headers, raw = state["transport"]("GET", url, base_headers(), None, timeout)
        except Exception as e:            # a failed poll is not a failed run: log it, keep polling
            log_raw(state, call, "poll", None, {}, b"", error=repr(e))
            continue
        line, text = log_raw(state, call, "poll", status, headers, raw)
        if status == 429:                 # gateway rate limit: wait Retry-After and keep polling (no new charge)
            wait = seconds(header(headers, "Retry-After")) or CFG["poll_interval_s"]
            deadline += min(wait, extra)  # this wait does not count toward the stuck timeout (up to the limit)
            extra -= min(wait, extra)
            continue
        body = parse_json(text)
        if status == 200 and is_final(body):
            res.update(http_status=status, headers=headers, body=body, text=text, line=line)
            return


def fetch_receipt(state, call, res):
    """A final reply with a runId but no receipt: ONE free GET /v1/runs/{runId} to read the receipt.
    Logged as a raw line, kind "receipt". "Charged" must come from a real receipt, never from a guess."""
    body = res["body"]
    if res["error"] or not is_final(body) or not body.get("runId") or receipt(body):
        return
    url = "%s/v1/runs/%s" % (CFG["api_base"], urllib.parse.quote(body["runId"], safe=""))
    try:
        status, headers, raw = state["transport"]("GET", url, base_headers(), None, CFG["tools"][call["tool"]]["timeout_s"])
    except Exception as e:
        log_raw(state, call, "receipt", None, {}, b"", error=repr(e))
        return
    line, text = log_raw(state, call, "receipt", status, headers, raw)
    if status == 200:
        res["receipt_body"] = parse_json(text)


def run_call(state, call):
    """One call, in its own thread: POST (or poll-only for a stuck retry that has a runId), then the polls.
    Every response is appended to replies.jsonl as raw text and fsync'd BEFORE it is decoded. At the end an
    "outcome" line says how the call ended and which raw line holds its final reply."""
    tool = CFG["tools"][call["tool"]]
    res = {"http_status": None, "headers": {}, "body": None, "text": "", "error": "", "line": None,
           "monid_run_id": call["monid_run_id"]}
    try:
        deadline = state["clock"]() + tool["timeout_s"]
        if call["monid_run_id"]:
            poll_run(state, call, res, deadline, 0)
        else:
            payload = {"provider": call["provider"], "endpoint": call["endpoint"], "input": call["input"],
                       "maxCost": usd(call["hold"]), "tag": state["run_id"]}
            headers = dict(base_headers(), **{"Content-Type": "application/json",
                                              "idempotency-key": call["idempotency_key"]})
            status, rheaders, raw = state["transport"]("POST", CFG["api_base"] + "/v1/run", headers,
                                                       json.dumps(payload).encode("utf-8"), tool["timeout_s"])
            line, text = log_raw(state, call, "poll" if status == 202 else "reply", status, rheaders, raw)
            body = parse_json(text)
            res.update(http_status=status, headers=rheaders, body=body, text=text, line=line)
            if isinstance(body, dict) and body.get("runId"):
                res["monid_run_id"] = body["runId"]
                if 200 <= status < 300 and not is_final(body):
                    poll_run(state, call, res, deadline, CFG["poll_interval_s"])
    except Exception as e:                             # timeout or broken connection: no reply either way
        res["error"] = "no reply: %r" % (e,)
    try:
        res["outcome"], res["retry_after"] = classify(res)
    except Exception as e:
        res["outcome"], res["retry_after"] = "error", None
        res["error"] = res["error"] or "classify: %r" % (e,)
    res["cost"], res["cost_source"] = 0, ""
    if res["outcome"] != "stuck":                      # stuck = no reply, so no receipt to read
        fetch_receipt(state, call, res)                # only for a reply with a runId (never a gateway 429)
        res["cost"], res["cost_source"] = reply_cost(res, call["hold"], res["outcome"])
    append_line(state, "replies", {
        "ts": now_iso(), "run_id": state["run_id"], "kind": "outcome", "batch": call["batch"],
        "task_id": call["task_id"], "item_id": call["item_id"], "step": call["step"], "stage": call["stage"],
        "tool": call["tool"], "provider": call["provider"], "endpoint": call["endpoint"],
        "idempotency_key": call["idempotency_key"], "request_key": call["request_key"], "input": call["input"],
        "http_status": res["http_status"], "monid_run_id": res["monid_run_id"], "reply_line": res["line"],
        "retry_after": res["retry_after"], "error": res["error"], "outcome": res["outcome"],
        "charged": res["cost"] > 0, "cost_micro": res["cost"], "cost_source": res["cost_source"]})
    return res


def find_key(node, names):
    """First value of a key with one of these names, anywhere in a JSON value. -> value or None"""
    if isinstance(node, dict):
        for k, v in node.items():
            if k in names and v is not None:
                return v
        node = list(node.values())
    if isinstance(node, list):
        for x in node:
            found = find_key(x, names)
            if found is not None:
                return found
    return None


def is_rate_limited(reply):
    """True if the reply ({"http_status", "body"}) is a rate limit in ANY of its disguises. Checked on every
    reply before the ok branch, and again on every cached reply at start. Such a reply is never data."""
    body = reply.get("body") if isinstance(reply.get("body"), dict) else {}
    pr = body.get("providerResponse") if isinstance(body.get("providerResponse"), dict) else {}
    if reply.get("http_status") == 429 or pr.get("httpStatus") == 429 or body.get("errorCode") == "RATE_LIMITED":
        return True
    out = body.get("output")
    if find_key(out, CFG["rate_limit_keys"]) is not None:      # retryAfter / retryAfterSeconds / retry_after
        return True
    texts = [body.get("message"), body.get("error")]
    if isinstance(out, dict):
        texts += [out.get("status"), out.get("error"), out.get("message")]
    texts += [t.get("message") for t in texts if isinstance(t, dict)]
    return any(isinstance(t, str) and re.search(CFG["rate_limit_text_regex"], t) for t in texts)


def find_retry_after(res):
    """Seconds from the Retry-After header, a retryAfter* key anywhere in the body, or the text. None if no number."""
    v = seconds(header(res["headers"], "Retry-After"))
    if v is None:
        v = seconds(find_key(res["body"], CFG["rate_limit_keys"]))
    if v is None:
        m = re.search(r"retry.?after\D{0,20}(\d+)", res["text"] or "", re.I)
        v = float(m.group(1)) if m else None
    return v


def classify(res):
    """-> (outcome, retry_after). Outcomes: ok | cant | error | stuck | rate_limited | wallet.
    stuck = no reply (tool timeout or network error); error = a reply that says the run failed."""
    if res["error"]:
        return "stuck", None                        # no final reply: timeout, or the connection broke
    s = res["http_status"] or 0
    body = res["body"] if isinstance(res["body"], dict) else {}
    run_status = body.get("status")
    pr = body.get("providerResponse") if isinstance(body.get("providerResponse"), dict) else {}
    ps = pr.get("httpStatus") if isinstance(pr.get("httpStatus"), int) else 0
    if s == 402 or body.get("errorCode") == "WALLET_INSUFFICIENT_FUNDS" or run_status == "BLOCKED":
        return "wallet", None                       # wallet empty, or a workspace budget/wallet control said no
    if is_rate_limited(res):
        return "rate_limited", find_retry_after(res)   # always before the ok branch: never data, never cached
    if s == 409:
        return "in_use", None                       # IDEMPOTENCY_KEY_IN_USE: repeat with the same key
    if 400 <= ps < 500:
        return "cant", None                         # provider 4xx other than 429
    if ps >= 500 or s == 408 or run_status in ("FAILED", "TIMED_OUT"):
        return "error", None
    if run_status == "STOPPED":
        return "cant", None
    if s >= 500:
        return "error", None
    if 400 <= s < 500:
        return "cant", None                         # 400 (MAX_COST_EXCEEDED), 404, 410, 422, ...
    if run_status == "COMPLETED":
        return "ok", None
    if body.get("runId"):
        return "stuck", None                        # run exists but is not final yet
    return "error", None                            # 2xx without a usable run body


def ceil_micro(x):
    """Round up to a whole micro-dollar (float noise below 0.001 micro is ignored)."""
    x = round(x, 3)
    return int(x) if x == int(x) else int(x) + 1


def receipt(body):
    """The receipt in a run body: billing.reportedCost, else cost.value. -> (micro-dollars, source) or None"""
    if not isinstance(body, dict):
        return None
    rc = (body.get("billing") or {}).get("reportedCost") if isinstance(body.get("billing"), dict) else None
    if isinstance(rc, dict) and isinstance(rc.get("value"), (int, float)):
        factor = {"MICRO_DOLLAR": 1, "CENT": 10_000, "DOLLAR": 1_000_000}.get(rc.get("unit"))
        if factor:
            return ceil_micro(rc["value"] * factor), "billing"
    cost = body.get("cost")
    if isinstance(cost, dict) and isinstance(cost.get("value"), (int, float)):
        return ceil_micro(cost["value"] * 1_000_000), "cost"
    return None


def reply_cost(res, hold, outcome=""):
    """Rule 5: the receipt in the reply, else the receipt read with one GET. -> (micro-dollars, source)
    No receipt anywhere: a refused, failed, timed-out or stopped run costs 0 (not charged);
    a COMPLETED run is booked at the hold (conservative for the cap) and counts as charged."""
    body = res["body"] if isinstance(res["body"], dict) else {}
    found = receipt(body) or receipt(res.get("receipt_body"))
    if found:
        return found
    if outcome in ("rate_limited", "wallet"):
        return 0, "no_charge"                       # refused before any work was done
    if res["http_status"] and not body.get("runId"):
        return 0, "no_run"                          # an Error reply with no runId: no run exists, nothing charged
    if body.get("status") in CFG["not_charged_statuses"]:
        return 0, "no_charge"                       # FAILED / TIMED_OUT / STOPPED / BLOCKED without a receipt
    return hold, "hold"


# ---------------------------------------------------------------- 6. input builders
# Each returns the Monid `input` object, or None when the stage must be skipped for this item.

def build_1a(state, job, stage):
    # outbound.dev  /companies/resolve  (free)
    # {"body": {"domain": "<Domain>"}}
    c = job["item"]
    if not c["domain"]:
        return None
    return {"body": {"domain": c["domain"]}}


def build_1b(state, job, stage):
    # outbound.dev  /companies/resolve  (free)
    # {"body": {"name": "<Company name>"}}
    return {"body": {"name": job["item"]["name"]}}


def build_1c(state, job, stage):
    # mrscraper  /serp/google  ($0.001)
    # {"body": {"query": "\"<Domain>\" site:linkedin.com/company", "region": "gb", "language": "en"}}
    c = job["item"]
    if not c["domain"]:
        return None
    query = CFG["company_serp_query"].replace("{domain}", registrable_domain(c["domain"]))
    return {"body": {"query": query, "region": CFG["serp_region"], "language": CFG["serp_language"]}}


def build_2a(state, job, stage):
    # outbound.dev  /companies/people  ($0.001 per person returned)
    # {"body": {"company": <C>, "filters": {"keywords": <KW[tier]>, "job_title_levels": <LV[tier]>}, "limit": 25}}
    # <C> = {"linkedinUrl": "<step1 url>"} if step 1 succeeded, else {"domain": "<Domain>", "name": "<Company name>"}
    # job_title_levels is left out for tier 1. An empty domain or name is left out, never sent as "".
    c, tier = job["item"], str(stage["tier"])
    if c["step1"] == "ok":
        company = {"linkedinUrl": c["linkedin_url"]}
    else:
        company = {k: v for k, v in (("domain", c["domain"]), ("name", c["name"])) if v}
    if not company:
        return None
    filters = {"keywords": CFG["people_keywords"][tier]}
    if tier in CFG["people_levels"]:
        filters["job_title_levels"] = CFG["people_levels"][tier]
    return {"body": {"company": company, "filters": filters, "limit": CFG["people_limit"]}}


def build_2b(state, job, stage):
    # anyapi  /linkedin.search_leads  ($0.06), fallback only
    # {"body": {"query": <Q[tier]>, "currentCompanies": ["<Company name with commas removed>"], "max_cost_usd": 0.06}}
    # Precondition: EVERY 2a tier ended with a real reply or a real error, and gave zero family-matched
    # candidates. A pause, a rate limit or a pending decision on 2a is never a reason to use 2b.
    c = job["item"]
    if "use_2b" not in job:                           # decided once, when 2a is over
        tiers_2a = sum(1 for s in job["stages"] if s["id"] == "2a")
        job["use_2b"] = job["real_ends"].get("2a", 0) == tiers_2a and len(c["pool"]) == 0
    if not job["use_2b"] or not c["name"]:
        return None
    return {"body": {"query": CFG["leads_queries"][str(stage["tier"])],
                     "currentCompanies": [c["name"].replace(",", "")],
                     "max_cost_usd": CFG["leads_max_cost_usd"]}}


def build_3n(state, job, stage):
    # anyapi  /linkedin.profile  ($0.0015 hold): only when step 2 gave no usable name, only for firstName/lastName
    # {"body": {"url": "<dm linkedin url>", "max_cost_usd": 0.0015}}
    dm = job["item"]
    if (dm["first_name"] and dm["last_name"]) or not dm["linkedin_url"]:
        return None
    return {"body": {"url": dm["linkedin_url"], "max_cost_usd": CFG["anyapi_profile_max_cost_usd"]}}


def build_3a(state, job, stage):
    # apify  /harvestapi/linkedin-profile-search-by-name  ($0.008 per result, ASYNC)
    # {"body": {"profileScraperMode": "Full", "firstName": F, "lastName": L,
    #           "currentCompanies": ["<company linkedin https URL>"], "strictSearch": true, "maxItems": 3}}
    # Skipped when there is no company LinkedIn URL, or no DM LinkedIn URL (no result could be matched).
    dm = job["item"]
    if not dm["linkedin_url"] or not dm["company"]["linkedin_url"] or not (dm["first_name"] and dm["last_name"]):
        return None
    return {"body": {"profileScraperMode": "Full", "firstName": dm["first_name"], "lastName": dm["last_name"],
                     "currentCompanies": [dm["company"]["linkedin_url"]], "strictSearch": True,
                     "maxItems": CFG["profile_full_max_items_company"]}}


def build_3b(state, job, stage):
    # apify  /harvestapi/linkedin-profile-search-by-name  ($0.008 per result, ASYNC)
    # {"body": {"profileScraperMode": "Full", "firstName": F, "lastName": L, "strictSearch": true, "maxItems": 5}}
    # Skipped when the DM has no LinkedIn URL (no result could be matched, so nothing is paid for).
    dm = job["item"]
    if not dm["linkedin_url"] or not (dm["first_name"] and dm["last_name"]):
        return None
    return {"body": {"profileScraperMode": "Full", "firstName": dm["first_name"], "lastName": dm["last_name"],
                     "strictSearch": True, "maxItems": CFG["profile_full_max_items_name"]}}


def build_3c(state, job, stage):
    # everyinfra  /linkedin/person_profile  (hold $0.005)
    # {"body": {"username": "<dm linkedin url>", "full_profile": true}}
    dm = job["item"]
    if not dm["linkedin_url"]:
        return None
    return {"body": {"username": dm["linkedin_url"], "full_profile": True}}


def build_3d(state, job, stage):
    # anyapi  /linkedin.profile  ($0.0015 hold)
    # {"body": {"url": "<dm linkedin url>", "max_cost_usd": 0.0015}}
    dm = job["item"]
    if not dm["linkedin_url"]:
        return None
    return {"body": {"url": dm["linkedin_url"], "max_cost_usd": CFG["anyapi_profile_max_cost_usd"]}}


def person_query(person):
    """"<Full Name>" <Ctx> site:linkedin.com/in"""
    return CFG["person_search_query"].replace("{name}", person["name"]).replace("{ctx}", person["ctx"])


def build_4a(state, job, stage):
    # apify  /harvestapi/linkedin-profile-search-by-name  ($0.008 per result, ASYNC)
    # {"body": {"profileScraperMode": "Short", "firstName": F, "lastName": L, "strictSearch": true, "maxItems": 3}}
    p = job["item"]
    if not (p["first_name"] and p["last_name"]):
        return None
    return {"body": {"profileScraperMode": "Short", "firstName": p["first_name"], "lastName": p["last_name"],
                     "strictSearch": True, "maxItems": CFG["profile_short_max_items"]}}


def build_4b(state, job, stage):
    # litescrape  /web/fetch  ($0.00015)
    # {"body": {"url": "https://html.duckduckgo.com/html/?q=<urlencoded: "<Full Name>" <Ctx> site:linkedin.com/in>"},
    #  "queryParams": {"timeout": 50}}
    url = CFG["ddg_search_url"] + urllib.parse.quote_plus(person_query(job["item"]))
    return {"body": {"url": url}, "queryParams": {"timeout": CFG["litescrape_timeout_param"]}}


def build_4c(state, job, stage):
    # anyapi  /linkedin.search_leads  ($0.06)
    # {"body": {"query": "<Full Name>", "firstNames": [F], "lastNames": [L], "max_cost_usd": 0.06}}
    p = job["item"]
    if not (p["first_name"] and p["last_name"]) or "," in p["name"]:
        return None
    return {"body": {"query": p["name"], "firstNames": [p["first_name"]], "lastNames": [p["last_name"]],
                     "max_cost_usd": CFG["leads_max_cost_usd"]}}


def build_4d(state, job, stage):
    # mrscraper  /serp/google  ($0.001)
    # {"body": {"query": "\"<Full Name>\" <Ctx> site:linkedin.com/in", "region": "gb", "language": "en"}}
    return {"body": {"query": person_query(job["item"]), "region": CFG["serp_region"],
                     "language": CFG["serp_language"]}}


def build_4e(state, job, stage):
    # everyinfra  /linkedin/person_profile  (hold $0.005)
    # {"body": {"username": "<first>-<last> lowercase, non-letters removed"}}
    p = job["item"]
    first = re.sub(r"[^a-z]", "", p["first_name"].lower())
    last = re.sub(r"[^a-z]", "", p["last_name"].lower())
    if not (first and last):
        return None
    return {"body": {"username": first + "-" + last}}


def build_4f(state, job, stage):
    # dataforseo  /onpage/content-parsing  ($0.00015)
    # {"body": {"url": "https://www.bing.com/search?q=<urlencoded: "<Full Name>" <Ctx> site:linkedin.com/in>",
    #           "markdown_view": true}}
    url = CFG["bing_search_url"] + urllib.parse.quote_plus(person_query(job["item"]))
    return {"body": {"url": url, "markdown_view": True}}


BUILDERS = {"1a": build_1a, "1b": build_1b, "1c": build_1c, "2a": build_2a, "2b": build_2b,
            "3n": build_3n, "3a": build_3a, "3b": build_3b, "3c": build_3c, "3d": build_3d,
            "4a": build_4a, "4b": build_4b, "4c": build_4c, "4d": build_4d, "4e": build_4e, "4f": build_4f}


# ---------------------------------------------------------------- 7. reply handlers
# Each gets the full Monid run body of a successful reply and returns True when the step now has its
# exact output (step done), or False to move to the next stage of the chain.

def output_dict(body):
    return body.get("output") if isinstance(body.get("output"), dict) else {}


def output_list(body):
    """The list of results in a reply, whether output is the list itself or wraps it."""
    out = body.get("output")
    if isinstance(out, list):
        return [x for x in out if isinstance(x, dict)]
    if isinstance(out, dict):
        for k in ("data", "items", "results"):
            v = out.get(k)
            if isinstance(v, dict):
                v = v.get("items")
            if isinstance(v, list):
                return [x for x in v if isinstance(x, dict)]
    return []


def set_company_linkedin(company, url, source):
    url = normalize_linkedin(url)
    if not url.startswith("https://www.linkedin.com/company/"):   # a school or showcase page is not the company
        return False
    company["linkedin_url"], company["linkedin_source"] = url, source
    return True


def handle_1a(state, job, stage, body, ref):
    # The website is the base: resolve by domain first. The name check is the guard: even when the
    # returned domain equals ours, a result whose name does not match is rejected (tesco.com once
    # resolved to "F&F Clothing store").
    # accept if output.status == "found" and name_match(output.company.name, Company name)
    out, c = output_dict(body), job["item"]
    oc = out.get("company") if isinstance(out.get("company"), dict) else {}
    if out.get("status") == "found" and name_match(oc.get("name"), c["name"]):
        return set_company_linkedin(c, oc.get("linkedinUrl"), "ob_resolve_domain")
    return False


def handle_1b(state, job, stage, body, ref):
    # accept if found and (same_domain(output.company.domain, Domain) or name_match)
    out, c = output_dict(body), job["item"]
    oc = out.get("company") if isinstance(out.get("company"), dict) else {}
    if out.get("status") == "found" and (same_domain(oc.get("domain"), c["domain"])
                                         or name_match(oc.get("name"), c["name"])):
        return set_company_linkedin(c, oc.get("linkedinUrl"), "ob_resolve_name")
    return False


def handle_1c(state, job, stage, body, ref):
    # first output.organic[] whose link is a linkedin.com/company/ page and whose title name_matches
    # OR whose description contains the domain
    c = job["item"]
    domain = registrable_domain(c["domain"])
    organic = output_dict(body).get("organic")
    for r in organic if isinstance(organic, list) else []:
        if not isinstance(r, dict):
            continue
        link = open_links(as_text(r.get("link")))
        if not re.search(r"linkedin\.com/company/", link, re.I):
            continue
        if name_match(as_text(r.get("title")), c["name"]) or domain in as_text(r.get("description")).lower():
            return set_company_linkedin(c, link, "mrscraper")
    return False


def tier_done(job, stage):
    """Stop rule: >= 3 candidates with tier <= the tier just searched -> the rest can't outrank them."""
    held = [p for p in job["item"]["pool"] if p["tier"] <= stage["tier"]]
    return len(held) >= CFG["max_dms"]


def handle_2a(state, job, stage, body, ref):
    # output.data[]: full_name, first_name, last_name, job_title, linkedin_url, location_name, summary,
    # job_company_name, job_company_linkedin_url, job_title_levels
    out, c = output_dict(body), job["item"]
    if out.get("status") != "found":
        return False                                   # tier result = empty
    oc = out.get("company") if isinstance(out.get("company"), dict) else {}
    if c["step1"] == "failed" and not c["linkedin_url"] and name_match(oc.get("name"), c["name"]):
        set_company_linkedin(c, oc.get("linkedinUrl"), "outbound_people")
    people = []
    for d in out.get("data") if isinstance(out.get("data"), list) else []:
        if not isinstance(d, dict):
            continue
        people.append({
            "full_name": as_text(d.get("full_name")), "first_name": as_text(d.get("first_name")),
            "last_name": as_text(d.get("last_name")), "title": as_text(d.get("job_title")),
            "linkedin_url": normalize_linkedin(as_text(d.get("linkedin_url"))),
            "location": as_text(d.get("location_name")), "summary": as_text(d.get("summary")),
            "job_company_name": as_text(d.get("job_company_name")),
            "job_company_linkedin_url": normalize_linkedin(as_text(d.get("job_company_linkedin_url"))),
            "job_title_levels": d.get("job_title_levels") or [], "found_by": stage["tool"]})
    add_candidates(c["pool"], people)
    return tier_done(job, stage)


def handle_2b(state, job, stage, body, ref):
    # output.data.items[]: firstName, lastName, currentPositions[0].title, url, location, about
    c, people = job["item"], []
    for d in output_list(body):
        positions = d.get("currentPositions") if isinstance(d.get("currentPositions"), list) else []
        pos = positions[0] if positions and isinstance(positions[0], dict) else {}
        first, last = as_text(d.get("firstName")), as_text(d.get("lastName"))
        people.append({
            "full_name": (first + " " + last).strip(), "first_name": first, "last_name": last,
            "title": as_text(pos.get("title")), "linkedin_url": normalize_linkedin(as_text(d.get("url"))),
            "location": as_text(d.get("location")), "summary": as_text(d.get("about")),
            "job_company_name": as_text(pos.get("companyName")), "job_company_linkedin_url": "",
            "job_title_levels": [], "found_by": stage["tool"]})
    add_candidates(c["pool"], people)
    return tier_done(job, stage)


def handle_3n(state, job, stage, body, ref):
    # only firstName / lastName are taken from this reply; the chain always goes on to 3a
    dm, data = job["item"], output_dict(body).get("data")
    if isinstance(data, dict):
        dm["first_name"] = dm["first_name"] or as_text(data.get("firstName"))
        dm["last_name"] = dm["last_name"] or as_text(data.get("lastName"))
        dm["full_name"] = dm["full_name"] or (dm["first_name"] + " " + dm["last_name"]).strip()
    return False


def match_dm_result(dm, results):
    """The DM's LinkedIn URL decides which result is them (3a/3b)."""
    want = slug(dm["linkedin_url"])
    if not want:
        return None
    for r in results:
        if slug(as_text(r.get("linkedinUrl"))) == want or as_text(r.get("publicIdentifier")).lower() == want.lower():
            return r
    if is_member_id(want):
        name = norm_name(dm["first_name"] + " " + dm["last_name"])
        same = [r for r in results if norm_name(as_text(r.get("firstName")) + " " + as_text(r.get("lastName"))) == name]
        if len(same) == 1:
            return same[0]
    return None


def handle_3ab(state, job, stage, body, ref):
    # output is a LIST of profiles (apify harvestapi); pick the one that is the DM
    profile = match_dm_result(job["item"], output_list(body))
    if not profile:
        return False
    return accept_profile(state, job, stage, profile, ref)


def handle_3c(state, job, stage, body, ref):
    # accept if the reply has a non-empty profile
    out = body.get("output")
    profile = out[0] if isinstance(out, list) and out else out
    if isinstance(profile, dict):
        for k in ("data", "profile", "person"):
            if isinstance(profile.get(k), dict):
                profile = profile[k]
                break
    return accept_profile(state, job, stage, profile, ref)


def handle_3d(state, job, stage, body, ref):
    # profile = output.data
    return accept_profile(state, job, stage, output_dict(body).get("data"), ref)


def accept_profile(state, job, stage, profile, ref):
    ignore = ("status", "success", "message", "error", "code")
    if not isinstance(profile, dict) or not any(v for k, v in profile.items() if k not in ignore):
        return False
    dm = job["item"]
    dm["profile"], dm["profile_ref"], dm["profile_found_by"] = profile, ref, stage["tool"]
    dm["headline"] = dm["headline"] or as_text(profile.get("headline"))
    dm["summary"] = dm["summary"] or as_text(profile.get("about")) or as_text(profile.get("summary"))
    loc = profile.get("location")
    dm["location"] = dm["location"] or as_text(loc.get("linkedinText") if isinstance(loc, dict) else loc)
    public = normalize_linkedin(as_text(profile.get("linkedinUrl")))
    if public and is_member_id(slug(dm["linkedin_url"])):
        dm["linkedin_url"] = public                    # the profile gives the public URL for a member-id URL
    return True


def person_name_of(d):
    for k in ("name", "fullName", "full_name"):
        if isinstance(d.get(k), str) and d[k].strip():
            return d[k].strip()
    for a, b in (("firstName", "lastName"), ("first_name", "last_name")):
        if isinstance(d.get(a), str) and isinstance(d.get(b), str):
            return (d[a] + " " + d[b]).strip()
    return ""


def result_text(d):
    """Headline-ish text of a search result, for the Ctx overlap test."""
    parts = [as_text(d.get(k)) for k in ("headline", "title", "description", "about", "summary", "snippet")
             if isinstance(d.get(k), str)]
    for k in ("currentPosition", "currentPositions", "experience"):
        for pos in d.get(k) if isinstance(d.get(k), list) else []:
            if isinstance(pos, dict):
                parts += [as_text(pos.get("companyName")), as_text(pos.get("title")), as_text(pos.get("position"))]
    return " ".join(p for p in parts if p)


def pick_confident(person, results):
    """results = [(name_equal, url, text)]. Confident = the name equals the person's name AND
    (only one such result OR the result's text shares a non-stopword token with Ctx)."""
    same = {}
    for name_equal, url, text in results:
        url = normalize_linkedin(url)
        if name_equal and is_person_url(url):
            same.setdefault(slug(url), (url, text))
    if len(same) == 1:
        return list(same.values())[0][0]
    for url, text in same.values():
        if shares_token(text, person["ctx"]):
            return url
    return ""


def set_person_url(person, url, source):
    if not url:
        return False
    person["linkedin_url"], person["source"] = url, source
    return True


def handle_4a(state, job, stage, body, ref):
    # output is a list of profiles: firstName, lastName, linkedinUrl, headline
    p, want = job["item"], norm_name(job["item"]["name"])
    results = [(norm_name(person_name_of(r)) == want, as_text(r.get("linkedinUrl")), result_text(r))
               for r in output_list(body)]
    return set_person_url(p, pick_confident(p, results), "apify")


def all_strings(node):
    if isinstance(node, str):
        return [node]
    if isinstance(node, dict):
        node = list(node.values())
    if isinstance(node, list):
        return [s for x in node for s in all_strings(x)]
    return []


def name_part(title):
    """"Name - Role - Company | LinkedIn" -> "Name"."""
    return re.split(r"\s+[-\u2013\u2014|]\s+|\s*\|\s*", (title or "").strip())[0]


def urls_near_name(person, text):
    """Every linkedin.com/in/<slug> URL in a page. name_equal is True when a piece of the nearby text
    (link text, line, sentence part) IS the full name: exact normalized equality, never a substring."""
    text = open_links(text)                            # URL-decoded; DDG uddg= and Bing u= wrappers opened
    want, n, results = norm_name(person["name"].replace(".", " ")), CFG["nearby_chars"], []
    seps = r"\n\r\[\]()|\u00b7\u2022,:;<>\"]|\s[-\u2013\u2014]\s"
    for m in LINKEDIN_RE.finditer(text):
        if not is_person_url(linkedin_from_match(m)):
            continue
        near = text[max(0, m.start() - n):m.end() + n]
        # pieces: once with "." as a separator (sentences), once with dots dropped ("J. R. Smith" = "J R Smith")
        pieces = re.split("[." + seps, near) + re.split("[" + seps, near.replace(".", " "))
        results.append((any(norm_name(p) == want for p in pieces), m.group(0), near))
    return results


def handle_page(state, job, stage, body, ref):
    # 4b litescrape /web/fetch and 4f dataforseo /onpage/content-parsing: parse the returned page content
    p = job["item"]
    text = "\n".join(all_strings(body.get("output")))
    return set_person_url(p, pick_confident(p, urls_near_name(p, text)), CFG["tools"][stage["tool"]]["provider"])


def handle_4c(state, job, stage, body, ref):
    # output.data.items[]: firstName, lastName, url, currentPositions, about
    p, want = job["item"], norm_name(job["item"]["name"])
    results = [(norm_name(person_name_of(r)) == want, as_text(r.get("url")), result_text(r))
               for r in output_list(body)]
    return set_person_url(p, pick_confident(p, results), "anyapi")


def handle_4d(state, job, stage, body, ref):
    # output.organic[]: link, title ("Name - Role - Company | LinkedIn": the name part must equal the name)
    p, want, results = job["item"], norm_name(job["item"]["name"]), []
    organic = output_dict(body).get("organic")
    for r in organic if isinstance(organic, list) else []:
        if isinstance(r, dict):
            title = as_text(r.get("title"))
            results.append((norm_name(name_part(title)) == want, as_text(r.get("link")),
                            title + " " + as_text(r.get("description"))))
    return set_person_url(p, pick_confident(p, results), "mrscraper")


def handle_4e(state, job, stage, body, ref):
    # accept only if the returned name matches and Ctx overlaps
    p = job["item"]
    out = body.get("output")
    profile = out[0] if isinstance(out, list) and out else out
    if isinstance(profile, dict):
        for k in ("data", "profile", "person"):
            if isinstance(profile.get(k), dict):
                profile = profile[k]
                break
    if not isinstance(profile, dict) or norm_name(person_name_of(profile)) != norm_name(p["name"]):
        return False
    if not shares_token(result_text(profile) + " " + " ".join(all_strings(profile))[:5000], p["ctx"]):
        return False
    urls = url_values(profile)
    url = urls[0] if urls else "https://www.linkedin.com/in/" + job["input"]["body"]["username"]
    return set_person_url(p, url, "everyinfra")


HANDLERS = {"1a": handle_1a, "1b": handle_1b, "1c": handle_1c, "2a": handle_2a, "2b": handle_2b,
            "3n": handle_3n, "3a": handle_3ab, "3b": handle_3ab, "3c": handle_3c, "3d": handle_3d,
            "4a": handle_4a, "4b": handle_page, "4c": handle_4c, "4d": handle_4d, "4e": handle_4e,
            "4f": handle_page}


# ---------------------------------------------------------------- 8. warm-path extraction

def looks_like_person(name):
    """2-5 words, no digits, not an all-caps acronym, none of the organization words (Ltd, University, ...)."""
    words = name.split()
    if not CFG["person_name_min_words"] <= len(words) <= CFG["person_name_max_words"]:
        return False
    if re.search(r"\d", name) or name.isupper():
        return False
    bad = {w.lower() for w in CFG["non_person_words"]}
    return not any(re.sub(r"\W", "", w).lower() in bad for w in words)


def entry_name(d):
    for k in CFG["walker_name_keys"]:
        if isinstance(d.get(k), str) and d[k].strip():
            return d[k].strip()
    for a, b in CFG["walker_name_pairs"]:
        if isinstance(d.get(a), str) and isinstance(d.get(b), str) and (d[a] + d[b]).strip():
            return (d[a].strip() + " " + d[b].strip()).strip()
    return ""


def entry_link(d):
    return next((person_url(v) for v in d.values() if person_url(v)), "")


def people_entries(value):
    """The entries under a people key (authors, inventors, members, ...): names, or dicts with a name."""
    people = []
    for e in value if isinstance(value, list) else [value]:
        if isinstance(e, str) and e.strip():
            people.append({"name": e.strip(), "link": "", "headline": ""})
        elif isinstance(e, dict) and entry_name(e):
            link = entry_link(e)
            org_link = any(isinstance(v, str) and re.search(r"linkedin\.com/(company|school|showcase)/", v, re.I)
                           for v in e.values())
            if link or not org_link:                   # a dict whose only link is a company page is not a person
                people.append({"name": entry_name(e), "link": link,
                               "headline": first_text(e, CFG["walker_headline_keys"])})
    return people


def walk_people(node, is_item=False):
    """Generic walker: ONLY people come out of an item. A person is
      (b) an entry in a list under a people key (authors, coAuthors, inventors, members, recipients, ...), or
      (c) any dict that holds a /in/ or /pub/ LinkedIn URL and a name.
    Never: anything under company/organization/publisher/issuer/school/institution/associated*/logo keys,
    or the item's own title/name (is_item=True for the publication/patent/project/honor dict itself)."""
    people = []
    if isinstance(node, list):
        for x in node:
            people += walk_people(x)
    elif isinstance(node, dict):
        if not is_item and entry_link(node) and entry_name(node):
            people.append({"name": entry_name(node), "link": entry_link(node),
                           "headline": first_text(node, CFG["walker_headline_keys"])})
        for k, v in node.items():
            if re.search(CFG["walker_skip_key_regex"], k, re.I):
                continue
            if re.search(CFG["walker_people_list_key_regex"], k, re.I):
                people += people_entries(v)
            elif isinstance(v, (dict, list)):
                people += walk_people(v)
    return people


def item_context(item):
    """title/name, date, publisher/issuer, description, url of a profile item."""
    date, publisher = "", ""
    for k, v in item.items():
        if re.search(CFG["item_publisher_key_regex"], k):
            publisher = publisher or as_text(v)
        elif re.search(CFG["item_date_key_regex"], k):
            date = date or as_text(v)
    return {"title": first_text(item, CFG["item_title_keys"]), "date": date, "publisher": publisher,
            "description": first_text(item, CFG["item_description_keys"]),
            "url": first_text(item, CFG["item_url_keys"])}


def extract_warm_paths(dm, profile, evidence):
    """-> warm-path rows for one DM from the accepted profile."""
    rows, seen = [], set()
    dm_slug, dm_name = slug(dm["linkedin_url"]), norm_name(dm["full_name"])
    for section, rtype in CFG["warm_sections"].items():
        items = profile.get(section)
        for item in items if isinstance(items, list) else []:
            if not isinstance(item, dict):
                continue
            ctx = item_context(item)
            is_rec = rtype.startswith("recommendation")
            if is_rec and isinstance(item.get("givenTo"), str):
                # givenRecommendations[]: givenTo / givenToLink / givenToHeadline / givenAt / description
                this_type = "recommendation_given"
                people = [{"name": item["givenTo"].strip(), "link": normalize_linkedin(as_text(item.get("givenToLink"))),
                           "headline": as_text(item.get("givenToHeadline"))}]
            elif is_rec and isinstance(item.get("givenBy"), str):
                this_type = "recommendation_received"
                people = [{"name": item["givenBy"].strip(), "link": normalize_linkedin(as_text(item.get("givenByLink"))),
                           "headline": as_text(item.get("givenByHeadline"))}]
            else:
                # (a) is above: a recommendation's givenTo / givenBy. Everything else goes through the walker,
                # and its names must look like a person.
                this_type = rtype
                people = [p for p in walk_people(item, is_item=not is_rec) if looks_like_person(p["name"])]
            if is_rec:
                ctx["title"] = ""
                ctx["date"] = as_text(item.get("givenAt")) or ctx["date"]
            for p in people:
                if not p["name"] or norm_name(p["name"]) == dm_name or (p["link"] and slug(p["link"]) == dm_slug):
                    continue                           # never emit the DM themselves
                key = (this_type, norm_name(p["name"]), ctx["title"])
                if key in seen:
                    continue
                seen.add(key)
                sentence = CFG["relationship_sentences"][this_type]
                sentence = sentence.replace("{dm}", dm["full_name"]).replace("{person}", p["name"])
                rows.append({"dm": dm, "relationship_type": this_type,
                             "relationship": sentence.replace("{title}", ctx["title"]),
                             "name": p["name"], "headline": p["headline"], "link": p["link"], "person": None,
                             "section": section, "title": ctx["title"], "date": ctx["date"],
                             "publisher": ctx["publisher"], "description": ctx["description"], "url": ctx["url"],
                             "extra": compact(item), "evidence": evidence})
    return rows


def ctx_from_headline(headline, fallback):
    """Ctx = company/organization words from the person's headline, or else the DM's company name."""
    m = re.search(CFG["ctx_headline_regex"], headline or "", re.I)
    words = m.group(1).strip() if m else ""
    return words or fallback


# ---------------------------------------------------------------- 9. step ends

def end_step(state, job, accepted):
    """The step is over for this item (output found, or the chain ran out). Start what comes next."""
    job["done"] = True
    settle_carry(state, job)
    item, step = job["item"], job["step"]
    if step == 1:
        item["step1"] = "ok" if accepted else "failed"
        if not accepted:
            item["notes"].append("step 1 failed: no company LinkedIn URL, step 2 searched by domain")
        new_job(state, item, 2)                        # step 1 fail still goes to step 2 using the domain
    elif step == 2:
        end_step_2(state, item)
    elif step == 3:
        end_step_3(state, item, accepted)
    elif step == 4:
        item["step4"] = "ok" if accepted else "failed"
        if not accepted:
            item["source"] = "unresolved"


def end_cap_reached(state, job):
    """Spend cap: the next call of this item can never fit. Mark the step cap_reached and stop building
    calls for the item (it is not parked silently; the mark shows in the output files)."""
    job["done"] = True
    settle_carry(state, job)
    item, step = job["item"], job["step"]
    item["step%d" % step] = "cap_reached"
    if step == 4:
        item["source"] = "cap_reached"
    else:
        item["notes"].append("step %d cap_reached: the spend cap leaves no room for the next call" % step)


def end_step_2(state, company):
    """The top 3 ranked candidates become DMs; each DM starts step 3 right away."""
    top = rank(company["pool"])[:CFG["max_dms"]]
    company["step2"] = "ok" if top else "failed"
    if not top:
        company["notes"].append("no decision maker found: no title matched any family in step 2 (2a and 2b)")
    for n, cand in enumerate(top, 1):
        dm = make_dm(company, cand, n)
        company["dms"].append(dm)
        new_job(state, dm, 3)


def make_dm(company, cand, n):
    first, last = cand["first_name"], cand["last_name"]
    if not (first and last):
        first, last = split_name(cand["full_name"])    # no first/last name: split full_name on the first space
    return {"kind": "dm", "id": "%s.d%d" % (company["id"], n), "company": company, "rank": n,
            "tier": cand["tier"], "family": cand["family"], "full_name": cand["full_name"],
            "first_name": first, "last_name": last, "title": cand["title"], "linkedin_url": cand["linkedin_url"],
            "location": cand["location"], "headline": "", "summary": cand["summary"],
            "found_by": cand["found_by"], "profile_found_by": "", "profile": None, "profile_ref": "",
            "step3": "pending", "warm": [], "notes": []}


def end_step_3(state, dm, accepted):
    dm["step3"] = "ok" if accepted else "failed"
    if not accepted:
        dm["notes"].append("step 3 failed: no profile matched, no warm paths")
        return
    dm["warm"] = extract_warm_paths(dm, dm["profile"], dm["profile_ref"])
    dm["profile"] = None                               # the raw reply is on disk; free the memory
    for row in dm["warm"]:
        if row["link"]:
            continue
        # step 4: resolve the LinkedIn URL of a warm-path person without one (one item per person + Ctx)
        ctx = ctx_from_headline(row["headline"], dm["company"]["name"])
        key = (norm_name(row["name"]), ctx.lower())
        person = state["persons"].get(key)
        if not person:
            first, last = split_name(row["name"])
            person = {"kind": "person", "id": "p%05d" % (len(state["persons"]) + 1), "name": row["name"],
                      "first_name": first, "last_name": last, "headline": row["headline"], "ctx": ctx,
                      "item_context": row["title"] + " " + row["description"], "linkedin_url": "", "source": "",
                      "step4": "pending"}
            state["persons"][key] = person
            new_job(state, person, 4)
        row["person"] = person


# ---------------------------------------------------------------- 10. scheduler

def new_job(state, item, step):
    job = {"seq": len(state["jobs"]), "item": item, "step": step, "stages": CFG["steps"][str(step)],
           "pos": 0, "done": False, "raw_tried": False, "real_ends": {}, "input": None}
    reset_stage(state, job)
    state["jobs"].append(job)
    return job


def settle_carry(state, job):
    """A stuck call whose second try will not be sent (the job moves on or ends): its reserved hold is
    booked as spent, because the run may still be charged. Never left carried."""
    if job["input"] is None or job["pos"] >= len(job["stages"]):
        return
    stage = job["stages"][job["pos"]]
    tool = CFG["tools"][stage["tool"]]
    req = request_state(state, request_key(tool["provider"], tool["endpoint"], job["input"]))
    hold, req["carry"] = req["carry"], 0
    if not hold:
        return
    state["spent"] += hold
    state["carried"] -= hold
    state["ledger"].writerow([now_iso(), state["run_id"], state["batch_no"], job["item"]["id"] + "." + stage_key(stage),
                              stage["tool"], tool["provider"], tool["endpoint"], "", req["run_id"] or "",
                              "stuck_settled", "%.6f" % usd(hold), "%.6f" % usd(hold), "hold",
                              "%.6f" % usd(state["spent"])])


def reset_stage(state, job):
    """The job leaves its stage (next tool, or the step is over): settle a reserved hold, forget the input."""
    settle_carry(state, job)
    job["input"] = None


def advance(state, job, real=True):
    """Move to the next tool of the chain; a chain that runs out ends the step as failed.
    real=True: the tool really answered or really failed (not: skipped because it had nothing to send)."""
    if real:
        sid = job["stages"][job["pos"]]["id"]
        job["real_ends"][sid] = job["real_ends"].get(sid, 0) + 1
    reset_stage(state, job)
    job["pos"] += 1
    if job["pos"] >= len(job["stages"]):
        end_step(state, job, False)


def tool_key(tool_name):
    """Pauses and decisions are per provider+endpoint."""
    t = CFG["tools"][tool_name]
    return t["provider"] + "__" + re.sub(r"[^a-z0-9]+", "-", t["endpoint"].lower()).strip("-")


def stage_key(stage):
    return stage["id"] + (".t%d" % stage["tier"] if "tier" in stage else "")


def apply_ok(state, job, body, ref):
    """A successful reply (fresh or from the raw cache): parse it and move the item on."""
    stage = job["stages"][job["pos"]]
    try:
        accepted = HANDLERS[stage["id"]](state, job, stage, body, ref)
    except Exception as e:                             # a parser bug never loses the reply: the raw line is on disk
        accepted = False
        state["parse_errors"].append("%s.%s: %r (%s)" % (job["item"]["id"], stage_key(stage), e, ref))
    if accepted:
        end_step(state, job, True)
    else:
        advance(state, job)


def prepare_job(state, job):
    """Bring one job as far as it can go without a call.
    -> ("progress", None) the job moved (cache hit, skipped stage, step over)
       ("wait", None)     nothing to do for now (pause, retry wait, decision pending)
       ("call", call)     the job needs this call"""
    if job["step"] == 4 and not job["raw_tried"]:      # step 4-raw: always first, free
        job["raw_tried"] = True
        if set_person_url(job["item"], resolve_from_raw(state, job["item"]), "raw_reply"):
            end_step(state, job, True)
            return "progress", None
    stage = job["stages"][job["pos"]]
    key = tool_key(stage["tool"])
    if key in state["skipped"]:                        # decision "skip": the tool counts as failed for this run
        advance(state, job)
        return "progress", None
    if key in state["blocked"]:                        # waiting for a decision: switch to the next tool if any
        for i in range(job["pos"] + 1, len(job["stages"])):
            if job["stages"][i].get("fallback"):
                break                                  # never jump into a fallback (2b): its precondition is not met
            other = tool_key(job["stages"][i]["tool"])
            if other not in state["blocked"] and other not in state["skipped"]:
                reset_stage(state, job)
                job["pos"] = i
                return "progress", None
        return "wait", None
    if job["input"] is None:
        job["input"] = BUILDERS[stage["id"]](state, job, stage)
        if job["input"] is None:
            advance(state, job, real=False)
            return "progress", None
    tool = CFG["tools"][stage["tool"]]
    rk = request_key(tool["provider"], tool["endpoint"], job["input"])
    if rk in state["cache"]:
        body, ref = state["cache"][rk]                 # raw cache: no call, cost 0, not counted in the 600
        state["cache_hits"] += 1
        apply_ok(state, job, body, ref)
        return "progress", None
    req = request_state(state, rk)
    if req["final"]:                                   # this request is over (charged, can't, or two tries used):
        advance(state, job)                            # never sent again, by any job
        return "progress", None
    if "wallet" in state["blocked"]:
        return "wait", None
    if state["clock"]() < max(req["not_before"], state["paused_until"].get(key, 0.0)):
        return "wait", None                            # stuck/error retry wait, or the tool's rate-limit break
    task_id = job["item"]["id"] + "." + stage_key(stage)
    return "call", {"job": job, "task_id": task_id, "item_id": job["item"]["id"], "step": job["step"],
                    "stage": stage_key(stage), "tool": stage["tool"], "tool_key": key,
                    "provider": tool["provider"], "endpoint": tool["endpoint"], "input": job["input"],
                    "request_key": rk, "req": req, "hold": to_micro(tool["hold"]), "monid_run_id": req["run_id"],
                    "idempotency_key": "%s:%s:%d" % (state["run_id"], rk[:40], req["attempt"])}


def build_batch(state):
    """Every ready task across all steps, in step order 4, 3, 2, 1, capped at 600 and by the spend cap.
    No time planning here: a task is in if it is ready, fits in the 600 and fits under the cap."""
    order = {s: i for i, s in enumerate(CFG["batch_step_order"])}
    batch, held, keys, chosen = [], 0, set(), set()
    moved = True
    while moved:                                       # a cache hit can create new jobs, so look again
        moved = False
        open_jobs = [j for j in state["jobs"] if not j["done"] and j["seq"] not in chosen]
        for job in sorted(open_jobs, key=lambda j: (order[j["step"]], j["seq"])):
            kind, call = "progress", None
            while kind == "progress" and not job["done"]:
                kind, call = prepare_job(state, job)
                moved = moved or kind == "progress"
            if job["done"] or kind != "call" or len(batch) >= state["max_in_flight"]:
                continue
            if call["request_key"] in keys:
                continue                               # same request already in this batch: reuse its reply next round
            hold = call["hold"]
            req = call["req"]
            carried = state["carried"] - req["carry"]  # this request's own stuck hold is the hold of this retry
            if state["spent"] + hold > state["cap"]:
                end_cap_reached(state, job)            # can never fit: mark cap_reached, no more calls for this item
                moved = True
                continue
            if state["spent"] + carried + held + hold > state["cap"]:
                continue                               # spend cap: spent + carried + held_in_batch + hold <= cap
            state["carried"], call["carry"], req["carry"] = carried, req["carry"], 0
            held += hold
            keys.add(call["request_key"])
            chosen.add(job["seq"])
            batch.append(call)
    return batch


def send_batch(state, batch):
    """Send the whole batch at once, one thread per call, and wait until EVERY call is final or timed out."""
    state["batch_no"] += 1
    for call in batch:
        call["batch"] = state["batch_no"]
        append_line(state, "requests", {
            "ts": now_iso(), "run_id": state["run_id"], "batch": call["batch"], "task_id": call["task_id"],
            "item_id": call["item_id"], "step": call["step"], "stage": call["stage"], "tool": call["tool"],
            "provider": call["provider"], "endpoint": call["endpoint"],
            "idempotency_key": call["idempotency_key"], "request_key": call["request_key"],
            "input": call["input"], "maxCost": usd(call["hold"]), "tag": state["run_id"],
            "poll_only_run_id": call["monid_run_id"]})
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(batch)) as pool:
        futures = [pool.submit(run_call, state, call) for call in batch]
        concurrent.futures.wait(futures)
    return [f.result() for f in futures]


def next_action(req, outcome, charged):
    """THE ONE PAID CALL RULE, all of it. A request (provider + endpoint + input) is made once. It may be
    made a second time only if the first try got no reply (stuck) or was not charged. Never a third time.
      parse           an ok reply is final: parse it, never call again
      next_tool       charged (whatever the reply says: a charged reply is final), or the tool can't give
                      this output, or two tries are used up
      rate_limit      an UNCHARGED rate limit is not a try: wait, then send again
      wallet          an UNCHARGED 402 / BLOCKED is not a try: pause everything until a person decides
      retry_same_key  no reply: 60 s later poll the runId, or re-POST the SAME key (Monid dedupes, one charge)
      retry_new_key   a failed, uncharged reply: 60 s later one more try with a NEW key"""
    if outcome == "ok":
        return "parse"
    if charged:
        return "next_tool"
    if outcome == "rate_limited":
        return "rate_limit"
    if outcome == "wallet":
        return "wallet"
    if outcome == "in_use":
        return "retry_same_key"                        # 409 IDEMPOTENCY_KEY_IN_USE is not a try: same key, 60 s later
    if outcome == "cant" or req["tries"] >= CFG["max_tries"]:
        return "next_tool"
    return "retry_same_key" if outcome == "stuck" else "retry_new_key"


def pause_tool(state, call, retry_after):
    """Rule 8: the tool rests for Retry-After + 60 s; more than 5 minutes needs a person's decision."""
    key = call["tool_key"]
    if retry_after is not None and retry_after > CFG["rate_limit_decision_over_s"]:
        need_decision(state, key, call["tool"], retry_after)
        return
    wait = (CFG["rate_limit_default_s"] if retry_after is None else retry_after) + CFG["rate_limit_extra_s"]
    state["paused_until"][key] = max(state["paused_until"].get(key, 0.0), state["clock"]() + wait)


def send_again(state, call, res):
    """After an uncharged rate limit or wallet refusal. A refusal with no runId (gateway 429, 402) stored
    nothing under the key: send the SAME key again. A refusal inside a run body is stored under the key:
    only a NEW key gets past it, at most 5 times per request; then the request is over (next tool)."""
    req = call["req"]
    if isinstance(res["body"], dict) and res["body"].get("runId"):
        req["attempt"] += 1
        req["run_id"] = None
        req["resends"] = req.get("resends", 0) + 1
        if req["resends"] > CFG["max_rate_limit_resends"]:
            req["final"] = True
            advance(state, call["job"])


def process_result(state, call, res, counts):
    """Settle the cost, then do what next_action says (rules 5, 7, 8, 9)."""
    job, req, hold, outcome, key = call["job"], call["req"], call["hold"], res["outcome"], call["idempotency_key"]
    now = state["clock"]()
    ref = "%s/replies.jsonl:%s" % (state["run_id"], res["line"])
    counts[outcome] = counts.get(outcome, 0) + 1
    if outcome not in ("rate_limited", "wallet", "in_use"):
        req["tries"] += 1
    if outcome in ("stuck", "in_use"):                 # no reply, so no receipt
        action = next_action(req, outcome, False)
        cost, source = (0, "hold_carried") if action == "retry_same_key" else (hold, "hold")
    else:
        cost, source = res["cost"], res["cost_source"]  # from a real receipt (run_call read it)
        action = next_action(req, outcome, cost > 0)
    if cost > 0 and key in state["booked"]:
        cost, source = 0, "replay"                     # Monid replayed a stored reply: its cost is already booked
    elif cost > 0:
        state["booked"].add(key)
    if call["carry"] and outcome != "stuck" and not (isinstance(res["body"], dict) and res["body"].get("runId")):
        req["carry"] += call["carry"]                  # a reply with no runId says nothing about a stuck try's run:
        state["carried"] += call["carry"]              # its hold stays reserved (settled when the request ends)
    state["spent"] += cost
    state["ledger"].writerow([now_iso(), state["run_id"], call["batch"], call["task_id"], call["tool"],
                              call["provider"], call["endpoint"], key,
                              res["monid_run_id"] or "", outcome, "%.6f" % usd(hold), "%.6f" % usd(cost), source,
                              "%.6f" % usd(state["spent"])])
    if isinstance(res["body"], (dict, list)) and outcome != "rate_limited":
        index_people(state, res["body"])               # rule 4: every reply feeds the people index
    if outcome == "rate_limited":
        pause_tool(state, call, res["retry_after"])    # the tool rests, whatever happens to this request

    if action == "parse":
        state["cache"][call["request_key"]] = (res["body"], ref)
        apply_ok(state, job, res["body"], ref)
    elif action == "next_tool":
        req["final"] = True                            # no job ever sends this request again
        advance(state, job)
    elif action == "retry_same_key":                   # same run, same key: keep the hold until it is final
        req["run_id"] = res["monid_run_id"]
        req["not_before"] = now + CFG["retry_wait_s"]
        state["carried"] += hold - req["carry"]
        req["carry"] = hold
    elif action == "retry_new_key":
        settle_carry(state, job)                       # the old key is never sent again: book its reserved hold
        req["attempt"] += 1
        req["run_id"] = None
        req["not_before"] = now + CFG["retry_wait_s"]
    elif action == "rate_limit":                       # the task stays on this tool and runs after the break
        send_again(state, call, res)
    elif action == "wallet":                           # 402 / BLOCKED: pause ALL new calls until a person decides
        send_again(state, call, res)
        need_decision(state, "wallet", "wallet", None)


def need_decision(state, key, tool_name, retry_after):
    if key in state["blocked"]:
        return
    queued = sum(1 for j in state["jobs"] if not j["done"]
                 and (key == "wallet" or tool_key(j["stages"][j["pos"]]["tool"]) == key))
    t = CFG["tools"].get(tool_name, {})
    entry = {"tool": tool_name if key == "wallet" else key, "provider": t.get("provider", ""),
             "endpoint": t.get("endpoint", ""), "retry_after": retry_after, "time": now_iso(),
             "queued_tasks": queued, "decision_file": os.path.join("decisions", key + ".json"),
             "actions": ["resume"] if key == "wallet" else ["resume", "skip"]}
    state["blocked"][key] = entry
    write_json(os.path.join(state["run_dir"], "needs_decision.json"),
               dict(entry, pending=list(state["blocked"].values())))
    state["out"]("NEEDS_DECISION tool=%s retry_after=%s queued_tasks=%d write %s with {\"action\": \"resume\"}%s"
                 % (entry["tool"], retry_after, queued, os.path.join(state["run_dir"], entry["decision_file"]),
                    "" if key == "wallet" else " or {\"action\": \"skip\"}"))


def gateway_check(state, batch, results):
    """Rule 8: any Monid GATEWAY 429 in the batch (Error body, no runId) -> no new batch until a person decides."""
    hits = [r for r in results if r["http_status"] == 429
            and not (isinstance(r["body"], dict) and r["body"].get("runId"))]
    if not hits or state["gateway_dont_ask"]:
        return
    seen = lambda name: sorted({str(header(r["headers"], name)) for r in hits if header(r["headers"], name) is not None})
    path = os.path.join(state["run_dir"], "decisions", "gateway_rate_limit.json")
    state["gateway_wait"] = {
        "tool": "gateway_rate_limit", "batch": state["batch_no"], "calls_sent": len(batch),
        "gateway_429s": len(hits), "ratelimit_limit": seen("Ratelimit-Limit"),
        "ratelimit_reset": seen("Ratelimit-Reset"), "max_in_flight": state["max_in_flight"], "time": now_iso(),
        "decision_file": os.path.join("decisions", "gateway_rate_limit.json"),
        "actions": ["resume", "resume + max_in_flight 1..%d" % CFG["max_in_flight"], "dont_ask_again"]}
    write_json(os.path.join(state["run_dir"], "needs_decision.json"), state["gateway_wait"])
    state["out"]("NEEDS_DECISION tool=gateway_rate_limit batch=%d calls_sent=%d gateway_429s=%d write %s with "
                 "{\"action\": \"resume\"} (optional: \"max_in_flight\": N, \"dont_ask_again\": true)"
                 % (state["batch_no"], len(batch), len(hits), path))


def read_gateway_decision(state):
    """decisions/gateway_rate_limit.json: {"action": "resume"[, "max_in_flight": 1..600][, "dont_ask_again": true]}.
    -> True when the wait is over."""
    path = os.path.join(state["run_dir"], "decisions", "gateway_rate_limit.json")
    try:
        with open(path, encoding="utf-8") as f:
            decision = json.load(f)
    except (ValueError, OSError):
        return False
    n = decision.get("max_in_flight") if isinstance(decision, dict) else None
    if not isinstance(decision, dict) or decision.get("action") != "resume" or \
            (n is not None and not (isinstance(n, int) and not isinstance(n, bool) and 1 <= n <= CFG["max_in_flight"])):
        return False                                   # not a valid decision: keep waiting
    if n is not None:
        state["max_in_flight"] = n                     # from the next batch on
    state["gateway_dont_ask"] = decision.get("dont_ask_again") is True
    state["gateway_wait"] = None
    os.replace(path, path + ".applied-%d" % int(time.time()))   # a decision is used once
    state["out"]("DECISION gateway_rate_limit resume max_in_flight=%d" % state["max_in_flight"])
    needs = os.path.join(state["run_dir"], "needs_decision.json")
    pending = list(state["blocked"].values())          # the question is answered: put back what is still open
    if pending:
        write_json(needs, dict(pending[-1], pending=pending))
    elif os.path.isfile(needs):
        os.remove(needs)
    return True


def read_decisions(state):
    """runs/<run_id>/decisions/<provider>__<endpoint-slug>.json (or wallet.json): resume | skip."""
    for key in list(state["blocked"]):
        path = os.path.join(state["run_dir"], "decisions", key + ".json")
        if not os.path.isfile(path):
            continue
        try:
            with open(path, encoding="utf-8") as f:
                action = json.load(f).get("action")
        except (ValueError, OSError, AttributeError):
            continue
        if action == "resume" or (action == "skip" and key != "wallet"):
            del state["blocked"][key]
            if action == "skip":
                state["skipped"].add(key)
            os.replace(path, path + ".applied-%d" % int(time.time()))   # a decision is used once
            state["out"]("DECISION %s %s" % (key, action))





# ---------------------------------------------------------------- 11. output files

def write_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=1, ensure_ascii=False)
    os.replace(tmp, path)


def write_csv(path, columns, rows):
    tmp = path + ".tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(columns)
        for r in rows:
            w.writerow([r.get(c, "") for c in columns])
    os.replace(tmp, path)


def company_dms(company):
    """Final DMs, or (step 2 not over) the best candidates held so far, with a note saying so."""
    if company["step2"] in ("ok", "failed"):
        return company["dms"], []
    top = rank(company["pool"])[:CFG["max_dms"]]
    note = [] if company["step2"] == "cap_reached" else ["step 2 not finished"]
    return [make_dm(company, c, n) for n, c in enumerate(top, 1)], note


def write_outputs(state):
    """buyers_final.csv and warm_paths.csv, rewritten after every batch and at the end.
    Rows are in input order, then dm_rank. Every input column is carried through unchanged; every column
    the engine adds starts with eng_ or dm_, so it can never overwrite an input column."""
    buyers, warm = [], []
    for c in state["companies"]:
        base = dict(c["row"], eng_run_id=state["run_id"], eng_company_linkedin_url=c["linkedin_url"],
                    eng_company_linkedin_source=c["linkedin_source"])
        dms, extra_notes = company_dms(c)
        notes = c["notes"] + extra_notes
        if c["step1"] == "pending":
            notes = notes + ["step 1 not finished"]
        if not dms:
            buyers.append(dict(base, eng_notes="; ".join(notes or ["no decision maker found"])))
        for dm in dms:
            dm_notes = notes + dm["notes"]
            if dm["step3"] == "pending":
                dm_notes = dm_notes + ["step 3 not finished"]
            buyers.append(dict(
                base, dm_rank=dm["rank"], dm_tier=dm["tier"], dm_tier_name=CFG["tier_names"][str(dm["tier"])],
                dm_title_family=dm["family"], dm_full_name=dm["full_name"], dm_first_name=dm["first_name"],
                dm_last_name=dm["last_name"], dm_title=dm["title"], dm_linkedin_url=dm["linkedin_url"],
                dm_location=dm["location"], dm_headline=dm["headline"], dm_summary=dm["summary"],
                dm_found_by=dm["found_by"], dm_profile_found_by=dm["profile_found_by"],
                dm_warm_path_count=len(dm["warm"]), eng_notes="; ".join(dm_notes)))
            for row in dm["warm"]:
                person = row["person"]
                if row["link"]:
                    url, source = row["link"], "profile_link"
                elif person and person["linkedin_url"]:
                    url, source = person["linkedin_url"], person["source"]
                elif person and person["step4"] == "pending":
                    url, source = "", "not_finished"       # step 4 did not finish (bell, pause or decision)
                else:
                    url, source = "", (person["source"] if person else "") or "unresolved"
                warm.append({
                    "run_id": state["run_id"], "company_name": c["name"], "company_linkedin_url": c["linkedin_url"],
                    "dm_rank": dm["rank"], "dm_full_name": dm["full_name"], "dm_title": dm["title"],
                    "dm_linkedin_url": dm["linkedin_url"], "relationship_type": row["relationship_type"],
                    "relationship": row["relationship"], "connection_full_name": row["name"],
                    "connection_headline": row["headline"], "connection_linkedin_url": url,
                    "connection_linkedin_source": source, "item_section": row["section"],
                    "item_title": row["title"], "item_date": row["date"],
                    "item_publisher_or_issuer": row["publisher"], "item_description": row["description"],
                    "item_url": row["url"], "item_extra": row["extra"], "evidence": row["evidence"]})
    columns = CFG["buyers_columns"][:1] + state["input_columns"] + CFG["buyers_columns"][1:]
    write_csv(os.path.join(state["run_dir"], "buyers_final.csv"), columns, buyers)
    write_csv(os.path.join(state["run_dir"], "warm_paths.csv"), CFG["warm_columns"], warm)
    return len(buyers), len(warm)


def step_states(state):
    """Items per step state, e.g. {"1": {"ok": 240, "failed": 10}, ...}."""
    dms = [d for c in state["companies"] for d in c["dms"]]
    groups = {"1": [c["step1"] for c in state["companies"]], "2": [c["step2"] for c in state["companies"]],
              "3": [d["step3"] for d in dms], "4": [p["step4"] for p in state["persons"].values()]}
    return {step: {s: values.count(s) for s in sorted(set(values))} for step, values in groups.items()}


def status_of(state, counts, calls):
    return {"run_id": state["run_id"], "time": now_iso(), "batch": state["batch_no"], "calls_in_batch": calls,
            "outcomes_in_batch": counts, "total_calls": state["total_calls"], "cache_hits": state["cache_hits"],
            "spent_usd": usd(state["spent"]), "carried_holds_usd": usd(state["carried"]),
            "cap_usd": usd(state["cap"]), "elapsed_s": round(state["clock"]() - state["started"]),
            "steps": step_states(state), "paused_until": state["paused_until"],
            "max_in_flight": state["max_in_flight"],
            "needs_decision": list(state["blocked"]) + (["gateway_rate_limit"] if state["gateway_wait"] else []),
            "skipped_tools": sorted(state["skipped"]),
            "parse_errors": state["parse_errors"][-20:]}


def report_batch(state, counts, calls):
    """Rule 14: one progress line per batch, plus status.json."""
    st = status_of(state, counts, calls)
    write_json(os.path.join(state["run_dir"], "status.json"), st)
    failed = counts.get("cant", 0) + counts.get("error", 0) + counts.get("wallet", 0)
    state["out"]("batch %d calls=%d ok=%d failed=%d stuck=%d rate_limited=%d spent=$%.4f held=$%.4f elapsed=%ds "
                 "steps=%s" % (st["batch"], calls, counts.get("ok", 0), failed, counts.get("stuck", 0),
                               counts.get("rate_limited", 0), st["spent_usd"], st["carried_holds_usd"],
                               st["elapsed_s"], compact(st["steps"])))


# ---------------------------------------------------------------- 12. main loop, lock, CLI

def read_table(path):
    """-> list of rows (lists of cells). CSV or TSV; .xlsx too when openpyxl can be imported."""
    if path.lower().endswith((".xlsx", ".xlsm")):
        try:
            import openpyxl
        except ImportError:
            raise SystemExit("reading .xlsx needs openpyxl; save the sheet as CSV instead")
        book = openpyxl.load_workbook(path, read_only=True, data_only=True)
        try:
            return [["" if v is None else str(v) for v in r] for r in book.active.iter_rows(values_only=True)]
        finally:
            book.close()
    with open(path, newline="", encoding="utf-8-sig") as f:
        head = f.readline()
        f.seek(0)
        return list(csv.reader(f, delimiter="\t" if "\t" in head else ","))


def read_companies(path, limit=None):
    """Input rows as dicts keyed by the file's own header names (every column is kept, unchanged).
    Needed columns: the company name (`Account` or `Company name`) and `Domain`."""
    table = [r for r in read_table(path) if any(str(c).strip() for c in r)]
    columns = [str(c).strip() for c in table[0]] if table else []
    while columns and not columns[-1]:
        columns.pop()
    if not any(c in columns for c in CFG["name_columns"]) or CFG["domain_column"] not in columns:
        raise SystemExit("input needs a column %s and a column %r, got %s"
                         % (" or ".join(map(repr, CFG["name_columns"])), CFG["domain_column"], columns))
    rows = [dict(zip(columns, list(r) + [""] * len(columns))) for r in table[1:]]
    rows = [r for r in rows if company_name_of(r)]
    return rows[:limit] if limit else rows


def colliding_columns(rows):
    """Input headers that are also engine column names of buyers_final.csv (the run refuses to start)."""
    return sorted({k for row in rows for k in row if k in CFG["buyers_columns"]})


def company_name_of(row):
    return next((str(row[k]).strip() for k in CFG["name_columns"] if str(row.get(k) or "").strip()), "")


def make_company(n, row):
    return {"kind": "company", "id": "c%04d" % n, "row": row, "name": company_name_of(row),
            "domain": str(row.get(CFG["domain_column"]) or "").strip(), "linkedin_url": "", "linkedin_source": "",
            "step1": "pending", "step2": "pending", "pool": [], "dms": [], "notes": []}


def open_append(path):
    """Open a raw file for append only; return (file, number of lines already in it)."""
    lines = 0
    if os.path.isfile(path):
        with open(path, encoding="utf-8") as f:
            lines = sum(1 for _ in f)
    return open(path, "a", encoding="utf-8"), lines


def run_engine(rows, cap_usd, minutes, run_id, runs_dir=None, transport_fn=None, clock=time.time,
               sleep=time.sleep, stop=None, out=print):
    """The engine. Returns the state (tests read it). `transport_fn`, `clock` and `sleep` can be faked."""
    runs_dir = runs_dir or RUNS_DIR
    run_dir = os.path.join(runs_dir, run_id)
    os.makedirs(os.path.join(run_dir, "decisions"), exist_ok=True)
    if colliding_columns(rows):
        raise ValueError("input column(s) named like engine columns: %s" % ", ".join(colliding_columns(rows)))
    input_columns = []
    for row in rows:
        input_columns += [k for k in row if k not in input_columns]
    state = {"run_id": run_id, "runs_dir": runs_dir, "run_dir": run_dir,
             "transport": transport_fn or transport, "clock": clock, "sleep": sleep, "out": out,
             "stop": stop or threading.Event(), "started": clock(), "deadline": clock() + minutes * 60.0,
             "cap": to_micro(cap_usd), "spent": 0, "carried": 0, "input_columns": input_columns,
             "jobs": [], "companies": [], "persons": {}, "cache": {}, "people_index": {},
             "paused_until": {}, "blocked": {}, "skipped": set(), "parse_errors": [], "booked": set(), "requests": {},
             "max_in_flight": CFG["max_in_flight"], "gateway_wait": None, "gateway_dont_ask": False,
             "batch_no": 0, "total_calls": 0, "cache_hits": 0,
             "file_lock": threading.Lock(), "files": {}, "line_no": {}}
    load_raw_cache(state)                              # rule 3 + 4: before the raw files of this run are opened
    load_prior_run(state)                              # rule 11: a rerun goes on from the attempts and spend so far
    for name in ("requests", "replies"):
        state["files"][name], state["line_no"][name] = open_append(os.path.join(run_dir, name + ".jsonl"))
    ledger_path = os.path.join(run_dir, "ledger.csv")
    new_ledger = not os.path.isfile(ledger_path)
    ledger_file = open(ledger_path, "a", newline="", encoding="utf-8")
    state["ledger"] = csv.writer(ledger_file)
    if new_ledger:
        state["ledger"].writerow(CFG["ledger_columns"])
    for n, row in enumerate(rows, 1):
        company = make_company(n, row)
        state["companies"].append(company)
        new_job(state, company, 1)

    def stopping():                                    # the bell (--minutes) or SIGINT/SIGTERM: no new batch
        return state["stop"].is_set() or state["clock"]() >= state["deadline"]

    def sync_ledger():
        ledger_file.flush()
        os.fsync(ledger_file.fileno())

    try:
        while not stopping():
            read_decisions(state)
            if state["gateway_wait"] and not read_gateway_decision(state):
                state["sleep"](CFG["idle_poll_s"])     # gateway 429: no new batch until a person decides
                continue
            batch = build_batch(state)
            if not batch:
                if all(j["done"] for j in state["jobs"]):
                    break                              # nothing left to do
                state["sleep"](CFG["idle_poll_s"])     # open tasks wait on a retry, a break or a decision: look again
                continue
            results = send_batch(state, batch)         # returns only when every call of the batch is final
            state["total_calls"] += len(batch)
            counts = {}
            for call, res in zip(batch, results):
                process_result(state, call, res, counts)
            gateway_check(state, batch, results)
            sync_ledger()
            write_outputs(state)                       # final files after every batch
            report_batch(state, counts, len(batch))
    finally:
        n_buyers, n_warm = write_outputs(state)        # ... and at the end
        sync_ledger()
        open_jobs = [j for j in state["jobs"] if not j["done"]]
        reason = "signal" if state["stop"].is_set() else "time bell" if state["clock"]() >= state["deadline"] \
            else "done"
        summary = dict(status_of(state, {}, 0), end_reason=reason, companies=len(state["companies"]),
                       buyer_rows=n_buyers, warm_path_rows=n_warm, open_jobs=len(open_jobs),
                       carried_holds=sum(1 for r in state["requests"].values() if r["carry"]))
        write_json(os.path.join(run_dir, "summary.json"), summary)
        write_json(os.path.join(run_dir, "status.json"), summary)
        ledger_file.close()
        for f in state["files"].values():
            f.close()
        state["out"]("END %s: %s, calls=%d, spent=$%.4f, carried holds=$%.4f, buyer rows=%d, warm paths=%d, "
                     "open jobs=%d" % (run_id, reason, state["total_calls"], usd(state["spent"]),
                                       usd(state["carried"]), n_buyers, n_warm, len(open_jobs)))
    return state


def code_hash():
    """sha256(engine.py bytes + config.json bytes)."""
    with open(ENGINE_PATH, "rb") as a, open(CONFIG_PATH, "rb") as b:
        return hashlib.sha256(a.read() + b.read()).hexdigest()


def is_approved(approved_path=None):
    approved_path = approved_path or APPROVED_PATH
    if not os.path.isfile(approved_path):
        return False
    with open(approved_path, encoding="utf-8") as f:
        return f.read().strip() == code_hash()


def pid_alive(pid):
    try:
        os.kill(int(pid), 0)
    except PermissionError:
        return True
    except (OSError, ValueError, TypeError):
        return False
    return True


def acquire_lock(run_id, lock_path=None):
    """Create engine.lock with O_CREAT|O_EXCL (two starts can't both win). A lock left by a dead pid is replaced."""
    lock_path = lock_path or LOCK_PATH
    for _ in range(2):
        try:
            fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            try:
                with open(lock_path, encoding="utf-8") as f:
                    holder = json.load(f)
            except (ValueError, OSError):
                holder = {}
            if pid_alive(holder.get("pid") if isinstance(holder, dict) else None):
                return False
            os.remove(lock_path)
            continue
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump({"pid": os.getpid(), "run_id": run_id, "start_time": now_iso()}, f)
        return True
    return False


def release_lock(lock_path=None):
    lock_path = lock_path or LOCK_PATH
    if os.path.isfile(lock_path):
        os.remove(lock_path)


def cmd_run(args):
    if not is_approved():
        print("REFUSED: engine.py + config.json do not match the hash in APPROVED. "
              "A person must approve this code first (python3 engine.py approve).")
        return 2
    rows = read_companies(args.input, args.limit)
    if colliding_columns(rows):
        print("REFUSED: input column(s) named like engine columns: %s. Rename them in the input file."
              % ", ".join(colliding_columns(rows)))
        return 2
    run_id = args.run_id or time.strftime("%Y%m%d-%H%M%S", time.gmtime())
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", run_id):
        print("REFUSED: --run-id may only hold letters, digits, '.', '_' and '-'.")
        return 2
    stop = threading.Event()
    # rule 13: the handlers are in place BEFORE the lock is taken; a signal only sets the flag
    old = {sig: signal.signal(sig, lambda *_: stop.set()) for sig in (signal.SIGINT, signal.SIGTERM)}
    locked = False
    try:
        locked = acquire_lock(run_id)
        if not locked:
            print("REFUSED: engine.lock is held by a live process.")
            return 2
        run_engine(rows, args.cap, args.minutes, run_id, stop=stop)
        return 0
    finally:
        if locked:
            release_lock()
        for sig, handler in old.items():
            signal.signal(sig, handler)


def cmd_approve(args):
    with open(APPROVED_PATH, "w", encoding="utf-8") as f:
        f.write(code_hash() + "\n")
    print("APPROVED " + code_hash())
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description="Buyer decision-maker engine (see SPEC.md)")
    sub = parser.add_subparsers(dest="cmd", required=True)
    run = sub.add_parser("run")
    run.add_argument("--input", required=True)
    run.add_argument("--cap", type=float, required=True, help="spend cap in dollars")
    run.add_argument("--minutes", type=float, required=True, help="time bell in minutes")
    run.add_argument("--limit", type=int, default=None)
    run.add_argument("--run-id", default=None)
    run.set_defaults(fn=cmd_run)
    sub.add_parser("approve").set_defaults(fn=cmd_approve)
    args = parser.parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
