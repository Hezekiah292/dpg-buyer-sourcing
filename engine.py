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
"""
import argparse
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


def name_match(a, b):
    """SPEC: drop the filler tokens; True if one string contains the other or token Jaccard >= 0.5."""
    drop = set(CFG["name_match_drop_tokens"])
    ta = [t for t in norm_name(a).split() if t not in drop]
    tb = [t for t in norm_name(b).split() if t not in drop]
    if not ta or not tb:
        return False
    sa, sb = " ".join(ta), " ".join(tb)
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


LINKEDIN_RE = re.compile(r"(?:https?://)?(?:[a-z0-9-]+\.)?linkedin\.com/(in|company)/([^/?#\s\"'<>)\]]+)", re.I)


def normalize_linkedin(url):
    """-> https://www.linkedin.com/in/<slug> or /company/<slug>; '' if it is not such a URL."""
    m = LINKEDIN_RE.search(url or "")
    if not m:
        return ""
    return "https://www.linkedin.com/%s/%s" % (m.group(1).lower(), m.group(2))


def slug(url):
    """Last path segment, URL-decoded and lowercased (member-id slugs kept as they are)."""
    n = normalize_linkedin(url)
    if not n:
        return ""
    seg = urllib.parse.unquote(n.rsplit("/", 1)[1])
    return seg if is_member_id(seg) else seg.lower()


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


def load_raw_cache(state):
    """Read every runs/*/replies.jsonl: successful replies go to the cache, every reply to the people index."""
    if not os.path.isdir(state["runs_dir"]):
        return
    for rid in sorted(os.listdir(state["runs_dir"])):
        path = os.path.join(state["runs_dir"], rid, "replies.jsonl")
        if not os.path.isfile(path):
            continue
        with open(path, encoding="utf-8") as f:
            for n, raw in enumerate(f, 1):
                try:
                    line = json.loads(raw)
                except ValueError:
                    continue
                body = line.get("response")
                if line.get("outcome") == "ok" and isinstance(body, dict):
                    rk = request_key(line.get("provider", ""), line.get("endpoint", ""), line.get("input"))
                    state["cache"][rk] = (body, "%s/replies.jsonl:%d" % (rid, n))
                index_people(state, body)


URL_VALUE_RE = re.compile(r"^\s*(?:https?://)?(?:[a-z0-9-]+\.)?linkedin\.com/in/\S+\s*$", re.I)


def index_people(state, node):
    """Rule 4: for every dict holding a linkedin.com/in/ URL, index normalized name -> URL (+ short context)."""
    if isinstance(node, list):
        for x in node:
            index_people(state, x)
        return
    if not isinstance(node, dict):
        return
    urls = [normalize_linkedin(v) for v in node.values() if isinstance(v, str) and URL_VALUE_RE.match(v)]
    if urls:
        names = []
        for k in CFG["index_name_keys"]:
            v = node.get(k)
            if isinstance(v, str) and v.strip():
                # a SERP title looks like "Name - Role - Company | LinkedIn": the name is the first part
                names.append(re.split(r"\s+[-–—|]\s+", v.strip())[0] if k == "title" else v)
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


def transport(method, url, headers, body_bytes, timeout):
    """The only place that touches the network. Tests replace it with a fake.
    Returns (status, headers_dict, body_bytes). Raises TimeoutError / OSError on network trouble."""
    req = urllib.request.Request(url, data=body_bytes, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=SSL_CONTEXT) as r:
            return r.status, dict(r.headers.items()), r.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers.items()), e.read()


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


def decode_body(raw):
    """bytes -> (json or None, text)."""
    text = raw.decode("utf-8", "replace") if isinstance(raw, (bytes, bytearray)) else str(raw or "")
    try:
        return json.loads(text), text
    except ValueError:
        return None, text


def is_final(body):
    return isinstance(body, dict) and body.get("status") in CFG["final_statuses"]


def poll_run(state, call, res, deadline, wait):
    """Rule 10: GET /v1/runs/{runId} every 5 s until a final status or the tool timeout. Polls cost nothing."""
    url = "%s/v1/runs/%s" % (CFG["api_base"], urllib.parse.quote(res["monid_run_id"], safe=""))
    while True:
        if wait:
            state["sleep"](min(wait, max(0.0, deadline - state["clock"]())))
        if state["clock"]() >= deadline:
            res["error"] = "timeout"
            return
        wait = CFG["poll_interval_s"]
        try:
            status, headers, raw = state["transport"]("GET", url, base_headers(), None,
                                                      max(1.0, deadline - state["clock"]()))
        except Exception:
            continue                      # a failed poll is not a failed run: keep polling until the timeout
        if status == 429:                 # wait Retry-After and keep polling (no new charge)
            wait = seconds(header(headers, "Retry-After")) or CFG["poll_interval_s"]
            continue
        body, text = decode_body(raw)
        if status == 200 and is_final(body):
            res.update(http_status=status, headers=headers, body=body, text=text)
            return


def run_call(state, call):
    """One call, in its own thread: POST (or poll-only for a stuck retry that has a runId), the polls,
    then the raw reply line is appended and fsync'd BEFORE anything is parsed."""
    tool = CFG["tools"][call["tool"]]
    res = {"http_status": None, "headers": {}, "body": None, "text": "", "error": "",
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
            body, text = decode_body(raw)
            res.update(http_status=status, headers=rheaders, body=body, text=text)
            if isinstance(body, dict) and body.get("runId"):
                res["monid_run_id"] = body["runId"]
                if 200 <= status < 300 and not is_final(body):
                    poll_run(state, call, res, deadline, CFG["poll_interval_s"])
    except TimeoutError:
        res["error"] = "timeout"
    except Exception as e:
        timed_out = isinstance(getattr(e, "reason", None), TimeoutError) or "timed out" in str(e).lower()
        res["error"] = "timeout" if timed_out else "network: %r" % (e,)
    try:
        res["outcome"], res["retry_after"] = classify(res)
    except Exception as e:
        res["outcome"], res["retry_after"] = "error", None
        res["error"] = res["error"] or "classify: %r" % (e,)
    res["line"] = append_line(state, "replies", {
        "ts": now_iso(), "run_id": state["run_id"], "batch": call["batch"], "task_id": call["task_id"],
        "item_id": call["item_id"], "step": call["step"], "stage": call["stage"], "tool": call["tool"],
        "provider": call["provider"], "endpoint": call["endpoint"],
        "idempotency_key": call["idempotency_key"], "request_key": call["request_key"], "input": call["input"],
        "http_status": res["http_status"], "retry_after_header": header(res["headers"], "Retry-After"),
        "monid_run_id": res["monid_run_id"],
        "response": res["body"] if res["body"] is not None else res["text"],
        "error": res["error"], "outcome": res["outcome"]})
    return res


def find_retry_after(res):
    """Seconds from the Retry-After header, output.retryAfterSeconds, or the error body. None if no number."""
    v = seconds(header(res["headers"], "Retry-After"))
    if v is not None:
        return v
    body = res["body"] if isinstance(res["body"], dict) else {}
    out = body.get("output") if isinstance(body.get("output"), dict) else {}
    err = body.get("error") if isinstance(body.get("error"), dict) else {}
    for d in (out, body, err):
        for k in ("retryAfterSeconds", "retryAfter", "retry_after"):
            if seconds(d.get(k)) is not None:
                return seconds(d.get(k))
    m = re.search(r"retry.?after\D{0,20}(\d+)", res["text"] or "", re.I)
    return float(m.group(1)) if m else None


def classify(res):
    """-> (outcome, retry_after). Outcomes: ok | cant | error | stuck | rate_limited | wallet (rules 7-9)."""
    if res["error"] == "timeout":
        return "stuck", None                        # no final reply within the tool timeout
    if res["error"]:
        return "error", None                        # network error
    s = res["http_status"] or 0
    body = res["body"] if isinstance(res["body"], dict) else {}
    run_status = body.get("status")
    pr = body.get("providerResponse") if isinstance(body.get("providerResponse"), dict) else {}
    ps = pr.get("httpStatus") if isinstance(pr.get("httpStatus"), int) else 0
    if s == 402 or body.get("errorCode") == "WALLET_INSUFFICIENT_FUNDS":
        return "wallet", None
    if s == 429 or ps == 429 or body.get("errorCode") == "RATE_LIMITED":
        return "rate_limited", find_retry_after(res)
    if s == 409:
        return "stuck", None                        # IDEMPOTENCY_KEY_IN_USE: repeat with the same key
    if 400 <= ps < 500:
        return "cant", None                         # provider 4xx other than 429
    if ps >= 500 or s == 408 or run_status in ("FAILED", "TIMED_OUT"):
        return "error", None
    if run_status in ("BLOCKED", "STOPPED"):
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


def reply_cost(res, hold):
    """Rule 5: billing.reportedCost, else cost.value, else the hold. -> (micro-dollars, source)."""
    body = res["body"] if isinstance(res["body"], dict) else {}
    rc = (body.get("billing") or {}).get("reportedCost") if isinstance(body.get("billing"), dict) else None
    if isinstance(rc, dict) and isinstance(rc.get("value"), (int, float)):
        factor = {"MICRO_DOLLAR": 1, "CENT": 10_000, "DOLLAR": 1_000_000}.get(rc.get("unit"))
        if factor:
            return ceil_micro(rc["value"] * factor), "billing"
    cost = body.get("cost")
    if isinstance(cost, dict) and isinstance(cost.get("value"), (int, float)):
        return ceil_micro(cost["value"] * 1_000_000), "cost"
    s = res["http_status"] or 0
    if 400 <= s < 500 and not body.get("runId"):
        return 0, "no_run"                          # Monid refused the request: no run exists, nothing charged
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
    # {"body": {"query": "<Company name> site:linkedin.com/company", "region": "gb", "language": "en"}}
    query = CFG["company_serp_query"].replace("{name}", job["item"]["name"])
    return {"body": {"query": query, "region": CFG["serp_region"], "language": CFG["serp_language"]}}


def build_2a(state, job, stage):
    # outbound.dev  /companies/people  ($0.001 per person returned)
    # {"body": {"company": <C>, "filters": {"keywords": <KW[tier]>, "job_title_levels": <LV[tier]>}, "limit": 25}}
    # <C> = {"linkedinUrl": "<step1 url>"} if step 1 succeeded, else {"domain": "<Domain>", "name": "<Company name>"}
    # job_title_levels is left out for tier 1.
    c, tier = job["item"], str(stage["tier"])
    if c["step1"] == "ok":
        company = {"linkedinUrl": c["linkedin_url"]}
    else:
        company = {"domain": c["domain"], "name": c["name"]}
    filters = {"keywords": CFG["people_keywords"][tier]}
    if tier in CFG["people_levels"]:
        filters["job_title_levels"] = CFG["people_levels"][tier]
    return {"body": {"company": company, "filters": filters, "limit": CFG["people_limit"]}}


def build_2b(state, job, stage):
    # anyapi  /linkedin.search_leads  ($0.06), fallback only when 2a gave zero family-matched candidates
    # {"body": {"query": <Q[tier]>, "currentCompanies": ["<Company name with commas removed>"], "max_cost_usd": 0.06}}
    c = job["item"]
    if "use_2b" not in job:
        job["use_2b"] = len(c["pool"]) == 0          # decided once, when 2a is over
    if not job["use_2b"]:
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
    # Skipped when there is no company LinkedIn URL.
    dm = job["item"]
    if not dm["company"]["linkedin_url"] or not (dm["first_name"] and dm["last_name"]):
        return None
    return {"body": {"profileScraperMode": "Full", "firstName": dm["first_name"], "lastName": dm["last_name"],
                     "currentCompanies": [dm["company"]["linkedin_url"]], "strictSearch": True,
                     "maxItems": CFG["profile_full_max_items_company"]}}


def build_3b(state, job, stage):
    # apify  /harvestapi/linkedin-profile-search-by-name  ($0.008 per result, ASYNC)
    # {"body": {"profileScraperMode": "Full", "firstName": F, "lastName": L, "strictSearch": true, "maxItems": 5}}
    dm = job["item"]
    if not (dm["first_name"] and dm["last_name"]):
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
    if not url or "/company/" not in url:
        return False
    company["linkedin_url"], company["linkedin_source"] = url, source
    return True


def handle_1a(state, job, stage, body, ref):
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
    # first output.organic[] whose link matches linkedin\.com/company/([^/?#]+) and whose title name_matches
    c = job["item"]
    organic = output_dict(body).get("organic")
    for r in organic if isinstance(organic, list) else []:
        if not isinstance(r, dict):
            continue
        m = re.search(CFG["company_link_regex"], as_text(r.get("link")), re.I)
        if m and name_match(as_text(r.get("title")), c["name"]):
            return set_company_linkedin(c, "https://www.linkedin.com/company/" + m.group(1), "mrscraper")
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
        if name_equal and "/in/" in url:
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


def urls_near_name(person, text):
    """Every linkedin.com/in/<slug> URL in a page whose nearby text contains the full name."""
    text = urllib.parse.unquote(text)
    want, n, results = norm_name(person["name"]), CFG["nearby_chars"], []
    for m in LINKEDIN_RE.finditer(text):
        if m.group(1).lower() != "in":
            continue
        near = text[max(0, m.start() - n):m.end() + n]
        results.append((want in norm_name(near), m.group(0), near))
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
    # output.organic[]: link, title (the title starts with the name)
    p, want, results = job["item"], norm_name(job["item"]["name"]), []
    organic = output_dict(body).get("organic")
    for r in organic if isinstance(organic, list) else []:
        if isinstance(r, dict):
            title = as_text(r.get("title"))
            results.append((norm_name(title).startswith(want), as_text(r.get("link")),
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
    urls = [normalize_linkedin(v) for v in profile.values() if isinstance(v, str) and URL_VALUE_RE.match(v)]
    url = urls[0] if urls else "https://www.linkedin.com/in/" + job["input"]["body"]["username"]
    return set_person_url(p, url, "everyinfra")


HANDLERS = {"1a": handle_1a, "1b": handle_1b, "1c": handle_1c, "2a": handle_2a, "2b": handle_2b,
            "3n": handle_3n, "3a": handle_3ab, "3b": handle_3ab, "3c": handle_3c, "3d": handle_3d,
            "4a": handle_4a, "4b": handle_page, "4c": handle_4c, "4d": handle_4d, "4e": handle_4e,
            "4f": handle_page}


# ---------------------------------------------------------------- 8. warm-path extraction

def dict_person(d, skip_name_key):
    """A dict is a person if it has a name key. -> {"name", "link", "headline"} or None."""
    name = ""
    for k in CFG["walker_name_keys"]:
        if k == "name" and skip_name_key:
            continue
        if isinstance(d.get(k), str) and d[k].strip():
            name = d[k].strip()
            break
    if not name:
        for a, b in CFG["walker_name_pairs"]:
            if isinstance(d.get(a), str) and isinstance(d.get(b), str) and (d[a] + d[b]).strip():
                name = (d[a].strip() + " " + d[b].strip()).strip()
    if not name:
        return None
    links = [normalize_linkedin(v) for v in d.values() if isinstance(v, str) and "linkedin.com/in/" in v.lower()]
    return {"name": name, "link": next((u for u in links if u), ""),
            "headline": first_text(d, CFG["walker_headline_keys"])}


def walk_people(node, top_is_item=False):
    """Generic walker: recurse through an item and return every person in it."""
    people = []
    if isinstance(node, list):
        for x in node:
            people += walk_people(x)
    elif isinstance(node, dict):
        # the top dict of a publication/patent/project/honor is the item itself: its `name` is the item title
        person = dict_person(node, skip_name_key=top_is_item)
        if person:
            people.append(person)
        for k, v in node.items():
            if (isinstance(v, list) and v and all(isinstance(x, str) for x in v)
                    and re.search(CFG["walker_people_list_key_regex"], k, re.I)):
                people += [{"name": x.strip(), "link": "", "headline": ""} for x in v if x.strip()]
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
                this_type, people = rtype, walk_people(item, top_is_item=not is_rec)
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
           "pos": 0, "done": False, "raw_tried": False, "carry": 0}
    reset_stage(state, job)
    state["jobs"].append(job)
    return job


def reset_stage(state, job):
    """Fresh counters for the stage the job now stands on."""
    if job["carry"]:                                   # a stuck call we stop waiting for: count its hold as spent
        state["spent"] += job["carry"]
        state["carried"] -= job["carry"]
    job.update(attempt=1, stuck_retries=0, error_retries=0, not_before=0.0, monid_run_id=None, carry=0,
               input=None)


def advance(state, job):
    """Move to the next tool of the chain; a chain that runs out ends the step as failed."""
    job["pos"] += 1
    reset_stage(state, job)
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
            other = tool_key(job["stages"][i]["tool"])
            if other not in state["blocked"] and other not in state["skipped"]:
                job["pos"] = i
                reset_stage(state, job)
                return "progress", None
        return "wait", None
    if job["input"] is None:
        job["input"] = BUILDERS[stage["id"]](state, job, stage)
        if job["input"] is None:
            advance(state, job)
            return "progress", None
    tool = CFG["tools"][stage["tool"]]
    rk = request_key(tool["provider"], tool["endpoint"], job["input"])
    if rk in state["cache"] and not job["monid_run_id"]:
        body, ref = state["cache"][rk]                 # raw cache: no call, cost 0, not counted in the 600
        state["cache_hits"] += 1
        apply_ok(state, job, body, ref)
        return "progress", None
    if "wallet" in state["blocked"]:
        return "wait", None
    if state["clock"]() < max(job["not_before"], state["paused_until"].get(key, 0.0)):
        return "wait", None
    task_id = job["item"]["id"] + "." + stage_key(stage)
    return "call", {"job": job, "task_id": task_id, "item_id": job["item"]["id"], "step": job["step"],
                    "stage": stage_key(stage), "tool": stage["tool"], "tool_key": key,
                    "provider": tool["provider"], "endpoint": tool["endpoint"], "input": job["input"],
                    "request_key": rk, "hold": to_micro(tool["hold"]), "monid_run_id": job["monid_run_id"],
                    "idempotency_key": "%s:%s:%d" % (state["run_id"], task_id, job["attempt"])}


def build_batch(state):
    """Every ready task across all steps, in step order 4, 3, 2, 1, capped at 600 and by the spend cap."""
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
            if job["done"] or kind != "call" or len(batch) >= CFG["max_in_flight"]:
                continue
            if call["request_key"] in keys:
                continue                               # same request already in this batch: reuse its reply next round
            carry = job["carry"]
            if state["spent"] + state["carried"] - carry + held + call["hold"] > state["cap"]:
                state["cap_blocked"] += 1
                continue                               # spend cap: spent + held_in_batch + hold must be <= cap
            state["carried"] -= carry
            job["carry"] = 0
            held += call["hold"]
            keys.add(call["request_key"])
            chosen.add(job["seq"])
            batch.append(call)
    state["held"] = held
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


def process_result(state, call, res, counts):
    """Settle the cost, then act on the outcome (rules 5, 7, 8, 9)."""
    job, hold, outcome = call["job"], call["hold"], res["outcome"]
    now = state["clock"]()
    ref = "%s/replies.jsonl:%d" % (state["run_id"], res["line"])
    counts[outcome] = counts.get(outcome, 0) + 1
    will_retry_stuck = outcome == "stuck" and job["stuck_retries"] < CFG["stuck_max_retries"]
    if will_retry_stuck:
        cost, source = 0, "hold_carried"               # same run, same key: keep the hold until it is final
        job["carry"] = hold
        state["carried"] += hold
    elif outcome == "stuck":
        cost, source = hold, "hold"
    else:
        cost, source = reply_cost(res, hold)
    state["spent"] += cost
    state["ledger"].writerow([now_iso(), state["run_id"], call["batch"], call["task_id"], call["tool"],
                              call["provider"], call["endpoint"], call["idempotency_key"],
                              res["monid_run_id"] or "", outcome, "%.6f" % usd(hold), "%.6f" % usd(cost), source,
                              "%.6f" % usd(state["spent"])])
    if isinstance(res["body"], (dict, list)):
        index_people(state, res["body"])               # rule 4: every reply feeds the people index

    if outcome == "ok":
        state["cache"][call["request_key"]] = (res["body"], ref)
        apply_ok(state, job, res["body"], ref)
    elif outcome == "cant":                            # the tool can't give this output: next tool
        advance(state, job)
    elif outcome == "error":                           # retry once after 60 s with a NEW idempotency key
        if job["error_retries"] < CFG["error_max_retries"]:
            job["error_retries"] += 1
            job["attempt"] += 1
            job["monid_run_id"] = None
            job["not_before"] = now + CFG["error_retry_wait_s"]
        else:
            advance(state, job)
    elif outcome == "stuck":                           # retry 60 s later: poll the runId, or re-POST the SAME key
        if will_retry_stuck:
            job["stuck_retries"] += 1
            job["monid_run_id"] = res["monid_run_id"]
            job["not_before"] = now + CFG["stuck_retry_wait_s"]
        else:
            advance(state, job)
    elif outcome == "rate_limited":                    # the task stays on this tool and runs after the break
        retry_after = res["retry_after"]
        if retry_after is not None and retry_after > CFG["rate_limit_decision_over_s"]:
            need_decision(state, call["tool_key"], call["tool"], retry_after)
        else:
            wait = (CFG["rate_limit_default_s"] if retry_after is None else retry_after) + CFG["rate_limit_extra_s"]
            state["paused_until"][call["tool_key"]] = max(state["paused_until"].get(call["tool_key"], 0.0), now + wait)
    elif outcome == "wallet":                          # pause ALL new calls until a person decides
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


def next_wake(state):
    """Seconds until a waiting job could run again; None if nothing is waiting on time or on a decision."""
    now, best = state["clock"](), None
    for job in state["jobs"]:
        if job["done"]:
            continue
        key = tool_key(job["stages"][job["pos"]]["tool"])
        if key in state["blocked"] or "wallet" in state["blocked"]:
            wait = CFG["decision_poll_s"]
        else:
            wait = max(job["not_before"], state["paused_until"].get(key, 0.0)) - now
        if wait > 0 and (best is None or wait < best):
            best = wait
    return best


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
    """Final DMs, or (step 2 not over yet) the best candidates held so far."""
    if company["step2"] != "pending":
        return company["dms"], []
    top = rank(company["pool"])[:CFG["max_dms"]]
    return [make_dm(company, c, n) for n, c in enumerate(top, 1)], ["step 2 not finished (time bell, cap or pause)"]


def write_outputs(state):
    """buyers_final.csv and warm_paths.csv, rewritten after every batch and at the end."""
    buyers, warm = [], []
    for c in state["companies"]:
        base = {"run_id": state["run_id"], "company_name": c["name"], "domain": c["domain"],
                "industry": c["industry"], "uk_hq_city": c["city"], "company_linkedin_url": c["linkedin_url"],
                "company_linkedin_source": c["linkedin_source"]}
        dms, extra_notes = company_dms(c)
        notes = c["notes"] + extra_notes
        if c["step1"] == "pending":
            notes = notes + ["step 1 not finished (time bell, cap or pause)"]
        if not dms:
            buyers.append(dict(base, notes="; ".join(notes or ["no decision maker found"])))
        for dm in dms:
            dm_notes = notes + dm["notes"]
            if dm["step3"] == "pending":
                dm_notes = dm_notes + ["step 3 not finished (time bell, cap or pause)"]
            buyers.append(dict(
                base, dm_rank=dm["rank"], tier=dm["tier"], tier_name=CFG["tier_names"][str(dm["tier"])],
                title_family=dm["family"], dm_full_name=dm["full_name"], dm_first_name=dm["first_name"],
                dm_last_name=dm["last_name"], dm_title=dm["title"], dm_linkedin_url=dm["linkedin_url"],
                dm_location=dm["location"], dm_headline=dm["headline"], dm_summary=dm["summary"],
                dm_found_by=dm["found_by"], profile_found_by=dm["profile_found_by"],
                warm_path_count=len(dm["warm"]), notes="; ".join(dm_notes)))
            for row in dm["warm"]:
                person = row["person"]
                if row["link"]:
                    url, source = row["link"], "profile_link"
                elif person and person["linkedin_url"]:
                    url, source = person["linkedin_url"], person["source"]
                else:
                    url, source = "", "unresolved"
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
    write_csv(os.path.join(state["run_dir"], "buyers_final.csv"), CFG["buyers_columns"], buyers)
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
            "spent_usd": usd(state["spent"]), "held_usd": usd(state["carried"]), "cap_usd": usd(state["cap"]),
            "seconds_left": max(0.0, state["deadline"] - state["clock"]()), "steps": step_states(state),
            "paused_until": state["paused_until"], "needs_decision": list(state["blocked"]),
            "skipped_tools": sorted(state["skipped"]), "parse_errors": state["parse_errors"][-20:]}


def report_batch(state, counts, calls):
    """Rule 14: one progress line per batch, plus status.json."""
    st = status_of(state, counts, calls)
    write_json(os.path.join(state["run_dir"], "status.json"), st)
    failed = counts.get("cant", 0) + counts.get("error", 0) + counts.get("wallet", 0)
    state["out"]("batch %d calls=%d ok=%d failed=%d stuck=%d rate_limited=%d spent=$%.4f held=$%.4f left=%ds steps=%s"
                 % (st["batch"], calls, counts.get("ok", 0), failed, counts.get("stuck", 0),
                    counts.get("rate_limited", 0), st["spent_usd"], st["held_usd"], st["seconds_left"],
                    compact(st["steps"])))


# ---------------------------------------------------------------- 12. main loop, lock, CLI

def read_companies(path, limit=None):
    """CSV/TSV with columns exactly: Company name, Domain, Industry, UK HQ city."""
    with open(path, newline="", encoding="utf-8-sig") as f:
        head = f.readline()
        f.seek(0)
        reader = csv.DictReader(f, delimiter="\t" if "\t" in head else ",")
        columns = [c.strip() for c in (reader.fieldnames or [])]
        if columns != CFG["input_columns"]:
            raise SystemExit("input columns must be exactly %s, got %s" % (CFG["input_columns"], columns))
        rows = [{k.strip(): (v or "").strip() for k, v in r.items() if k} for r in reader]
    rows = [r for r in rows if r["Company name"]]
    return rows[:limit] if limit else rows


def make_company(n, row):
    return {"kind": "company", "id": "c%04d" % n, "name": row["Company name"], "domain": row["Domain"],
            "industry": row["Industry"], "city": row["UK HQ city"], "linkedin_url": "", "linkedin_source": "",
            "step1": "pending", "step2": "pending", "pool": [], "dms": [], "notes": []}


def open_append(path):
    """Open a raw file for append only; return (file, number of lines already in it)."""
    lines = 0
    if os.path.isfile(path):
        with open(path, encoding="utf-8") as f:
            lines = sum(1 for _ in f)
    return open(path, "a", encoding="utf-8"), lines


def run_engine(rows, cap_usd, minutes, run_id, runs_dir=RUNS_DIR, transport_fn=None, clock=time.time,
               sleep=time.sleep, stop=None, out=print):
    """The engine. Returns the state (tests read it). `transport_fn`, `clock` and `sleep` can be faked."""
    run_dir = os.path.join(runs_dir, run_id)
    os.makedirs(os.path.join(run_dir, "decisions"), exist_ok=True)
    state = {"run_id": run_id, "runs_dir": runs_dir, "run_dir": run_dir,
             "transport": transport_fn or transport, "clock": clock, "sleep": sleep, "out": out,
             "stop": stop or threading.Event(), "deadline": clock() + minutes * 60.0,
             "cap": to_micro(cap_usd), "spent": 0, "carried": 0, "held": 0,
             "jobs": [], "companies": [], "persons": {}, "cache": {}, "people_index": {},
             "paused_until": {}, "blocked": {}, "skipped": set(), "parse_errors": [],
             "batch_no": 0, "total_calls": 0, "cache_hits": 0, "cap_blocked": 0,
             "file_lock": threading.Lock(), "files": {}, "line_no": {}}
    load_raw_cache(state)                              # rule 3 + 4: before the raw files of this run are opened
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

    def stopping():
        return state["stop"].is_set() or state["clock"]() >= state["deadline"]

    try:
        while not stopping():                          # time bell / SIGINT / SIGTERM: no new batch
            read_decisions(state)
            batch = build_batch(state)
            if not batch:
                wait = next_wake(state)
                if wait is None:
                    break                              # nothing left that can run
                state["sleep"](max(0.0, min(wait, CFG["decision_poll_s"], state["deadline"] - state["clock"]())))
                continue
            results = send_batch(state, batch)         # returns only when every call of the batch is final
            state["total_calls"] += len(batch)
            counts = {}
            for call, res in zip(batch, results):
                process_result(state, call, res, counts)
            ledger_file.flush()
            state["held"] = 0
            write_outputs(state)                       # final files after every batch
            report_batch(state, counts, len(batch))
    finally:
        n_buyers, n_warm = write_outputs(state)        # ... and at the end
        open_jobs = [j for j in state["jobs"] if not j["done"]]
        reason = "signal" if state["stop"].is_set() else "time bell" if state["clock"]() >= state["deadline"] \
            else "done" if not open_jobs else "nothing more can run (cap, pause or decision)"
        summary = dict(status_of(state, {}, 0), end_reason=reason, companies=len(state["companies"]),
                       buyer_rows=n_buyers, warm_path_rows=n_warm, open_jobs=len(open_jobs),
                       cap_blocked_checks=state["cap_blocked"])
        write_json(os.path.join(run_dir, "summary.json"), summary)
        write_json(os.path.join(run_dir, "status.json"), summary)
        ledger_file.close()
        for f in state["files"].values():
            f.close()
        state["out"]("END %s: %s, calls=%d, spent=$%.4f, buyer rows=%d, warm paths=%d, open jobs=%d"
                     % (run_id, reason, state["total_calls"], usd(state["spent"]), n_buyers, n_warm,
                        len(open_jobs)))
    return state


def code_hash():
    """sha256(engine.py bytes + config.json bytes)."""
    with open(ENGINE_PATH, "rb") as a, open(CONFIG_PATH, "rb") as b:
        return hashlib.sha256(a.read() + b.read()).hexdigest()


def is_approved(approved_path=APPROVED_PATH):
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


def acquire_lock(run_id, lock_path=LOCK_PATH):
    if os.path.isfile(lock_path):
        try:
            with open(lock_path, encoding="utf-8") as f:
                holder = json.load(f)
        except (ValueError, OSError):
            holder = {}
        if pid_alive(holder.get("pid")):
            return False
    write_json(lock_path, {"pid": os.getpid(), "run_id": run_id, "start_time": now_iso()})
    return True


def release_lock(lock_path=LOCK_PATH):
    if os.path.isfile(lock_path):
        os.remove(lock_path)


def cmd_run(args):
    if not is_approved():
        print("REFUSED: engine.py + config.json do not match the hash in APPROVED. "
              "A person must approve this code first (python3 engine.py approve).")
        return 2
    rows = read_companies(args.input, args.limit)
    run_id = args.run_id or time.strftime("%Y%m%d-%H%M%S", time.gmtime())
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", run_id):
        print("REFUSED: --run-id may only hold letters, digits, '.', '_' and '-'.")
        return 2
    if not acquire_lock(run_id):
        print("REFUSED: engine.lock is held by a live process.")
        return 2
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):        # rule 13: finish the batch in flight, then exit
        signal.signal(sig, lambda *_: stop.set())
    try:
        run_engine(rows, args.cap, args.minutes, run_id, stop=stop)
    finally:
        release_lock()
    return 0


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
