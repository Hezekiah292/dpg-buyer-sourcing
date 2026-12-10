"""Offline tests for engine.py: fake transport, fake clock, synthetic fixtures. No network, no real waiting.

Every name, company and URL below is made up. The reply shapes copy the real Monid shapes
(outbound.dev resolve/people, apify harvestapi run, mrscraper serp, Monid Error, 202 RunAccepted).
"""
import argparse
import contextlib
import csv
import io
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import engine  # noqa: E402

CFG = engine.CFG
OB, APIFY = "outbound.dev", "apify"
RESOLVE, PEOPLE = "/companies/resolve", "/companies/people"
BY_NAME = "/harvestapi/linkedin-profile-search-by-name"


# ------------------------------------------------------------------ fakes

class FakeClock:
    """Injectable clock: sleep() moves time forward at once."""

    def __init__(self):
        self.t = 1_000_000.0
        self.lock = threading.Lock()
        self.on_sleep = None

    def now(self):
        return self.t

    def sleep(self, s):
        with self.lock:
            self.t += max(0.0, s)
        if self.on_sleep:
            self.on_sleep()


class FakeMonid:
    """Stands in for transport(method, url, headers, body_bytes, timeout)."""

    def __init__(self, clock):
        self.clock = clock
        self.lock = threading.Lock()
        self.routes = {}       # (provider, endpoint) -> fn(payload, key) -> (status, headers, obj)
        self.runs = {}         # runId -> list of (status, headers, obj), one per poll (the last one repeats)
        self.posts, self.gets, self.events = [], [], []
        self.store = {}        # idempotency key -> stored response (only responses that created a run)
        self.in_flight = self.max_in_flight = self.n = 0
        self.delay = 0.0

    def on(self, provider, endpoint, fn):
        self.routes[(provider, endpoint)] = fn

    def new_id(self):
        with self.lock:
            self.n += 1
            return "01TESTRUN%017d" % self.n

    def transport(self, method, url, headers, body, timeout):
        key = headers.get("idempotency-key", url)
        with self.lock:
            self.in_flight += 1
            self.max_in_flight = max(self.max_in_flight, self.in_flight)
            self.events.append(("start", key))
        try:
            if self.delay:
                time.sleep(self.delay)
            if method == "POST":
                payload = json.loads(body)
                with self.lock:
                    self.posts.append({"key": key, "payload": payload, "t": self.clock.now(), "headers": headers})
                with self.lock:
                    stored = self.store.get(key)
                if stored:                               # same key: the first response again, whatever its outcome
                    status, hdrs, obj = stored
                else:
                    fn = self.routes.get((payload["provider"], payload["endpoint"]))
                    status, hdrs, obj = fn(payload, key) if fn else error(404, "NOT_FOUND")
                    if isinstance(obj, dict) and obj.get("runId"):   # gateway errors (no runId) store nothing
                        with self.lock:
                            self.store[key] = (status, hdrs, obj)
            else:
                run_id = url.rsplit("/", 1)[1]
                with self.lock:
                    self.gets.append({"run_id": run_id, "t": self.clock.now()})
                    stored = [r for r in self.store.values() if r[2].get("runId") == run_id]
                    steps = self.runs.get(run_id) or [(200, {}, r[2]) for r in stored] or [error(404, "NOT_FOUND")]
                    status, hdrs, obj = steps.pop(0) if len(steps) > 1 else steps[0]
            return status, hdrs, json.dumps(obj).encode("utf-8")
        finally:
            with self.lock:
                self.in_flight -= 1
                self.events.append(("end", key))

    def keys_for(self, provider, endpoint):
        return [p["key"] for p in self.posts
                if p["payload"]["provider"] == provider and p["payload"]["endpoint"] == endpoint]


# ------------------------------------------------------------------ synthetic replies (real shapes)

def run_body(fake, provider, endpoint, output, micro=0, status="COMPLETED", provider_http=200):
    return {"runId": fake.new_id(), "provider": provider, "endpoint": endpoint, "tenantId": "main",
            "status": status, "output": output, "providerResponse": {"httpStatus": provider_http},
            "price": {"type": "PER_CALL", "amount": {"value": 0, "currency": "USD"}},
            "billing": {"reportedCost": {"currency": "USD", "value": micro, "unit": "MICRO_DOLLAR"}},
            "resultCount": 1, "billedUnits": 1,
            "createdAt": "2026-01-01T00:00:00.000Z", "completedAt": "2026-01-01T00:00:01.000Z"}


def K(task_id, attempt=1, run_id="t1"):
    """A readable alias for the idempotency key of a task attempt. The real key is
    {run_id}:{request_key[:40]}:{attempt}; EngineCase.run_engine checks that and then renames every key the
    fake saw to this alias (via requests.jsonl), so tests can say which task and which attempt was sent."""
    return "%s:%s:%d" % (run_id, task_id, attempt)


def ok(fake, provider, endpoint, output, micro=0):
    return 200, {}, run_body(fake, provider, endpoint, output, micro)


def error(code, error_code, headers=None, message="synthetic error"):
    return code, headers or {}, {"code": code, "message": message, "errorCode": error_code}


def resolve_out(name, domain, company_slug):
    return {"status": "found", "company": {"name": name, "domain": domain,
                                           "linkedinUrl": "linkedin.com/company/" + company_slug, "logoUrl": None}}


NOT_FOUND = {"status": "not_found", "company": None}


def person_row(full_name, title, in_slug, company="Northwind Grocers", company_slug="northwind-grocers",
               levels=None):
    first, last = full_name.split(" ", 1)
    row = {"linkedinMemberId": "100200300", "linkedin_url": "linkedin.com/in/" + in_slug, "full_name": full_name,
           "first_name": first, "last_name": last, "job_title": title, "job_company_name": company,
           "job_company_website": "example.test", "job_company_linkedin_url": "linkedin.com/company/" + company_slug,
           "location_name": "london, england, united kingdom", "summary": "Synthetic summary of " + full_name,
           "experience": []}
    if levels:
        row["job_title_levels"] = levels
    return row


def people_out(name, company_slug, rows):
    return {"status": "found", "company": {"name": name, "domain": "example.test",
                                           "linkedinUrl": "linkedin.com/company/" + company_slug, "logoUrl": None},
            "data": rows, "pagination": {"total": len(rows)}}


def profile(first, last, in_slug, headline, **sections):
    p = {"id": "ACoAAAsynthetic" + in_slug, "publicIdentifier": in_slug,
         "linkedinUrl": "https://www.linkedin.com/in/" + in_slug, "firstName": first, "lastName": last,
         "headline": headline, "location": {"linkedinText": "Leeds, England", "countryCode": "GB"},
         "about": "About " + first, "experience": [], "education": [], "projects": [],
         "receivedRecommendations": [], "publications": [], "patents": [], "honorsAndAwards": [],
         "givenRecommendations": []}
    p.update(sections)
    return p


def apify_final(run_id, body, profiles):
    """Shape of GET /v1/runs/{id} for apify: output is a LIST, cost is in top-level cost.value."""
    return {"runId": run_id, "caller": "API_KEY#synthetic", "owner": "user_synthetic", "provider": APIFY,
            "providerName": "Apify", "endpoint": BY_NAME, "tenantId": "main", "status": "COMPLETED",
            "input": {"body": body}, "providerResponse": {"httpStatus": 200},
            "price": {"type": "PER_RESULT", "amount": {"value": 0.008, "currency": "USD"}},
            "cost": {"value": 0.008 * len(profiles), "currency": "USD"}, "resultCount": len(profiles),
            "billedUnits": len(profiles), "createdAt": "2026-01-01T00:00:00.000Z",
            "completedAt": "2026-01-01T00:00:09.000Z", "output": profiles}


def accepted(run_id, status="READY"):
    return {"runId": run_id, "provider": APIFY, "endpoint": BY_NAME, "tenantId": "main", "status": status,
            "price": {"type": "PER_RESULT", "amount": {"value": 0.008, "currency": "USD"}},
            "createdAt": "2026-01-01T00:00:00.000Z"}


def async_apify(fake, lookup, polls_before_done=1):
    """Route for apify: 202 + runId, then RUNNING polls, then COMPLETED with lookup(body)."""
    def route(payload, key):
        body = payload["input"]["body"]
        run_id = fake.new_id()
        fake.runs[run_id] = [(200, {}, accepted(run_id, "RUNNING"))] * polls_before_done + \
                            [(200, {}, apify_final(run_id, body, lookup(body)))]
        return 202, {}, accepted(run_id)
    return route


# ------------------------------------------------------------------ base class

HEADER = ["Account", "Domain", "Industry", "UK HQ city", "Employees", "OneTrust user (Y/N + evidence)",
          "Top intent topics & scores (dates)", "Other triggers", "Intent tier", "ZoomInfo company ID",
          "Already in DPG prospecting files?"]
ROW_A = dict(zip(HEADER, ["Northwind Grocers Ltd", "northwindgrocers.co.uk", "Retail", "Leeds", "1300",
                          "Y: synthetic evidence, with a comma", "DPO 100 (2026-09-05); DP&P 94 (2026-09-12)", "",
                          "High", "700001", "N"]))
ROW_B = dict(zip(HEADER, ["Brightwell Energy plc", "brightwell.example", "Energy", "Bristol", "6000",
                          "N", "IT GRC 80 (2026-08-01)", " new CISO ", "Medium", "700002", ""]))
ENGINE_COLUMNS = ["eng_company_linkedin_url", "eng_company_linkedin_source", "dm_rank", "dm_tier", "dm_tier_name",
                  "dm_title_family", "dm_full_name", "dm_first_name", "dm_last_name", "dm_title", "dm_linkedin_url",
                  "dm_location", "dm_headline", "dm_summary", "dm_found_by", "dm_profile_found_by",
                  "dm_warm_path_count", "eng_notes"]


class EngineCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.runs_dir = os.path.join(self.tmp.name, "runs")
        self.clock = FakeClock()
        self.fake = FakeMonid(self.clock)
        self.out = []
        self._handlers = dict(engine.HANDLERS)
        self._key = os.environ.pop("MONID_API_KEY", None)       # tests never send a real key

    def tearDown(self):
        if self._key is not None:
            os.environ["MONID_API_KEY"] = self._key
        engine.HANDLERS.clear()
        engine.HANDLERS.update(self._handlers)
        self.tmp.cleanup()

    def run_engine(self, rows, cap=5.0, minutes=600, run_id="t1", stop=None, gateway_ok=True):
        if gateway_ok:      # a standing answer to the gateway-429 pause, so other tests are not held by it
            self.gateway_decision({"action": "resume", "dont_ask_again": True}, run_id)
        try:
            return engine.run_engine(rows, cap, minutes, run_id, runs_dir=self.runs_dir,
                                     transport_fn=self.fake.transport, clock=self.clock.now,
                                     sleep=self.clock.sleep, stop=stop, out=self.out.append)
        finally:
            self.alias_keys(run_id)

    def gateway_decision(self, decision, run_id="t1"):
        folder = os.path.join(self.runs_dir, run_id, "decisions")
        os.makedirs(folder, exist_ok=True)
        with open(os.path.join(folder, "gateway_rate_limit.json"), "w") as f:
            json.dump(decision, f)

    def alias_keys(self, run_id):
        """Check every real key is {run_id}:{request_key[:40]}:{attempt}, then rename posts to K(task, attempt)."""
        alias = {}
        for r in self.lines("requests.jsonl", run_id) if os.path.isfile(self.path("requests.jsonl", run_id)) else []:
            rk = engine.request_key(r["provider"], r["endpoint"], r["input"])
            attempt = r["idempotency_key"].rsplit(":", 1)[1]
            self.assertEqual(r["idempotency_key"], "%s:%s:%s" % (run_id, rk[:40], attempt))
            alias.setdefault(r["idempotency_key"], K(r["task_id"], int(attempt), run_id))
        for p in self.fake.posts:
            p.setdefault("real_key", p["key"])
            p["key"] = alias.get(p["real_key"], p["key"])

    def path(self, name, run_id="t1"):
        return os.path.join(self.runs_dir, run_id, name)

    def lines(self, name, run_id="t1"):
        with open(self.path(name, run_id), encoding="utf-8") as f:
            return [json.loads(x) for x in f]

    def outcomes(self, run_id="t1"):
        """One dict per call: its "outcome" line plus the decoded final reply it points to."""
        raw, out = self.lines("replies.jsonl", run_id), []
        for line in raw:
            if line["kind"] == "outcome":
                src = raw[line["reply_line"] - 1] if line["reply_line"] else {}
                try:
                    body = json.loads(src.get("response", ""))
                except ValueError:
                    body = src.get("response", "")
                out.append(dict(line, response=body, retry_after_header=src.get("retry_after_header")))
        return out

    def table(self, name, run_id="t1"):
        with open(self.path(name, run_id), newline="", encoding="utf-8") as f:
            rows = list(csv.reader(f))
        return rows[0], [dict(zip(rows[0], r)) for r in rows[1:]]

    def distinct_companies(self, letters):
        """Rows for separate companies ("Northwind Grocers A", ...) and a resolve route that tells them apart."""
        def route(payload, key):
            x = payload["input"]["body"]["domain"][2]
            return ok(self.fake, OB, RESOLVE, resolve_out("Northwind Grocers " + x.upper(), "ng%s.example" % x,
                                                          "northwind-grocers-" + x))
        self.fake.on(OB, RESOLVE, route)
        return [dict(ROW_A, Account="Northwind Grocers " + x, Domain="ng%s.example" % x.lower()) for x in letters]

    def resolve_ok(self, name="Northwind Grocers", company_slug="northwind-grocers"):
        self.fake.on(OB, RESOLVE, lambda p, k: ok(self.fake, OB, RESOLVE,
                                                  resolve_out(name, "northwindgrocers.co.uk", company_slug)))


# ------------------------------------------------------------------ pure functions

class TitleTests(unittest.TestCase):
    def test_families_and_junior_rule(self):
        fam = lambda t: (engine.match_family(t) or (None, None, None))[2]
        self.assertEqual(fam("Head of Privacy"), "Head of Privacy")
        self.assertEqual(fam("Group Data Protection Officer (DPO)"), "Data Protection Officer")
        self.assertEqual(fam("Senior Privacy Counsel"), "Privacy Counsel")
        self.assertEqual(fam("Data Protection Manager"), "Director of Data Protection")
        self.assertEqual(fam("Privacy Engineering Lead"), "Privacy Engineering Lead")
        self.assertEqual(fam("Head of GRC"), "Head of GRC")
        self.assertEqual(fam("Director, Risk & Compliance"), "Head of GRC")
        self.assertEqual(fam("Chief Information Security Officer"), "CISO")
        self.assertEqual(fam("IT Director"), "IT Director")
        self.assertEqual(fam("Head of Digital"), "Head of Digital")
        self.assertEqual(fam("Marketing Operations Manager"), "Marketing Operations Director / Manager")
        self.assertEqual(fam("MarTech Lead"), "MarTech Lead")
        self.assertEqual(fam("E-commerce Director"), "Ecommerce Director")
        self.assertEqual(fam("Head of AI Governance"), "Head of AI Governance")
        self.assertEqual(fam("Chief Data Officer"), "Chief Data Officer")
        self.assertEqual(fam("General Counsel"), "General Counsel")
        self.assertIsNone(engine.match_family("Store Manager"))            # matches no family: never picked
        self.assertIsNone(engine.match_family("Privacy Analyst"))          # junior
        self.assertIsNone(engine.match_family("Graduate Privacy Counsel"))  # junior
        self.assertEqual(fam("Assistant Data Protection Officer"), "Data Protection Officer")  # DPO exemption
        self.assertIsNone(engine.match_family("Ecommerce Executive"))      # second regex of the family is missing

    def test_seniority_index(self):
        self.assertEqual(engine.seniority_index("Chief Privacy Officer"), 0)
        self.assertEqual(engine.seniority_index("VP Privacy"), 1)
        self.assertEqual(engine.seniority_index("Head of Privacy"), 2)
        self.assertEqual(engine.seniority_index("Privacy Lead"), 3)
        self.assertEqual(engine.seniority_index("Data Protection Officer"), 4)
        self.assertEqual(engine.seniority_index("Privacy"), 5)

    def test_ranking_and_top_down_fill(self):
        people = [{"full_name": n, "title": t, "linkedin_url": ""} for n, t in [
            ("Ada One", "General Counsel"),                   # tier 3
            ("Ben Two", "IT Director"),                       # tier 2, family 7
            ("Cy Three", "Data Protection Officer"),          # tier 1, family 1
            ("Di Four", "Store Manager"),                     # no family
            ("Ed Five", "Privacy Director"),                  # tier 1, family 0, seniority 2
            ("Flo Six", "Chief Privacy Officer"),             # tier 1, family 0, seniority 0
            ("Gus Seven", "CISO"),                            # tier 2, family 6
            ("Hal Eight", "Global Privacy Lead"),             # tier 1, family 0, seniority 3
            ("Ivy Nine", "Group Privacy Director")]]          # tier 1, family 0, seniority 2 (tie with Ed)
        pool = []
        engine.add_candidates(pool, people)
        ranked = [c["full_name"] for c in engine.rank(pool)]
        self.assertEqual(ranked, ["Flo Six", "Ed Five", "Ivy Nine", "Hal Eight", "Cy Three",
                                  "Gus Seven", "Ben Two", "Ada One"])
        self.assertNotIn("Di Four", ranked)
        # top-down fill with few tier-1 matches: tier 1 first, then tier 2, then tier 3
        pool = []
        engine.add_candidates(pool, [people[0], people[1], people[2], people[3]])
        self.assertEqual([c["full_name"] for c in engine.rank(pool)[:3]], ["Cy Three", "Ben Two", "Ada One"])

    def test_pool_dedupes_by_url_then_name(self):
        pool = []
        engine.add_candidates(pool, [
            {"full_name": "Cy Three", "title": "DPO", "linkedin_url": "linkedin.com/in/cy-three"},
            {"full_name": "Cy  Three", "title": "DPO", "linkedin_url": "https://uk.linkedin.com/in/Cy-Three/"},
            {"full_name": "No Url", "title": "DPO", "linkedin_url": ""},
            {"full_name": "no url", "title": "DPO", "linkedin_url": ""}])
        self.assertEqual(len(pool), 2)


class NameAndUrlTests(unittest.TestCase):
    def test_name_match(self):
        self.assertFalse(engine.name_match("Tesco", "F&F Clothing store"))
        self.assertTrue(engine.name_match("Sainsbury's", "Sainsbury's"))
        self.assertTrue(engine.name_match("Northwind Grocers", "Northwind Grocers Ltd"))
        self.assertTrue(engine.name_match("The Northwind Group PLC", "Northwind"))
        self.assertTrue(engine.name_match("Marks & Spencer", "Marks and Spencer Group"))
        self.assertTrue(engine.name_match("Alpha Beta Gamma", "Alpha Beta Delta"))    # Jaccard 2/4
        self.assertFalse(engine.name_match("Alpha Beta Gamma", "Alpha Zeta Delta"))   # Jaccard 1/5
        self.assertFalse(engine.name_match("", "Ltd"))

    def test_name_match_is_on_whole_tokens(self):
        for a, b in [("EE", "Three UK"), ("BT", "Debt Recovery Plus"), ("Boots", "Bootstrap Labs"),
                     ("Next", "Nextbase"), ("EE", "Employee Benefits Ltd"), ("BT Group", "Abtran")]:
            self.assertFalse(engine.name_match(a, b), (a, b))
            self.assertFalse(engine.name_match(b, a), (a, b))
        for a, b in [("BT Group", "BT"), ("Sainsbury's", "J Sainsbury plc"), ("Sainsburys", "Sainsbury's"),
                     ("Ocado", "Ocado Retail"), ("Boots", "Boots UK Limited")]:
            self.assertTrue(engine.name_match(a, b), (a, b))
            self.assertTrue(engine.name_match(b, a), (a, b))

    def test_same_domain(self):
        self.assertTrue(engine.same_domain("https://www.northwind.co.uk/about", "northwind.co.uk"))
        self.assertTrue(engine.same_domain("shop.northwind.com", "NORTHWIND.com"))
        self.assertFalse(engine.same_domain("northwind.co.uk", "southwind.co.uk"))
        self.assertFalse(engine.same_domain("", ""))

    def test_linkedin_normalization(self):
        n = engine.normalize_linkedin
        self.assertEqual(n("linkedin.com/in/x"), "https://www.linkedin.com/in/x")
        self.assertEqual(n("https://UK.LinkedIn.com/in/jane-roe-1/?trk=abc#top"),
                         "https://www.linkedin.com/in/jane-roe-1")
        self.assertEqual(n("http://www.linkedin.com/company/northwind-grocers/"),
                         "https://www.linkedin.com/company/northwind-grocers")
        self.assertEqual(n("linkedin.com/company/acme?x=1"), "https://www.linkedin.com/company/acme")
        self.assertEqual(n("https://example.test/in/x"), "")
        self.assertEqual(n("https://notlinkedin.com/in/x"), "")
        # the slug stops at & ; = % ? #, and DuckDuckGo redirect values are decoded
        self.assertEqual(n("uddg=https%3A%2F%2Fuk.linkedin.com%2Fin%2Fhale-ibsen-5&rut=8f2a9c"),
                         "https://www.linkedin.com/in/hale-ibsen-5")
        self.assertEqual(n("//duckduckgo.com/l/?uddg=https%3A%2F%2Fuk.linkedin.com%2Fin%2Fhale-ibsen-5&rut=8f2a9c"),
                         "https://www.linkedin.com/in/hale-ibsen-5")
        self.assertEqual(n("https://www.linkedin.com/in/hale-ibsen-5&rut=8f2a9c"),
                         "https://www.linkedin.com/in/hale-ibsen-5")
        self.assertEqual(n("linkedin.com/in/hale-ibsen-5;x=1"), "https://www.linkedin.com/in/hale-ibsen-5")
        self.assertEqual(n(""), "")

    def test_slug(self):
        self.assertEqual(engine.slug("https://uk.linkedin.com/in/Jane-Roe-1/"), "jane-roe-1")
        self.assertEqual(engine.slug("linkedin.com/in/jos%C3%A9-roe"), "josé-roe")
        self.assertEqual(engine.slug("https://www.linkedin.com/in/ACwAAB1cDeFg"), "ACwAAB1cDeFg")  # member id kept
        self.assertEqual(engine.slug("not a url"), "")


class CostAndOutcomeTests(unittest.TestCase):
    def res(self, status, body, headers=None, error=""):
        return {"http_status": status, "headers": headers or {}, "body": body, "text": json.dumps(body),
                "error": error, "monid_run_id": None}

    def test_cost_units(self):
        bill = lambda v, u: {"billing": {"reportedCost": {"currency": "USD", "value": v, "unit": u}}}
        self.assertEqual(engine.reply_cost(self.res(200, bill(6000, "MICRO_DOLLAR")), 25000), (6000, "billing"))
        self.assertEqual(engine.reply_cost(self.res(200, bill(3, "CENT")), 99), (30000, "billing"))
        self.assertEqual(engine.reply_cost(self.res(200, bill(2, "DOLLAR")), 99), (2_000_000, "billing"))
        self.assertEqual(engine.reply_cost(self.res(200, {"cost": {"value": 0.008, "currency": "USD"}}), 24000),
                         (8000, "cost"))
        self.assertEqual(engine.reply_cost(self.res(200, {"runId": "r", "status": "COMPLETED"}), 24000),
                         (24000, "hold"))                                   # no receipt: the hold, conservative
        self.assertEqual(engine.reply_cost(self.res(503, {"code": 503}), 24000), (0, "no_run"))   # Error, no runId
        self.assertEqual(engine.reply_cost(self.res(500, {"runId": "r", "status": "FAILED"}), 24000), (0, "no_charge"))
        self.assertEqual(engine.reply_cost(dict(self.res(500, {"runId": "r", "status": "FAILED"}), receipt_body={
            "cost": {"value": 0.008}}), 24000), (8000, "cost"))             # the receipt read with one GET
        self.assertEqual(engine.reply_cost(self.res(400, {"code": 400, "errorCode": "MAX_COST_EXCEEDED"}), 24000),
                         (0, "no_run"))
        # a rate-limited run body with no receipt is never booked at the hold; with a receipt, the receipt
        limited = {"runId": "r", "status": "COMPLETED", "providerResponse": {"httpStatus": 429}}
        self.assertEqual(engine.reply_cost(self.res(429, limited), 25000, "rate_limited"), (0, "no_charge"))
        self.assertEqual(engine.reply_cost(self.res(429, dict(limited, **bill(700, "MICRO_DOLLAR"))), 25000,
                                           "rate_limited"), (700, "billing"))
        self.assertEqual(engine.reply_cost(self.res(200, {"runId": "r", "status": "BLOCKED"}), 25000, "wallet"),
                         (0, "no_charge"))

    def test_outcomes(self):
        c = lambda *a, **k: engine.classify(self.res(*a, **k))[0]
        done = {"runId": "r", "status": "COMPLETED", "providerResponse": {"httpStatus": 200}}
        self.assertEqual(c(200, done), "ok")
        self.assertEqual(c(402, {"code": 402, "errorCode": "WALLET_INSUFFICIENT_FUNDS"}), "wallet")
        for s in (400, 404, 410, 422):
            self.assertEqual(c(s, {"code": s}), "cant")
        self.assertEqual(c(200, {"runId": "r", "status": "BLOCKED", "reason": "budget"}), "wallet")
        self.assertEqual(c(200, {"runId": "r", "status": "STOPPED"}), "cant")
        self.assertEqual(c(403, dict(done, providerResponse={"httpStatus": 403})), "cant")
        for s in (500, 502, 503):
            self.assertEqual(c(s, {"code": s}), "error")
        self.assertEqual(c(200, {"runId": "r", "status": "FAILED"}), "error")
        self.assertEqual(c(408, {"runId": "r", "status": "TIMED_OUT"}), "error")
        self.assertEqual(c(None, None, error="no reply: boom"), "stuck")   # no reply: same key, one more try
        self.assertEqual(c(None, None, error="timeout"), "stuck")
        self.assertEqual(engine.classify(self.res(429, {"code": 429}, {"Retry-After": "30"})), ("rate_limited", 30.0))
        self.assertEqual(engine.classify(self.res(429, dict(done, providerResponse={"httpStatus": 429},
                                                            output={"retryAfterSeconds": 12}))),
                         ("rate_limited", 12.0))
        self.assertEqual(engine.classify(self.res(429, {"code": 429})), ("rate_limited", None))
        # a COMPLETED run with provider status 200 whose output says "wait" is rate_limited, never ok
        self.assertEqual(engine.classify(self.res(200, dict(done, output={"retryAfterSeconds": 30}))),
                         ("rate_limited", 30.0))
        self.assertEqual(c(200, dict(done, output={"status": "rate_limited"})), "rate_limited")
        self.assertEqual(c(200, dict(done, output={"status": "Quota exceeded"})), "rate_limited")
        self.assertEqual(c(200, dict(done, output={"status": "found"})), "ok")


class WarmPathTests(unittest.TestCase):
    DM = {"full_name": "Tobias Renn", "linkedin_url": "https://www.linkedin.com/in/tobias-renn-22"}

    def test_given_recommendations(self):
        long_text = "Petra led a hard programme with me. " * 40
        prof = profile("Tobias", "Renn", "tobias-renn-22", "Head of Privacy", givenRecommendations=[
            {"givenTo": "Petra Lind", "givenAt": "October 14, 2019",
             "givenToLink": "https://www.linkedin.com/in/petra-lind/",
             "givenToHeadline": "Strategy Leader at Fennel & Rye",
             "givenToPicture": {"url": "https://img.example.test/p.jpg", "sizes": [{"url": "x", "width": 100}]},
             "description": long_text}])
        rows = engine.extract_warm_paths(self.DM, prof, "t1/replies.jsonl:7")
        self.assertEqual(len(rows), 1)
        r = rows[0]
        self.assertEqual(r["relationship_type"], "recommendation_given")
        self.assertEqual(r["relationship"], "Tobias Renn wrote a recommendation for Petra Lind")
        self.assertEqual(r["name"], "Petra Lind")
        self.assertEqual(r["link"], "https://www.linkedin.com/in/petra-lind")
        self.assertEqual(r["headline"], "Strategy Leader at Fennel & Rye")
        self.assertEqual(r["date"], "October 14, 2019")
        self.assertEqual(r["description"], long_text.strip())               # full, untruncated
        self.assertEqual(r["section"], "givenRecommendations")
        self.assertEqual(r["evidence"], "t1/replies.jsonl:7")
        self.assertEqual(json.loads(r["extra"])["givenTo"], "Petra Lind")

    def test_other_sections_and_walker(self):
        prof = profile(
            "Tobias", "Renn", "tobias-renn-22", "Head of Privacy",
            receivedRecommendations=[{"givenBy": "Orla Venn", "givenByLink": "linkedin.com/in/orla-venn-44",
                                      "givenByHeadline": "Privacy Analyst", "givenAt": "May 2, 2020",
                                      "description": "Tobias is a careful manager."}],
            publications=[{"title": "Consent at scale", "publishedAt": "2021", "publisher": "Journal of Synthetic Data",
                           "description": "A paper.", "link": "https://example.test/paper",
                           "authors": [{"name": "Tobias Renn", "url": "https://www.linkedin.com/in/tobias-renn-22"},
                                       {"name": "Quentin Marsh", "url": "https://www.linkedin.com/in/quentin-marsh"},
                                       {"firstName": "Rana", "lastName": "Oyelaran"}]}],
            patents=[{"title": "Method for consent receipts", "issuedAt": {"text": "Mar 2020"}, "issuer": "UKIPO",
                      "inventors": ["Tobias Renn", "Sven Achterberg"]}],
            projects=[{"name": "Cookie banner rebuild", "startDate": {"text": "Jan 2019"},
                       "teamMembers": ["Una Fairweather"],
                       "contributors": [{"fullName": "Wren Castellan", "profile": "uk.linkedin.com/in/wren-c"}]}],
            honorsAndAwards=[{"title": "Privacy Team of the Year", "issuedBy": "UK Data Awards", "issuedAt": "2022",
                              "recipients": ["Tobias Renn", "Edda Stone"]}])
        rows = engine.extract_warm_paths(self.DM, prof, "ref")
        got = {(r["relationship_type"], r["name"]): r for r in rows}
        self.assertEqual(set(got), {
            ("recommendation_received", "Orla Venn"), ("publication_coauthor", "Quentin Marsh"),
            ("publication_coauthor", "Rana Oyelaran"), ("patent_coinventor", "Sven Achterberg"),
            ("project_member", "Una Fairweather"), ("project_member", "Wren Castellan"),
            ("award_co_recipient", "Edda Stone")})                         # the DM is never emitted
        self.assertEqual(got[("recommendation_received", "Orla Venn")]["link"],
                         "https://www.linkedin.com/in/orla-venn-44")
        self.assertEqual(got[("recommendation_received", "Orla Venn")]["relationship"],
                         "Orla Venn wrote a recommendation for Tobias Renn")
        pub = got[("publication_coauthor", "Quentin Marsh")]
        self.assertEqual((pub["title"], pub["date"], pub["publisher"], pub["url"]),
                         ("Consent at scale", "2021", "Journal of Synthetic Data", "https://example.test/paper"))
        self.assertEqual(pub["link"], "https://www.linkedin.com/in/quentin-marsh")
        self.assertEqual(got[("publication_coauthor", "Rana Oyelaran")]["link"], "")
        pat = got[("patent_coinventor", "Sven Achterberg")]
        self.assertEqual((pat["date"], pat["publisher"]), ("Mar 2020", "UKIPO"))
        self.assertEqual(got[("project_member", "Una Fairweather")]["title"], "Cookie banner rebuild")
        self.assertEqual(got[("project_member", "Wren Castellan")]["link"], "https://www.linkedin.com/in/wren-c")
        award = got[("award_co_recipient", "Edda Stone")]
        self.assertEqual((award["date"], award["publisher"]), ("2022", "UK Data Awards"))

    def test_companies_publishers_and_issuers_are_not_people(self):
        prof = profile("Tobias", "Renn", "tobias-renn-22", "x",
            projects=[{"title": "Cookie banner rebuild", "members": ["Una Fairweather"],
                       "associatedCompany": {"name": "Northwind Grocers",
                                             "linkedinUrl": "https://www.linkedin.com/company/northwind"},
                       "client": {"name": "Some Client Ltd"},
                       "sponsor": {"name": "A School", "url": "https://www.linkedin.com/school/a-school/"},
                       "lead": {"name": "Wren Castellan", "url": "https://www.linkedin.com/in/wren-c"}}],
            publications=[{"title": "Consent at scale", "publisher": {"name": "Journal of Synthetic Data"},
                           "organization": {"fullName": "Not A Person"}, "authors": [{"name": "Quentin Marsh"}]}],
            honorsAndAwards=[{"title": "Privacy Team of the Year", "issuer": {"name": "UK Data Awards"},
                              "issuerLogo": {"name": "logo"}, "inventor": "Sven Achterberg"}])
        names = sorted(r["name"] for r in engine.extract_warm_paths(self.DM, prof, "ref"))
        self.assertEqual(names, ["Quentin Marsh", "Sven Achterberg", "Una Fairweather", "Wren Castellan"])

    def test_dedupe_per_type_person_title(self):
        item = {"title": "Same paper", "authors": ["Quentin Marsh", "Quentin Marsh"]}
        prof = profile("Tobias", "Renn", "tobias-renn-22", "x", publications=[item, dict(item)])
        self.assertEqual(len(engine.extract_warm_paths(self.DM, prof, "ref")), 1)


# ------------------------------------------------------------------ engine rules

class BatchTests(EngineCase):
    def test_600_cap_and_batches_do_not_overlap(self):
        self.fake.on(OB, RESOLVE, lambda p, k: ok(self.fake, OB, RESOLVE, NOT_FOUND))
        self.fake.delay = 0.002
        rows = [{"Company name": "Synthetic Co %04d" % i, "Domain": "synthetic%04d.example" % i,
                 "Industry": "Test", "UK HQ city": "Leeds"} for i in range(1500)]
        state = self.run_engine(rows, cap=0.0)          # cap 0: only the free tool can be called
        requests = self.lines("requests.jsonl")
        self.assertEqual(len(requests), 3000)           # 1,500 x (1a + 1b); 1c is not free
        self.assertEqual(len(self.outcomes()), 3000)
        per_batch = {}
        for r in requests:
            per_batch[r["batch"]] = per_batch.get(r["batch"], 0) + 1
        self.assertEqual(max(per_batch.values()), 600)
        self.assertEqual(sum(per_batch.values()), 3000)
        self.assertLessEqual(self.fake.max_in_flight, 600)
        self.assertGreater(self.fake.max_in_flight, 1)  # the batch really is sent at once
        # each batch starts only after the previous one fully returned
        batch_of = {r["idempotency_key"]: r["batch"] for r in requests}
        first_start, last_end = {}, {}
        for i, (kind, key) in enumerate(self.fake.events):
            b = batch_of[key]
            if kind == "start":
                first_start.setdefault(b, i)
            else:
                last_end[b] = i
        for b in sorted(per_batch)[1:]:
            self.assertGreater(first_start[b], last_end[b - 1])
        self.assertEqual(state["spent"], 0)
        # user change C: 1c does not fit under cap 0, so every company is marked cap_reached and the run ends
        self.assertEqual({c["step1"] for c in state["companies"]}, {"cap_reached"})
        self.assertTrue(all(j["done"] for j in state["jobs"]))
        _, rows_out = self.table("buyers_final.csv")
        self.assertEqual(len(rows_out), 1500)
        self.assertIn("step 1 cap_reached", rows_out[0]["eng_notes"])
        self.assertEqual(rows_out[7]["Company name"], "Synthetic Co 0007")       # input order kept

    def test_spend_cap_is_never_exceeded(self):
        rows = self.distinct_companies("ABCDEFGH")
        rows_out = [person_row("Person %d" % i, "Store Manager", "person-%d" % i) for i in range(25)]
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE,
                                                 people_out("Northwind Grocers", "northwind-grocers", rows_out),
                                                 micro=25000))
        state = self.run_engine(rows, cap=0.06)          # hold 0.025 per people call: only 2 fit
        people_calls = self.fake.keys_for(OB, PEOPLE)
        self.assertEqual(len(people_calls), 2)
        self.assertLessEqual(state["spent"], engine.to_micro(0.06))
        self.assertEqual(state["spent"], 50000)
        for p in self.fake.posts:
            self.assertEqual(p["payload"]["maxCost"], CFG["tools"]["ob_resolve" if p["payload"]["endpoint"] == RESOLVE
                                                                  else "ob_people"]["hold"])
        with open(self.path("ledger.csv"), newline="") as f:
            ledger = list(csv.DictReader(f))
        self.assertEqual(list(ledger[0].keys()), CFG["ledger_columns"])
        self.assertLessEqual(sum(float(r["cost_usd"]) for r in ledger), 0.06 + 1e-9)
        running = [float(r["spent_usd_after"]) for r in ledger]
        self.assertTrue(all(x <= 0.06 + 1e-9 for x in running))
        _, buyers = self.table("buyers_final.csv")
        self.assertEqual(sum("step 2 cap_reached" in b["eng_notes"] for b in buyers), 8)   # user change C: marked, not parked
        self.assertEqual([c["step2"] for c in state["companies"]].count("cap_reached"), 8)
        self.assertTrue(all(j["done"] for j in state["jobs"]))          # nobody is parked: the run ended normally
        with open(self.path("summary.json")) as f:
            self.assertEqual(json.load(f)["end_reason"], "done")

    def test_receipt_above_hold_stops_further_calls(self):
        # per-result endpoints can bill above the hold: the engine then sends nothing that no longer fits
        rows = self.distinct_companies("ABCD")
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE,
                                                 people_out("Northwind Grocers", "northwind-grocers", []),
                                                 micro=40000))
        state = self.run_engine(rows, cap=0.05)          # 2 people calls fit by hold (2 x 0.025), billed 0.04 each
        self.assertEqual(len(self.fake.keys_for(OB, PEOPLE)), 2)
        self.assertEqual(state["spent"], 80000)          # the overage is the receipts', not a third call's
        with open(self.path("ledger.csv"), newline="") as f:
            ledger = list(csv.DictReader(f))
        before = [float(r["spent_usd_after"]) - float(r["cost_usd"]) + float(r["hold_usd"]) for r in ledger]
        self.assertTrue(all(x <= 0.05 + 1e-9 for x in before[:-1]))

    def test_stuck_hold_stays_reserved_against_the_cap(self):
        # A's people call is stuck: its hold stays reserved, so B's call (same hold) is not sent on top of it
        rows = self.distinct_companies("AB")
        n = {"a": 0}

        def people(payload, key):
            if "northwind-grocers-a" in json.dumps(payload):
                n["a"] += 1
                if n["a"] == 1:
                    raise TimeoutError("timed out")
            return ok(self.fake, OB, PEOPLE, people_out("Northwind Grocers", "northwind-grocers", []), micro=4000)

        self.fake.on(OB, PEOPLE, people)
        state = self.run_engine(rows, cap=0.045)
        keys = self.fake.keys_for(OB, PEOPLE)
        self.assertEqual(keys[:2], [K("c0001.2a.t1"), K("c0001.2a.t1")])    # B waited while A's hold was carried
        self.assertIn(K("c0002.2a.t1"), keys[2:])                           # and ran once A settled at $0.004
        with open(self.path("ledger.csv"), newline="") as f:
            ledger = list(csv.DictReader(f))
        self.assertEqual((ledger[2]["outcome"], ledger[2]["cost_source"], ledger[2]["cost_usd"]),
                         ("stuck", "hold_carried", "0.000000"))
        self.assertLessEqual(state["spent"], 45000)
        self.assertEqual(state["carried"], 0)
        with open(self.path("ledger.csv"), newline="") as f:
            for r in csv.DictReader(f):                       # at send time: spent + carried + held + hold <= cap
                self.assertLessEqual(float(r["spent_usd_after"]), 0.045 + 1e-9)


class RawReplyTests(EngineCase):
    def test_raw_line_is_written_before_parsing(self):
        self.resolve_ok()
        seen = {}

        def exploding_parser(state, job, stage, body, ref):
            with open(self.path("replies.jsonl"), encoding="utf-8") as f:
                seen["lines_on_disk_when_parsing"] = [json.loads(x) for x in f]
            raise RuntimeError("parser bug")

        engine.HANDLERS["1a"] = exploding_parser
        state = self.run_engine([ROW_A], cap=0.0)
        on_disk = seen["lines_on_disk_when_parsing"]
        self.assertEqual([l["kind"] for l in on_disk], ["reply", "outcome"])   # on disk before the step parser ran
        self.assertIn('"name": "Northwind Grocers"', on_disk[0]["response"])   # the raw text, as received
        raw, line = self.lines("replies.jsonl")[0], self.outcomes()[0]
        for field in ("ts", "run_id", "task_id", "item_id", "step", "tool", "provider", "endpoint",
                      "idempotency_key", "input", "http_status", "retry_after_header", "response"):
            self.assertIn(field, raw)
        for field in ("monid_run_id", "outcome", "reply_line", "error", "retry_after"):
            self.assertIn(field, line)
        self.assertEqual((line["outcome"], line["task_id"], line["http_status"]), ("ok", "c0001.1a", 200))
        self.assertEqual(line["input"], {"body": {"domain": "northwindgrocers.co.uk"}})
        self.assertEqual(len(state["parse_errors"]), 1)  # the engine went on to the next tool
        self.assertEqual(self.lines("requests.jsonl")[0]["task_id"], "c0001.1a")

    def test_raw_text_is_on_disk_before_json_decoding(self):
        self.resolve_ok()
        seen, real_parse = [], engine.parse_json

        def spying_parse(text):
            if os.path.exists(self.path("replies.jsonl")):
                with open(self.path("replies.jsonl"), encoding="utf-8") as f:
                    seen.append((text, f.read()))
            return real_parse(text)

        engine.parse_json = spying_parse
        try:
            self.run_engine([ROW_A], cap=0.0)
        finally:
            engine.parse_json = real_parse
        text, on_disk = seen[0]                              # the first decode of a reply in this run
        self.assertIn('"status": "COMPLETED"', text)
        self.assertEqual(json.loads(on_disk.splitlines()[-1])["response"], text)   # already written and fsync'd

    def test_non_json_reply_is_kept_as_raw_text(self):
        calls = []

        def transport(method, url, headers, body, timeout):
            calls.append(url)
            return 200, {}, b"<html>gateway says hello</html>"

        self.fake.transport = transport
        self.run_engine([ROW_A], cap=0.0)
        lines = self.outcomes()
        self.assertEqual(lines[0]["response"], "<html>gateway says hello</html>")
        self.assertEqual(lines[0]["outcome"], "error")

    def test_raw_cache_reuses_reply_with_no_call(self):
        self.resolve_ok()
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, people_out(
            "Northwind Grocers", "northwind-grocers", [person_row("Maren Holt", "Data Protection Officer", "maren-holt-11"),
                                                        person_row("Tobias Renn", "Head of Privacy", "tobias-renn-22"),
                                                        person_row("Ilse Varga", "Privacy Counsel", "ilse-varga-33")]),
            micro=3000))
        first = self.run_engine([ROW_A], cap=0.026, run_id="t1")      # resolve + people tier 1; apify does not fit
        self.assertEqual(len(self.fake.posts), 2)
        self.assertEqual(first["spent"], 3000)
        second = self.run_engine([ROW_A], cap=0.0, run_id="t2")       # cap 0: only cached output can be used
        self.assertEqual(len(self.fake.posts), 2)                    # no new call
        self.assertEqual(second["cache_hits"], 2)
        self.assertEqual(second["spent"], 0)                         # cached replies cost 0
        self.assertEqual(self.lines("replies.jsonl", "t2"), [])
        _, rows1 = self.table("buyers_final.csv", "t1")
        _, rows2 = self.table("buyers_final.csv", "t2")
        strip = lambda rows: [{k: v for k, v in r.items() if k != "eng_run_id"} for r in rows]
        self.assertEqual(strip(rows1), strip(rows2))
        self.assertEqual([r["dm_full_name"] for r in rows2], ["Tobias Renn", "Maren Holt", "Ilse Varga"])
        self.assertEqual(len(self.outcomes("t1")), 2)                # raw file of run 1 untouched


class StuckAndErrorTests(EngineCase):
    def test_stuck_call_retries_after_60s_with_same_key(self):
        n = {"calls": 0}

        def route(payload, key):
            n["calls"] += 1
            if n["calls"] == 1:
                raise TimeoutError("timed out")
            return ok(self.fake, OB, RESOLVE, resolve_out("Northwind Grocers", "northwindgrocers.co.uk",
                                                          "northwind-grocers"))

        self.fake.on(OB, RESOLVE, route)
        state = self.run_engine([ROW_A], cap=0.0)
        posts = self.fake.posts
        self.assertEqual(len(posts), 2)
        self.assertEqual(posts[0]["key"], posts[1]["key"])           # SAME idempotency key
        self.assertEqual(posts[0]["key"], K("c0001.1a"))
        self.assertGreaterEqual(posts[1]["t"] - posts[0]["t"], 60)
        self.assertEqual([l["outcome"] for l in self.outcomes()], ["stuck", "ok"])
        self.assertEqual(state["companies"][0]["step1"], "ok")

    def test_two_stuck_tries_then_next_tool(self):
        def route(payload, key):
            if "domain" in payload["input"]["body"]:
                raise TimeoutError("timed out")
            return ok(self.fake, OB, RESOLVE, NOT_FOUND)

        self.fake.on(OB, RESOLVE, route)
        self.run_engine([ROW_A], cap=0.0)
        keys = self.fake.keys_for(OB, RESOLVE)
        self.assertEqual(keys, [K("c0001.1a")] * 2 + [K("c0001.1b")])   # two tries, never a third   # first try + 2 stuck retries, then 1b
        times = [p["t"] for p in self.fake.posts]
        self.assertGreaterEqual(times[1] - times[0], 60)

    def test_stuck_async_run_is_only_polled_again(self):
        self.resolve_ok()
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, people_out(
            "Northwind Grocers", "northwind-grocers", [person_row("Maren Holt", "Data Protection Officer", "maren-holt-11")])))
        prof = profile("Maren", "Holt", "maren-holt-11", "DPO at Northwind Grocers")
        timeout = CFG["tools"]["apify_full_co"]["timeout_s"]
        polls_needed = int(timeout / CFG["poll_interval_s"]) + 5     # more polls than fit in the tool timeout
        self.fake.on(APIFY, BY_NAME, async_apify(self.fake, lambda body: [prof], polls_before_done=polls_needed))
        state = self.run_engine([ROW_A], cap=1.0)
        apify_posts = self.fake.keys_for(APIFY, BY_NAME)
        self.assertEqual(apify_posts, [K("c0001.d1.3a")])          # one POST only: the retry polls the runId
        outcomes = [(l["task_id"], l["outcome"]) for l in self.outcomes() if l["step"] == 3]
        self.assertEqual(outcomes, [("c0001.d1.3a", "stuck"), ("c0001.d1.3a", "ok")])
        self.assertEqual(self.lines("requests.jsonl")[-1]["poll_only_run_id"], self.fake.gets[0]["run_id"])
        self.assertEqual(state["companies"][0]["dms"][0]["step3"], "ok")
        self.assertEqual(state["spent"], 8000)                       # charged once, by the receipt
        self.assertEqual(state["carried"], 0)

    def test_5xx_retries_once_after_60s_with_new_key_then_next_tool(self):
        def route(payload, key):
            if "domain" in payload["input"]["body"]:
                return error(503, "SERVICE_UNAVAILABLE")
            return ok(self.fake, OB, RESOLVE, NOT_FOUND)

        self.fake.on(OB, RESOLVE, route)
        self.run_engine([ROW_A], cap=0.0)
        self.assertEqual(self.fake.keys_for(OB, RESOLVE), [K("c0001.1a"), K("c0001.1a", 2), K("c0001.1b")])
        self.assertGreaterEqual(self.fake.posts[1]["t"] - self.fake.posts[0]["t"], 60)

    def test_400_moves_to_next_tool_at_once(self):
        def route(payload, key):
            if "domain" in payload["input"]["body"]:
                return error(400, "MAX_COST_EXCEEDED")
            return ok(self.fake, OB, RESOLVE, NOT_FOUND)

        self.fake.on(OB, RESOLVE, route)
        self.run_engine([ROW_A], cap=0.0)
        self.assertEqual(self.fake.keys_for(OB, RESOLVE), [K("c0001.1a"), K("c0001.1b")])
        self.assertEqual(self.fake.posts[1]["t"], self.fake.posts[0]["t"])


class RateLimitTests(EngineCase):
    def test_429_retry_after_30_pauses_tool_90s(self):
        n = {"calls": 0}

        def route(payload, key):
            n["calls"] += 1
            if n["calls"] == 1:
                return error(429, "RATE_LIMITED", {"Retry-After": "30"})
            return ok(self.fake, OB, RESOLVE, resolve_out("Northwind Grocers", "northwindgrocers.co.uk",
                                                          "northwind-grocers"))

        self.fake.on(OB, RESOLVE, route)
        t0 = self.clock.now()
        state = self.run_engine([ROW_A], cap=0.0)
        self.assertEqual(state["paused_until"]["outbound.dev__companies-resolve"], t0 + 90)
        posts = self.fake.posts
        # the task stays on the tool. A gateway 429 stored nothing under the key: the SAME key is sent again
        self.assertEqual([p["key"] for p in posts], [K("c0001.1a"), K("c0001.1a")])
        self.assertGreaterEqual(posts[1]["t"] - posts[0]["t"], 90)
        self.assertLess(posts[1]["t"] - posts[0]["t"], 90 + 2 * CFG["idle_poll_s"])
        self.assertEqual(self.lines("replies.jsonl")[0]["retry_after_header"], "30")
        self.assertEqual(state["spent"], 0)
        self.assertFalse(os.path.exists(self.path("needs_decision.json")))

    def test_429_without_number_pauses_120s(self):
        n = {"calls": 0}

        def route(payload, key):
            n["calls"] += 1
            return error(429, "RATE_LIMITED") if n["calls"] == 1 else ok(self.fake, OB, RESOLVE, NOT_FOUND)

        self.fake.on(OB, RESOLVE, route)
        t0 = self.clock.now()
        state = self.run_engine([ROW_A], cap=0.0)
        self.assertEqual(state["paused_until"]["outbound.dev__companies-resolve"], t0 + 120)

    def test_429_retry_after_600_needs_decision_and_other_tools_keep_going(self):
        self.fake.on(OB, RESOLVE, lambda p, k: error(429, "RATE_LIMITED", {"Retry-After": "600"}))
        self.fake.on("mrscraper", "/serp/google", lambda p, k: ok(self.fake, "mrscraper", "/serp/google", {
            "organic": [{"link": "https://uk.linkedin.com/company/northwind-grocers", "title": "Northwind Grocers",
                         "description": "Synthetic", "rank": 1}]}, micro=1000))
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, people_out(
            "Northwind Grocers", "northwind-grocers", []), micro=0))
        state = self.run_engine([ROW_A, ROW_B], cap=1.0, minutes=10)
        with open(self.path("needs_decision.json"), encoding="utf-8") as f:
            need = json.load(f)
        self.assertEqual(need["tool"], "outbound.dev__companies-resolve")
        self.assertEqual(need["retry_after"], 600)
        self.assertIn("time", need)
        self.assertEqual(need["queued_tasks"], 2)
        self.assertTrue(any(l.startswith("NEEDS_DECISION") for l in self.out))
        # the paused tool got no more calls; the other tools kept going (1c, then step 2)
        self.assertEqual(len(self.fake.keys_for(OB, RESOLVE)), 2)
        self.assertEqual(len(self.fake.keys_for("mrscraper", "/serp/google")), 2)
        self.assertGreaterEqual(len(self.fake.keys_for(OB, PEOPLE)), 3)
        self.assertEqual(state["companies"][0]["linkedin_source"], "mrscraper")
        self.assertIn("outbound.dev__companies-resolve", state["blocked"])

    def test_decision_skip_treats_tool_as_failed(self):
        self.fake.on(OB, RESOLVE, lambda p, k: ok(self.fake, OB, RESOLVE, NOT_FOUND))
        self.fake.on("mrscraper", "/serp/google", lambda p, k: error(429, "RATE_LIMITED", {"Retry-After": "900"}))
        done = {}

        def decide():
            if os.path.exists(self.path("needs_decision.json")) and not done:
                done["yes"] = True
                with open(os.path.join(self.runs_dir, "t1", "decisions", "mrscraper__serp-google.json"), "w") as f:
                    json.dump({"action": "skip"}, f)

        self.clock.on_sleep = decide
        state = self.run_engine([ROW_A], cap=1.0, minutes=30)
        self.assertEqual(len(self.fake.keys_for("mrscraper", "/serp/google")), 1)   # never called again
        self.assertEqual(state["skipped"], {"mrscraper__serp-google"})
        self.assertEqual(state["companies"][0]["step1"], "failed")
        self.assertEqual(state["companies"][0]["step2"], "failed")  # the item still went on

    def test_auth_header_only_when_key_is_set(self):
        self.resolve_ok()
        os.environ["MONID_API_KEY"] = "synthetic-key"
        try:
            self.run_engine([ROW_A], cap=0.0)
        finally:
            del os.environ["MONID_API_KEY"]
        self.assertEqual(self.fake.posts[0]["headers"]["Authorization"], "Bearer synthetic-key")

    def test_decision_resume(self):
        n = {"calls": 0}

        def route(payload, key):
            n["calls"] += 1
            if n["calls"] == 1:
                return error(429, "RATE_LIMITED", {"Retry-After": "900"})
            return ok(self.fake, "mrscraper", "/serp/google", {"organic": []}, micro=1000)

        # only the last tool of step 1 is rate limited, so the task has no next tool and waits for the decision
        self.fake.on(OB, RESOLVE, lambda p, k: ok(self.fake, OB, RESOLVE, NOT_FOUND))
        self.fake.on("mrscraper", "/serp/google", route)
        decision = os.path.join(self.runs_dir, "t1", "decisions", "mrscraper__serp-google.json")

        def decide():
            if os.path.exists(self.path("needs_decision.json")) and not n.get("decided"):
                n["decided"] = True
                with open(decision, "w") as f:
                    json.dump({"action": "resume"}, f)

        self.clock.on_sleep = decide
        state = self.run_engine([ROW_A], cap=1.0, minutes=30)
        self.assertEqual(self.fake.keys_for("mrscraper", "/serp/google"), [K("c0001.1c"), K("c0001.1c")])
        self.assertEqual(state["blocked"], {})
        self.assertEqual(state["companies"][0]["step1"], "failed")
        self.assertEqual(state["companies"][0]["step2"], "failed")  # went on to step 2 by domain

    def test_wallet_402_pauses_all_calls_until_resume(self):
        n = {"calls": 0}

        def people(payload, key):
            n["calls"] += 1
            if n["calls"] == 1:
                return error(402, "WALLET_INSUFFICIENT_FUNDS")
            return ok(self.fake, OB, PEOPLE, people_out("Northwind Grocers", "northwind-grocers", []))

        self.resolve_ok()
        self.fake.on(OB, PEOPLE, people)

        def decide():
            if os.path.exists(self.path("needs_decision.json")) and not n.get("decided"):
                n["decided"] = True
                n["posts_when_paused"] = len(self.fake.posts)
                n["t_paused"] = self.clock.now()
                with open(os.path.join(self.runs_dir, "t1", "decisions", "wallet.json"), "w") as f:
                    json.dump({"action": "resume"}, f)

        self.clock.on_sleep = decide
        state = self.run_engine([ROW_A], cap=5.0, minutes=30)
        with open(self.path("needs_decision.json"), encoding="utf-8") as f:
            self.assertEqual(json.load(f)["tool"], "wallet")
        self.assertEqual(n["posts_when_paused"], 2)                  # resolve + the 402; nothing sent while paused
        self.assertGreater(len(self.fake.posts), 2)                  # resumed after the decision
        self.assertNotIn("wallet", state["blocked"])
        self.assertEqual(self.fake.keys_for(OB, PEOPLE)[:2], [K("c0001.2a.t1"), K("c0001.2a.t1")])   # a 402 stored nothing: same key


class BellTests(EngineCase):
    def test_time_bell_no_new_batch_but_batch_in_flight_finishes(self):
        def slow(payload, key):
            self.clock.sleep(4000)                                   # the deadline (60 min) passes mid-flight
            return ok(self.fake, OB, RESOLVE, resolve_out("Northwind Grocers", "northwindgrocers.co.uk",
                                                          "northwind-grocers"))

        self.fake.on(OB, RESOLVE, slow)
        self.fake.on(OB, PEOPLE, lambda p, k: self.fail("a new batch started after the bell"))
        state = self.run_engine([ROW_A, ROW_B], cap=5.0, minutes=60)
        replies = self.outcomes()
        self.assertEqual([r["outcome"] for r in replies], ["ok", "ok"])   # the batch in flight finished
        self.assertEqual(state["batch_no"], 1)
        header, rows = self.table("buyers_final.csv")
        self.assertEqual(header, ["eng_run_id"] + HEADER + ENGINE_COLUMNS)
        self.assertEqual(len(rows), 2)
        self.assertIn("not finished", rows[0]["eng_notes"])
        with open(self.path("summary.json")) as f:
            self.assertEqual(json.load(f)["end_reason"], "time bell")

    def test_stop_signal_flag_behaves_like_the_bell(self):
        stop = threading.Event()

        def route(payload, key):
            stop.set()                                               # what the SIGINT/SIGTERM handler does
            return ok(self.fake, OB, RESOLVE, NOT_FOUND)

        self.fake.on(OB, RESOLVE, route)
        state = self.run_engine([ROW_A, ROW_B], cap=5.0, stop=stop)
        self.assertEqual(state["batch_no"], 1)
        self.assertEqual(len(self.outcomes()), 2)
        self.assertTrue(os.path.isfile(self.path("warm_paths.csv")))


# ------------------------------------------------------------------ end to end

class EndToEndTests(EngineCase):
    """Two fake companies through all four steps."""

    def world(self):
        fake = self.fake

        def resolve(payload, key):
            body = payload["input"]["body"]
            if body.get("domain") == "northwindgrocers.co.uk":
                return ok(fake, OB, RESOLVE, resolve_out("Northwind Grocers", "northwindgrocers.co.uk",
                                                         "northwind-grocers"))
            if body.get("domain") == "brightwell.example":       # the wrong company for this domain
                return ok(fake, OB, RESOLVE, resolve_out("Kite & Key Clothing store", "brightwell.example",
                                                         "kite-key-clothing"))
            return ok(fake, OB, RESOLVE, NOT_FOUND)

        def serp(payload, key):
            q = payload["input"]["body"]["query"]
            organic = []
            if q == '"brightwell.example" site:linkedin.com/company':
                organic = [{"link": "https://uk.linkedin.com/company/kite-key-clothing", "title": "Kite & Key"},
                           {"link": "https://uk.linkedin.com/company/brightwell-energy?trk=x",
                            "title": "Brightwell Energy", "description": "Synthetic energy firm", "rank": 2}]
            return ok(fake, "mrscraper", "/serp/google", {"general": {"query": q}, "organic": organic}, micro=1000)

        def people(payload, key):
            body = payload["input"]["body"]
            if body["company"] == {"linkedinUrl": "https://www.linkedin.com/company/northwind-grocers"}:
                rows = [person_row("Maren Holt", "Group Data Protection Officer", "maren-holt-11"),
                        person_row("Orla Venn", "Privacy Analyst", "orla-venn-44"),
                        person_row("Tobias Renn", "Head of Privacy", "tobias-renn-22", levels=["director"]),
                        person_row("Ilse Varga", "Privacy Counsel", "ilse-varga-33")]
                return ok(fake, OB, PEOPLE, people_out("Northwind Grocers", "northwind-grocers", rows), micro=4000)
            return ok(fake, OB, PEOPLE, people_out("Brightwell Energy", "brightwell-energy", []))

        def leads(payload, key):
            body = payload["input"]["body"]
            items = []
            if body.get("currentCompanies") == ["Brightwell Energy plc"] and body["query"] == CFG["leads_queries"]["2"]:
                items = [{"firstName": "Casper", "lastName": "Dunmore", "location": "Bristol, England",
                          "about": "Security leader (synthetic).", "url": "https://www.linkedin.com/in/ACwAAB1cDeFg",
                          "currentPositions": [{"title": "Chief Information Security Officer",
                                                "companyName": "Brightwell Energy"}]}]
            return ok(fake, "anyapi", "/linkedin.search_leads", {"data": {"items": items, "page": 1}}, micro=59980)

        profiles = {
            ("Tobias", "Renn"): profile(
                "Tobias", "Renn", "tobias-renn-22", "Head of Privacy at Northwind Grocers",
                givenRecommendations=[{"givenTo": "Petra Lind", "givenAt": "October 14, 2019",
                                       "givenToLink": "https://www.linkedin.com/in/petra-lind",
                                       "givenToHeadline": "Strategy Leader at Fennel & Rye",
                                       "description": "Petra worked for me for two years on a hard programme."}],
                receivedRecommendations=[{"givenBy": "Orla Venn", "givenAt": "May 2, 2020",
                                          "givenByHeadline": "Privacy Analyst at Northwind Grocers",
                                          "description": "Tobias is a careful manager."}],
                publications=[{"title": "Consent at scale", "publishedAt": "2021",
                               "publisher": "Journal of Synthetic Data", "description": "A paper.",
                               "link": "https://example.test/paper",
                               "authors": [{"name": "Tobias Renn"}, {"name": "Quentin Marsh"}]}]),
            ("Maren", "Holt"): profile(
                "Maren", "Holt", "maren-holt-11", "Group DPO at Northwind Grocers",
                honorsAndAwards=[{"title": "Privacy Team of the Year", "issuedBy": "UK Data Awards",
                                  "issuedAt": "2022", "recipients": ["Maren Holt", "Edda Stone"]}]),
            ("Ilse", "Varga"): profile("Ilse", "Varga", "ilse-varga-33", "Privacy Counsel at Northwind Grocers"),
            ("Casper", "Dunmore"): profile(
                "Casper", "Dunmore", "casper-dunmore-9", "CISO at Brightwell Energy",
                projects=[{"title": "Zero trust rollout", "description": "Synthetic project.",
                           "members": ["Casper Dunmore", "Hale Ibsen"]}]),
            ("Quentin", "Marsh"): {"firstName": "Quentin", "lastName": "Marsh", "headline": "Researcher",
                                   "linkedinUrl": "https://www.linkedin.com/in/quentin-marsh-7"},
        }

        def apify_lookup(body):
            who = (body["firstName"], body["lastName"])
            if who == ("Ilse", "Varga") and "currentCompanies" in body:
                return []                                         # 3a finds nobody: 3b must be tried
            if body["profileScraperMode"] == "Short" and who != ("Quentin", "Marsh"):
                return []
            return [profiles[who]] if who in profiles else []

        def litescrape(payload, key):
            url = payload["input"]["body"]["url"]
            content = "No results."
            if "Hale+Ibsen" in url:
                content = ("1. [Hale Ibsen - Security Architect - Brightwell Energy | LinkedIn]"
                           "(https://uk.linkedin.com/in/hale-ibsen-5?trk=public)\n")
            return ok(fake, "litescrape", "/web/fetch", {"url": url, "title": "search", "content": content},
                      micro=150)

        fake.on(OB, RESOLVE, resolve)
        fake.on("mrscraper", "/serp/google", serp)
        fake.on(OB, PEOPLE, people)
        fake.on("anyapi", "/linkedin.search_leads", leads)
        fake.on(APIFY, BY_NAME, async_apify(fake, apify_lookup))
        fake.on("litescrape", "/web/fetch", litescrape)
        fake.on("dataforseo", "/onpage/content-parsing", lambda p, k: ok(
            fake, "dataforseo", "/onpage/content-parsing", {"items": [{"page_as_markdown": "nothing here"}]},
            micro=150))
        # everyinfra has no route: the fake answers 404, "the tool can't give this output"

    def test_two_companies_end_to_end(self):
        self.world()
        state = self.run_engine([ROW_A, ROW_B], cap=5.0)

        header, buyers = self.table("buyers_final.csv")
        # user change A: run_id, then EVERY input column with its original header, then the engine's columns
        self.assertEqual(header, [
            "eng_run_id", "Account", "Domain", "Industry", "UK HQ city", "Employees", "OneTrust user (Y/N + evidence)",
            "Top intent topics & scores (dates)", "Other triggers", "Intent tier", "ZoomInfo company ID",
            "Already in DPG prospecting files?", "eng_company_linkedin_url",
            "eng_company_linkedin_source", "dm_rank", "dm_tier", "dm_tier_name", "dm_title_family", "dm_full_name",
            "dm_first_name", "dm_last_name", "dm_title", "dm_linkedin_url", "dm_location", "dm_headline",
            "dm_summary", "dm_found_by", "dm_profile_found_by", "dm_warm_path_count", "eng_notes"])
        for b in buyers:                                   # carried through unchanged (even the odd spaces)
            src = ROW_A if b["Account"] == ROW_A["Account"] else ROW_B
            self.assertEqual({k: b[k] for k in HEADER}, src)
        self.assertEqual([(b["Account"], b["dm_rank"], b["dm_full_name"], b["dm_title_family"]) for b in buyers], [
            ("Northwind Grocers Ltd", "1", "Tobias Renn", "Head of Privacy"),
            ("Northwind Grocers Ltd", "2", "Maren Holt", "Data Protection Officer"),
            ("Northwind Grocers Ltd", "3", "Ilse Varga", "Privacy Counsel"),
            ("Brightwell Energy plc", "1", "Casper Dunmore", "CISO")])
        a, b = buyers[0], buyers[3]
        self.assertEqual((a["eng_company_linkedin_url"], a["eng_company_linkedin_source"]),
                         ("https://www.linkedin.com/company/northwind-grocers", "ob_resolve_domain"))
        self.assertEqual((a["dm_tier"], a["dm_tier_name"], a["dm_found_by"], a["dm_profile_found_by"]),
                         ("1", "Primary", "ob_people", "apify_full_co"))
        self.assertEqual(a["dm_linkedin_url"], "https://www.linkedin.com/in/tobias-renn-22")
        self.assertEqual(a["dm_headline"], "Head of Privacy at Northwind Grocers")
        self.assertEqual([x["dm_warm_path_count"] for x in buyers], ["3", "1", "0", "1"])
        self.assertEqual(buyers[2]["dm_profile_found_by"], "apify_full_name")       # found by 3b
        self.assertEqual((b["eng_company_linkedin_url"], b["eng_company_linkedin_source"]),
                         ("https://www.linkedin.com/company/brightwell-energy", "mrscraper"))
        self.assertEqual((b["dm_tier"], b["dm_tier_name"], b["dm_found_by"]), ("2", "Technical", "anyapi_leads"))
        self.assertEqual(b["dm_linkedin_url"], "https://www.linkedin.com/in/casper-dunmore-9")  # member-id resolved

        header, warm = self.table("warm_paths.csv")
        self.assertEqual(header, [
            "run_id", "company_name", "company_linkedin_url", "dm_rank", "dm_full_name", "dm_title",
            "dm_linkedin_url", "relationship_type", "relationship", "connection_full_name", "connection_headline",
            "connection_linkedin_url", "connection_linkedin_source", "item_section", "item_title", "item_date",
            "item_publisher_or_issuer", "item_description", "item_url", "item_extra", "evidence"])
        got = {w["connection_full_name"]: w for w in warm}
        self.assertEqual(set(got), {"Petra Lind", "Orla Venn", "Quentin Marsh", "Edda Stone", "Hale Ibsen"})
        self.assertEqual((got["Petra Lind"]["connection_linkedin_source"], got["Petra Lind"]["connection_linkedin_url"]),
                         ("profile_link", "https://www.linkedin.com/in/petra-lind"))
        self.assertEqual(got["Petra Lind"]["relationship"], "Tobias Renn wrote a recommendation for Petra Lind")
        self.assertEqual(got["Petra Lind"]["item_description"],
                         "Petra worked for me for two years on a hard programme.")
        # step 4-raw: Orla is in the outbound people reply, so her URL comes from the raw index, with no call
        self.assertEqual((got["Orla Venn"]["connection_linkedin_source"], got["Orla Venn"]["connection_linkedin_url"]),
                         ("raw_reply", "https://www.linkedin.com/in/orla-venn-44"))
        self.assertEqual((got["Quentin Marsh"]["connection_linkedin_source"],
                          got["Quentin Marsh"]["connection_linkedin_url"]),
                         ("apify", "https://www.linkedin.com/in/quentin-marsh-7"))
        self.assertEqual((got["Quentin Marsh"]["relationship_type"], got["Quentin Marsh"]["item_title"],
                          got["Quentin Marsh"]["item_publisher_or_issuer"]),
                         ("publication_coauthor", "Consent at scale", "Journal of Synthetic Data"))
        self.assertEqual((got["Hale Ibsen"]["connection_linkedin_source"], got["Hale Ibsen"]["connection_linkedin_url"]),
                         ("litescrape", "https://www.linkedin.com/in/hale-ibsen-5"))
        self.assertEqual((got["Edda Stone"]["connection_linkedin_source"], got["Edda Stone"]["connection_linkedin_url"]),
                         ("unresolved", ""))
        self.assertEqual(got["Edda Stone"]["relationship_type"], "award_co_recipient")

        # evidence points at the raw reply line the profile came from
        replies = self.outcomes()
        run_id, ref = got["Petra Lind"]["evidence"].split("/replies.jsonl:")
        src = self.lines("replies.jsonl")[int(ref) - 1]
        self.assertEqual((run_id, src["task_id"], src["kind"]), ("t1", "c0001.d1.3a", "poll"))
        self.assertEqual(json.loads(src["response"])["output"][0]["givenRecommendations"][0]["givenTo"], "Petra Lind")

        # exact request bodies (spot checks against the spec)
        by_task = {r["task_id"]: r for r in self.lines("requests.jsonl")}
        self.assertEqual(by_task["c0001.2a.t1"]["input"], {"body": {
            "company": {"linkedinUrl": "https://www.linkedin.com/company/northwind-grocers"},
            "filters": {"keywords": ["privacy", "data protection", "dpo", "data protection officer"]}, "limit": 25}})
        self.assertNotIn("c0001.2a.t2", by_task)          # 3 tier-1 candidates: tiers 2 and 3 are not searched
        self.assertEqual(by_task["c0002.2a.t2"]["input"]["body"]["filters"]["job_title_levels"],
                         ["cxo", "vp", "director", "manager", "owner", "partner"])
        self.assertEqual(by_task["c0002.1c"]["input"], {"body": {
            "query": '"brightwell.example" site:linkedin.com/company', "region": "gb", "language": "en"}})
        self.assertEqual(by_task["c0002.2b.t1"]["input"], {"body": {
            "query": 'privacy OR "data protection" OR DPO', "currentCompanies": ["Brightwell Energy plc"],
            "max_cost_usd": 0.06}})
        self.assertEqual(by_task["c0001.d1.3a"]["input"], {"body": {
            "profileScraperMode": "Full", "firstName": "Tobias", "lastName": "Renn",
            "currentCompanies": ["https://www.linkedin.com/company/northwind-grocers"], "strictSearch": True,
            "maxItems": 3}})
        self.assertEqual(by_task["c0001.d3.3b"]["input"], {"body": {
            "profileScraperMode": "Full", "firstName": "Ilse", "lastName": "Varga", "strictSearch": True,
            "maxItems": 5}})
        quentin = [t for t, r in by_task.items() if r["stage"] == "4a" and r["input"]["body"]["firstName"] == "Quentin"]
        self.assertEqual(by_task[quentin[0]]["input"], {"body": {
            "profileScraperMode": "Short", "firstName": "Quentin", "lastName": "Marsh", "strictSearch": True,
            "maxItems": 3}})
        fetches = [r["input"] for r in by_task.values() if r["stage"] == "4b"]
        self.assertIn({"body": {"url": "https://html.duckduckgo.com/html/?q=%22Hale+Ibsen%22+Brightwell+Energy+plc"
                                       "+site%3Alinkedin.com%2Fin"}, "queryParams": {"timeout": 50}}, fetches)
        edda = sorted(r["stage"] for r in by_task.values() if r["step"] == 4 and "Edda" in json.dumps(r["input"]))
        self.assertEqual(edda, ["4a", "4b", "4c", "4d", "4f"])   # 4e: "edda-stone" has no "Edda" in its input
        self.assertTrue(any(r["stage"] == "4e" and r["input"] == {"body": {"username": "edda-stone"}}
                            for r in by_task.values()))
        self.assertFalse(any("Orla" in json.dumps(r["input"]) for r in by_task.values()))   # no call for Orla

        # every POST carried the idempotency key, the tag and maxCost = hold
        for p in self.fake.posts:
            self.assertRegex(p["key"], r"^t1:[cp]\d+(\.d\d)?\.\d[a-z](\.t\d)?:\d+$")
            self.assertEqual(p["payload"]["tag"], "t1")
            self.assertIn("maxCost", p["payload"])
            self.assertNotIn("Authorization", p["headers"])        # no MONID_API_KEY in the test environment
        self.assertEqual(len(self.fake.posts), len(self.lines("requests.jsonl")))
        self.assertEqual(len(self.fake.posts), len(replies))

        # money: receipts settle the ledger; billing (micro-dollars) and apify cost.value both read
        with open(self.path("ledger.csv"), newline="") as f:
            ledger = list(csv.DictReader(f))
        self.assertEqual(len(ledger), len(replies))
        self.assertEqual(round(sum(float(r["cost_usd"]) for r in ledger) * 1e6), state["spent"])
        apify_ok = [r for r in ledger if r["tool"] == "apify_full_co" and r["outcome"] == "ok"]
        self.assertEqual({r["cost_source"] for r in apify_ok}, {"cost"})
        self.assertLessEqual(state["spent"], engine.to_micro(5.0))

        for name in ("status.json", "summary.json"):
            self.assertTrue(os.path.isfile(self.path(name)))
        with open(self.path("summary.json")) as f:
            summary = json.load(f)
        self.assertEqual((summary["end_reason"], summary["open_jobs"], summary["buyer_rows"],
                          summary["warm_path_rows"]), ("done", 0, 4, 5))
        self.assertEqual(summary["steps"]["1"], {"ok": 2})
        self.assertEqual(summary["steps"]["3"], {"ok": 4})
        self.assertEqual(summary["steps"]["4"], {"failed": 1, "ok": 3})
        self.assertTrue(any(l.startswith("batch 1 calls=2 ") for l in self.out))
        # user change B: elapsed time only; nothing about time left
        self.assertIn("elapsed_s", summary)
        self.assertFalse([k for k in summary if "left" in k or "eta" in k.lower()])
        self.assertTrue(all("elapsed=" in l and "left=" not in l for l in self.out if l.startswith("batch ")))
        self.assertEqual((summary["carried_holds_usd"], summary["carried_holds"]), (0.0, 0))

    def test_async_202_poll_completed(self):
        self.world()
        self.run_engine([ROW_A], cap=5.0)
        line = [l for l in self.outcomes() if l["task_id"] == "c0001.d1.3a"][0]
        self.assertEqual((line["http_status"], line["outcome"]), (200, "ok"))
        self.assertEqual(line["response"]["status"], "COMPLETED")
        self.assertIsInstance(line["response"]["output"], list)
        run_id = line["monid_run_id"]
        polls = [g for g in self.fake.gets if g["run_id"] == run_id]
        self.assertEqual(len(polls), 2)                              # RUNNING, then COMPLETED
        self.assertGreaterEqual(polls[1]["t"] - polls[0]["t"], CFG["poll_interval_s"])   # other threads share the fake clock
        self.assertEqual(len([k for k in self.fake.keys_for(APIFY, BY_NAME) if k == K("c0001.d1.3a")]), 1)
        self.assertEqual(CFG["poll_interval_s"], 10)
        # the initial 202 body and every poll are raw lines of kind "poll"
        raw = [l for l in self.lines("replies.jsonl") if l["task_id"] == "c0001.d1.3a"]
        self.assertEqual([(l["kind"], l.get("http_status")) for l in raw],
                         [("poll", 202), ("poll", 200), ("poll", 200), ("outcome", 200)])
        self.assertEqual(json.loads(raw[0]["response"])["status"], "READY")

    def test_poll_429_waits_and_keeps_polling(self):
        self.resolve_ok()
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, people_out(
            "Northwind Grocers", "northwind-grocers", [person_row("Maren Holt", "Data Protection Officer", "maren-holt-11")])))
        prof = profile("Maren", "Holt", "maren-holt-11", "DPO")

        def route(payload, key):
            run_id = self.fake.new_id()
            self.fake.runs[run_id] = [(429, {"Retry-After": "20"}, {"code": 429, "errorCode": "RATE_LIMITED"}),
                                      (200, {}, apify_final(run_id, payload["input"]["body"], [prof]))]
            return 202, {}, accepted(run_id)

        self.fake.on(APIFY, BY_NAME, route)
        state = self.run_engine([ROW_A], cap=1.0)
        self.assertEqual(len(self.fake.keys_for(APIFY, BY_NAME)), 1)   # no new POST, no new charge
        self.assertEqual(self.fake.gets[1]["t"] - self.fake.gets[0]["t"], 20)
        self.assertEqual(state["paused_until"], {})                    # a poll 429 does not pause the tool
        self.assertEqual(state["spent"], 8000)

    def test_company_without_dm_still_gets_a_row(self):
        self.fake.on(OB, RESOLVE, lambda p, k: ok(self.fake, OB, RESOLVE, NOT_FOUND))
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, {"status": "not_found", "data": []}))
        state = self.run_engine([ROW_B], cap=5.0)
        _, rows = self.table("buyers_final.csv")
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]["Account"], rows[0]["dm_full_name"], rows[0]["dm_rank"]),
                         ("Brightwell Energy plc", "", ""))
        self.assertIn("no decision maker found", rows[0]["eng_notes"])
        self.assertIn("step 1 failed", rows[0]["eng_notes"])
        # step 1 failed: step 2 used the domain and the name
        people_posts = [p for p in self.fake.posts if p["payload"]["endpoint"] == PEOPLE]
        self.assertEqual(people_posts[0]["payload"]["input"]["body"]["company"],
                         {"domain": "brightwell.example", "name": "Brightwell Energy plc"})
        self.assertEqual(len(people_posts), 3)                          # one call per tier
        self.assertEqual(len(self.fake.keys_for("anyapi", "/linkedin.search_leads")), 3)   # then the 2b fallback
        self.assertEqual(state["companies"][0]["step2"], "failed")


class RawIndexTests(EngineCase):
    def state(self):
        return {"people_index": {}}

    def test_index_and_single_match(self):
        st = self.state()
        engine.index_people(st, run_body(self.fake, OB, PEOPLE, people_out("X", "x", [
            person_row("Orla Venn", "Privacy Analyst", "orla-venn-44")])))
        engine.index_people(st, {"output": {"organic": [
            {"link": "https://uk.linkedin.com/in/hale-ibsen-5", "title": "Hale Ibsen - Security Architect | LinkedIn"}]}})
        engine.index_people(st, {"output": [{"firstName": "Quentin", "lastName": "Marsh",
                                             "linkedinUrl": "https://www.linkedin.com/in/quentin-marsh-7"}]})
        person = lambda name, headline="": {"name": name, "headline": headline, "item_context": ""}
        self.assertEqual(engine.resolve_from_raw(st, person("Orla Venn")), "https://www.linkedin.com/in/orla-venn-44")
        self.assertEqual(engine.resolve_from_raw(st, person("hale ibsen")), "https://www.linkedin.com/in/hale-ibsen-5")
        self.assertEqual(engine.resolve_from_raw(st, person("Quentin Marsh")),
                         "https://www.linkedin.com/in/quentin-marsh-7")
        self.assertEqual(engine.resolve_from_raw(st, person("Nobody Here")), "")

    def test_several_urls_need_a_shared_context_token(self):
        st = self.state()
        engine.index_people(st, [
            {"full_name": "Sam Carter", "linkedin_url": "linkedin.com/in/sam-carter-1", "job_title": "Baker at Ovenly"},
            {"full_name": "Sam Carter", "linkedin_url": "linkedin.com/in/sam-carter-2",
             "job_title": "Privacy Counsel at Brightwell"}])
        person = {"name": "Sam Carter", "headline": "Counsel, Brightwell Energy", "item_context": ""}
        self.assertEqual(engine.resolve_from_raw(st, person), "https://www.linkedin.com/in/sam-carter-2")
        person = {"name": "Sam Carter", "headline": "", "item_context": ""}
        self.assertEqual(engine.resolve_from_raw(st, person), "")       # still unresolved


class ProfileMatchTests(unittest.TestCase):
    def dm(self, url):
        return {"linkedin_url": url, "first_name": "Casper", "last_name": "Dunmore"}

    def test_slug_or_public_identifier_decides(self):
        results = [profile("Casper", "Dunmore", "casper-dunmore-1", "x"), profile("Casper", "Dunmore", "casper-dunmore-9", "y")]
        hit = engine.match_dm_result(self.dm("https://www.linkedin.com/in/Casper-Dunmore-9/"), results)
        self.assertEqual(hit["publicIdentifier"], "casper-dunmore-9")
        only_id = [{"publicIdentifier": "casper-dunmore-9", "firstName": "C", "lastName": "D"}]
        self.assertIsNotNone(engine.match_dm_result(self.dm("linkedin.com/in/casper-dunmore-9"), only_id))
        self.assertIsNone(engine.match_dm_result(self.dm("linkedin.com/in/someone-else"), results))
        self.assertIsNone(engine.match_dm_result(self.dm(""), results))

    def test_member_id_url_needs_exactly_one_name_match(self):
        one = [profile("Casper", "Dunmore", "casper-dunmore-9", "x"), profile("Other", "Person", "other-1", "y")]
        two = [profile("Casper", "Dunmore", "casper-dunmore-9", "x"), profile("casper", "DUNMORE", "casper-dunmore-2", "y")]
        dm = self.dm("https://www.linkedin.com/in/ACwAAB1cDeFg")
        self.assertEqual(engine.match_dm_result(dm, one)["publicIdentifier"], "casper-dunmore-9")
        self.assertIsNone(engine.match_dm_result(dm, two))


# ------------------------------------------------------------------ code lock, config, hook

class LockAndConfigTests(unittest.TestCase):
    def test_config_values_from_spec(self):
        self.assertEqual(CFG["max_in_flight"], 600)
        holds = {name: t["hold"] for name, t in CFG["tools"].items()}
        self.assertEqual(holds, {"ob_resolve": 0.0, "ob_people": 0.025, "apify_full_co": 0.024,
                                 "apify_full_name": 0.04, "apify_short": 0.024, "litescrape": 0.00015,
                                 "anyapi_leads": 0.06, "anyapi_profile": 0.0015, "mrscraper": 0.001,
                                 "everyinfra": 0.005, "dataforseo": 0.00015})
        timeouts = {name: t["timeout_s"] for name, t in CFG["tools"].items()}
        self.assertEqual(timeouts, {"ob_resolve": 30, "ob_people": 30, "mrscraper": 90, "litescrape": 60,
                                    "dataforseo": 60, "anyapi_leads": 120, "anyapi_profile": 60, "everyinfra": 90,
                                    "apify_full_co": 330, "apify_full_name": 330, "apify_short": 330})
        self.assertEqual(CFG["batch_step_order"], [4, 3, 2, 1])
        self.assertEqual(len(CFG["title_families"]), 15)
        self.assertEqual(set(engine.BUILDERS), {s["id"] for chain in CFG["steps"].values() for s in chain})
        self.assertEqual(set(engine.HANDLERS), set(engine.BUILDERS))

    def test_run_refuses_without_matching_approved_hash(self):
        with tempfile.TemporaryDirectory() as d:
            approved = os.path.join(d, "APPROVED")
            self.assertFalse(engine.is_approved(approved))               # no file
            with open(approved, "w") as f:
                f.write("0" * 64 + "\n")
            self.assertFalse(engine.is_approved(approved))               # wrong hash
            with open(approved, "w") as f:
                f.write(engine.code_hash() + "\n")
            self.assertTrue(engine.is_approved(approved))

    def test_lock_refuses_live_pid_and_replaces_dead_one(self):
        with tempfile.TemporaryDirectory() as d:
            lock = os.path.join(d, "engine.lock")
            self.assertTrue(engine.acquire_lock("r1", lock))
            with open(lock) as f:
                held = json.load(f)
            self.assertEqual((held["pid"], held["run_id"]), (os.getpid(), "r1"))
            self.assertIn("start_time", held)
            self.assertFalse(engine.acquire_lock("r2", lock))            # our own pid is alive
            with open(lock, "w") as f:
                json.dump({"pid": 2 ** 22 + 12345, "run_id": "dead"}, f)
            self.assertTrue(engine.acquire_lock("r3", lock))
            engine.release_lock(lock)
            self.assertFalse(os.path.exists(lock))

    def test_read_companies_csv_tsv_and_xlsx(self):
        with tempfile.TemporaryDirectory() as d:
            for name, sep in (("a.csv", ","), ("a.tsv", "\t")):
                path = os.path.join(d, name)
                with open(path, "w", newline="") as f:
                    w = csv.writer(f, delimiter=sep)
                    w.writerow(HEADER)
                    w.writerow([ROW_A[h] for h in HEADER])
                    w.writerow([ROW_B[h] for h in HEADER][:-1])          # a short row, like the real file
                self.assertEqual(engine.read_companies(path), [ROW_A, ROW_B])   # every column, values unchanged
                self.assertEqual(engine.read_companies(path, limit=1), [ROW_A])
            old = os.path.join(d, "old.csv")                               # `Company name` works like `Account`
            with open(old, "w") as f:
                f.write("Company name,Domain,Industry,UK HQ city\nNorthwind Grocers Ltd,northwind.example,Retail,Leeds\n")
            rows = engine.read_companies(old)
            self.assertEqual(engine.make_company(1, rows[0])["name"], "Northwind Grocers Ltd")
            self.assertEqual(engine.make_company(1, ROW_A)["name"], "Northwind Grocers Ltd")
            bad = os.path.join(d, "bad.csv")
            with open(bad, "w") as f:
                f.write("Company,Domain\nx,y\n")
            with self.assertRaises(SystemExit):
                engine.read_companies(bad)
            try:
                import openpyxl
            except ImportError:
                self.skipTest("openpyxl not installed: .xlsx input not available")
            book = openpyxl.Workbook()
            book.active.append(HEADER)
            book.active.append([ROW_A[h] for h in HEADER])
            book.active.append([ROW_B[h] for h in HEADER])
            xlsx = os.path.join(d, "a.xlsx")
            book.save(xlsx)
            got = engine.read_companies(xlsx)
            self.assertEqual([r["Account"] for r in got], [ROW_A["Account"], ROW_B["Account"]])
            self.assertEqual(list(got[0].keys()), HEADER)
            self.assertEqual(got[0]["OneTrust user (Y/N + evidence)"], ROW_A["OneTrust user (Y/N + evidence)"])

    def test_guard_hook_denies_only_while_locked(self):
        src = os.path.join(ROOT, ".claude", "hooks", "guard_engine.py")
        with tempfile.TemporaryDirectory() as d:
            hooks = os.path.join(d, ".claude", "hooks")
            os.makedirs(hooks)
            script = os.path.join(hooks, "guard_engine.py")
            with open(src) as f, open(script, "w") as g:
                g.write(f.read())

            def hook(file_path):
                event = {"hook_event_name": "PreToolUse", "tool_name": "Edit", "tool_input": {"file_path": file_path}}
                p = subprocess.run([sys.executable, script], input=json.dumps(event), capture_output=True, text=True)
                self.assertEqual(p.returncode, 0)
                return p.stdout.strip()

            self.assertEqual(hook(os.path.join(d, "engine.py")), "")     # no lock: allowed
            with open(os.path.join(d, "engine.lock"), "w") as f:
                f.write("{}")
            for name in ("engine.py", "config.json", "APPROVED"):
                decision = json.loads(hook(os.path.join(d, name)))
                self.assertEqual(decision, {"hookSpecificOutput": {
                    "hookEventName": "PreToolUse", "permissionDecision": "deny",
                    "permissionDecisionReason": "engine is running; edits need user approval"}})
            self.assertEqual(hook(os.path.join(d, "tests", "test_engine.py")), "")
        with open(os.path.join(ROOT, ".claude", "settings.json")) as f:
            settings = json.load(f)
        entry = settings["hooks"]["PreToolUse"][0]
        self.assertEqual(entry["matcher"], "Edit|Write|NotebookEdit")
        self.assertIn("guard_engine.py", entry["hooks"][0]["command"])


# ------------------------------------------------------------------ fix round 1

class ReplayTests(EngineCase):
    """The fake replays by idempotency key like Monid: a retry that must get a fresh answer needs a NEW key."""

    def test_provider_429_run_body_is_retried_with_a_new_key(self):
        n = {"calls": 0}

        def route(payload, key):
            n["calls"] += 1
            if n["calls"] == 1:                                  # HTTP 429 + the COMPLETED run body, no receipt
                body = run_body(self.fake, OB, RESOLVE, {"retryAfterSeconds": 30}, provider_http=429)
                del body["billing"]
                return 429, {}, body
            return ok(self.fake, OB, RESOLVE, resolve_out("Northwind Grocers", "northwindgrocers.co.uk",
                                                          "northwind-grocers"))

        self.fake.on(OB, RESOLVE, route)
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, {"status": "not_found"}))
        state = self.run_engine([ROW_A], cap=1.0, minutes=30)
        self.assertEqual(self.fake.keys_for(OB, RESOLVE), [K("c0001.1a"), K("c0001.1a", 2)])
        self.assertEqual(n["calls"], 2)                          # with the same key Monid would replay the 429
        self.assertEqual(state["companies"][0]["step1"], "ok")   # the item moved on
        self.assertGreaterEqual(self.fake.posts[1]["t"] - self.fake.posts[0]["t"], 90)
        with open(self.path("ledger.csv"), newline="") as f:
            first = list(csv.DictReader(f))[0]
        self.assertEqual((first["outcome"], first["cost_usd"], first["cost_source"]),
                         ("rate_limited", "0.000000", "no_charge"))

    def test_rate_limited_people_reply_is_never_booked_at_the_hold(self):
        n = {"calls": 0}

        def people(payload, key):
            n["calls"] += 1
            if n["calls"] <= 3:
                body = run_body(self.fake, OB, PEOPLE, {"retryAfterSeconds": 20}, provider_http=429)
                del body["billing"]
                return 429, {}, body
            return ok(self.fake, OB, PEOPLE, {"status": "not_found"})

        self.resolve_ok()
        self.fake.on(OB, PEOPLE, people)
        state = self.run_engine([ROW_A], cap=1.0, minutes=60)
        self.assertEqual(self.fake.keys_for(OB, PEOPLE)[:4], [K("c0001.2a.t1", a) for a in (1, 2, 3, 4)])
        self.assertEqual(state["spent"], 0)                      # old code: 3 x $0.025 for zero real cost

    def test_200_with_retry_after_seconds_is_rate_limited_and_not_cached(self):
        n = {"calls": 0}

        def people(payload, key):
            n["calls"] += 1
            if n["calls"] == 1:                                  # provider status 200, the output says "wait"
                return ok(self.fake, OB, PEOPLE, {"status": "rate_limited", "retryAfterSeconds": 30})
            return ok(self.fake, OB, PEOPLE, people_out("Northwind Grocers", "northwind-grocers", [
                person_row("Maren Holt", "Data Protection Officer", "")]))

        self.resolve_ok()
        self.fake.on(OB, PEOPLE, people)
        state = self.run_engine([ROW_A], cap=1.0, minutes=30)
        people_outcomes = [o["outcome"] for o in self.outcomes() if o["tool"] == "ob_people"]
        self.assertEqual(people_outcomes[:2], ["rate_limited", "ok"])
        keys = self.fake.keys_for(OB, PEOPLE)
        self.assertEqual(keys[:2], [K("c0001.2a.t1"), K("c0001.2a.t1", 2)])
        self.assertEqual(state["paused_until"]["outbound.dev__companies-people"] - self.fake.posts[1]["t"], 90)
        self.assertEqual(state["companies"][0]["dms"][0]["full_name"], "Maren Holt")
        cached = [body for body, ref in state["cache"].values()]
        self.assertFalse([b for b in cached if b["output"].get("retryAfterSeconds")])

    def test_blocked_tool_never_switches_to_the_2b_fallback(self):
        self.fake.on(OB, RESOLVE, lambda p, k: ok(self.fake, OB, RESOLVE, NOT_FOUND))
        self.fake.on("mrscraper", "/serp/google", lambda p, k: ok(self.fake, "mrscraper", "/serp/google",
                                                                  {"organic": []}, micro=1000))
        self.fake.on(OB, PEOPLE, lambda p, k: error(429, "RATE_LIMITED", {"Retry-After": "600"}))
        self.fake.on("anyapi", "/linkedin.search_leads", lambda p, k: ok(
            self.fake, "anyapi", "/linkedin.search_leads", {"data": {"items": []}}, micro=60000))
        rows = [dict(ROW_A, Account="Synthetic Co %d" % i, Domain="co%d.example" % i) for i in range(20)]
        state = self.run_engine(rows, cap=30.0, minutes=10)
        self.assertEqual(self.fake.keys_for("anyapi", "/linkedin.search_leads"), [])   # old code: 39 calls, $2.34
        self.assertEqual(len(self.fake.keys_for(OB, PEOPLE)), 20)
        self.assertEqual(state["spent"], 20 * 1000)
        self.assertTrue(any(l.startswith("NEEDS_DECISION") for l in self.out))
        self.assertEqual({c["step2"] for c in state["companies"]}, {"pending"})
        _, buyers = self.table("buyers_final.csv")
        self.assertIn("step 2 not finished", buyers[0]["eng_notes"])

    def test_2b_runs_only_after_every_2a_tier_really_answered(self):
        n = {"calls": 0}

        def people(payload, key):
            n["calls"] += 1
            if n["calls"] == 2:                                  # a short break in the middle of 2a
                return error(429, "RATE_LIMITED", {"Retry-After": "30"})
            return ok(self.fake, OB, PEOPLE, {"status": "not_found"})

        self.resolve_ok()
        self.fake.on(OB, PEOPLE, people)
        self.fake.on("anyapi", "/linkedin.search_leads", lambda p, k: ok(
            self.fake, "anyapi", "/linkedin.search_leads", {"data": {"items": []}}, micro=60000))
        self.run_engine([ROW_A], cap=5.0, minutes=30)
        order = [p["key"] for p in self.fake.posts if p["payload"]["endpoint"] != RESOLVE]
        self.assertEqual(order, [K("c0001.2a.t1"), K("c0001.2a.t2"), K("c0001.2a.t2"), K("c0001.2a.t3"),
                                 K("c0001.2b.t1"), K("c0001.2b.t2"), K("c0001.2b.t3")])

    def test_blocked_run_pauses_all_calls_like_a_402(self):
        n = {"calls": 0}

        def people(payload, key):
            n["calls"] += 1
            if n["calls"] == 1:                                  # a workspace budget / wallet control refused the run
                body = run_body(self.fake, OB, PEOPLE, None, status="BLOCKED")
                del body["billing"]
                return 200, {}, dict(body, reason="Workspace budget of $5.00 reached")
            return ok(self.fake, OB, PEOPLE, {"status": "not_found"})

        self.resolve_ok()
        self.fake.on(OB, PEOPLE, people)
        self.fake.on("anyapi", "/linkedin.search_leads", lambda p, k: ok(
            self.fake, "anyapi", "/linkedin.search_leads", {"data": {"items": []}}))

        def decide():
            if os.path.exists(self.path("needs_decision.json")) and "posts" not in n:
                n["posts"] = len(self.fake.posts)
                with open(os.path.join(self.runs_dir, "t1", "decisions", "wallet.json"), "w") as f:
                    json.dump({"action": "resume"}, f)

        self.clock.on_sleep = decide
        state = self.run_engine([ROW_A], cap=5.0, minutes=30)
        with open(self.path("needs_decision.json"), encoding="utf-8") as f:
            self.assertEqual(json.load(f)["tool"], "wallet")
        self.assertEqual([p["key"] for p in self.fake.posts[:n["posts"]]],
                         [K("c0001.1a"), K("c0001.2a.t1")])                 # no cascade through the other tools
        self.assertEqual(self.fake.keys_for(OB, PEOPLE)[1], K("c0001.2a.t1", 2))   # resumed with a new key
        self.assertEqual(state["spent"], 0)

    def test_keys_are_stable_and_content_based(self):
        self.fake.on(OB, RESOLVE, lambda p, k: ok(self.fake, OB, RESOLVE, NOT_FOUND))
        for folder in ("one", "two"):                                # two separate processes, same --run-id
            engine.run_engine([ROW_A], 0.0, 600, "same", runs_dir=os.path.join(self.tmp.name, folder),
                              transport_fn=self.fake.transport, clock=self.clock.now, sleep=self.clock.sleep,
                              out=self.out.append)
        keys = [p["key"] for p in self.fake.posts]
        self.assertEqual(keys[:2], keys[2:])                         # same request in the same run = same key
        self.assertEqual(len(set(keys)), 2)                          # different requests never collide
        for p in self.fake.posts[:2]:
            rk = engine.request_key(p["payload"]["provider"], p["payload"]["endpoint"], p["payload"]["input"])
            self.assertEqual(p["key"], "same:%s:1" % rk[:40])
        self.assertFalse(hasattr(engine, "START_NONCE"))


class RerunTests(EngineCase):
    """A rerun with the same --run-id after a crash or a stop (rule 11)."""

    def test_rerun_reuses_ok_replies_from_the_raw_cache_with_no_call(self):
        self.resolve_ok()
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, {"status": "not_found"}, micro=4000))
        self.run_engine([ROW_A], cap=5.0)
        count = lambda: len(self.fake.keys_for(OB, RESOLVE) + self.fake.keys_for(OB, PEOPLE))
        first = count()
        state = self.run_engine([ROW_A], cap=5.0)
        self.assertGreater(first, 0)
        self.assertEqual(count(), first)                             # every ok reply came from the cache: no call
        self.assertEqual(state["spent"], 12000)                      # seeded from this run's ledger: 3 x $0.004

    def test_rerun_goes_on_from_the_next_attempt_after_a_rate_limit(self):
        n = {"calls": 0}

        def route(payload, key):
            n["calls"] += 1
            if n["calls"] == 1:                                      # a provider 429 inside a run: Monid stores it
                return 429, {"Retry-After": "30"}, run_body(self.fake, OB, RESOLVE, None, status="FAILED",
                                                            provider_http=429)
            return ok(self.fake, OB, RESOLVE, resolve_out("Northwind Grocers", "northwindgrocers.co.uk",
                                                          "northwind-grocers"))

        self.fake.on(OB, RESOLVE, route)
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, {"status": "not_found"}))
        self.run_engine([ROW_A], cap=0.0, minutes=0.5)               # the bell rings during the 90 s break
        self.assertEqual(self.fake.keys_for(OB, RESOLVE), [K("c0001.1a")])
        state = self.run_engine([ROW_A], cap=0.0)                    # "crash" and rerun, same --run-id
        self.assertEqual(self.fake.keys_for(OB, RESOLVE), [K("c0001.1a"), K("c0001.1a", 2)])
        self.assertEqual(state["companies"][0]["step1"], "ok")       # attempt 1 would have replayed the 429

    def test_rerun_goes_on_from_the_next_attempt_after_an_uncharged_failure(self):
        n = {"calls": 0}

        def route(payload, key):
            n["calls"] += 1
            if n["calls"] == 1:
                return 500, {}, run_body(self.fake, OB, RESOLVE, None, micro=0, status="FAILED")
            return ok(self.fake, OB, RESOLVE, resolve_out("Northwind Grocers", "northwindgrocers.co.uk",
                                                          "northwind-grocers"))

        self.fake.on(OB, RESOLVE, route)
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, {"status": "not_found"}))
        self.run_engine([ROW_A], cap=0.0, minutes=0.5)               # the bell rings during the 60 s retry wait
        self.run_engine([ROW_A], cap=0.0)
        self.assertEqual(self.fake.keys_for(OB, RESOLVE), [K("c0001.1a"), K("c0001.1a", 2)])
        self.assertEqual(n["calls"], 2)                              # the second try, and no third

    def test_rerun_never_gives_a_third_try(self):
        self.fake.on(OB, RESOLVE, lambda p, k: (500, {}, run_body(self.fake, OB, RESOLVE, None, status="FAILED")))
        self.run_engine([ROW_A], cap=0.0)
        first = self.fake.keys_for(OB, RESOLVE)
        self.assertEqual(first, [K("c0001.1a"), K("c0001.1a", 2), K("c0001.1b"), K("c0001.1b", 2)])
        self.run_engine([ROW_A], cap=0.0)
        self.assertEqual(self.fake.keys_for(OB, RESOLVE), first)     # both tries were used: no call on the rerun

    def test_rerun_after_a_crash_in_flight_sends_the_same_key_again(self):
        # the first process died with the call in flight: the request line exists, no reply line.
        # the rerun sends the SAME key, so Monid returns the stored run and charges nothing twice
        charged = []

        def route(payload, key):
            charged.append(key)                                      # only reached when Monid has no stored run
            return ok(self.fake, OB, RESOLVE, resolve_out("Northwind Grocers", "northwindgrocers.co.uk",
                                                          "northwind-grocers"))

        self.fake.on(OB, RESOLVE, route)
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, {"status": "not_found"}))
        self.run_engine([ROW_A], cap=0.0)
        os.remove(self.path("replies.jsonl"))                        # as if the reply never reached the disk
        self.run_engine([ROW_A], cap=0.0)
        self.assertEqual(self.fake.keys_for(OB, RESOLVE), [K("c0001.1a"), K("c0001.1a")])
        self.assertEqual(len(charged), 1)                            # the second POST was a replay


class PollTests(EngineCase):
    def one_dm(self):
        self.resolve_ok()
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, people_out(
            "Northwind Grocers", "northwind-grocers", [person_row("Maren Holt", "Data Protection Officer", "maren-holt-11")])))
        return profile("Maren", "Holt", "maren-holt-11", "DPO")

    def test_gateway_429_on_polls_does_not_count_toward_the_stuck_timeout(self):
        prof = self.one_dm()

        def route(payload, key):
            run_id = self.fake.new_id()
            limited = (429, {"Retry-After": "100"}, {"code": 429, "message": "slow down", "errorCode": "RATE_LIMITED"})
            self.fake.runs[run_id] = [limited] * 4 + [(200, {}, apify_final(run_id, payload["input"]["body"], [prof]))]
            return 202, {}, accepted(run_id)

        self.fake.on(APIFY, BY_NAME, route)
        t0 = self.clock.now()
        state = self.run_engine([ROW_A], cap=1.0)
        self.assertGreater(self.fake.gets[-1]["t"] - t0, CFG["tools"]["apify_full_co"]["timeout_s"])   # 410 s > 330 s
        step3 = [(o["task_id"], o["outcome"]) for o in self.outcomes() if o["step"] == 3]
        self.assertEqual(step3, [("c0001.d1.3a", "ok")])             # never "stuck", one POST, one charge
        self.assertEqual(self.fake.keys_for(APIFY, BY_NAME), [K("c0001.d1.3a")])
        self.assertEqual(state["spent"], 8000)
        polls = [l for l in self.lines("replies.jsonl") if l["kind"] == "poll" and l["step"] == 3]
        self.assertEqual([l["http_status"] for l in polls], [202, 429, 429, 429, 429, 200])   # every poll is logged
        self.assertEqual(polls[1]["retry_after_header"], "100")

    def test_poll_errors_are_logged_and_polling_goes_on(self):
        prof = self.one_dm()
        real = self.fake.transport
        n = {"gets": 0}

        def flaky(method, url, headers, body, timeout):
            if method == "GET":
                n["gets"] += 1
                if n["gets"] == 1:
                    raise ConnectionResetError("synthetic reset")
            return real(method, url, headers, body, timeout)

        self.fake.on(APIFY, BY_NAME, async_apify(self.fake, lambda body: [prof], polls_before_done=0))
        self.fake.transport = flaky
        state = self.run_engine([ROW_A], cap=1.0)
        polls = [l for l in self.lines("replies.jsonl") if l["kind"] == "poll" and l["step"] == 3]
        self.assertEqual([l["http_status"] for l in polls], [202, None, 200])
        self.assertIn("ConnectionResetError", polls[1]["error"])
        self.assertEqual(state["companies"][0]["dms"][0]["step3"], "ok")

    def test_total_call_deadline_covers_the_read(self):
        class Drip:                                                  # a reply that trickles in forever
            def __init__(self):
                self.t = 0.0

            def read(self, n):
                self.t += 20.0
                return b"x"

        drip = Drip()
        with self.assertRaises(TimeoutError):
            engine.read_by_deadline(drip, 90.0, monotonic=lambda: drip.t)
        self.assertLessEqual(drip.t, 100.0)

        class Whole:
            def __init__(self):
                self.parts = [b"ab", b"cd", b""]

            def read(self, n):
                return self.parts.pop(0)

        self.assertEqual(engine.read_by_deadline(Whole(), 90.0, monotonic=lambda: 0.0), b"abcd")

    def test_ledger_is_fsynced(self):
        self.resolve_ok()
        synced, real = [], os.fsync

        def spy(fd):
            try:
                synced.append(os.path.basename(os.readlink("/proc/self/fd/%d" % fd)))
            except OSError:
                pass
            return real(fd)

        engine.os.fsync = spy
        try:
            self.run_engine([ROW_A], cap=0.0)
        finally:
            engine.os.fsync = real
        if not synced:
            self.skipTest("no /proc on this platform")
        self.assertIn("ledger.csv", synced)
        self.assertIn("replies.jsonl", synced)


class StepRuleTests(EngineCase):
    def test_dm_without_linkedin_url_costs_nothing_in_step_3(self):
        self.resolve_ok()
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, people_out(
            "Northwind Grocers", "northwind-grocers", [person_row("Maren Holt", "Data Protection Officer", "")])))
        self.fake.on(APIFY, BY_NAME, async_apify(self.fake, lambda body: [profile("Maren", "Holt", "maren-holt-11", "DPO")]))
        state = self.run_engine([ROW_A], cap=5.0)
        dm = state["companies"][0]["dms"][0]
        self.assertEqual((dm["full_name"], dm["linkedin_url"], dm["step3"]), ("Maren Holt", "", "failed"))
        self.assertEqual([o for o in self.outcomes() if o["step"] == 3], [])   # 3a/3b/3c/3d can't match: not paid for
        self.assertEqual(self.fake.keys_for(APIFY, BY_NAME), [])
        _, buyers = self.table("buyers_final.csv")
        self.assertIn("step 3 failed", buyers[0]["eng_notes"])

    def test_2a_never_sends_an_empty_domain(self):
        self.fake.on(OB, RESOLVE, lambda p, k: ok(self.fake, OB, RESOLVE, NOT_FOUND))
        self.fake.on("mrscraper", "/serp/google", lambda p, k: ok(self.fake, "mrscraper", "/serp/google", {"organic": []}))
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, {"status": "not_found"}))
        self.run_engine([dict(ROW_A, Domain="  ")], cap=5.0)
        self.assertEqual(self.fake.keys_for(OB, RESOLVE), [K("c0001.1b")])     # 1a has no domain to send
        people = [p["payload"]["input"]["body"]["company"] for p in self.fake.posts if p["payload"]["endpoint"] == PEOPLE]
        self.assertEqual(people, [{"name": "Northwind Grocers Ltd"}] * 3)

    def person(self):
        return {"name": "Hale Ibsen", "ctx": "Brightwell Energy", "headline": "", "item_context": "",
                "first_name": "Hale", "last_name": "Ibsen", "linkedin_url": "", "source": ""}

    def test_step_4_names_must_be_equal_not_a_prefix(self):
        serp = lambda title, s: {"output": {"organic": [{"link": "https://uk.linkedin.com/in/" + s, "title": title}]}}
        p = self.person()
        self.assertFalse(engine.handle_4d({}, {"item": p}, {"tool": "mrscraper"},
                                          serp("Hale Ibsenson - CTO - Brightwell Energy | LinkedIn", "hale-ibsenson"), "r"))
        self.assertFalse(engine.handle_4d({}, {"item": p}, {"tool": "mrscraper"},
                                          serp("Hale Ibsen Jr - CTO | LinkedIn", "hale-ibsen-jr"), "r"))
        self.assertEqual(p["linkedin_url"], "")
        self.assertTrue(engine.handle_4d({}, {"item": p}, {"tool": "mrscraper"},
                                         serp("Hale Ibsen - Security Architect | LinkedIn", "hale-ibsen-5"), "r"))
        self.assertEqual((p["linkedin_url"], p["source"]), ("https://www.linkedin.com/in/hale-ibsen-5", "mrscraper"))

    def test_page_links_ddg_redirects_and_exact_names(self):
        p = self.person()
        page = ("[Hale Ibsen - Security Architect - Brightwell Energy | LinkedIn]"
                "(//duckduckgo.com/l/?uddg=https%3A%2F%2Fuk.linkedin.com%2Fin%2Fhale-ibsen-5&rut=8f2a9c)\n"
                "uk.linkedin.com/in/hale-ibsen-5\nHale Ibsen. Security Architect at Brightwell Energy.")
        found = engine.urls_near_name(p, page)
        self.assertEqual({engine.normalize_linkedin(u) for _, u, _ in found}, {"https://www.linkedin.com/in/hale-ibsen-5"})
        self.assertEqual(engine.pick_confident(p, found), "https://www.linkedin.com/in/hale-ibsen-5")
        other = "[Hale Ibsenson - Baker - Ovenly | LinkedIn](https://www.linkedin.com/in/hale-ibsenson-1)"
        self.assertEqual([equal for equal, _, _ in engine.urls_near_name(p, other)], [False])
        self.assertEqual(engine.pick_confident(p, engine.urls_near_name(p, other)), "")


class OutputLabelTests(EndToEndTests):
    def test_step_4_cut_short_is_not_finished_not_unresolved(self):
        self.world()
        stop = threading.Event()
        real = self.fake.routes[("litescrape", "/web/fetch")]

        def fetch(payload, key):
            stop.set()                                               # the stop flag goes up while step 4 is under way
            return real(payload, key)

        self.fake.on("litescrape", "/web/fetch", fetch)
        state = self.run_engine([ROW_A, ROW_B], cap=5.0, stop=stop)
        _, warm = self.table("warm_paths.csv")
        pending = {p["name"] for p in state["persons"].values() if p["step4"] == "pending"}
        self.assertTrue(pending)
        for w in warm:
            if w["connection_full_name"] in pending:
                self.assertEqual((w["connection_linkedin_source"], w["connection_linkedin_url"]), ("not_finished", ""))
            else:
                self.assertNotEqual(w["connection_linkedin_source"], "not_finished")

    def test_cap_reached_is_shown_on_the_item(self):
        self.world()
        state = self.run_engine([ROW_A], cap=0.033)                  # people + one profile fit; nothing after that
        _, buyers = self.table("buyers_final.csv")
        _, warm = self.table("warm_paths.csv")
        got = {w["connection_full_name"]: w["connection_linkedin_source"] for w in warm}
        self.assertEqual(got, {"Petra Lind": "profile_link", "Orla Venn": "raw_reply", "Quentin Marsh": "cap_reached"})
        self.assertEqual(buyers[0]["dm_profile_found_by"], "apify_full_co")
        self.assertIn("step 3 cap_reached", buyers[1]["eng_notes"])
        self.assertIn("step 3 cap_reached", buyers[2]["eng_notes"])
        self.assertLessEqual(state["spent"], 33000)
        self.assertTrue(all(j["done"] for j in state["jobs"]))      # marked, not parked: the run ended by itself
        with open(self.path("summary.json")) as f:
            summary = json.load(f)
        self.assertEqual((summary["end_reason"], summary["open_jobs"]), ("done", 0))
        self.assertEqual(summary["steps"]["3"], {"cap_reached": 2, "ok": 1})
        self.assertEqual(summary["steps"]["4"], {"cap_reached": 1, "ok": 1})

    def test_stuck_hold_is_settled_when_the_output_comes_from_the_cache(self):
        # two companies with the same name send the same 1c request; A's call is stuck, B's succeeds,
        # then A takes the output from the cache: A's reserved hold must not stay "carried" forever
        n = {"calls": 0}

        def serp(payload, key):
            n["calls"] += 1
            if n["calls"] == 1:
                raise TimeoutError("timed out")
            return ok(self.fake, "mrscraper", "/serp/google", {"organic": []}, micro=1000)

        self.fake.routes.clear()
        self.fake.on(OB, RESOLVE, lambda p, k: ok(self.fake, OB, RESOLVE, NOT_FOUND))
        self.fake.on("mrscraper", "/serp/google", serp)
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, {"status": "not_found"}))
        rows = [dict(ROW_A, Account="Samename Trading", Domain="one.example"),
                dict(ROW_A, Account="Samename Trading", Domain="one.example")]
        state = self.run_engine(rows, cap=5.0)
        self.assertEqual(self.fake.keys_for("mrscraper", "/serp/google"), [K("c0001.1c"), K("c0001.1c")])   # same request, same key
        self.assertEqual(state["carried"], 0)
        self.assertEqual(sum(1 for r in state["requests"].values() if r["carry"]), 0)
        with open(self.path("ledger.csv"), newline="") as f:
            ledger = [r for r in csv.DictReader(f) if r["tool"] == "mrscraper"]
        self.assertEqual([(r["outcome"], r["cost_source"]) for r in ledger],
                         [("stuck", "hold_carried"), ("ok", "billing")])      # one request, one hold, one receipt
        self.assertEqual(state["spent"], 1000)
        with open(self.path("summary.json")) as f:
            summary = json.load(f)
        self.assertEqual((summary["carried_holds_usd"], summary["carried_holds"]), (0.0, 0))


class CmdRunTests(unittest.TestCase):
    """cmd_run with the real lock and real signal handlers; paths point into a temp folder, transport is fake."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        d = self.tmp.name
        self.saved = (engine.APPROVED_PATH, engine.LOCK_PATH, engine.RUNS_DIR, engine.transport, engine.run_engine)
        engine.APPROVED_PATH = os.path.join(d, "APPROVED")
        engine.LOCK_PATH = os.path.join(d, "engine.lock")
        engine.RUNS_DIR = os.path.join(d, "runs")
        self.calls = []
        self.input = os.path.join(d, "in.csv")
        with open(self.input, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(HEADER)
            w.writerow([ROW_A[h] for h in HEADER])
            w.writerow([ROW_B[h] for h in HEADER])
        self.args = argparse.Namespace(input=self.input, cap=0.0, minutes=5.0, limit=None, run_id="sig")
        self.handlers = (signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGTERM))

    def tearDown(self):
        (engine.APPROVED_PATH, engine.LOCK_PATH, engine.RUNS_DIR, engine.transport, engine.run_engine) = self.saved
        signal.signal(signal.SIGINT, self.handlers[0])
        signal.signal(signal.SIGTERM, self.handlers[1])
        self.tmp.cleanup()

    def approve(self):
        with open(engine.APPROVED_PATH, "w") as f:
            f.write(engine.code_hash() + "\n")

    def run_cmd(self):
        with contextlib.redirect_stdout(io.StringIO()) as out:
            code = engine.cmd_run(self.args)
        return code, out.getvalue()

    def test_refuses_an_input_column_named_like_an_engine_column(self):
        self.approve()
        with open(self.input, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(HEADER + ["eng_notes"])
            w.writerow([ROW_A[h] for h in HEADER] + ["mine"])
        code, text = self.run_cmd()
        self.assertEqual(code, 2)
        self.assertIn("REFUSED", text)
        self.assertIn("eng_notes", text)                             # the colliding header is named
        self.assertFalse(os.path.exists(engine.LOCK_PATH))
        self.assertFalse(os.path.exists(engine.RUNS_DIR))

    def test_refuses_without_approved_and_makes_no_call(self):
        engine.transport = lambda *a: self.fail("a call was made without approval")
        code, out = self.run_cmd()
        self.assertEqual(code, 2)
        self.assertIn("REFUSED", out)
        self.assertFalse(os.path.exists(engine.LOCK_PATH))
        self.assertFalse(os.path.exists(engine.RUNS_DIR))
        with open(engine.APPROVED_PATH, "w") as f:
            f.write("0" * 64)
        self.assertEqual(self.run_cmd()[0], 2)                       # wrong hash

    def test_real_sigint_finishes_the_batch_then_releases_the_lock(self):
        self.approve()
        seen = {}

        def transport(method, url, headers, body, timeout):
            self.calls.append(json.loads(body)["input"])
            if len(self.calls) == 1:
                seen["lock_held_in_flight"] = os.path.exists(engine.LOCK_PATH)
                signal.raise_signal(signal.SIGINT)                   # a real SIGINT while the batch is in flight
                time.sleep(0.05)
            obj = {"runId": "R%d" % len(self.calls), "status": "COMPLETED", "output": NOT_FOUND,
                   "providerResponse": {"httpStatus": 200},
                   "billing": {"reportedCost": {"currency": "USD", "value": 0, "unit": "MICRO_DOLLAR"}}}
            return 200, {}, json.dumps(obj).encode()

        engine.transport = transport
        code, out = self.run_cmd()
        self.assertEqual(code, 0)
        self.assertTrue(seen["lock_held_in_flight"])
        self.assertEqual(len(self.calls), 2)                         # the batch in flight finished; no new batch (1b)
        self.assertFalse(os.path.exists(engine.LOCK_PATH))           # lock released
        with open(os.path.join(engine.RUNS_DIR, "sig", "summary.json")) as f:
            self.assertEqual(json.load(f)["end_reason"], "signal")
        self.assertTrue(os.path.isfile(os.path.join(engine.RUNS_DIR, "sig", "buyers_final.csv")))
        self.assertEqual(signal.getsignal(signal.SIGINT), self.handlers[0])

    def test_lock_is_released_when_the_engine_raises(self):
        self.approve()
        seen = {}

        def boom(*a, **k):
            seen["locked"] = os.path.exists(engine.LOCK_PATH)
            seen["handler_installed"] = signal.getsignal(signal.SIGINT) is not self.handlers[0]
            raise RuntimeError("synthetic crash")

        engine.run_engine = boom
        with self.assertRaises(RuntimeError):
            self.run_cmd()
        self.assertEqual(seen, {"locked": True, "handler_installed": True})
        self.assertFalse(os.path.exists(engine.LOCK_PATH))

    def test_lock_is_exclusive_and_a_live_holder_is_never_removed(self):
        self.approve()
        self.assertTrue(engine.acquire_lock("first"))
        engine.transport = lambda *a: self.fail("started while the lock was held")
        code, out = self.run_cmd()
        self.assertEqual(code, 2)
        self.assertIn("engine.lock", out)
        with open(engine.LOCK_PATH) as f:
            self.assertEqual(json.load(f)["run_id"], "first")        # the refused start did not touch the lock
        real_open, flags = os.open, []

        def spy(path, fl, *a, **k):
            flags.append((os.path.basename(str(path)), fl))
            return real_open(path, fl, *a, **k)

        engine.release_lock()
        engine.os.open = spy
        try:
            self.assertTrue(engine.acquire_lock("second"))
        finally:
            engine.os.open = real_open
        self.assertTrue(any(name == "engine.lock" and fl & os.O_EXCL and fl & os.O_CREAT for name, fl in flags))


class HookBashTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        hooks = os.path.join(self.tmp.name, ".claude", "hooks")
        os.makedirs(hooks)
        self.script = os.path.join(hooks, "guard_engine.py")
        with open(os.path.join(ROOT, ".claude", "hooks", "guard_engine.py")) as f, open(self.script, "w") as g:
            g.write(f.read())

    def tearDown(self):
        self.tmp.cleanup()

    def denied(self, command):
        event = {"hook_event_name": "PreToolUse", "tool_name": "Bash", "tool_input": {"command": command}}
        p = subprocess.run([sys.executable, self.script], input=json.dumps(event), capture_output=True, text=True)
        self.assertEqual(p.returncode, 0)
        if p.stdout.strip():
            self.assertEqual(json.loads(p.stdout)["hookSpecificOutput"]["permissionDecision"], "deny")
        return bool(p.stdout.strip())

    WRITES = ["sed -i 's/600/900/' config.json", "sed -E -i.bak s/a/b/ engine.py", "echo x > engine.py",
              "echo abc >> APPROVED", "cat new.py | tee engine.py", "mv engine.py engine.bak",
              "cp /tmp/other.py engine.py", "rm -f config.json", "truncate -s 0 APPROVED",
              "git checkout -- engine.py", "git restore config.json", "git stash push engine.py",
              "python3 engine.py approve", "cd /repo && python3 ./engine.py approve",
              "python3 -c \"open('config.json', 'w').write('{}')\"",
              # the reviewer's bypasses
              "python3 -c \"import engine; engine.cmd_approve(None)\"", "python3 -c \"open('APP'+'ROVED','w')\"",
              "perl -pi -e 's/600/900/' engine.py", "python3 - <<'X'\nimport engine\nengine.cmd_approve(None)\nX",
              "cat /tmp/x > engine.py", "cat /tmp/x > ./approved", "cat engine.py; rm config.json",
              "grep -n x engine.py && python3 engine.py approve", "sha256sum engine.py | tee APPROVED",
              "bash -c 'echo x > conf*.json'", "git diff --output=engine.py", "sed -n 1p engine.py -i"]
    READS = ["cat engine.py", "grep -n max_in_flight config.json", "sed -n 1,20p engine.py", "wc -l engine.py 2>&1",
             "python3 -m unittest tests/test_engine.py -v", "cat APPROVED", "cat engine.py > /tmp/x",
             "grep -n hold config.json | head -5", "git diff engine.py", "git log --oneline -3 -- config.json",
             "rm -f notes.txt", "echo hi > /tmp/out.txt", "sed -i s/a/b/ tests/test_engine.py", "ls -la",
             "tail -f runs/x/status.json", "diff engine.py /tmp/engine_old.py"]

    def test_bash_writes_are_denied_only_while_the_lock_exists(self):
        for command in self.WRITES + self.READS:
            self.assertFalse(self.denied(command), command)          # no lock: everything is allowed
        with open(os.path.join(self.tmp.name, "engine.lock"), "w") as f:
            f.write("{}")
        for command in self.WRITES:
            self.assertTrue(self.denied(command), command)
        for command in self.READS:
            self.assertFalse(self.denied(command), command)          # reading stays allowed

    def test_settings_has_a_bash_matcher(self):
        with open(os.path.join(ROOT, ".claude", "settings.json")) as f:
            entries = json.load(f)["hooks"]["PreToolUse"]
        self.assertEqual([e["matcher"] for e in entries], ["Edit|Write|NotebookEdit", "Bash"])
        self.assertTrue(all("guard_engine.py" in e["hooks"][0]["command"] for e in entries))


# ------------------------------------------------------------------ fix round 1b

class OnePaidCallTests(EngineCase):
    def test_next_action_is_the_whole_rule(self):
        act = lambda tries, outcome, charged: engine.next_action({"tries": tries}, outcome, charged)
        table = {   # (outcome, charged) -> action after try 1, after try 2
            ("ok", True): ("parse", "parse"), ("ok", False): ("parse", "parse"),
            ("stuck", False): ("retry_same_key", "next_tool"),           # no reply: second try, same key
            ("stuck", True): ("next_tool", "next_tool"),
            ("error", False): ("retry_new_key", "next_tool"),            # failed, not charged: second try
            ("error", True): ("next_tool", "next_tool"),                 # charged: final, never re-called
            ("cant", False): ("next_tool", "next_tool"), ("cant", True): ("next_tool", "next_tool"),
            ("rate_limited", False): ("rate_limit", "rate_limit"),       # not a try, whatever the count
            ("rate_limited", True): ("next_tool", "next_tool"),          # charged: final, NEVER sent again
            ("wallet", False): ("wallet", "wallet"),
            ("wallet", True): ("next_tool", "next_tool"),
        }
        self.assertEqual(len(table), 12)                                 # every (outcome, charged) pair
        for (outcome, charged), (first, second) in table.items():
            self.assertEqual(act(1, outcome, charged), first, (outcome, charged, 1))
            self.assertEqual(act(2, outcome, charged), second, (outcome, charged, 2))
        for tries in (0, 1, 2, 7):                                       # never a third time
            self.assertEqual(act(tries, "rate_limited", False), "rate_limit")
            self.assertEqual(act(tries, "wallet", False), "wallet")
            self.assertEqual(act(tries, "rate_limited", True), "next_tool")
        self.assertEqual(CFG["max_tries"], 2)

    def people_then_nothing(self, first):
        n = {"calls": 0}

        def people(payload, key):
            n["calls"] += 1
            return first(payload) if n["calls"] == 1 else ok(self.fake, OB, PEOPLE, {"status": "not_found"})

        self.resolve_ok()
        self.fake.on(OB, PEOPLE, people)
        return self.run_engine([ROW_A], cap=5.0)

    def test_a_charged_failure_is_final_and_never_called_again(self):
        def failed_but_charged(payload):
            body = run_body(self.fake, OB, PEOPLE, None, micro=4000, status="FAILED")
            return 500, {}, body

        state = self.people_then_nothing(failed_but_charged)
        keys = self.fake.keys_for(OB, PEOPLE)
        self.assertEqual(keys[:2], [K("c0001.2a.t1"), K("c0001.2a.t2")])     # old code: a second paid try of t1
        self.assertEqual(state["spent"], 4000)

    def test_an_uncharged_failure_gets_one_more_try_with_a_new_key(self):
        def failed_free(payload):
            return 500, {}, run_body(self.fake, OB, PEOPLE, None, micro=0, status="FAILED")

        self.people_then_nothing(failed_free)
        keys = self.fake.keys_for(OB, PEOPLE)
        self.assertEqual(keys[:3], [K("c0001.2a.t1"), K("c0001.2a.t1", 2), K("c0001.2a.t2")])
        self.assertGreaterEqual(self.fake.posts[2]["t"] - self.fake.posts[1]["t"], 60)

    def failed_without_receipt(self, payload):
        body = run_body(self.fake, OB, PEOPLE, None, status="FAILED")
        del body["billing"]
        return 500, {}, body

    def test_failed_run_with_a_get_receipt_of_zero_gets_a_second_try(self):
        def route(payload):
            status, headers, body = self.failed_without_receipt(payload)
            self.fake.runs[body["runId"]] = [(200, {}, dict(body, billing={"reportedCost": {
                "value": 0, "unit": "MICRO_DOLLAR"}}))]
            return status, headers, body

        state = self.people_then_nothing(route)
        self.assertEqual(self.fake.keys_for(OB, PEOPLE)[:3], [K("c0001.2a.t1"), K("c0001.2a.t1", 2), K("c0001.2a.t2")])
        self.assertEqual(len(self.fake.gets), 1)                     # ONE free GET for the receipt
        self.assertEqual([x["kind"] for x in self.lines("replies.jsonl") if x["stage"] == "2a.t1"][:3],
                         ["reply", "receipt", "outcome"])
        self.assertEqual(state["spent"], 0)

    def test_failed_run_with_a_get_receipt_above_zero_is_charged_and_final(self):
        def route(payload):
            status, headers, body = self.failed_without_receipt(payload)
            self.fake.runs[body["runId"]] = [(200, {}, dict(body, cost={"value": 0.004, "currency": "USD"}))]
            return status, headers, body

        state = self.people_then_nothing(route)
        self.assertEqual(self.fake.keys_for(OB, PEOPLE)[:2], [K("c0001.2a.t1"), K("c0001.2a.t2")])
        self.assertEqual(state["spent"], 4000)

    def test_failed_run_with_no_receipt_anywhere_gets_a_second_try(self):
        state = self.people_then_nothing(self.failed_without_receipt)
        self.assertEqual(self.fake.keys_for(OB, PEOPLE)[:3], [K("c0001.2a.t1"), K("c0001.2a.t1", 2), K("c0001.2a.t2")])
        self.assertEqual(len(self.fake.gets), 1)
        self.assertEqual(state["spent"], 0)                          # old code: booked the hold, no second try

    def test_completed_run_with_no_receipt_is_booked_at_the_hold_and_final(self):
        def route(payload):
            body = run_body(self.fake, OB, PEOPLE, {"status": "not_found"})
            del body["billing"]
            return 200, {}, body

        state = self.people_then_nothing(route)
        self.assertEqual(self.fake.keys_for(OB, PEOPLE)[:2], [K("c0001.2a.t1"), K("c0001.2a.t2")])   # no second try
        self.assertEqual(len(self.fake.gets), 1)
        self.assertEqual(state["spent"], engine.to_micro(CFG["tools"]["ob_people"]["hold"]))

    def test_failures_never_get_a_third_try(self):
        self.resolve_ok()
        self.fake.on(OB, PEOPLE, lambda p, k: (500, {}, run_body(self.fake, OB, PEOPLE, None, status="FAILED")))
        self.run_engine([ROW_A], cap=5.0)
        self.assertEqual(self.fake.keys_for(OB, PEOPLE), [
            K("c0001.2a.t1"), K("c0001.2a.t1", 2), K("c0001.2a.t2"), K("c0001.2a.t2", 2),
            K("c0001.2a.t3"), K("c0001.2a.t3", 2)])

    def test_a_broken_connection_is_retried_once_with_the_same_key(self):
        def route(payload, key):
            if "domain" in payload["input"]["body"]:
                raise ConnectionResetError("synthetic reset")            # the reply was lost: maybe it ran
            return ok(self.fake, OB, RESOLVE, NOT_FOUND)

        self.fake.on(OB, RESOLVE, route)
        self.run_engine([ROW_A], cap=0.0)
        self.assertEqual(self.fake.keys_for(OB, RESOLVE), [K("c0001.1a"), K("c0001.1a"), K("c0001.1b")])
        self.assertGreaterEqual(self.fake.posts[1]["t"] - self.fake.posts[0]["t"], 60)

    def test_rate_limits_do_not_use_up_the_two_tries(self):
        n = {"calls": 0}

        def route(payload, key):
            n["calls"] += 1
            if n["calls"] <= 3:
                return error(429, "RATE_LIMITED", {"Retry-After": "5"})
            if n["calls"] == 4:
                return error(503, "SERVICE_UNAVAILABLE")
            return ok(self.fake, OB, RESOLVE, resolve_out("Northwind Grocers", "northwindgrocers.co.uk", "northwind-grocers"))

        self.fake.on(OB, RESOLVE, route)
        state = self.run_engine([ROW_A], cap=0.0)
        self.assertEqual(self.fake.keys_for(OB, RESOLVE), [K("c0001.1a", a) for a in (1, 1, 1, 1, 2)])
        self.assertEqual(state["companies"][0]["step1"], "ok")


class RateLimitSignalTests(EngineCase):
    DONE = {"runId": "r", "status": "COMPLETED", "providerResponse": {"httpStatus": 200}}

    def test_all_six_signals(self):
        lim = lambda status, body: engine.is_rate_limited({"http_status": status, "body": body})
        done = self.DONE
        self.assertTrue(lim(429, {"code": 429, "message": "x"}))                                   # 1 HTTP 429
        self.assertTrue(lim(200, dict(done, providerResponse={"httpStatus": 429})))                # 2 provider 429
        self.assertTrue(lim(400, {"code": 400, "errorCode": "RATE_LIMITED"}))                      # 3 errorCode
        for key in ("retryAfter", "retryAfterSeconds", "retry_after"):                             # 4 key anywhere
            self.assertTrue(lim(200, dict(done, output={"data": {"meta": [{key: 12}]}})), key)
        for text in ("rate_limited", "Rate limit hit", "Too Many Requests", "quota exceeded", "throttled"):
            self.assertTrue(lim(200, dict(done, output={"status": text})), text)                   # 5 output.status
            self.assertTrue(lim(200, dict(done, output={"error": text})), text)                    # 6 error text
            self.assertTrue(lim(200, dict(done, output={"error": {"message": text}})), text)
            self.assertTrue(lim(500, {"code": 500, "message": text}), text)
        self.assertFalse(lim(200, dict(done, output={"status": "found", "data": [{"summary": "I throttle engines"}]})))
        self.assertFalse(lim(200, dict(done, output=[{"firstName": "A"}])))
        self.assertFalse(lim(404, {"code": 404, "message": "Not Found"}))
        for body in (dict(done, output={"x": {"retry_after": 9}}), dict(done, output={"status": "too many requests"})):
            res = {"http_status": 200, "headers": {}, "body": body, "text": "", "error": ""}
            self.assertEqual(engine.classify(res)[0], "rate_limited")                              # before the ok branch
        res = {"http_status": 200, "headers": {}, "body": dict(done, output={"x": {"retry_after": 9}}), "text": "",
               "error": ""}
        self.assertEqual(engine.classify(res), ("rate_limited", 9.0))

    def test_old_rate_limit_replies_are_dropped_from_the_raw_cache(self):
        # an older run logged two replies as "ok": a good resolve, and a people reply that hides a rate limit
        old = os.path.join(self.runs_dir, "old")
        os.makedirs(old)
        good = run_body(self.fake, OB, RESOLVE, resolve_out("Northwind Grocers", "northwindgrocers.co.uk", "northwind-grocers"))
        bad = run_body(self.fake, OB, PEOPLE, {"status": "found", "data": [], "meta": {"retryAfter": 30}})
        people_input = {"body": {"company": {"linkedinUrl": "https://www.linkedin.com/company/northwind-grocers"},
                                 "filters": {"keywords": CFG["people_keywords"]["1"]}, "limit": 25}}
        with open(os.path.join(old, "replies.jsonl"), "w") as f:
            for n, (endpoint, inp, body) in enumerate([(RESOLVE, {"body": {"domain": "northwindgrocers.co.uk"}}, good),
                                                       (PEOPLE, people_input, bad)]):
                base = {"run_id": "old", "provider": OB, "endpoint": endpoint, "input": inp, "http_status": 200}
                f.write(json.dumps(dict(base, kind="reply", response=json.dumps(body))) + "\n")
                f.write(json.dumps(dict(base, kind="outcome", reply_line=2 * n + 1, outcome="ok")) + "\n")
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, {"status": "not_found"}))
        state = self.run_engine([ROW_A], cap=5.0)
        self.assertEqual(self.fake.keys_for(OB, RESOLVE), [])                    # the good reply was reused
        self.assertEqual(self.fake.keys_for(OB, PEOPLE)[0], K("c0001.2a.t1"))    # the bad one was not
        self.assertEqual(state["companies"][0]["linkedin_url"], "https://www.linkedin.com/company/northwind-grocers")


class Step1Tests(EngineCase):
    def company(self):
        return engine.make_company(1, dict(ROW_B))

    def test_1a_rejects_a_wrong_name_even_on_the_exact_domain(self):
        c = self.company()
        body = {"output": resolve_out("Kite & Key Clothing store", "brightwell.example", "kite-key-clothing")}
        self.assertTrue(engine.same_domain(body["output"]["company"]["domain"], c["domain"]))
        self.assertFalse(engine.handle_1a({}, {"item": c}, {}, body, "r"))
        self.assertEqual(c["linkedin_url"], "")
        self.assertTrue(engine.handle_1a({}, {"item": c}, {}, {"output": resolve_out(
            "Brightwell Energy", "brightwell.example", "brightwell-energy")}, "r"))

    def test_1b_accepts_same_domain_or_name(self):
        other_name = {"output": resolve_out("BWE Holdings Two", "www.brightwell.example", "bwe")}
        other_both = {"output": resolve_out("Kite & Key", "kite.example", "kite")}
        same_name = {"output": resolve_out("Brightwell Energy", "elsewhere.example", "brightwell-energy")}
        self.assertTrue(engine.handle_1b({}, {"item": self.company()}, {}, other_name, "r"))
        self.assertFalse(engine.handle_1b({}, {"item": self.company()}, {}, other_both, "r"))
        self.assertTrue(engine.handle_1b({}, {"item": self.company()}, {}, same_name, "r"))

    def test_1c_searches_the_domain_and_accepts_title_or_description(self):
        c = self.company()
        self.assertEqual(engine.build_1c({}, {"item": c}, {}), {"body": {
            "query": '"brightwell.example" site:linkedin.com/company', "region": "gb", "language": "en"}})
        self.assertIsNone(engine.build_1c({}, {"item": dict(c, domain="")}, {}))
        serp = lambda results: {"output": {"organic": results}}
        by_description = serp([
            {"link": "https://uk.linkedin.com/company/kite-key", "title": "Kite & Key", "description": "Clothing."},
            {"link": "https://uk.linkedin.com/in/someone", "title": "Brightwell Energy", "description": ""},
            {"link": "https://uk.linkedin.com/company/bwe-power?trk=x", "title": "BWE Power | LinkedIn",
             "description": "Website: http://www.Brightwell.example Industry: Utilities"}])
        self.assertTrue(engine.handle_1c({}, {"item": c}, {}, by_description, "r"))
        self.assertEqual((c["linkedin_url"], c["linkedin_source"]), ("https://www.linkedin.com/company/bwe-power", "mrscraper"))
        c2 = self.company()
        by_title = serp([{"link": "https://www.linkedin.com/company/brightwell-energy", "title": "Brightwell Energy | LinkedIn"}])
        self.assertTrue(engine.handle_1c({}, {"item": c2}, {}, by_title, "r"))
        c3 = self.company()
        neither = serp([{"link": "https://uk.linkedin.com/company/kite-key", "title": "Kite & Key", "description": "x"}])
        self.assertFalse(engine.handle_1c({}, {"item": c3}, {}, neither, "r"))


class LinkedInShapeTests(unittest.TestCase):
    def test_every_accepted_shape(self):
        n = engine.normalize_linkedin
        cases = {
            "uk.linkedin.com/in/jane-doe-1a2b3c": "https://www.linkedin.com/in/jane-doe-1a2b3c",
            "https://www.linkedin.com/in/jane-doe/": "https://www.linkedin.com/in/jane-doe",
            "linkedin.com/in/jane-doe?trk=x": "https://www.linkedin.com/in/jane-doe",
            "/in/jos%C3%A9-garc%C3%ADa": "https://www.linkedin.com/in/josé-garcía",
            "https://www.linkedin.com/in/jos%C3%A9-garc%C3%ADa": "https://www.linkedin.com/in/josé-garcía",
            "https%3A%2F%2Fuk.linkedin.com%2Fin%2Fhale-ibsen-5&rut=8f2a9c": "https://www.linkedin.com/in/hale-ibsen-5",
            "/in/ACwAAAB12xyz": "https://www.linkedin.com/in/ACwAAAB12xyz",
            "https://www.linkedin.com/in/ACwAAAB12xyz": "https://www.linkedin.com/in/ACwAAAB12xyz",
            "/pub/john-smith/1a/2b/3c": "https://www.linkedin.com/pub/john-smith/1a/2b/3c",
            "http://www.linkedin.com/pub/John-Smith/1A/2b/3c?trk=x": "https://www.linkedin.com/pub/john-smith/1a/2b/3c",
            "m.linkedin.com/in/x": "https://www.linkedin.com/in/x",
            "mobile.linkedin.com/in/x_y": "https://www.linkedin.com/in/x_y",
            "https://uk.linkedin.com/company/-tesco": "https://www.linkedin.com/company/-tesco",
            "/in/name/en": "https://www.linkedin.com/in/name",
            "https://de.linkedin.com/in/name/?originalSubdomain=uk": "https://www.linkedin.com/in/name",
            "http://ca.linkedin.com/in/Jane-Doe": "https://www.linkedin.com/in/jane-doe",
            "https://www.linkedin.com/showcase/acme-cloud/": "https://www.linkedin.com/showcase/acme-cloud",
            "https://www.linkedin.com/school/leeds-uni/": "https://www.linkedin.com/school/leeds-uni",
            "//duckduckgo.com/l/?uddg=https%3A%2F%2Fuk.linkedin.com%2Fin%2Fhale-ibsen-5&rut=8f2a9c":
                "https://www.linkedin.com/in/hale-ibsen-5",
            "https://www.bing.com/ck/a?!&&p=abc&u=a1aHR0cHM6Ly91ay5saW5rZWRpbi5jb20vaW4vaGFsZS1pYnNlbi01&ntb=1":
                "https://www.linkedin.com/in/hale-ibsen-5",
        }
        for raw, want in cases.items():
            self.assertEqual(n(raw), want, raw)
        for end in '/?#&;="\'<>) ':                                      # the slug ends at the first such character
            self.assertEqual(n("see https://www.linkedin.com/in/jane-doe%stail" % end),
                             "https://www.linkedin.com/in/jane-doe", repr(end))
        for raw in ("", "https://example.test/in/x", "https://notlinkedin.com/in/x", "linkedin.com/jobs/view/1",
                    "https://evil.example/linkedin.com.fake/in/x", "foo.bar.linkedin.com.evil.test/in/x"):
            self.assertEqual(n(raw), "", raw)

    def test_person_key(self):
        self.assertEqual(engine.slug("/in/ACwAAAB12xyz"), "ACwAAAB12xyz")
        self.assertEqual(engine.slug("https://uk.linkedin.com/in/Jane-Doe/en"), "jane-doe")
        self.assertEqual(engine.slug("linkedin.com/pub/john-smith/1a/2b/3c"), "john-smith/1a/2b/3c")
        self.assertTrue(engine.person_url("linkedin.com/pub/john-smith/1a/2b/3c"))
        self.assertEqual(engine.person_url("linkedin.com/company/acme"), "")

    def test_bing_wrapped_links_in_a_page(self):
        p = {"name": "Hale Ibsen", "ctx": "Brightwell Energy"}
        page = ("[Hale Ibsen - Security Architect | LinkedIn](https://www.bing.com/ck/a?!&&p=1f&"
                "u=a1aHR0cHM6Ly91ay5saW5rZWRpbi5jb20vaW4vaGFsZS1pYnNlbi01&ntb=1)")
        self.assertEqual(engine.pick_confident(p, engine.urls_near_name(p, page)),
                         "https://www.linkedin.com/in/hale-ibsen-5")


class OnlyPeopleTests(unittest.TestCase):
    DM = {"full_name": "Tobias Renn", "linkedin_url": "https://www.linkedin.com/in/tobias-renn-22"}

    def names(self, **sections):
        prof = profile("Tobias", "Renn", "tobias-renn-22", "x", **sections)
        return sorted((r["relationship_type"], r["name"]) for r in engine.extract_warm_paths(self.DM, prof, "ref"))

    def test_project_publication_patent_award_fixtures(self):
        got = self.names(
            projects=[{"title": "Cookie banner rebuild", "name": "Cookie Banner Rebuild",
                       "company": {"name": "Jane Company Person", "url": "https://www.linkedin.com/in/not-a-person"},
                       "associatedWith": {"name": "Northwind Grocers", "members": ["Hidden Person"]},
                       "client": {"name": "Brightwell Energy plc", "linkedinUrl": "https://www.linkedin.com/company/bwe"},
                       "teamMembers": [{"fullName": "Una Fairweather", "profileUrl": "https://uk.linkedin.com/in/una-f"},
                                       {"name": "Northwind Grocers Ltd"}, {"name": "Platform Team 2"},
                                       {"name": "Acme Showcase", "url": "https://www.linkedin.com/showcase/acme"}],
                       "sponsor": {"name": "Wren Castellan", "url": "https://www.linkedin.com/pub/wren-castellan/1a/2b/3c"}}],
            publications=[{"title": "Consent at scale", "publisher": {"name": "Synthetic Press House"},
                           "journal": {"name": "Journal of Synthetic Data"},
                           "coAuthors": ["Quentin Marsh", "IEEE", "Leeds University", "ACME DATA", "Madonna",
                                         "Rana Oyelaran-Smith", "One Two Three Four Five Six"],
                           "authors": [{"firstName": "Sven", "lastName": "Achterberg"}, {"name": "Tobias Renn"}]}],
            patents=[{"title": "Method for consent receipts", "issuer": {"name": "Edda Issuer Stone"},
                      "organisation": {"people": ["Org Person"]}, "institution": [{"fullName": "Insti Tute"}],
                      "coInventors": [{"name": "Ilka Brandt"}], "inventors": "Mads Okafor",
                      "assignee": {"name": "Brightwell Energy"}}],
            honorsAndAwards=[{"title": "Privacy Team of the Year", "issuedBy": "UK Data Awards",
                              "issuer": {"name": "UK Data Awards"}, "school": {"name": "Leeds School"},
                              "logo": {"name": "Logo Person"}, "recipients": ["Edda Stone", "UK Data Awards",
                                                                             "Privacy Council", "Tobias Renn"]}])
        self.assertEqual(got, [
            ("award_co_recipient", "Edda Stone"),
            ("patent_coinventor", "Ilka Brandt"), ("patent_coinventor", "Mads Okafor"),
            ("project_member", "Una Fairweather"), ("project_member", "Wren Castellan"),
            ("publication_coauthor", "Quentin Marsh"), ("publication_coauthor", "Rana Oyelaran-Smith"),
            ("publication_coauthor", "Sven Achterberg")])

    def test_names_must_look_like_a_person(self):
        for name in ("Edda Stone", "Mary J. Blige", "Jean-Luc van der Berg", "Dr. Ada Lovelace PhD"):
            self.assertTrue(engine.looks_like_person(name), name)
        for name in ("IEEE", "Madonna", "UK DATA AWARDS", "Northwind Grocers Ltd", "Acme Group", "Leeds University",
                     "Royal Society", "Agent 47", "The Privacy Council", "Oxford Press", "First Direct Bank",
                     "Smith and Jones Partners", "a b c d e f"):
            self.assertFalse(engine.looks_like_person(name), name)

    def test_recommendations_are_people_by_definition(self):
        got = self.names(givenRecommendations=[{"givenTo": "Cher", "description": "x"}],
                         receivedRecommendations=[{"givenBy": "Orla Venn", "description": "y"}])
        self.assertEqual(got, [("recommendation_given", "Cher"), ("recommendation_received", "Orla Venn")])


# ------------------------------------------------------------------ fix round 3

SERP = "/serp/google"


class Round3Tests(EngineCase):
    def serp_only(self, serp):
        """Step 1 reaches 1c (resolve finds nothing); everything after it finds nothing."""
        self.fake.on(OB, RESOLVE, lambda p, k: ok(self.fake, OB, RESOLVE, NOT_FOUND))
        self.fake.on("mrscraper", SERP, serp)
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, {"status": "not_found"}))
        self.fake.on("anyapi", "/linkedin.search_leads", lambda p, k: ok(
            self.fake, "anyapi", "/linkedin.search_leads", {"data": {"items": []}}))

    def serp_ledger(self):
        with open(self.path("ledger.csv"), newline="") as f:
            return [(r["idempotency_key"].rsplit(":", 1)[1], r["outcome"], r["cost_source"])
                    for r in csv.DictReader(f) if r["tool"] == "mrscraper"]

    # 1: a charged reply is final, also when it is a rate limit
    def test_charged_rate_limited_reply_is_final(self):
        def serp(payload, key):                                      # the provider said 429, Monid billed the call
            return 429, {"Retry-After": "10"}, run_body(self.fake, "mrscraper", SERP, {"organic": []}, micro=1000,
                                                        provider_http=429)

        self.serp_only(serp)
        t0 = self.clock.now()
        state = self.run_engine([ROW_A], cap=5.0)
        self.assertEqual(self.fake.keys_for("mrscraper", SERP), [K("c0001.1c")])   # old code: a new paid run per round
        self.assertEqual(state["spent"], 1000)
        self.assertEqual(state["companies"][0]["step1"], "failed")
        self.assertEqual(state["paused_until"]["mrscraper__serp-google"], t0 + 70)   # the tool still rests
        self.assertEqual(self.fake.gets, [])                         # the receipt is in the reply: no GET

    def test_one_receipt_get_for_a_rate_limited_run_without_a_receipt(self):
        n = {"calls": 0}

        def serp(payload, key):
            n["calls"] += 1
            if n["calls"] == 1:
                body = run_body(self.fake, "mrscraper", SERP, None, status="FAILED", provider_http=429)
                del body["billing"]
                return 429, {"Retry-After": "10"}, body
            return ok(self.fake, "mrscraper", SERP, {"organic": []}, micro=1000)

        self.serp_only(serp)
        state = self.run_engine([ROW_A], cap=5.0)
        self.assertEqual(len(self.fake.gets), 1)                     # it has a runId: one free GET, no receipt there
        self.assertEqual(self.fake.keys_for("mrscraper", SERP), [K("c0001.1c"), K("c0001.1c", 2)])   # stored: new key
        self.assertEqual(state["spent"], 1000)

    # 2: stuck, then a gateway 429 on the same key
    def stuck_then_429(self, minutes):
        n = {"calls": 0}

        def serp(payload, key):
            n["calls"] += 1
            if n["calls"] == 1:
                raise TimeoutError("timed out")                      # Monid may have run and billed this
            if n["calls"] == 2:
                return error(429, "RATE_LIMITED", {"Retry-After": "5"})
            return ok(self.fake, "mrscraper", SERP, {"organic": []}, micro=1000)

        self.serp_only(serp)
        return self.run_engine([ROW_A], cap=5.0, minutes=minutes)

    def test_stuck_then_gateway_429_keeps_the_key_and_books_the_charge_once(self):
        state = self.stuck_then_429(minutes=600)
        self.assertEqual(self.fake.keys_for("mrscraper", SERP), [K("c0001.1c")] * 3)   # old code: ..., :1, :2
        self.assertEqual(self.serp_ledger(), [("1", "stuck", "hold_carried"), ("1", "rate_limited", "no_charge"),
                                              ("1", "ok", "billing")])
        self.assertEqual((state["spent"], state["carried"]), (1000, 0))

    def test_stuck_hold_stays_reserved_through_a_gateway_429(self):
        state = self.stuck_then_429(minutes=1.5)                     # the bell rings during the break after the 429
        self.assertEqual(len(self.fake.keys_for("mrscraper", SERP)), 2)
        self.assertEqual(state["carried"], engine.to_micro(CFG["tools"]["mrscraper"]["hold"]))   # old code: 0
        self.assertEqual(state["spent"], 0)

    # 3: one attempt counter per request
    def test_two_jobs_with_the_same_request_never_share_a_try_key(self):
        def serp(payload, key):
            return 500, {}, run_body(self.fake, "mrscraper", SERP, None, micro=0, status="FAILED")

        self.serp_only(serp)
        rows = [dict(ROW_A, Account="Samename Trading", Domain="one.example"),
                dict(ROW_A, Account="Samename Trading", Domain="one.example")]
        state = self.run_engine(rows, cap=5.0)
        keys = [p["real_key"] for p in self.fake.posts if p["payload"]["endpoint"] == SERP]
        self.assertEqual([k.rsplit(":", 1)[1] for k in keys], ["1", "2"])    # two tries for the request, in all
        self.assertEqual(len(set(keys)), len(keys))                  # old code: job B sent :1 and :2 again
        self.assertEqual([c["step1"] for c in state["companies"]], ["failed", "failed"])

    def test_a_replayed_key_is_booked_once_across_a_rerun(self):
        self.resolve_ok()
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, {"status": "not_found"}, micro=4000))
        first = self.run_engine([ROW_A], cap=5.0)
        os.remove(self.path("replies.jsonl"))                        # as if the replies never reached the disk
        second = self.run_engine([ROW_A], cap=5.0)
        self.assertEqual(first["spent"], 12000)
        self.assertEqual(second["spent"], 12000)                     # seeded from the ledger; the replays cost 0
        self.assertEqual(len(self.fake.keys_for(OB, PEOPLE)), 6)

    def test_rerun_spend_counts_against_the_cap(self):
        rows = self.distinct_companies("ABCD")
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, {"status": "not_found"}, micro=25000))
        first = self.run_engine(rows[:2], cap=0.16)                  # 2 companies x 3 tiers x $0.025 = $0.15
        second = self.run_engine(rows, cap=0.16)                     # same --run-id: $0.01 left, no room for a call
        self.assertEqual(first["spent"], 150000)
        self.assertEqual(second["spent"], 150000)                    # old code: started again from 0
        self.assertEqual(len(self.fake.keys_for(OB, PEOPLE)), 6)

    # 6: a rerun never makes a third call
    def test_rerun_after_two_stuck_tries_makes_no_third_call(self):
        def route(payload, key):
            raise TimeoutError("timed out")

        self.fake.on(OB, RESOLVE, route)
        self.run_engine([ROW_A], cap=1.0)
        first = self.fake.keys_for(OB, RESOLVE)
        self.assertEqual(first, [K("c0001.1a")] * 2 + [K("c0001.1b")] * 2)
        state = self.run_engine([ROW_A], cap=1.0)
        self.assertEqual(self.fake.keys_for(OB, RESOLVE), first)     # old code: sent each key a third time
        self.assertEqual(state["companies"][0]["step1"], "failed")

    # 4: poll 429s can not hold a call forever
    def test_poll_429_forever_ends_as_stuck_within_one_extra_timeout(self):
        self.resolve_ok()
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, people_out(
            "Northwind Grocers", "northwind-grocers", [person_row("Maren Holt", "Data Protection Officer", "maren-holt-11")])))

        def route(payload, key):
            run_id = self.fake.new_id()
            self.fake.runs[run_id] = [(429, {"Retry-After": "30"}, {"code": 429, "message": "slow down",
                                                                    "errorCode": "RATE_LIMITED"})]
            return 202, {}, accepted(run_id)

        self.fake.on(APIFY, BY_NAME, route)
        self.run_engine([ROW_A], cap=1.0)                            # old code: never returns
        timeout = CFG["tools"]["apify_full_co"]["timeout_s"]
        first = [o for o in self.outcomes() if o["task_id"] == "c0001.d1.3a"]
        self.assertEqual([o["outcome"] for o in first], ["stuck", "stuck"])   # then the second try polls, then 3b
        post = [p for p in self.fake.posts if p["payload"]["endpoint"] == BY_NAME][0]
        gets = [g["t"] for g in self.fake.gets]
        first_call_gets = [t for t in gets if t - post["t"] <= 2 * timeout + CFG["poll_interval_s"]]
        self.assertGreater(first_call_gets[-1] - post["t"], timeout)             # the 429 waits were added ...
        self.assertGreaterEqual(min(t for t in gets if t not in first_call_gets) - first_call_gets[-1], 60)   # ... once

    # 7: a rate-limited reply in an old run is neither cached nor indexed
    def test_cache_load_checks_rate_limit_before_the_people_index(self):
        old = os.path.join(self.runs_dir, "old")
        os.makedirs(old)
        body = {"runId": "r", "status": "COMPLETED", "output": {
            "retryAfterSeconds": 30, "data": [{"full_name": "Quill Marlowe", "linkedin_url": "linkedin.com/in/quill-m"}]}}
        with open(os.path.join(old, "replies.jsonl"), "w") as f:
            f.write(json.dumps({"kind": "reply", "http_status": 200, "response": json.dumps(body)}) + "\n")
            f.write(json.dumps({"kind": "outcome", "outcome": "ok", "reply_line": 1, "provider": OB,
                                "endpoint": PEOPLE, "input": {"body": {}}}) + "\n")
        state = {"runs_dir": self.runs_dir, "cache": {}, "people_index": {}}
        engine.load_raw_cache(state)
        self.assertEqual((state["cache"], state["people_index"]), ({}, {}))

    # 8: engine columns can not overwrite input columns
    def test_input_column_named_like_an_engine_column_is_refused(self):
        self.assertEqual(engine.colliding_columns([dict(ROW_A, dm_rank="x", eng_notes="y", notes="fine")]),
                         ["dm_rank", "eng_notes"])
        with self.assertRaisesRegex(ValueError, "dm_rank"):
            self.run_engine([dict(ROW_A, dm_rank="x")])
        self.assertEqual(self.fake.posts, [])
        self.assertTrue(all(c.startswith(("eng_", "dm_")) for c in CFG["buyers_columns"]))

    def test_input_columns_called_notes_or_run_id_are_kept(self):
        self.fake.on(OB, RESOLVE, lambda p, k: ok(self.fake, OB, RESOLVE, NOT_FOUND))
        self.run_engine([dict(ROW_A, notes="my note", run_id="theirs", tier="A")], cap=0.0)
        _, rows = self.table("buyers_final.csv")
        self.assertEqual((rows[0]["notes"], rows[0]["run_id"], rows[0]["tier"]), ("my note", "theirs", "A"))
        self.assertEqual(rows[0]["eng_run_id"], "t1")

    # 9: only /company/ is a company page
    def test_school_and_showcase_pages_are_not_the_company(self):
        company = {"linkedin_url": "", "linkedin_source": ""}
        self.assertFalse(engine.set_company_linkedin(company, "https://www.linkedin.com/school/leeds-uni/", "x"))
        self.assertFalse(engine.set_company_linkedin(company, "linkedin.com/showcase/acme-cloud", "x"))
        self.assertEqual(company["linkedin_url"], "")
        self.assertTrue(engine.set_company_linkedin(company, "uk.linkedin.com/company/Acme-Cloud?trk=x", "x"))
        self.assertEqual(company["linkedin_url"], "https://www.linkedin.com/company/acme-cloud")

    # 10: names with initials
    def test_urls_near_name_matches_names_with_initials(self):
        near = lambda name, text: [e for e, _, _ in engine.urls_near_name({"name": name}, text)]
        self.assertEqual(near("J. R. Smith", "Speakers: [J. R. Smith](https://uk.linkedin.com/in/jr-smith-1)"), [True])
        self.assertEqual(near("J R Smith", "Speakers: [J. R. Smith](https://uk.linkedin.com/in/jr-smith-1)"), [True])
        self.assertEqual(near("J. R. Smith", "J R Smith | https://www.linkedin.com/in/jr-smith-1"), [True])
        self.assertEqual(near("Jane Roe", "Great post. Jane Roe (https://linkedin.com/in/jane-roe)"), [True])
        self.assertEqual(near("Jane Roe", "Mary Jane Roe (https://linkedin.com/in/jane-roe)"), [False])
        self.assertEqual(near("R. Smith", "J. R. Smith (https://linkedin.com/in/jr-smith-1)"), [False])



# ------------------------------------------------------------------ gateway 429 pause

class GatewayPauseTests(EngineCase):
    def flood(self, limit=3):
        """Resolve: the first batch gets gateway 429s for every call over `limit`; later batches are fine."""
        n = {"calls": 0}

        def route(payload, key):
            n["calls"] += 1
            if limit < n["calls"] <= 10:
                return error(429, "RATE_LIMITED", {"Retry-After": "5", "Ratelimit-Limit": "300", "Ratelimit-Reset": "17"})
            x = payload["input"]["body"]["domain"][2]
            return ok(self.fake, OB, RESOLVE, resolve_out("Northwind Grocers " + x.upper(), "ng%s.example" % x,
                                                          "northwind-grocers-" + x))

        rows = self.distinct_companies("abcdefghij")
        self.fake.on(OB, RESOLVE, route)
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, {"status": "not_found"}))
        self.fake.on("anyapi", "/linkedin.search_leads", lambda p, k: ok(
            self.fake, "anyapi", "/linkedin.search_leads", {"data": {"items": []}}))
        return rows

    def decide_after(self, sleeps, decision, seen):
        def on_sleep():
            seen["sleeps"] = seen.get("sleeps", 0) + 1
            if seen["sleeps"] == sleeps:
                seen["posts_while_waiting"] = len(self.fake.posts)
                seen["needs"] = json.load(open(self.path("needs_decision.json")))
                self.gateway_decision(decision)
        self.clock.on_sleep = on_sleep

    def batch_sizes(self):
        sizes = {}
        for r in self.lines("requests.jsonl"):
            sizes[r["batch"]] = sizes.get(r["batch"], 0) + 1
        return [sizes[b] for b in sorted(sizes)]

    def test_pause_fires_and_no_batch_is_sent_while_waiting_then_resume(self):
        rows, seen = self.flood(), {}
        self.decide_after(40, {"action": "resume"}, seen)           # 40 looks of 5 s: 200 s without an answer
        state = self.run_engine(rows, cap=5.0, gateway_ok=False)
        self.assertEqual(seen["posts_while_waiting"], 10)            # only the first batch; nothing sent while waiting
        needs = seen["needs"]
        self.assertEqual((needs["tool"], needs["batch"], needs["calls_sent"], needs["gateway_429s"]),
                         ("gateway_rate_limit", 1, 10, 7))
        self.assertEqual((needs["ratelimit_limit"], needs["ratelimit_reset"]), (["300"], ["17"]))
        self.assertEqual(len([o for o in self.out if o.startswith("NEEDS_DECISION tool=gateway_rate_limit")]), 1)
        self.assertEqual(state["max_in_flight"], 600)                # plain resume: the same max_in_flight
        self.assertEqual([c["step1"] for c in state["companies"]], ["ok"] * 10)      # the run went on and finished
        self.assertEqual(sum(1 for j in state["jobs"] if not j["done"]), 0)
        applied = [f for f in os.listdir(os.path.join(self.runs_dir, "t1", "decisions")) if ".applied-" in f]
        self.assertEqual(len(applied), 1)                            # renamed like the other decisions

    def test_resume_with_60_caps_the_next_batches_at_60(self):
        rows = self.distinct_companies([chr(97 + i) + chr(97 + j) for i in range(8) for j in range(25)])   # 200
        n = {"calls": 0}

        def route(payload, key):
            n["calls"] += 1
            if n["calls"] == 1:
                return error(429, "RATE_LIMITED", {"Retry-After": "5"})
            return ok(self.fake, OB, RESOLVE, NOT_FOUND)

        self.fake.on(OB, RESOLVE, route)
        self.decide_after(1, {"action": "resume", "max_in_flight": 60}, {})
        state = self.run_engine(rows, cap=0.0, minutes=30, gateway_ok=False)
        sizes = self.batch_sizes()
        self.assertEqual(sizes[0], 200)                              # before the decision: up to 600
        self.assertEqual(max(sizes[1:]), 60)                         # from the next batch on: 60
        with open(self.path("status.json")) as f:
            self.assertEqual(json.load(f)["max_in_flight"], 60)
        self.assertEqual(state["max_in_flight"], 60)
        self.assertEqual(CFG["max_in_flight"], 600)                  # the config value is untouched

    def test_invalid_decisions_keep_waiting(self):
        rows, seen = self.flood(), {}
        self.decide_after(1, {"action": "resume", "max_in_flight": 601}, seen)
        state = self.run_engine(rows, cap=5.0, minutes=10, gateway_ok=False)
        self.assertEqual(len(self.fake.posts), 10)
        self.assertIsNotNone(state["gateway_wait"])

    def test_pause_fires_again_unless_dont_ask_again(self):
        def run(decision):
            n = {"calls": 0}

            def route(payload, key):
                n["calls"] += 1
                if n["calls"] in (1, 12):                            # a gateway 429 in the first and in a later batch
                    return error(429, "RATE_LIMITED", {"Retry-After": "5"})
                return ok(self.fake, OB, RESOLVE, NOT_FOUND)

            self.fake.on(OB, RESOLVE, route)
            self.out.clear()

            def on_sleep():                                          # answer every question the same way
                if os.path.exists(self.path("needs_decision.json", decision["id"])):
                    self.gateway_decision(decision["answer"], decision["id"])
            self.clock.on_sleep = on_sleep
            rows = [dict(ROW_A, Account="Co %d" % i, Domain="%s%d.example" % (decision["id"], i)) for i in range(10)]
            self.run_engine(rows, cap=0.0, minutes=60, run_id=decision["id"], gateway_ok=False)
            return len([o for o in self.out if o.startswith("NEEDS_DECISION tool=gateway_rate_limit")])

        self.assertEqual(run({"id": "ask", "answer": {"action": "resume"}}), 2)
        self.assertEqual(run({"id": "quiet", "answer": {"action": "resume", "dont_ask_again": True}}), 1)

    def test_bell_during_the_wait_ends_cleanly(self):
        rows = self.flood()
        state = self.run_engine(rows, cap=5.0, minutes=10, gateway_ok=False)   # nobody answers
        self.assertEqual(len(self.fake.posts), 10)                   # no batch after the one with the 429s
        with open(self.path("summary.json")) as f:
            summary = json.load(f)
        self.assertEqual(summary["end_reason"], "time bell")
        self.assertIn("gateway_rate_limit", summary["needs_decision"])
        header, buyers = self.table("buyers_final.csv")
        self.assertEqual(len(buyers), 10)                            # the files are written
        self.assertLess(self.clock.now() - state["started"], 10 * 60 + 2 * CFG["idle_poll_s"])

    def test_sigint_during_the_wait_ends_cleanly(self):
        rows, stop = self.flood(), threading.Event()
        n = {"sleeps": 0}

        def on_sleep():
            n["sleeps"] += 1
            if n["sleeps"] == 3:
                stop.set()
        self.clock.on_sleep = on_sleep
        self.run_engine(rows, cap=5.0, minutes=600, stop=stop, gateway_ok=False)
        with open(self.path("summary.json")) as f:
            self.assertEqual(json.load(f)["end_reason"], "signal")
        self.assertEqual(len(self.fake.posts), 10)



# ------------------------------------------------------------------ final money fixes

class MoneyFixTests(EngineCase):
    serp_only = Round3Tests.serp_only

    def limited_run(self, with_get_receipt):
        def serp(payload, key):                                      # provider 429 in a run body, no inline receipt
            body = run_body(self.fake, "mrscraper", SERP, {"error": "Too Many Requests"}, provider_http=429)
            del body["billing"]
            if with_get_receipt:                                     # ... but Monid billed it: the GET shows the cost
                self.fake.runs[body["runId"]] = [(200, {}, dict(body, cost={"value": 0.001, "currency": "USD"}))]
            return 429, {"Retry-After": "5"}, body

        self.serp_only(serp)
        return self.run_engine([ROW_A], cap=5.0)

    # 1
    def test_rate_limited_run_charged_on_the_get_receipt_is_final(self):
        state = self.limited_run(with_get_receipt=True)
        self.assertEqual(self.fake.keys_for("mrscraper", SERP), [K("c0001.1c")])   # old code: a new paid run per round
        self.assertEqual(len(self.fake.gets), 1)
        self.assertEqual(state["spent"], 1000)

    def test_at_most_five_rate_limit_resends_per_request(self):
        state = self.limited_run(with_get_receipt=False)
        self.assertEqual(self.fake.keys_for("mrscraper", SERP), [K("c0001.1c", a) for a in range(1, 7)])   # 1 + 5
        self.assertEqual(state["companies"][0]["step1"], "failed")   # then the next tool; old code: until the bell
        self.assertEqual(CFG["max_rate_limit_resends"], 5)

    # 2
    def test_rerun_after_a_crash_before_the_ledger_seeds_spent_from_the_outcome_lines(self):
        self.resolve_ok()
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE, {"status": "not_found"}, micro=25000))
        real = engine.process_result

        def crash(state, call, res, counts):
            if call["endpoint"] == PEOPLE:
                raise RuntimeError("the machine dies: the reply is on disk, its ledger row is not")
            return real(state, call, res, counts)

        engine.process_result = crash
        try:
            with self.assertRaises(RuntimeError):
                self.run_engine([ROW_A], cap=5.0)
        finally:
            engine.process_result = real
        with open(self.path("ledger.csv"), newline="") as f:
            self.assertEqual(sum(float(r["cost_usd"]) for r in csv.DictReader(f)), 0)   # the ledger knows nothing
        line = [o for o in self.outcomes() if o["endpoint"] == PEOPLE][0]
        self.assertEqual((line["cost_micro"], line["cost_source"]), (25000, "billing"))
        state = self.run_engine([ROW_A], cap=0.03)                   # same --run-id
        self.assertEqual(state["spent"], 25000)                      # old code: 0, so the cap forgot the charge
        self.assertEqual(len(self.fake.keys_for(OB, PEOPLE)), 1)     # tier 2 ($0.025) no longer fits under $0.03

    # 3
    def test_stuck_hold_is_booked_when_the_second_try_gets_a_gateway_error(self):
        n = {"calls": 0}

        def serp(payload, key):
            n["calls"] += 1
            if n["calls"] == 1:
                raise TimeoutError("timed out")                      # Monid may have run and billed this
            return error(503, "UNAVAILABLE")                         # no runId: says nothing about that run

        self.serp_only(serp)
        state = self.run_engine([ROW_A], cap=5.0)
        hold = engine.to_micro(CFG["tools"]["mrscraper"]["hold"])
        with open(self.path("ledger.csv"), newline="") as f:
            rows = [(r["outcome"], r["cost_source"]) for r in csv.DictReader(f) if r["tool"] == "mrscraper"]
        self.assertEqual(rows, [("stuck", "hold_carried"), ("error", "no_run"), ("stuck_settled", "hold")])
        self.assertEqual((state["spent"], state["carried"]), (hold, 0))   # old code: (0, 0), the hold was dropped

    # 4
    def test_409_key_in_use_is_not_a_try(self):
        n = {"calls": 0}

        def serp(payload, key):
            n["calls"] += 1
            if n["calls"] == 1:
                return error(409, "IDEMPOTENCY_KEY_IN_USE")
            return 500, {}, run_body(self.fake, "mrscraper", SERP, None, micro=0, status="FAILED")

        self.serp_only(serp)
        self.run_engine([ROW_A], cap=5.0)
        posts = [p for p in self.fake.posts if p["payload"]["endpoint"] == SERP]
        # the 409, the same key again 60 s later (try 1), then the second try with a new key. old code: no :2
        self.assertEqual([p["key"] for p in posts], [K("c0001.1c"), K("c0001.1c"), K("c0001.1c", 2)])
        self.assertGreaterEqual(posts[1]["t"] - posts[0]["t"], 60)
        self.assertEqual(engine.classify({"error": "", "http_status": 409, "headers": {}, "text": "",
                                          "body": {"code": 409, "errorCode": "IDEMPOTENCY_KEY_IN_USE"}}), ("in_use", None))
        self.assertEqual(engine.next_action({"tries": 2}, "in_use", False), "retry_same_key")


if __name__ == "__main__":
    unittest.main()
