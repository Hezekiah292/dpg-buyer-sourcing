"""Offline tests for engine.py: fake transport, fake clock, synthetic fixtures. No network, no real waiting.

Every name, company and URL below is made up. The reply shapes copy the real Monid shapes
(outbound.dev resolve/people, apify harvestapi run, mrscraper serp, Monid Error, 202 RunAccepted).
"""
import csv
import json
import os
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
                fn = self.routes.get((payload["provider"], payload["endpoint"]))
                status, hdrs, obj = fn(payload, key) if fn else error(404, "NOT_FOUND")
            else:
                run_id = url.rsplit("/", 1)[1]
                with self.lock:
                    self.gets.append({"run_id": run_id, "t": self.clock.now()})
                    steps = self.runs[run_id]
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

ROW_A = {"Company name": "Northwind Grocers Ltd", "Domain": "northwindgrocers.co.uk",
         "Industry": "Retail", "UK HQ city": "Leeds"}
ROW_B = {"Company name": "Brightwell Energy plc", "Domain": "brightwell.example",
         "Industry": "Energy", "UK HQ city": "Bristol"}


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

    def run_engine(self, rows, cap=5.0, minutes=600, run_id="t1", stop=None):
        return engine.run_engine(rows, cap, minutes, run_id, runs_dir=self.runs_dir,
                                 transport_fn=self.fake.transport, clock=self.clock.now,
                                 sleep=self.clock.sleep, stop=stop, out=self.out.append)

    def path(self, name, run_id="t1"):
        return os.path.join(self.runs_dir, run_id, name)

    def lines(self, name, run_id="t1"):
        with open(self.path(name, run_id), encoding="utf-8") as f:
            return [json.loads(x) for x in f]

    def table(self, name, run_id="t1"):
        with open(self.path(name, run_id), newline="", encoding="utf-8") as f:
            rows = list(csv.reader(f))
        return rows[0], [dict(zip(rows[0], r)) for r in rows[1:]]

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
        self.assertEqual(engine.reply_cost(self.res(503, {"code": 503}), 24000), (24000, "hold"))
        self.assertEqual(engine.reply_cost(self.res(400, {"code": 400, "errorCode": "MAX_COST_EXCEEDED"}), 24000),
                         (0, "no_run"))

    def test_outcomes(self):
        c = lambda *a, **k: engine.classify(self.res(*a, **k))[0]
        done = {"runId": "r", "status": "COMPLETED", "providerResponse": {"httpStatus": 200}}
        self.assertEqual(c(200, done), "ok")
        self.assertEqual(c(402, {"code": 402, "errorCode": "WALLET_INSUFFICIENT_FUNDS"}), "wallet")
        for s in (400, 404, 410, 422):
            self.assertEqual(c(s, {"code": s}), "cant")
        self.assertEqual(c(200, {"runId": "r", "status": "BLOCKED"}), "cant")
        self.assertEqual(c(403, dict(done, providerResponse={"httpStatus": 403})), "cant")
        for s in (500, 502, 503):
            self.assertEqual(c(s, {"code": s}), "error")
        self.assertEqual(c(200, {"runId": "r", "status": "FAILED"}), "error")
        self.assertEqual(c(408, {"runId": "r", "status": "TIMED_OUT"}), "error")
        self.assertEqual(c(None, None, error="network: boom"), "error")
        self.assertEqual(c(None, None, error="timeout"), "stuck")
        self.assertEqual(engine.classify(self.res(429, {"code": 429}, {"Retry-After": "30"})), ("rate_limited", 30.0))
        self.assertEqual(engine.classify(self.res(429, dict(done, providerResponse={"httpStatus": 429},
                                                            output={"retryAfterSeconds": 12}))),
                         ("rate_limited", 12.0))
        self.assertEqual(engine.classify(self.res(429, {"code": 429})), ("rate_limited", None))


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
        self.assertEqual(len(self.lines("replies.jsonl")), 3000)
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

    def test_spend_cap_is_never_exceeded(self):
        self.resolve_ok()
        rows_out = [person_row("Person %d" % i, "Store Manager", "person-%d" % i) for i in range(25)]
        self.fake.on(OB, PEOPLE, lambda p, k: ok(self.fake, OB, PEOPLE,
                                                 people_out("Northwind Grocers", "northwind-grocers", rows_out),
                                                 micro=25000))
        rows = [dict(ROW_A, **{"Company name": "Northwind Grocers %s" % x}) for x in "ABCDEFGH"]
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
        self.assertTrue(os.path.isfile(self.path("buyers_final.csv")))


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
        self.assertEqual(len(on_disk), 1)                # the raw line was already there when the parser ran
        self.assertEqual(on_disk[0]["response"]["output"]["company"]["name"], "Northwind Grocers")
        line = self.lines("replies.jsonl")[0]
        for field in ("ts", "run_id", "task_id", "item_id", "step", "tool", "provider", "endpoint",
                      "idempotency_key", "input", "http_status", "retry_after_header", "monid_run_id",
                      "response", "outcome"):
            self.assertIn(field, line)
        self.assertEqual((line["outcome"], line["task_id"], line["http_status"]), ("ok", "c0001.1a", 200))
        self.assertEqual(line["input"], {"body": {"domain": "northwindgrocers.co.uk"}})
        self.assertEqual(len(state["parse_errors"]), 1)  # the engine went on to the next tool
        self.assertEqual(self.lines("requests.jsonl")[0]["task_id"], "c0001.1a")

    def test_non_json_reply_is_kept_as_raw_text(self):
        calls = []

        def transport(method, url, headers, body, timeout):
            calls.append(url)
            return 200, {}, b"<html>gateway says hello</html>"

        self.fake.transport = transport
        self.run_engine([ROW_A], cap=0.0)
        lines = self.lines("replies.jsonl")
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
        strip = lambda rows: [{k: v for k, v in r.items() if k != "run_id"} for r in rows]
        self.assertEqual(strip(rows1), strip(rows2))
        self.assertEqual([r["dm_full_name"] for r in rows2], ["Tobias Renn", "Maren Holt", "Ilse Varga"])
        self.assertEqual(len(self.lines("replies.jsonl", "t1")), 2)  # raw file of run 1 untouched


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
        self.assertEqual(posts[0]["key"], "t1:c0001.1a:1")
        self.assertGreaterEqual(posts[1]["t"] - posts[0]["t"], 60)
        self.assertEqual([l["outcome"] for l in self.lines("replies.jsonl")], ["stuck", "ok"])
        self.assertEqual(state["companies"][0]["step1"], "ok")

    def test_two_stuck_retries_then_next_tool(self):
        def route(payload, key):
            if "domain" in payload["input"]["body"]:
                raise TimeoutError("timed out")
            return ok(self.fake, OB, RESOLVE, NOT_FOUND)

        self.fake.on(OB, RESOLVE, route)
        self.run_engine([ROW_A], cap=0.0)
        keys = self.fake.keys_for(OB, RESOLVE)
        self.assertEqual(keys, ["t1:c0001.1a:1"] * 3 + ["t1:c0001.1b:1"])   # first try + 2 stuck retries, then 1b
        times = [p["t"] for p in self.fake.posts]
        self.assertGreaterEqual(times[1] - times[0], 60)
        self.assertGreaterEqual(times[2] - times[1], 60)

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
        self.assertEqual(apify_posts, ["t1:c0001.d1.3a:1"])          # one POST only: the retry polls the runId
        outcomes = [(l["task_id"], l["outcome"]) for l in self.lines("replies.jsonl") if l["step"] == 3]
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
        self.assertEqual(self.fake.keys_for(OB, RESOLVE), ["t1:c0001.1a:1", "t1:c0001.1a:2", "t1:c0001.1b:1"])
        self.assertGreaterEqual(self.fake.posts[1]["t"] - self.fake.posts[0]["t"], 60)

    def test_400_moves_to_next_tool_at_once(self):
        def route(payload, key):
            if "domain" in payload["input"]["body"]:
                return error(400, "MAX_COST_EXCEEDED")
            return ok(self.fake, OB, RESOLVE, NOT_FOUND)

        self.fake.on(OB, RESOLVE, route)
        self.run_engine([ROW_A], cap=0.0)
        self.assertEqual(self.fake.keys_for(OB, RESOLVE), ["t1:c0001.1a:1", "t1:c0001.1b:1"])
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
        self.assertEqual(posts[0]["key"], posts[1]["key"])           # the task stays on the tool
        self.assertGreaterEqual(posts[1]["t"] - posts[0]["t"], 90)
        self.assertEqual(self.lines("replies.jsonl")[0]["retry_after_header"], "30")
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
        self.assertEqual(self.fake.keys_for("mrscraper", "/serp/google"), ["t1:c0001.1c:1"] * 2)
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


class BellTests(EngineCase):
    def test_time_bell_no_new_batch_but_batch_in_flight_finishes(self):
        def slow(payload, key):
            self.clock.sleep(4000)                                   # the deadline (60 min) passes mid-flight
            return ok(self.fake, OB, RESOLVE, resolve_out("Northwind Grocers", "northwindgrocers.co.uk",
                                                          "northwind-grocers"))

        self.fake.on(OB, RESOLVE, slow)
        self.fake.on(OB, PEOPLE, lambda p, k: self.fail("a new batch started after the bell"))
        state = self.run_engine([ROW_A, ROW_B], cap=5.0, minutes=60)
        replies = self.lines("replies.jsonl")
        self.assertEqual([r["outcome"] for r in replies], ["ok", "ok"])   # the batch in flight finished
        self.assertEqual(state["batch_no"], 1)
        header, rows = self.table("buyers_final.csv")
        self.assertEqual(header, CFG["buyers_columns"])
        self.assertEqual(len(rows), 2)
        self.assertIn("not finished", rows[0]["notes"])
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
        self.assertEqual(len(self.lines("replies.jsonl")), 2)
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
            if q == "Brightwell Energy plc site:linkedin.com/company":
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
        self.assertEqual(header, [
            "run_id", "company_name", "domain", "industry", "uk_hq_city", "company_linkedin_url",
            "company_linkedin_source", "dm_rank", "tier", "tier_name", "title_family", "dm_full_name",
            "dm_first_name", "dm_last_name", "dm_title", "dm_linkedin_url", "dm_location", "dm_headline",
            "dm_summary", "dm_found_by", "profile_found_by", "warm_path_count", "notes"])
        self.assertEqual([(b["company_name"], b["dm_rank"], b["dm_full_name"], b["title_family"]) for b in buyers], [
            ("Northwind Grocers Ltd", "1", "Tobias Renn", "Head of Privacy"),
            ("Northwind Grocers Ltd", "2", "Maren Holt", "Data Protection Officer"),
            ("Northwind Grocers Ltd", "3", "Ilse Varga", "Privacy Counsel"),
            ("Brightwell Energy plc", "1", "Casper Dunmore", "CISO")])
        a, b = buyers[0], buyers[3]
        self.assertEqual((a["company_linkedin_url"], a["company_linkedin_source"]),
                         ("https://www.linkedin.com/company/northwind-grocers", "ob_resolve_domain"))
        self.assertEqual((a["tier"], a["tier_name"], a["dm_found_by"], a["profile_found_by"]),
                         ("1", "Primary", "ob_people", "apify_full_co"))
        self.assertEqual(a["dm_linkedin_url"], "https://www.linkedin.com/in/tobias-renn-22")
        self.assertEqual(a["dm_headline"], "Head of Privacy at Northwind Grocers")
        self.assertEqual([x["warm_path_count"] for x in buyers], ["3", "1", "0", "1"])
        self.assertEqual(buyers[2]["profile_found_by"], "apify_full_name")       # found by 3b
        self.assertEqual((b["company_linkedin_url"], b["company_linkedin_source"]),
                         ("https://www.linkedin.com/company/brightwell-energy", "mrscraper"))
        self.assertEqual((b["tier"], b["tier_name"], b["dm_found_by"]), ("2", "Technical", "anyapi_leads"))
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
        replies = self.lines("replies.jsonl")
        run_id, ref = got["Petra Lind"]["evidence"].split("/replies.jsonl:")
        src = replies[int(ref) - 1]
        self.assertEqual((run_id, src["task_id"], src["outcome"]), ("t1", "c0001.d1.3a", "ok"))
        self.assertEqual(src["response"]["output"][0]["givenRecommendations"][0]["givenTo"], "Petra Lind")

        # exact request bodies (spot checks against the spec)
        by_task = {r["task_id"]: r for r in self.lines("requests.jsonl")}
        self.assertEqual(by_task["c0001.2a.t1"]["input"], {"body": {
            "company": {"linkedinUrl": "https://www.linkedin.com/company/northwind-grocers"},
            "filters": {"keywords": ["privacy", "data protection", "dpo", "data protection officer"]}, "limit": 25}})
        self.assertNotIn("c0001.2a.t2", by_task)          # 3 tier-1 candidates: tiers 2 and 3 are not searched
        self.assertEqual(by_task["c0002.2a.t2"]["input"]["body"]["filters"]["job_title_levels"],
                         ["cxo", "vp", "director", "manager", "owner", "partner"])
        self.assertEqual(by_task["c0002.1c"]["input"], {"body": {
            "query": "Brightwell Energy plc site:linkedin.com/company", "region": "gb", "language": "en"}})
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

    def test_async_202_poll_completed(self):
        self.world()
        self.run_engine([ROW_A], cap=5.0)
        line = [l for l in self.lines("replies.jsonl") if l["task_id"] == "c0001.d1.3a"][0]
        self.assertEqual((line["http_status"], line["outcome"]), (200, "ok"))
        self.assertEqual(line["response"]["status"], "COMPLETED")
        self.assertIsInstance(line["response"]["output"], list)
        run_id = line["monid_run_id"]
        polls = [g for g in self.fake.gets if g["run_id"] == run_id]
        self.assertEqual(len(polls), 2)                              # RUNNING, then COMPLETED
        self.assertEqual(polls[1]["t"] - polls[0]["t"], CFG["poll_interval_s"])
        self.assertEqual(len([k for k in self.fake.keys_for(APIFY, BY_NAME) if k == "t1:c0001.d1.3a:1"]), 1)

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
        self.assertEqual((rows[0]["company_name"], rows[0]["dm_full_name"], rows[0]["dm_rank"]),
                         ("Brightwell Energy plc", "", ""))
        self.assertIn("no decision maker found", rows[0]["notes"])
        self.assertIn("step 1 failed", rows[0]["notes"])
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

    def test_read_companies_csv_and_tsv(self):
        with tempfile.TemporaryDirectory() as d:
            for name, sep in (("a.csv", ","), ("a.tsv", "\t")):
                path = os.path.join(d, name)
                with open(path, "w", newline="") as f:
                    w = csv.writer(f, delimiter=sep)
                    w.writerow(CFG["input_columns"])
                    w.writerow(["Northwind Grocers Ltd", "northwindgrocers.co.uk", "Retail", "Leeds"])
                    w.writerow(["Brightwell Energy plc", "brightwell.example", "Energy", "Bristol"])
                self.assertEqual(engine.read_companies(path), [ROW_A, ROW_B])
                self.assertEqual(engine.read_companies(path, limit=1), [ROW_A])
            bad = os.path.join(d, "bad.csv")
            with open(bad, "w") as f:
                f.write("Company,Domain\nx,y\n")
            with self.assertRaises(SystemExit):
                engine.read_companies(bad)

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


if __name__ == "__main__":
    unittest.main()
