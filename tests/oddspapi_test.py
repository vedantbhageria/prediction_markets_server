"""The OddsPapi source against a simulated server answering as its docs say.

    .venv/bin/python tests/oddspapi_test.py          # seconds; nothing leaves this machine
"""

import json
import os
import sys
import tempfile
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

ROOT = Path(__file__).resolve().parents[1]
TMP = Path(tempfile.mkdtemp())
KEY = "3f8a1c2e-0000-test-key"
NOW = datetime.now(timezone.utc).replace(microsecond=0)
START = NOW + timedelta(days=1)


def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%S.000Z")


calls, answers = [], {}


class Server(BaseHTTPRequestHandler):
    def do_GET(self):
        u = urlsplit(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        name = u.path.removeprefix("/v4/")
        calls.append((name, q))
        status, doc = answers[name](q) if name in answers else (404, {"error": {"code": "NOT_FOUND"}})
        body = json.dumps(doc).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


server = ThreadingHTTPServer(("127.0.0.1", 0), Server)
threading.Thread(target=server.serve_forever, daemon=True).start()
os.environ.update(PGSCHEMA="pm_oddspapi_test", REDIS_PREFIX="pmoptest:", PM_STATE_DIR=str(TMP),
                  STAKE_SOURCE="oddspapi", ODDSPAPI_KEY=KEY, STAKE_LEAGUES="", STAKE_POLL_SECONDS="300",
                  ODDSPAPI_URL=f"http://127.0.0.1:{server.server_port}", VIEWER_USER="", VIEWER_PASSWORD_HASH="")
sys.path.insert(0, str(ROOT))

import db                       # noqa: E402
import oddspapi as O            # noqa: E402
import settings                 # noqa: E402
import stake                    # noqa: E402
import store                    # noqa: E402

O.PAUSE = 0
failures = []


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f"  ({detail})" if detail and not ok else ""), flush=True)
    if not ok:
        failures.append(name)


def market(mid, sport, kind, period, handicap, names, prop=False):
    return {"marketId": mid, "marketName": "x", "playerProp": prop, "sportId": sport, "handicap": handicap,
            "period": period, "marketType": kind,
            "outcomes": [{"outcomeId": mid + i, "outcomeName": n} for i, n in enumerate(names)]}


MARKETS = [market(111, 11, "moneyline", "result", 0, ["1", "2"]), market(113, 11, "1x2", "fulltime", 0, ["1", "X", "2"]),
           market(116, 11, "totals", "result", 224.5, ["Over", "Under"]), market(118, 11, "totals", "p1", 50.5, ["Over", "Under"]),
           market(11356, 11, "spreads", "result", -3.5, ["1", "2"]), market(120, 11, "totals", "result", 0.5, ["Over", "Under"], True),
           market(101, 10, "1x2", "fulltime", 0, ["1", "X", "2"]), market(104, 10, "totals", "fulltime", 0, ["Yes", "No"])]


def priced(price, active=True):
    return {"players": {"0": {"active": active, "price": price, "changedAt": iso(NOW)}}}


def fixture(fid, tournament, a, b, book, starts=START, status=0):
    return {"fixtureId": fid, "participant1Id": a, "participant2Id": b, "tournamentId": tournament, "statusId": status,
            "startTime": iso(starts), "bookmakerOdds": {"stake": book} if book else {}}


def book(active=True, suspended=False, market_active=True):
    m = lambda *pairs: {"marketActive": market_active, "outcomes": {str(i): priced(p) for i, p in pairs}}
    return {"bookmakerIsActive": active, "suspended": suspended, "markets": {
        "111": m((111, 1.65), (112, 2.3)), "116": m((116, 1.91), (117, 1.91)), "118": m((118, 1.9), (119, 1.9)),
        "11356": m((11356, 1.9), (11357, 1.92)), "120": m((120, 1.5), (121, 2.5)), "999": m((999, 2), (1000, 2))}}


sub = {"subscription_id": "s", "is_active": True, "valid_until": None, "bookmakers": {"stake": {}, "bet365": {}},
       "sport_ids": [10, 11, 13, 14, 15], "request_limit": 250, "request_count": 20}
fixtures = []
answers.update({
    "account": lambda q: (200, {"current_subscription_id": "s", "subscriptions": [{**sub, "is_active": False}, sub]}),
    "markets": lambda q: (200, MARKETS),
    "participants": lambda q: (200, {"1": "Boston Celtics", "2": "Los Angeles Lakers"}),
    "odds-by-tournaments": lambda q: (200, [f for f in fixtures if str(f["tournamentId"]) in q["tournamentIds"].split(",")]),
})


def kalshi(*series):
    with db.cursor(dict_rows=False) as cur:
        for s in series:
            cur.execute("INSERT INTO kalshi_series (series_ticker) VALUES (%s)", (s,))
            cur.execute("INSERT INTO kalshi_events (event_ticker, series_ticker, raw) VALUES (%s, %s, '{}')", (s + "-E", s))
            cur.execute("INSERT INTO kalshi_markets (ticker, event_ticker, close_time, raw)"
                        " VALUES (%s, %s, now() + interval '3 days', '{}')", (s + "-M", s + "-E"))


def names():
    return [c[0] for c in calls]


def fails(fn):
    try:
        fn()
    except O.Failed as exc:
        return str(exc)
    return None


def again():
    """The next read, as if it were due."""
    calls.clear()
    return O.read()


def pieces():
    got = O.market_map(MARKETS)
    check("only full games, with the outcome names expected", set(got) == {"111", "116", "11356", "101"}, set(got))
    check("a soccer winner has its draw", got["101"][2] == {"101": "home", "102": "draw", "103": "away"})
    plan = {"limit": 250, "used": 20, "resets": NOW + timedelta(days=15)}
    gap = O.spacing(plan, 2, NOW)
    check("reads are spaced to last until the reset", abs(gap - 15 * 86400 / ((250 - 20 - 25) // 2)) < 1, gap)
    check("never faster than the poll setting", O.spacing({**plan, "limit": 10**7}, 1, NOW) == 300)
    check("none when only the reserve is left", O.spacing({**plan, "used": 224}, 2, NOW) is None)
    check("the free plan resets on the 1st, over the year's end too",
          O.account(datetime(2026, 12, 20, tzinfo=timezone.utc))["resets"] == datetime(2027, 1, 1, tzinfo=timezone.utc)
          and O.account(datetime(2026, 11, 30, tzinfo=timezone.utc))["resets"] == datetime(2026, 12, 1, tzinfo=timezone.utc))
    for name, b, want in (("an open price", book(), False), ("a suspended book", book(suspended=True), True),
                          ("a book it cannot refresh", book(active=False), True), ("a closed market", book(market_active=False), True)):
        check(name, {o["suspended"] for o in O.outcomes(b, got)} == {want})
    check("a price of 1 or none is left out", O.outcomes({"markets": {"111": {"outcomes": {
        "111": priced(1), "112": {"players": {}}}}}}, got) == [])


def reading():
    check("no Kalshi games: not a request but the free one", "no games" in (fails(O.read) or "")
          and names()[-1] == "account" and 0 < O.due_in() <= 300)
    kalshi("KXNBAGAME", "KXEPLGAME")
    fixtures[:] = [fixture("id1", 132, 1, 2, book()), fixture("id2", 132, 1, 2, None),
                   fixture("id3", 132, 2, 1, book(), starts=NOW - timedelta(hours=1)),
                   fixture("id4", 132, 2, 1, book(), status=1), fixture("id5", 132, 1, 2, book(), status=None)]
    calls.clear()
    read_at, n, outs = stake.sync()
    check("the first read: account, its lists, then one odds call",
          names() == ["account", "markets", "participants", "participants", "odds-by-tournaments"], names())
    q = calls[-1][1]
    check("for both leagues, and Stake only", q["tournamentIds"] == "132,17" and q["bookmaker"] == "stake", q)
    check("games to come that Stake prices", n == 2 and outs == 12, (n, outs))
    rows = {(o["market"], o["line"], o["side"]): o["odds"] for o in stake.outcomes() if o["event_id"] == "id1"}
    check("winner, spread and total, as stored", rows == {
        ("winner", 0, "home"): 1.65, ("winner", 0, "away"): 2.3, ("spread", -3.5, "home"): 1.9,
        ("spread", -3.5, "away"): 1.92, ("total", 224.5, "over"): 1.91, ("total", 224.5, "under"): 1.91}, rows)
    due = O.due_in()
    check("the next read waits its turn, and a restart knows", due > 300 and stake.due_in(None) > 300, due)
    check("what was spent is counted", O.usage()["used"] == 20 + 4, O.usage())
    again()
    check("the lists are not read again", names() == ["account", "odds-by-tournaments"], names())
    kalshi("KXNFLGAME", "KXNHLGAME", "KXNCAAMBGAME", "KXNCAAFGAME")
    again()
    n = [c[1]["tournamentIds"].count(",") + 1 for c in calls if c[0] == "odds-by-tournaments"]
    check("six leagues are two calls, five and one", n == [5, 1], n)
    settings.STAKE_LEAGUES = ["nba"]
    again()
    check("STAKE_LEAGUES narrows it", calls[-1][1]["tournamentIds"] == "132" and len(calls) == 2, calls[-1])

    fixtures.append(fixture("id9", 132, 1, 77, book()))
    doc = again()
    check("a team without a name is left out, its list not re-read within a week",
          len(doc["events"]) == 2 and "participants" not in names(), names())
    s = O._load()
    s["teams_at"]["11"] -= 8 * 86400
    O._save(s)
    answers["participants"] = lambda q: (200, {"1": "Boston Celtics", "2": "Los Angeles Lakers", "77": "Utah Jazz"})
    check("...and once it is older, it is", {e["away"] for e in again()["events"]} >= {"Utah Jazz"}, names())
    answers["odds-by-tournaments"] = lambda q: (404, {"error": {"code": "FIXTURE_NOT_FOUND"}})
    check("no fixtures at all is an empty read", again()["events"] == [])


def trouble():
    sub["request_count"] = 240
    calls.clear()
    text = fails(O.read)
    check("the allowance used up: nothing asked, and it waits for the reset",
          "240 of 250" in text and names() == ["account"] and O.due_in() > 0, text)
    sub["request_count"] = 20
    for status, doc, want in ((403, {"error": {"code": "RESTRICTED_ACCESS", "message": "Restricted bookmaker(s)."}}, "RESTRICTED_ACCESS"),
                              (429, {"error": {"code": "RATE_LIMITED", "retryMs": 400, "message": f"key {KEY}"}}, "RATE_LIMITED"),
                              (200, "x", "not the list"), (500, {}, "500")):
        answers["odds-by-tournaments"] = lambda q: (status, doc)
        text = fails(again)
        check(f"a {want} answer fails once, waits an hour and shows no key", want in text and KEY not in text
              and names().count("odds-by-tournaments") == 1 and O.due_in() > 3000, text)
    before = db.query("SELECT count(*) AS n FROM stake_outcomes")[0]["n"]
    import discover
    state = {}
    discover._stake(state)
    check("discovery keeps the odds it had", "Failed" in state["stake"]["error"] and KEY not in json.dumps(state)
          and db.query("SELECT count(*) AS n FROM stake_outcomes")[0]["n"] == before, state)
    sub["bookmakers"] = {"bet365": {}}
    check("a plan without Stake is said so", "does not include stake" in fails(O.account))
    sub["bookmakers"] = {}
    check("a plan that lists none is tried", O.account()["limit"] == 250)
    url, settings.ODDSPAPI_URL, O.time.sleep = settings.ODDSPAPI_URL, "http://127.0.0.1:9", lambda s: None
    text = fails(O.account)
    check("no connection: no key in what is said", "cannot connect" in text and KEY not in text, text)
    sent, real = [], O.requests.Session.get
    O.requests.Session.get = lambda self, *a, **kw: sent.append(kw["proxies"]) or real(self, url + "/v4/account")
    settings.ODDSPAPI_URL = "https://api.example.invalid"
    for proxy in ("", "socks5://127.0.0.1:1", "http://127.0.0.1:1"):
        settings.ODDSPAPI_PROXY = proxy
        check(f"proxy {proxy or 'unset'}: it does not connect", "no socks5h" in (fails(O.account) or "") and not sent, sent)
    settings.ODDSPAPI_PROXY = "socks5h://127.0.0.1:1"
    O.account()
    check("with one, every request goes through it", sent == [{k: "socks5h://127.0.0.1:1" for k in ("https", "http")}], sent)
    O.requests.Session.get = real
    settings.ODDSPAPI_URL, settings.ODDSPAPI_KEY = url, ""
    calls.clear()
    check("no key: nothing is sent", "no ODDSPAPI_KEY" in fails(O.read) and not calls)
    import viewer
    html = viewer.app.test_client().get("/stake").get_data(as_text=True)
    check("the page says when the next read is and what is used", "next read" in html and "of 250 requests" in html and KEY not in html)


def main():
    db.execute("DROP SCHEMA IF EXISTS pm_oddspapi_test CASCADE")
    db.execute("CREATE SCHEMA pm_oddspapi_test")
    store.ensure_schema()
    pieces()
    reading()
    trouble()
    if failures:
        print(f"{len(failures)} failed")
        sys.exit(1)
    db.execute("DROP SCHEMA IF EXISTS pm_oddspapi_test CASCADE")
    print("all passed")


if __name__ == "__main__":
    main()
