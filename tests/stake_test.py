"""Stake's odds: the file form, storing, linking to Kalshi, the page and the API.

    .venv/bin/python tests/stake_test.py          # seconds; no network

Runs in its own schema (pm_stake_test) with made-up games.
"""

import json
import os
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TMP = Path(tempfile.mkdtemp())
os.environ.update(PGSCHEMA="pm_stake_test", REDIS_PREFIX="pmstaketest:", PM_STATE_DIR=str(TMP),
                  STAKE_SOURCE="file", STAKE_FILE=str(TMP / "stake.json"),
                  VIEWER_USER="", VIEWER_PASSWORD_HASH="",
                  KALSHI_API_URL="http://127.0.0.1:9/trade-api/v2",
                  POLY_GAMMA_URL="http://127.0.0.1:9", POLY_DATA_URL="http://127.0.0.1:9")
sys.path.insert(0, str(ROOT))

import db                       # noqa: E402
import links                    # noqa: E402
import settings                 # noqa: E402
import stake                    # noqa: E402
import stakelinks               # noqa: E402
import store                    # noqa: E402

failures = []
NOW = datetime.now(timezone.utc).replace(microsecond=0)
START = (NOW + timedelta(days=2)).replace(hour=0, minute=30)      # the evening before, in New York
DAY = START.astimezone(links.ET).date()
CODE = f"{DAY:%y}{DAY:%b}{DAY:%d}".upper()


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f"  ({detail})" if detail and not ok else ""), flush=True)
    if not ok:
        failures.append(name)


def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def event(i="1", league="nba", home="Boston Celtics", away="Los Angeles Lakers", starts=START, outcomes=None):
    both = [("winner", None, "home", 1.65), ("winner", None, "away", 2.30),
            ("spread", -3.5, "home", 1.91), ("spread", -3.5, "away", 1.91),
            ("total", 224.5, "over", 1.91), ("total", 224.5, "under", 1.91), ("total", 224, "over", 1.87)]
    return {"id": i, "sport": "x", "league": league, "home": home, "away": away, "starts_at": iso(starts),
            "outcomes": outcomes if outcomes is not None else
            [{"market": m, "side": s, "odds": o, **({} if l is None else {"line": l})} for m, l, s, o in both]}


def feed(*events, read_at=None):
    (TMP / "stake.json").write_text(json.dumps({"read_at": iso(read_at or NOW), "events": list(events)}))


def kalshi(series, code, markets):
    ev = f"{series}-{CODE}{code}"
    return {"event_ticker": ev, "series_ticker": series, "title": ev, "category": "Sports",
            "mutually_exclusive": False, "markets": [
                {"ticker": f"{ev}-{t}", "event_ticker": ev, "title": title, "yes_sub_title": sub, "status": "active",
                 "open_time": iso(NOW - timedelta(days=2)), "close_time": iso(START + timedelta(days=2)),
                 "floor_strike": strike, "yes_bid_dollars": bid, "yes_ask_dollars": ask,
                 "volume_fp": "1.00", "open_interest_fp": "1.00"} for t, title, sub, strike, bid, ask in markets]}


def write(*events):
    rows_m = [m for e in events for m in e.pop("markets")]
    with db.cursor(dict_rows=False) as cur:
        for e in events:
            cur.execute("INSERT INTO kalshi_series (series_ticker, category) VALUES (%s, 'Sports')"
                        " ON CONFLICT DO NOTHING", (e["series_ticker"],))
            cur.execute("INSERT INTO kalshi_events (event_ticker, series_ticker, category, title, raw)"
                        " VALUES (%s, %s, 'Sports', %s, %s)",
                        (e["event_ticker"], e["series_ticker"], e["title"], json.dumps(e)))
        for m in rows_m:
            cur.execute("INSERT INTO kalshi_markets (ticker, event_ticker, title, close_time, raw)"
                        " VALUES (%s, %s, %s, %s, %s)",
                        (m["ticker"], m["event_ticker"], m["title"], m["close_time"], json.dumps(m)))


def bad(doc):
    try:
        stake.parse(doc)
    except stake.BadFeed:
        return True
    return False


def form():
    one = {"read_at": iso(NOW), "events": [event()]}
    check("the form in the docstring is read", len(stake.parse(one)[1][0]["outcomes"]) == 7)
    for what, o in (("odds of 1", {"market": "winner", "side": "home", "odds": 1}),
                    ("odds that are not a number", {"market": "winner", "side": "home", "odds": "x"}),
                    ("infinite odds", {"market": "winner", "side": "home", "odds": float("inf")}),
                    ("a total without a line", {"market": "total", "side": "over", "odds": 2}),
                    ("a side of another market", {"market": "total", "line": 1.5, "side": "home", "odds": 2}),
                    ("an unknown market", {"market": "corners", "side": "home", "odds": 2})):
        check(f"{what} is refused", bad({"read_at": iso(NOW), "events": [event(outcomes=[o])]}))
    check("no read time is refused", bad({"events": []}))
    check("a read time in the future is refused", bad({"read_at": iso(NOW + timedelta(hours=1)), "events": []}))
    check("a time without a zone is refused", bad({"read_at": "2026-12-01T00:00:00", "events": []}))
    check("an event listed twice is refused", bad({"read_at": iso(NOW), "events": [event(), event()]}))
    g = [{"market": "winner", "side": s, "odds": o, "suspended": False} for s, o in (("home", 1.65), ("away", 2.30))]
    stake.price(g)
    check("the margin and the fair price", abs(g[0]["margin"] - (1 / 1.65 + 1 / 2.3 - 1)) < 1e-3
          and abs(sum(o["fair"] for o in g) - 1) < 1e-3, g)
    stake.price(g[:1])
    check("no margin from one side", g[0]["margin"] is None and g[0]["fair"] is None)


def storing():
    feed(event(), event("2", home="Old", away="Gone", starts=NOW - timedelta(days=30)))
    stake.sync()
    n = db.query("SELECT count(*) AS n FROM stake_outcomes")[0]["n"]
    check("stored, and what is long past is not kept", n == 7, n)
    feed(event(outcomes=event()["outcomes"][:2]))
    stake.sync()
    check("an outcome no longer offered goes", db.query("SELECT count(*) AS n FROM stake_outcomes")[0]["n"] == 2)
    (TMP / "stake.json").write_text("{")
    try:
        stake.sync()
        check("a broken file is an error", False)
    except stake.BadFeed:
        pass
    check("...and leaves the last odds alone", db.query("SELECT count(*) AS n FROM stake_outcomes")[0]["n"] == 2)
    feed(event())
    stake.sync()


def got():
    return {(r["event_id"], r["market"], r["line"], r["side"]): (r["kalshi_ticker"].rsplit("-", 1)[1], r["kalshi_side"])
            for r in db.query("SELECT * FROM stake_links")}


def linking():
    write(kalshi("KXNBAGAME", "LALBOS", [("BOS", "Lakers at Celtics winner?", "Boston", None, "0.64", "0.66"),
                                         ("LAL", "Lakers at Celtics winner?", "Los Angeles L", None, "0.34", "0.36")]),
          kalshi("KXNBASPREAD", "LALBOS", [("BOS3", "Spread", "Boston wins by over 3.5 Points", 3.5, "0.50", "0.52"),
                                           ("LAL3", "Spread", "Los Angeles L wins by over 3.5 Points", 3.5, "0.2", "0.3")]),
          kalshi("KXNBATOTAL", "LALBOS", [("224", "Total", "Over 224.5 points scored", 224.5, "0.48", "0.50")]))
    stakelinks.run()
    want = {("1", "winner", 0.0, "home"): ("BOS", "yes"), ("1", "winner", 0.0, "away"): ("LAL", "yes"),
            ("1", "spread", -3.5, "home"): ("BOS3", "yes"), ("1", "spread", -3.5, "away"): ("BOS3", "no"),
            ("1", "total", 224.5, "over"): ("224", "yes"), ("1", "total", 224.5, "under"): ("224", "no")}
    check("winner, spread and total are linked, each to its side", got() == want, got())
    rows = {(o["market"], o["side"], o["line"]): o for o in stake.outcomes()}
    under = rows[("total", "under", 224.5)]
    check("Kalshi's price in the outcome's terms", (under["kalshi"]["bid"], under["kalshi"]["ask"]) == (0.5, 0.52), under)
    check("the edge is against the opposite's cost", abs(rows[("winner", "home", 0.0)]["edge"] - (0.64 - 1 / 1.65)) < 1e-3)
    check("a whole-number line is not linked", rows[("total", "over", 224.0)]["kalshi"] is None)

    stake.review("1", "winner", 0, "home", "confirmed")
    stake.review("1", "winner", 0, "away", "rejected")
    feed(event())
    stake.sync()
    stakelinks.run()
    st = {r["side"]: r["status"] for r in db.query("SELECT * FROM stake_links WHERE market = 'winner'")}
    check("reviews outlive another read and pass", st == {"home": "confirmed", "away": "rejected"}, st)
    rows = {(o["market"], o["side"]): o for o in stake.outcomes()}
    check("a rejected link shows neither market nor edge", rows[("winner", "away")]["kalshi"] is None
          and rows[("winner", "away")]["edge"] is None and rows[("winner", "away")]["margin"] is not None)
    check("...but can be asked for", [o["side"] for o in stake.outcomes(status=["rejected"])] == ["away"])

    feed(event(), read_at=NOW - timedelta(hours=1))
    stake.sync()
    check("old odds have no edge", all(o["stale"] and o["edge"] is None for o in stake.outcomes()))

    feed(event("1"), event("9"))
    stake.sync()
    stakelinks.run()
    check("a double-header is not linked", not [k for k in got() if k[0] == "9"] and len(got()) == 2, got())
    feed(event("1", home="Boston Celtics", away="Los Angeles Clippers"),
         event("3", starts=START + timedelta(days=1)), event("4", league="euroleague"))
    stake.sync()
    stakelinks.run()
    check("another team, day or league is not linked", not [k for k in got() if k[0] in ("3", "4")] and len(got()) == 2)
    draw = event("1")
    draw["outcomes"].append({"market": "winner", "side": "draw", "odds": 15})
    feed(draw)
    stake.sync()
    fresh = {(m, s) for _, m, _, s, *_ in stakelinks.match()}
    check("three-way odds are not a two-way market", not any(m == "winner" for m, _ in fresh) and ("total", "over") in fresh)
    feed(event())
    stake.sync()
    stakelinks.run()


def pages():
    import viewer
    c = viewer.app.test_client()
    html = c.get("/stake").get_data(as_text=True)
    check("the page shows the game and its links", "Boston Celtics v Los Angeles Lakers" in html
          and "Boston Celtics -3.5" in html and "Los Angeles Lakers +3.5" in html and "check rules" in html)
    check("filters answer", all(c.get("/stake?" + q).status_code == 200
                                for q in ("show=linked", "show=rejected", "league=nba", "q=celtics")))
    ok = c.post("/stake/review", json={"e": "1", "m": "total", "l": "224.5", "s": "over", "status": "confirmed"})
    check("a review is kept", ok.status_code == 200 and db.query(
        "SELECT status FROM stake_links WHERE market = 'total' AND side = 'over'")[0]["status"] == "confirmed")
    check("a nonsense review is refused", all(c.post("/stake/review", json=b).status_code == 400 for b in (
        {"e": "1", "m": "total", "l": "224.5", "s": "over", "status": "bet"},
        {"e": "1", "m": "total", "l": "x", "s": "over", "status": "auto"})))
    check("the stored tables open", all(c.get(f"/table/{t}").status_code == 200
                                        for t in ("stake_events", "stake_outcomes", "stake_links")))
    check("the status page shows it", "Stake</a> odds read" in c.get("/status").get_data(as_text=True))
    import check as daily
    check("the daily check reads it", daily.check_stake({})[0] == "ok", daily.check_stake({}))
    from api.routes import v1
    doc = json.loads(v1.stake_odds(None, None, True, None, False, 100, 0, "json").body)
    check("the API lists linked outcomes", doc["enabled"] and len(doc["odds"]) == 5, doc.get("total"))
    csv = v1.stake_odds(None, None, None, None, False, 100, 0, "csv")
    check("...and as a table", b"kalshi_ticker" in csv.body and csv.body.count(b"\n") >= 7)

    settings.STAKE_SOURCE = ""
    db.execute("DELETE FROM stake_events")
    html = c.get("/stake").get_data(as_text=True)
    check("switched off, the page says so", "No odds source is set" in html and "<table" not in html)
    check("...and the check is quiet", daily.check_stake({})[:2] == ("ok", "off"))


def discovery():
    import threading
    import discover
    settings.STAKE_SOURCE = "nowhere"
    state = {}
    discover._stake(state)
    check("an unknown source is a logged error, not a crash", "nowhere" in state["stake"]["error"], state)
    settings.STAKE_SOURCE = "file"
    discover._stake(state)
    check("discovery reads it", state["stake"]["error"] == "" and db.query(
        "SELECT count(*) AS n FROM stake_outcomes")[0]["n"] == 7)
    for source, want in (("file", True), ("", False)):
        settings.STAKE_SOURCE, seen = source, threading.Event()
        discover._venue_loop = lambda *a: None
        discover._series_loop = lambda *a: None
        discover._stake_loop = lambda *a: seen.set()
        discover.TICK = 0.05
        stop = threading.Event()
        t = threading.Thread(target=discover.run, args=(stop, False), daemon=True)
        t.start()
        check(f"its thread {'runs' if want else 'does not run'} with {source or 'no source'}", seen.wait(1) == want)
        stop.set()
        t.join(5)


def main():
    with db.connection() as conn:
        with conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS pm_stake_test CASCADE")
            cur.execute("CREATE SCHEMA pm_stake_test")
    store.ensure_schema()
    form()
    storing()
    linking()
    pages()
    discovery()
    if failures:
        print(f"{len(failures)} failed")
        sys.exit(1)
    db.execute("DROP SCHEMA IF EXISTS pm_stake_test CASCADE")
    print("all passed")


if __name__ == "__main__":
    main()
