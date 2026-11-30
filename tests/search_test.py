"""The market search index, its page, the Live page's markets, and how often
Kalshi is asked when several markets are watched.

    .venv/bin/python tests/search_test.py          # seconds; its own schema
"""

import json
import os
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.environ.update(PGSCHEMA="pm_search_test", REDIS_PREFIX="pmsearchtest:", PM_STATE_DIR=tempfile.mkdtemp(),
                  VIEWER_USER="", VIEWER_PASSWORD_HASH="")
sys.path.insert(0, str(ROOT))

import db                       # noqa: E402
import links                    # noqa: E402
import linkview                 # noqa: E402
import livetrades as L          # noqa: E402
import marketsearch as M        # noqa: E402
import store                    # noqa: E402

failures = []
NOW = datetime.now(timezone.utc)


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f"  ({detail})" if detail != "" and not ok else ""), flush=True)
    if not ok:
        failures.append(name)


def kalshi(ticker, title, series, tags, category, v24, sub="", days=2, bid="0.40", ask="0.42"):
    ev = ticker.rsplit("-", 1)[0]
    with db.cursor(dict_rows=False) as cur:
        cur.execute("INSERT INTO kalshi_series (series_ticker, title, category, tags) VALUES (%s,%s,%s,%s)"
                    " ON CONFLICT DO NOTHING", (series, series + " series", category, tags))
        cur.execute("INSERT INTO kalshi_events (event_ticker, series_ticker, title, category, raw) VALUES (%s,%s,%s,%s,'{}')"
                    " ON CONFLICT DO NOTHING", (ev, series, ev, category))
        cur.execute("INSERT INTO kalshi_markets (ticker, event_ticker, title, close_time, volume, raw) VALUES (%s,%s,%s,%s,1,%s)",
                    (ticker, ev, title, NOW + timedelta(days=days), json.dumps(
                        {"yes_sub_title": sub, "volume_24h_fp": str(v24), "yes_bid_dollars": bid, "yes_ask_dollars": ask})))


def poly(cid, title, tags, category, v24, closed=False):
    with db.cursor(dict_rows=False) as cur:
        cur.execute("INSERT INTO poly_events (event_id, title, category, tags) VALUES (%s,%s,%s,%s)",
                    (cid, title, category, tags))
        cur.execute("INSERT INTO poly_markets (condition_id, event_id, question, end_date, closed, raw) VALUES (%s,%s,%s,%s,%s,%s)",
                    (cid, cid, title, NOW + timedelta(days=3), closed,
                     json.dumps({"volume24hr": v24, "bestBid": 0.5, "bestAsk": 0.53})))


def index():
    check("no index yet: said so, not an error", M.find("x") is None and M.age() is None and M.topics() == [])
    n = M.build()
    check("every open market is in it, no closed one", n == 9, n)
    check("the buttons that lead somewhere", M.topics() == ["Tennis", "Football", "Politics", "Elections", "Crypto", "Bitcoin", "Weather"], M.topics())
    ids = lambda q, **k: [r["id"] for r in M.find(q, **k)["rows"]]
    got = M.find("tennis")
    check("a topic finds markets whose titles never say it, busiest first, both venues",
          [r["id"] for r in got["rows"]] == ["0xt1", "KXITF-1-OGE", "KXATP-1-ALC"], got["rows"])
    check("...with how many on each", (got["total"], got["kalshi"], got["poly"]) == (3, 2, 1), got)
    check("...in any case, and while still being typed", ids("TENNIS") == ids("tenni") == ids("tennis"))
    check("one venue only, and the total for it", ids("tennis", venue="poly") == ["0xt1"] and M.find("tennis", "poly")["total"] == 1)
    check("table tennis is not tennis, and can still be found", ids("table tennis") == ["0xtt"] == ids("table-tennis")
          and ids("setka") == ["0xtt"])
    check("several words in any order, across topic and title", ids("alcaraz tennis") == ["KXATP-1-ALC"] == ids("tennis carl"))
    check("accents do not matter", ids("simona ogescu") == ["KXITF-1-OGE"])
    check("a category", "KXNFL-1-A" in ids("sports") and "KXBTC-1-B" not in ids("sports"))
    check("a ticker, whole or begun, and a condition id", ids("KXBTC-1-B") == ["KXBTC-1-B"] == ids("kxbtc") and ids("0xt1") == ["0xt1"])
    check("a yes side", ids("ravens") == ["KXNFL-1-A"])
    check("nothing matches: an empty answer", M.find("zzzz") == {**M.find("zzzz"), "rows": [], "total": 0})
    for q in ('"', "a\"b*", "AND OR NOT", "tennis)", "-", "NEAR(", "'; DROP", "col:x", "%_", "tennis^2"):
        check(f"{q!r} is words, never query language", isinstance(M.find(q), dict))
    check("punctuation alone finds nothing, not everything", M.find("-- !!")["rows"] == [])
    check("no words: the busiest", ids("", limit=2) == ["KXBTC-1-B", "0xt1"], ids("", limit=2))
    check("page after page, none twice", ids("", limit=3) + ids("", limit=3, offset=3) + ids("", limit=3, offset=6) == ids("", limit=50))
    r = M.find("KXBTC")["rows"][0]
    check("prices and volume come with it", (r["bid"], r["ask"], r["v24"]) == (0.4, 0.42, 900.0), r)
    check("an unpriced market has none", M.find("senate")["rows"][0]["ask"] is None)
    check("labels that say nothing are not searched", ids("recurring") == [])
    before = M.find("tennis")["made"]
    kalshi("KXITF-2-NEW", "Someone New wins", "KXITF", ["Tennis"], "Sports", 5000)
    check("a new market is not in the old index", "KXITF-2-NEW" not in ids("tennis"))
    M.build()
    check("...and is in the next", ids("tennis")[0] == "KXITF-2-NEW" and M.find("tennis")["made"] >= before and M.age() < 60)
    check("nothing is left lying about", [p.name for p in M.FILE.parent.iterdir() if "search.db." in p.name] == [])


def pages():
    import viewer
    c = viewer.app.test_client()
    d = c.get("/markets/find?q=tennis&topics=1&limit=2").get_json()
    check("the search page answers", d["total"] == 4 and len(d["rows"]) == 2 and isinstance(d["topics"], list))
    check("nonsense numbers are put right", c.get("/markets/find?q=tennis&limit=-5&offset=x").status_code == 200
          and len(c.get("/markets/find?limit=99999").get_json()["rows"]) <= 200)
    d = c.get("/markets/find?q=Yesterday").get_json()
    check("nothing open: a closed market by its title, marked so", [(r["id"], r["open"]) for r in d["rows"]] == [("KXOLD-1-X", False)], d)
    html = c.get("/live?ticker=KXATP-1-ALC&with=0xt1&with=KXITF-1-OGE&with=KXATP-1-ALC&inv=1,7,x").get_data(as_text=True)
    check("Live: several markets, none twice, the turned ones", html.count('"venue": ') == 3 and "INV = [1]" in html and "MOST = 4" in html)
    html = c.get("/live?ticker=" + "&with=".join(["KXATP-1-ALC", "0xt1", "KXITF-1-OGE", "KXBTC-1-B", "KXNFL-1-A"])).get_data(as_text=True)
    check("...four at most", html.count('"venue": ') == 4 and 'id="add" disabled' in html)
    db.execute("UPDATE poly_markets SET raw = raw || %s WHERE condition_id = '0xt1'", (json.dumps({"outcomes": json.dumps(["Sarah Iliev", "Jenny Lim"])}),))
    check("what p is the price of, said for each", (viewer.p_of("0xt1"), viewer.p_of("KXNFL-1-A"), viewer.p_of("KXBTC-1-B"), viewer.p_of("0xb1"), viewer.p_of("nope"))
          == ("Sarah Iliev", "Ravens", "Yes", "", ""))
    html = c.get("/live?ticker=KXNFL-1-A&with=0xt1&inv=1").get_data(as_text=True)
    check("...and it is the market's own, though drawn the other way round", '"p": "Sarah Iliev"' in html and '"p": "Ravens"' in html)
    check("a place for the tabs", 'id="lvt"' in html)
    import livetrades
    kept = livetrades.watch, livetrades.book
    livetrades.watch = lambda v, i, background=False: (i != "FULL" and background, "" if i != "FULL" else "no room")
    livetrades.book = lambda v, i: {"bid": .4, "ask": .5} if i == "KXA" else {"bid": None, "ask": .5}
    got = c.get("/live/keep?ids=KXA,0xb,FULL,KXA,").get_json()["markets"]
    check("the other tabs' markets are followed on and priced", (got["KXA"]["mid"], got["0xb"]["mid"], got["FULL"]["ok"], len(got)) == (.45, None, False, 3), got)
    livetrades.watch, livetrades.book = kept
    check("old links still work", "INV = [1]" in c.get("/live?ticker=KXATP-1-ALC&with=0xt1&inv=1").get_data(as_text=True))
    html = c.get("/live").get_data(as_text=True)
    check("no market: the picker is there", 'id="choose"' in html and "/static/web/site.js?v=" in html)
    check("Charts has it too", 'id="browse"' in c.get("/visualise").get_data(as_text=True))
    viewer._cache.clear()
    r = c.get("/table/kalshi_markets?q=TENNIS")
    check("a table's box: a topic opens everything under it", r.status_code == 302 and "dim=tag" in r.headers["Location"] and "Tennis" in r.headers["Location"])
    html = c.get(r.headers["Location"]).get_data(as_text=True)
    check("...which lists them", "KXITF-1-OGE" in html and "KXBTC-1-B" not in html)
    check("...unless only titles are wanted, or it is no topic", c.get("/table/kalshi_markets?q=tennis&titles=1").status_code == 200
          and c.get("/table/kalshi_markets?q=ogescu").status_code == 200)
    db.execute("INSERT INTO market_links (kalshi_ticker, condition_id, poly_index, method, confidence, settles)"
               " VALUES ('KXITF-1-OGE', '0xt1', 0, 'sports', 1, 'same'), ('KXBTC-1-B', '0xb1', 0, 'crypto', 1, 'same')")
    check("Pairs: by topic", [p["kalshi"]["ticker"] for p in linkview.pairs(q="tennis", topics=True)[0]] == ["KXITF-1-OGE"])
    check("...but the API's own search is as it was", linkview.pairs(q="tennis")[1] == 0)
    # Most liquid first: by the side that traded less, in dollars (Kalshi's contracts at their price).
    rows = linkview.pairs(sort="liquid")[0]
    got = [(r["kalshi"]["ticker"], r["kalshi"]["traded"], r["poly"]["traded"]) for r in rows]
    check("pairs by liquidity: 300 contracts at 41c and $400 before 900 at 41c and $50", got == [
        ("KXITF-1-OGE", 123.0, 400.0), ("KXBTC-1-B", 369.0, 50.0)], got)
    check("...which no other order, and so not the API, carries", all("traded" not in r["kalshi"] for r in linkview.pairs()[0]))
    check("a market with one price, or none, still has its dollars", (
        linkview.traded({"k_bid": None, "k_ask": 0.2, "k_24h": 10, "p_24h": None}), linkview.traded({"k_bid": 0, "k_ask": 1, "k_24h": 10, "p_24h": 3}),
        linkview.traded({"k_bid": 0.9, "k_ask": 1.0, "k_24h": None, "p_24h": 0})) == ((2.0, 0), (5.0, 3), (0.0, 0)))
    html = c.get("/pairs").get_data(as_text=True)
    check("the Pairs page opens on it", html.index("KXITF-1-OGE") < html.index("KXBTC-1-B") and "$123 / $400" in html and "24 h K / P" in html)
    hour = ({"KXBTC-1-B": 100.0, "KXITF-1-OGE": 5.0}, {"0xb1": 60.0})
    rows = linkview.pairs(sort="now", hour=hour)[0]
    check("trading now: by the side that traded less in the last hour, then in the day", [r["kalshi"]["ticker"] for r in rows] == ["KXBTC-1-B", "KXITF-1-OGE"]
          and rows[0]["kalshi"]["hour"] == 41.0 and rows[1]["poly"]["hour"] == 0)
    check("...and only those that did on both, if asked", [r["kalshi"]["ticker"] for r in linkview.pairs(sort="now", hour=hour, active=True)[0]] == ["KXBTC-1-B"])
    check("no hour kept yet: the day decides", [r["kalshi"]["ticker"] for r in linkview.pairs(sort="now", hour=({}, {}))[0]][0] == "KXITF-1-OGE")
    check("a pair's terms, either outcome", linkview.terms(0.4, 0.42, 0.5, 0.53, 0) == (0.4, 0.42, 0.5, 0.53, 0.105, 0.08)
          and linkview.terms(0.4, 0.42, 0.5, 0.53, 1) == (0.4, 0.42, 0.47, 0.5, 0.075, 0.05)
          and linkview.terms(0, 1, None, None, 0) == (None, None, None, None, None, None))
    past, soon = (NOW - timedelta(hours=1)), (NOW + timedelta(hours=1))
    check("in play", linkview.in_play(past.strftime("%Y-%m-%d %H:%M:%S+00")) and linkview.in_play(past.strftime("%Y-%m-%dT%H:%M:%SZ"))
          and not linkview.in_play(soon.strftime("%Y-%m-%d %H:%M:%S.123+00")) and not linkview.in_play(None) and not linkview.in_play("x"))
    K, P = linkview.kalshi_over, linkview.poly_over
    check("over on Kalshi: who won, who did not, a part, and not a pause", (
        K("finalized", "yes", "Khan")[0], K("determined", "no", "Khan")[0], K("finalized", "yes", "Yes")[0], K("finalized", "scalar", "Khan", "0.50")[0],
        K("closed", "", "Khan")[0], K("active", "", "Khan"), K("inactive", "", "Khan"))
        == ("result: Khan", "result: not Khan", "result: Yes", "result: pays 50%", "over", None, None))
    two = ["Bogomolov", "Khan"]
    check("over on Polymarket: settled, proposed, not clear, disputed", (
        P(True, "resolved", two, ["0", "1"])[0], P(False, "proposed", two, ["0.0005", "0.9995"])[0], P(False, "proposed", two, ["0.5", "0.5"])[0],
        P(False, "disputed", two, ["0", "1"])[0], P(False, None, two, ["0.0005", "0.9995"])) ==
        ("result: Khan", "result: Khan (proposed)", "result proposed", "result disputed", None))
    row = {"k_status": "active", "k_result": "", "k_sub": "Bogomolov", "k_value": None, "p_outcomes": json.dumps(two), "poly_index": 0, "p_closed": False,
           "p_uma": None, "p_prices": json.dumps(["0.4", "0.6"]), "p_start": past.strftime("%Y-%m-%d %H:%M:%S+00")}
    ph = lambda **k: (linkview.pair_phase({**row, **k}) or (None, None))[:2]
    check("a pair: nothing before, in play, paused, then the result", (ph(p_start=soon.strftime("%Y-%m-%d %H:%M:%S+00")), ph(), ph(p_start="2026-01-01 00:00:00+00"),
        ph(k_status="inactive"), ph(p_uma="proposed", p_prices='["0.0005", "0.9995"]')) ==
        ((None, None), ("play", "in play"), (None, None), ("paused", "paused"), ("over", "result: Khan (proposed)")), [ph(), ph(k_status="inactive")])
    check("...the winner named, and two results that differ said", (ph(k_status="finalized", k_result="no", p_closed=True, p_prices='["0", "1"]'),
        ph(k_status="finalized", k_result="yes", p_closed=True, p_prices='["0", "1"]')) == (("over", "result: Khan"), ("over", "results differ")))
    db.execute("UPDATE poly_markets SET raw = raw || %s WHERE condition_id = '0xt1'", (json.dumps({"gameStartTime": past.strftime("%Y-%m-%d %H:%M:%S+00")}),))
    got = linkview.phases(["KXITF-1-OGE", "0xt1", "0xb1", "nope"])
    check("phases of markets: the pair's game is the Kalshi market's too", {i: x[0] for i, x in got.items()} == {"KXITF-1-OGE": "play", "0xt1": "play"}, got)
    db.execute("UPDATE kalshi_markets SET status = 'finalized', close_time = now() - interval '5 minutes', raw = raw || %s WHERE ticker = 'KXITF-1-OGE'", (json.dumps({"result": "yes"}),))
    got = linkview.phases(["KXITF-1-OGE", "0xt1"])
    check("...and its result the other's", got["KXITF-1-OGE"][:2] == ("over", "result: Yes") and got["0xt1"][:2] == ("over", "result: Sarah Iliev"), got)
    hour = ({"KXBTC-1-B": 100.0, "KXITF-1-OGE": 500.0}, {"0xb1": 60.0, "0xt1": 900.0})
    rows = linkview.pairs(sort="now", hour=hour, recent=True)[0]
    check("a game just over is still listed, after those trading", [(r["kalshi"]["ticker"], r["phase"] and r["phase"][0]) for r in rows] == [("KXBTC-1-B", None), ("KXITF-1-OGE", "over")], rows)
    check("...not elsewhere", [r["kalshi"]["ticker"] for r in linkview.pairs()[0]] == ["KXBTC-1-B"])
    db.execute("UPDATE kalshi_markets SET status = 'active', close_time = now() + interval '1 day', raw = raw || %s WHERE ticker = 'KXITF-1-OGE'", (json.dumps({"result": ""}),))
    asked = []
    viewer.venues.kalshi_markets = lambda t, **k: asked.append(("k", tuple(t))) or [
        {"ticker": x, "yes_bid_dollars": "0.60", "yes_ask_dollars": "0.62"} for x in t]
    viewer.venues.poly_markets = lambda ids: asked.append(("p", tuple(ids))) or [
        {"conditionId": x, "bestBid": 0.55, "bestAsk": 0.56} for x in ids if x != "0xmissing"]
    d = c.get("/pairs/prices?ids=KXBTC-1-B~0xb1~0,KXITF-1-OGE~0xmissing~1,nonsense,a~b~7")
    p = d.get_json()["prices"]
    check("prices now, from both venues", p["KXBTC-1-B~0xb1~0"]["kb"] == 0.6 and p["KXBTC-1-B~0xb1~0"]["edge"] == 0.04 and len(p) == 1
          and d.headers["Cache-Control"] == "no-store", p)
    n = len(asked)
    c.get("/pairs/prices?ids=KXBTC-1-B~0xb1~0")
    check("...read once for everyone who asks within seconds", len(asked) == n, asked[n:])
    c.get("/pairs/prices?ids=" + ",".join(f"K{i}~0x{i}~0" for i in range(90)))
    check("...and never for more rows than the page keeps current", max(len(x[1]) for x in asked) == viewer.PAIRS_LIVE)

    def down(*a, **k):
        raise RuntimeError("down")
    viewer.venues.kalshi_markets = down
    check("a venue that does not answer: no price, no error", c.get("/pairs/prices?ids=KXNEW~0xb1~0").get_json()["prices"] == {})
    check("the Pairs page", "KXITF-1-OGE" in c.get("/pairs?q=tennis").get_data(as_text=True))


def tennis():
    def k(ev, *subs):
        for i, sub in enumerate(subs):
            kalshi(f"{ev}-{'ABC'[i]}", f"{sub} wins", ev.split("-")[0], ["Tennis"], "Sports", 1, sub=sub)

    def p(cid, names, slug, tags=("tennis", "sports")):
        with db.cursor(dict_rows=False) as cur:
            cur.execute("INSERT INTO poly_events (event_id, title, category, tags) VALUES (%s,%s,'Sports',%s)", (cid, cid, list(tags)))
            cur.execute("INSERT INTO poly_markets (condition_id, event_id, question, closed, raw) VALUES (%s,%s,%s,false,%s)",
                        (cid, cid, cid, json.dumps({"sportsMarketType": "moneyline", "slug": slug, "outcomes": json.dumps(names)})))
    k("KXATPMATCH-26NOV30GANHOL", "Nicolas Hollender", "Adhithya Ganesan")
    p("0x1", ["Adhithya Ganesan", "Nicolas Hollender"], "atp-ganesan-hollend-2026-12-01")
    k("KXATPMATCH-26NOV30VAAARI", "Boris Arias", "Alessio Vasquez")
    p("0x2", ["Alessio Vasquez Gehrke", "BORIS ARIAS"], "atp-vasquez-arias-2026-11-30")
    k("KXWTAMATCH-26NOV30SMIDOE", "Anna Smith", "Maria Doe")                  # two Polymarket matches: left alone
    p("0x3", ["Anna Smith", "Maria Doe"], "wta-smith-doe-2026-11-30")
    p("0x4", ["Maria Doe", "Anna Smith"], "wta-doe-smith-2026-12-01")
    k("KXWTAMATCH-26NOV20LEEKIM", "Sun Lee", "Min Kim")                       # another day
    p("0x5", ["Sun Lee", "Min Kim"], "wta-lee-kim-2026-11-30")
    k("KXATPMATCH-26NOV30ONEHALF", "Carlos Alcaraz", "Jannik Sinner")        # one player only
    p("0x6", ["Carlos Alcaraz", "Novak Djokovic"], "atp-alcaraz-djokovi-2026-11-30")
    k("KXATPMATCH-26NOV30SURSUR", "Martin Manzano", "Olga Petrova")          # a shared surname is not a player
    p("0x7", ["Juan Martin", "Olga Petrova"], "atp-martin-petrova-2026-11-30")
    k("KXATPDOUBLESMATCH-26NOV30DUB", "Albot/Yevseyev", "Charlton/Jones")
    p("0x8", ["Albot/Yevseyev", "Charlton/Jones"], "atp-doubles-a-b-2026-11-30")
    k("KXITFMATCH-26NOV30TABTEN", "Ivan Petrov", "Oleh Koval")                # table tennis, for all the same names
    p("0x9", ["Ivan Petrov", "Oleh Koval"], "setka-petrov-koval-2026-11-30", ("table-tennis", "tennis"))
    k("KXITFMATCH-26NOV30THREE", "Ada One", "Bea Two", "Cia Three")
    p("0xa", ["Ada One", "Bea Two"], "itf-one-two-2026-11-30")
    got = {(x["kalshi_ticker"], x["condition_id"]): x for x in links.match_tennis()}
    want = {("KXATPMATCH-26NOV30GANHOL-A", "0x1"): 1, ("KXATPMATCH-26NOV30GANHOL-B", "0x1"): 0,
            ("KXATPMATCH-26NOV30VAAARI-A", "0x2"): 1, ("KXATPMATCH-26NOV30VAAARI-B", "0x2"): 0}
    check("tennis: by both players' names, each to its own outcome, and nothing doubtful",
          {a: b["poly_index"] for a, b in got.items()} == want, {a: b["poly_index"] for a, b in got.items()})
    check("...the exact ones surer than the shortened", got[("KXATPMATCH-26NOV30GANHOL-A", "0x1")]["confidence"] == 1.0
          and got[("KXATPMATCH-26NOV30VAAARI-A", "0x2")]["confidence"] == 0.9)
    check("...rules not seen before are not called the same", all(x["settles"] == "differs" and "not been read" in x["note"] for x in got.values()))
    poly_says = "If the match is canceled... 50-50. ...opponent's retirement... walkover... 50-50"
    itf = "...all markets will resolve to $0.50. If a player withdraws or forfeits after a match has started, that player will resolve to No."
    check("...an ITF match settles the same, a Challenger's differs and says how", links.tennis_settles(itf, poly_says) == ("same", None)
          and links.tennis_settles("...will resolve to a fair price", poly_says) == ("differs", links.TENNIS_NOTE)
          and links.tennis_settles(itf, "something else")[0] == "differs" and links.tennis_settles(None, None)[0] == "differs")
    check("they are stored", links.save(list(got.values()))[0] == 4)


def pace():
    """Two Kalshi markets every 2 s; six, every 6 s: never more asked in all."""
    asked, real, clock = [], (L._kalshi_read, L._kalshi_get, L._book_changed, L.time.time), [1000.0]
    L._kalshi_read = lambda ident, w: asked.append((clock[0], ident))
    L._kalshi_get = lambda *a, **k: {}
    L._book_changed = lambda *a, **k: None
    L.time.time = lambda: clock[0]
    try:
        for n in (1, 2, 3, 6):
            asked.clear()
            L._watch.clear()
            for i in range(n):
                L._watch[("kalshi", f"M{i}")] = {"asked": clock[0], "front": clock[0], "since": clock[0], "alive": None, "error": "",
                                                 "from": 0, "holes": []}
            for _ in range(30):                          # a minute
                for w in L._watch.values():
                    w["front"] = clock[0]
                L._kalshi_round()
                clock[0] += 2.0
            per = {f"M{i}": sum(1 for _, x in asked if x == f"M{i}") for i in range(n)}
            check(f"{n} watched: at most {2 * 30} reads a minute, shared evenly", len(asked) <= 60
                  and max(per.values()) - min(per.values()) <= 1 and min(per.values()) >= 60 // max(n, 2) - 1, per)
        check("six may be watched, a seventh may not", L.KALSHI_MOST == 6)
        st = [g[2] for g in L.stretches("kalshi", "M0")]
        check("...and being read less often is not called a lost connection", "down" not in st, st)
    finally:
        L._kalshi_read, L._kalshi_get, L._book_changed, L.time.time = real
        L._watch.clear()


def main():
    db.execute("DROP SCHEMA IF EXISTS pm_search_test CASCADE")
    db.execute("CREATE SCHEMA pm_search_test")
    store.ensure_schema()
    kalshi("KXITF-1-OGE", "Simona Ogéscu wins", "KXITF", ["Tennis"], "Sports", 300)
    kalshi("KXATP-1-ALC", "Australian Open Men's Singles: Carlos Alcaraz wins", "KXATP", ["Tennis"], "Sports", 200)
    kalshi("KXNFL-1-A", "Baltimore at Dallas", "KXNFL", ["Football"], "Sports", 100, sub="Ravens")
    kalshi("KXBTC-1-B", "Bitcoin above $60,000?", "KXBTC", ["BTC"], "Crypto", 900)
    kalshi("KXSEN-1-D", "Democrats win the Senate", "KXSEN", ["Elections"], "Politics", 10, bid="0.0", ask="1.0")
    kalshi("KXOLD-1-X", "Yesterday's tennis match", "KXITF", ["Tennis"], "Sports", 99999, days=-1)
    poly("0xt1", "Angers: Sarah Iliev vs Jenny Lim", ["tennis", "sports", "recurring"], "Sports", 400)
    poly("0xb1", "Bitcoin up or down", ["crypto", "recurring"], "Crypto", 50)
    poly("0xc1", "Closed tennis match", ["tennis"], "Sports", 77777, closed=True)
    poly("0xtt", "Setka Cup: Kurylenko vs Ziakun", ["table-tennis", "sports"], "Sports", 1)
    poly("0xd1", "Will it rain in Paris?", ["weather"], "Climate and Weather", 5)
    index()
    pages()
    tennis()
    pace()
    if failures:
        print(f"{len(failures)} failed")
        sys.exit(1)
    db.execute("DROP SCHEMA IF EXISTS pm_search_test CASCADE")
    print("all passed")


if __name__ == "__main__":
    main()
