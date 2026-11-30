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
    check("...and the other orders are as they were", "24 h K / P" not in c.get("/pairs?sort=gap").get_data(as_text=True))
    check("the Pairs page", "KXITF-1-OGE" in c.get("/pairs?q=tennis").get_data(as_text=True))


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
    pace()
    if failures:
        print(f"{len(failures)} failed")
        sys.exit(1)
    db.execute("DROP SCHEMA IF EXISTS pm_search_test CASCADE")
    print("all passed")


if __name__ == "__main__":
    main()
