"""Candles on demand (ondemand.py) against the simulated venues. On the server:

    .venv/bin/python tests/ondemand_test.py          # about a minute

Its own schema (pm_ondemand_test) and Redis prefix; the simulated Kalshi and
Polymarket run inside this process. Checks:

  1  Kalshi one-minute candles of a busy market: every traded minute, each
     with the simulated venue's own open, high, low, close and volume
  2  asked again at once: answered from the cache, no request to the venue
  3  hour candles: asked of Kalshi at its 1-hour period, and the same as the
     minutes put together
  4  Polymarket one-minute candles made from its trades: the first outcome's
     price (a trade in the second at p counts as 1 - p), volume in shares
  5  a window starting earlier: read again from its start; then the same
     window again: nothing read
  6  more trades than ONDEMAND_POLY_MAX_TRADES: the newest part only,
     marked partial, and not read again for an older start
  7  the venue unreachable: Unavailable, within the deadline
  8  the API's candle reader: forward fill inside what was downloaded only
"""

import json
import os
import sys
import threading
import time
from http.server import ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WORK = Path("/tmp/pmondemand")
KPORT, PPORT = 18620, 18622
os.environ.update(PGSCHEMA="pm_ondemand_test", REDIS_PREFIX="pmodtest:",
                  PM_STATE_DIR=str(WORK / "state"),
                  KALSHI_API_URL=f"http://127.0.0.1:{KPORT}/trade-api/v2",
                  POLY_GAMMA_URL=f"http://127.0.0.1:{PPORT}", POLY_DATA_URL=f"http://127.0.0.1:{PPORT}",
                  POLY_LIST_LAG_SECONDS="60", ONDEMAND_DEADLINE_SECONDS="20",
                  ONDEMAND_POLY_MAX_TRADES="3000", NET_PROBE_SECONDS="2",
                  KALSHI_REQUESTS_PER_MIN="1200", KALSHI_MAX_PER_SECOND="19",
                  POLY_REQUESTS_PER_MIN="1200", POLY_MAX_PER_SECOND="19")
os.environ.pop("VPN_PROXY", None)
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))

import requests                 # noqa: E402
from psycopg2.extras import Json    # noqa: E402

import db                       # noqa: E402
import mock_kalshi              # noqa: E402
import mock_poly                # noqa: E402
import ondemand                 # noqa: E402
import store                    # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f"  ({detail})" if detail and not ok else ""), flush=True)
    if not ok:
        failures.append(name)


def kalshi_requests():
    return requests.get(f"http://127.0.0.1:{KPORT + 1}/_stats", timeout=5).json()["requests"]


def poly_requests():
    return len(requests.get(f"http://127.0.0.1:{PPORT}/_stats", timeout=5).json())


def setup_schema():
    with db.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS pm_ondemand_test CASCADE")
        cur.execute("CREATE SCHEMA pm_ondemand_test")
    store.ensure_schema()


def seed(k, universe):
    """The catalogue rows ondemand reads: a few busy Kalshi markets and a few
    Polymarket ones, written straight in."""
    iso = lambda t: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))  # noqa: E731
    kalshi = [m for m in k.markets if m["kind"] == "hot"][:3]
    with db.cursor() as cur:
        for m in kalshi:
            ev = next(e for e in k.events if m["index"] in e["markets"])
            cur.execute("INSERT INTO kalshi_series (series_ticker) VALUES (%s) ON CONFLICT DO NOTHING",
                        (ev["series_ticker"],))
            cur.execute("INSERT INTO kalshi_events (event_ticker, series_ticker, title, raw)"
                        " VALUES (%s, %s, 'mock', '{}') ON CONFLICT DO NOTHING",
                        (ev["event_ticker"], ev["series_ticker"]))
            cur.execute("INSERT INTO kalshi_markets (ticker, event_ticker, title, status, open_time,"
                        " close_time, raw) VALUES (%s, %s, 'mock', 'active', to_timestamp(%s),"
                        " to_timestamp(%s), '{}')",
                        (m["ticker"], ev["event_ticker"], m["open"], m["close"]))
        polys = ([m for m in universe.markets if m["kind"] == "hot" and m["start"] < time.time() - 6 * 3600][:2]
                 + [m for m in universe.markets if m["kind"] == "huge"][:1])
        for m in polys:
            cur.execute("INSERT INTO poly_events (event_id, title) VALUES (%s, 'mock')"
                        " ON CONFLICT DO NOTHING", (str(m["event"]),))
            cur.execute("INSERT INTO poly_markets (condition_id, event_id, question, yes_token_id,"
                        " end_date, closed, raw) VALUES (%s, %s, %s, %s, to_timestamp(%s), %s, %s)",
                        (m["cid"], str(m["event"]), m["question"], m["yes"], m["end"], m["closed"],
                         Json({"startDate": iso(m["start"])})))
    return kalshi, polys


def main():
    WORK.mkdir(parents=True, exist_ok=True)
    (WORK / "state").mkdir(exist_ok=True)
    threading.Thread(target=mock_kalshi.serve, args=(KPORT, str(WORK / "kalshi.json")),
                     daemon=True).start()
    t0 = time.time()
    mock_poly.Handler.universe = universe = mock_poly.Universe(t0)
    server = ThreadingHTTPServer(("127.0.0.1", PPORT), mock_poly.Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    for _ in range(50):
        try:
            requests.get(f"http://127.0.0.1:{KPORT + 1}/_stats", timeout=2)
            break
        except requests.RequestException:
            time.sleep(0.2)
    k = mock_kalshi.Kalshi(json.loads((WORK / "kalshi.json").read_text())["t0"])
    for key in ondemand._redis().scan_iter(match="pmodtest:*"):
        ondemand._redis().delete(key)
    setup_schema()
    kalshi, polys = seed(k, universe)
    now = time.time()

    # 1 Kalshi minutes
    m = kalshi[0]
    a, b = int(now - 3 * 3600) // 60 * 60, int(now)
    got = ondemand.candles(m["ticker"], 60, a, b)
    settled = int(now - 120) // 60 * 60
    want = {t: mock_kalshi.candle(m, t) for t in range(max(a, int(m["open"]) // 60 * 60), settled, 60)}
    want = {t: c for t, c in want.items() if c}
    have = {r[0]: r[1:6] for r in got.rows if r[0] < settled}
    wrong = [t for t in want if t not in have or any(abs(x - y) > 1e-4 for x, y in zip(have[t], want[t]))]
    extra = [t for t in have if t not in want]
    check("kalshi: every traded minute, with the venue's numbers",
          not wrong and not extra and len(want) > 10,
          f"{len(want)} minutes, {len(wrong)} wrong or missing, {len(extra)} extra")
    check("kalshi: covered from the window's start", got.start is not None and got.start <= a + 60)

    # 2 cached
    before = len(kalshi_requests())
    again = ondemand.candles(m["ticker"], 60, a, b)
    check("kalshi: asked again at once, from the cache", len(kalshi_requests()) == before
          and not again.fetched and len(again.rows) == len(got.rows))

    # 3 hours
    before = len(kalshi_requests())
    hours = ondemand.candles(m["ticker"], 3600, a, b)
    asked = kalshi_requests()[before:]
    check("kalshi: hour candles asked at the hour period", asked and all("candlesticks" in r[1] for r in asked))
    made = ondemand.bucket({r[0]: list(r[1:]) for r in got.rows}, 3600, a // 3600 * 3600, settled // 3600 * 3600)
    hours_done = [r for r in hours.rows if r[0] + 3600 <= settled and r[0] >= a]
    same = {r[0]: r for r in made}
    check("kalshi: hours are the minutes put together",
          hours_done and all(r[0] in same and abs(r[4] - same[r[0]][4]) < 1e-4
                             and abs(r[5] - same[r[0]][5]) < 0.01 for r in hours_done),
          f"{len(hours_done)} hours")

    # 4 Polymarket minutes from trades
    p = polys[0]
    pa = int(now - 2 * 3600) // 60 * 60
    pgot = ondemand.candles(p["cid"], 60, pa, int(now))
    # The venue stamps trades to the second, so which of two trades in the
    # same second came first is not known: open and close are checked against
    # every trade in the minute's first and last second, the rest exactly.
    trades = universe.truth(p, pa, int(now) - 120)
    by = {}
    for t in trades:
        price = t["price"] if t["token_id"] == p["yes"] else round(1 - t["price"], 6)
        by.setdefault(t["timestamp"] // 60 * 60, []).append((t["timestamp"], price, t["size"]))
    have = {r[0]: r[1:6] for r in pgot.rows if r[0] < int(now) - 180}
    want = {t: v for t, v in by.items() if t < int(now) - 180}

    def matches(got, ts):
        o, h, l, c, v = got
        first = {x[1] for x in ts if x[0] == ts[0][0]}
        last = {x[1] for x in ts if x[0] == max(y[0] for y in ts)}
        return (any(abs(o - x) < 1e-6 for x in first) and any(abs(c - x) < 1e-6 for x in last)
                and abs(h - max(x[1] for x in ts)) < 1e-6 and abs(l - min(x[1] for x in ts)) < 1e-6
                and abs(v - sum(x[2] for x in ts)) < 1e-4)
    wrong = [t for t in want if t not in have or not matches(have[t], want[t])]
    check("polymarket: candles from every trade, in the first outcome's price",
          not wrong and len(want) > 10, f"{len(want)} minutes, {len(wrong)} wrong or missing")

    # 5 earlier start, then the same again
    before = poly_requests()
    earlier = ondemand.candles(p["cid"], 60, pa - 1800, int(now))
    check("polymarket: an earlier start is read again from it",
          poly_requests() > before and earlier.start <= pa - 1800 + 60 and not earlier.partial,
          f"start {earlier.start}, partial {earlier.partial}")
    before = poly_requests()
    ondemand.candles(p["cid"], 60, pa - 1800, int(now))
    check("polymarket: the same window again reads nothing", poly_requests() == before)

    # 6 the cap
    huge = polys[-1]
    hg = ondemand.candles(huge["cid"], 60, huge["start"], int(now))
    check("polymarket: past the cap, the newest part only, marked partial",
          hg.partial and hg.start > huge["start"] + 600, f"start {hg.start}, partial {hg.partial}")
    before = poly_requests()
    ondemand.candles(huge["cid"], 60, huge["start"], int(now))
    check("polymarket: a capped market is not read again for its older part", poly_requests() == before)

    # 7 unreachable
    requests.get(f"http://127.0.0.1:{KPORT + 1}/_control?mode=down", timeout=5)
    started = time.time()
    try:
        ondemand.candles(kalshi[1]["ticker"], 60, a, b)
        check("kalshi down: Unavailable", False, "it answered")
    except ondemand.Unavailable:
        check("kalshi down: Unavailable, within the deadline", time.time() - started < 40,
              f"{time.time() - started:.0f} s")
    requests.get(f"http://127.0.0.1:{KPORT + 1}/_control?mode=normal", timeout=5)

    # 8 the API's reader: forward fill only inside the coverage
    from api import candles as reader
    info = ondemand.markets([m["ticker"]])[m["ticker"]]
    g = ondemand.candles(m["ticker"], 60, a, b, info)
    rows, _ = reader.page(g, info, 60, a, b // 60 * 60, "forward", 100_000)
    stamps = [int(r["ts"].timestamp()) for r in rows]
    first_traded = g.rows[0][0] if g.rows else None
    check("api reader: no row before the first trade, then every minute, none past the coverage",
          stamps and stamps[0] == first_traded
          and all(y - x == 60 for x, y in zip(stamps, stamps[1:])) and stamps[-1] < g.end,
          f"{len(rows)} rows from {first_traded}, last {stamps[-1] if stamps else None}, end {g.end}")

    with db.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS pm_ondemand_test CASCADE")
    for key in ondemand._redis().scan_iter(match="pmodtest:*"):
        ondemand._redis().delete(key)
    print("all passed" if not failures else f"{len(failures)} failed: {', '.join(failures)}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
