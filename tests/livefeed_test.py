"""The Live page's trades: none lost, none twice, the side the right way round.

    .venv/bin/python tests/livefeed_test.py          # seconds

Redis under its own prefix; Kalshi's trade list is made up here.
"""

import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.environ["REDIS_PREFIX"] = "pmlivetest:"
sys.path.insert(0, str(ROOT))

import livetrades as L          # noqa: E402
import ratelimit                # noqa: E402

failures = []
V = []                          # what the venue has: (time, id), oldest first


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f"  ({detail})" if detail and not ok else ""), flush=True)
    if not ok:
        failures.append(name)


def venue(params, path="/markets/trades"):
    if path != "/markets/trades":
        return {}
    hi = params.get("max_ts", 1e12)
    rows = [x for x in reversed(V) if params["min_ts"] <= x[0] <= hi]
    at = int(params.get("cursor") or 0)
    page = rows[at:at + 1000]
    return {"trades": [{"created_time": datetime.fromtimestamp(t, timezone.utc).isoformat().replace("+00:00", "Z"),
                        "yes_price_dollars": "0.5", "count_fp": "1", "taker_side": "no", "trade_id": i}
                       for t, i in page], "cursor": str(at + 1000) if at + 1000 < len(rows) else ""}


class Page:
    """As the page does: asks by cursor, drops ids it has."""
    def __init__(self):
        self.cursor, self.ids, self.twice = 0, set(), 0

    def poll(self, ident, kind="kalshi"):
        while True:
            got, self.cursor, more = L.trades_after(kind, ident, self.cursor)
            self.twice += sum(1 for t in got if t["id"] in self.ids)
            self.ids |= {t["id"] for t in got}
            if not more:
                return


def clean():
    r = ratelimit.client()
    for k in list(r.scan_iter("pmlivetest:*")):
        r.delete(k)


def sockets():
    """One Polymarket connection, on which markets come and go."""
    import asyncio
    import json
    import threading

    import websockets
    from websockets.asyncio.server import serve

    got, conns, up, lp, live = [], [], threading.Event(), {}, set()

    async def handler(ws):
        conns.append(ws)
        live.add(ws)
        subs = set()
        try:
            async for raw in ws:
                if raw == "PING":
                    await ws.send("PONG")
                    continue
                m = json.loads(raw)
                got.append((len(conns), time.time(), m))
                if m.get("operation") == "unsubscribe":
                    subs -= set(m["assets_ids"])
                    continue
                subs |= set(m["assets_ids"])
                for a in m["assets_ids"]:
                    await ws.send(json.dumps([{"event_type": "book", "asset_id": a, "timestamp": str(int(time.time() * 1000)),
                                               "bids": [{"price": "0.4", "size": "5"}], "asks": [{"price": "0.5", "size": "5"}]}]))
                    await ws.send(json.dumps({"event_type": "last_trade_price", "asset_id": a, "price": "0.45", "size": "3",
                                              "side": "BUY", "timestamp": str(int(time.time() * 1000))}))
        finally:
            live.discard(ws)

    async def serve_it():
        async with serve(handler, "127.0.0.1", 0) as s:
            lp["port"], lp["loop"] = s.sockets[0].getsockname()[1], asyncio.get_running_loop()
            up.set()
            await asyncio.Future()
    threading.Thread(target=lambda: asyncio.run(serve_it()), daemon=True).start()
    up.wait(5)
    L.POLY_WS, L.POLY_WS_PROXY, L.POLY_COMMAND = f"ws://127.0.0.1:{lp['port']}", "", 0.4
    L.venues.poly_trades = lambda ident, cursor: ([], None)
    L.db.query = lambda sql, p: [{"yes_token_id": p[0] + "-y", "tokens": json.dumps([p[0] + "-y", p[0] + "-n"])}]
    L._watch.clear()
    L._books.clear()
    threading.Thread(target=L._poly_loop, daemon=True).start()

    def until(what, sec=6):
        end = time.time() + sec
        while time.time() < end and not what():
            time.sleep(0.05)
        return what()
    L.watch("poly", "0xa")
    check("the first market opens the connection and gets its book", until(lambda: L.book("poly", "0xa")), got)
    check("...and is followed from then, with nothing to fill", until(lambda: L._watch[("poly", "0xa")]["alive"])
          and L._watch[("poly", "0xa")]["fills"] == [] and "down" not in [x[2] for x in L.stretches("poly", "0xa")])
    a0 = dict(L._watch[("poly", "0xa")])
    for i in range(30):
        L.watch("poly", f"0xm{i}")
    check("thirty more get theirs", until(lambda: all(L.book("poly", f"0xm{i}") for i in range(30))))
    check("...on the same connection, in a command or two, not thirty", len(conns) == 1 and len(got) <= 4, (len(conns), len(got)))
    check("...each once", sorted(t for _, _, m in got for t in m["assets_ids"]) == sorted(
        f"{x}-{y}" for x in ["0xa"] + [f"0xm{i}" for i in range(30)] for y in "yn"))
    check("the first one never noticed", L._watch[("poly", "0xa")]["fills"] == [] and L._watch[("poly", "0xa")]["since"] == a0["since"])
    for i in range(29):
        del L._watch[("poly", f"0xm{i}")]
    check("closing takes them off it", until(lambda: any(m.get("operation") == "unsubscribe" for _, _, m in got)) and until(
        lambda: sum(len(m["assets_ids"]) for _, _, m in got if m.get("operation") == "unsubscribe") == 58) and len(conns) == 1)
    # Closed and opened again faster than the connection looked: its book comes again.
    del L._watch[("poly", "0xm29")]
    L._books.pop(("poly", "0xm29"), None)
    L.watch("poly", "0xm29")
    check("closed and opened at once, it has its book", until(lambda: L.book("poly", "0xm29")))
    times = [t for _, t, _ in got]
    check("commands are spaced", len(conns) == 1 and all(b - a >= 0.3 for a, b in zip(times, times[2:])), times)
    held = {x["id"] for x in L.trades_since("poly", "0xa", 0)}
    check("a trade is kept once", len(held) == len(L.trades_since("poly", "0xa", 0)) >= 1)
    # The connection drops: everything wanted is asked for in one go, and what was missed is to be filled.
    time.sleep(1.2)
    n = len(got)
    for ws in list(live):
        asyncio.run_coroutine_threadsafe(ws.close(), lp["loop"])
    check("a drop: one new connection, one command with all of them", until(lambda: len(conns) == 2 and len(got) > n, 12)
          and set(got[n][2]["assets_ids"]) == {"0xa-y", "0xa-n", "0xm29-y", "0xm29-n"} and got[n][2].get("type") == "market", got[n:])
    check("...and only then something to fill, from when it dropped", until(lambda: len(L._watch[("poly", "0xa")]["fills"]) == 1)
          and [x[2] for x in L.stretches("poly", "0xa") if x[2] == "filling"] == ["filling"])
    L._watch.clear()


def main():
    clean()
    L._kalshi_get = venue
    now = time.time()
    page, w = Page(), {"from": now - 900, "holes": []}
    V.extend((now - 800 + i * 0.01, f"a{i}") for i in range(300))
    L._kalshi_read("T", w)
    page.poll("T")
    check("the first trades are shown", len(page.ids) == 300, len(page.ids))
    # 23,000 trades while the tab was away: far past one read and one answer.
    V.extend((now - 700 + i * 0.02, f"b{i}") for i in range(23_000))
    L._kalshi_read("T", w)
    page.poll("T")
    partial = len(page.ids)
    for _ in range(12):
        L._kalshi_read("T", w)
        page.poll("T")
    check("one read cannot hold them all (so the rest is filled in late)", partial < 23_300, partial)
    check("every trade reaches the page, late ones too", len(page.ids) == 23_300, len(page.ids))
    check("none twice, and no hole left", page.twice == 0 and w["holes"] == [], (page.twice, w["holes"]))
    new = Page()
    new.poll("T")
    check("a page just opened gets the newest that fit", len(new.ids) == L.FEED_MOST, len(new.ids))

    # Same second, and older than what the page has: both still arrive.
    p2 = Page()
    L._store("poly", "0x1", [{"t": now - 50, "p": .5, "s": 1, "side": "BUY", "id": "x"}])
    p2.poll("0x1", "poly")
    L._store("poly", "0x1", [{"t": now - 50, "p": .5, "s": 2, "side": "BUY", "id": "y"},
                             {"t": now - 90, "p": .4, "s": 1, "side": "BUY", "id": "z"}])
    p2.poll("0x1", "poly")
    check("a trade in the same second, and an older one, arrive", p2.ids == {"x", "y", "z"}, p2.ids)
    L._store("poly", "0x1", [{"t": now - 50, "p": .5, "s": 1, "side": "BUY", "id": "x"}])
    before = p2.cursor
    p2.poll("0x1", "poly")
    check("one stored again is not sent again", p2.cursor == before and p2.twice == 0)

    check("buying the second outcome is selling the first", L._first_outcome_side("BUY", False) == "SELL"
          and L._first_outcome_side("SELL", False) == "BUY" and L._first_outcome_side("BUY", True) == "BUY")

    # Watching: room, hidden tabs, coming back.
    L._start = lambda: None
    L._watch.clear()
    most, L.KALSHI_MOST = L.KALSHI_MOST, 2
    check("two Kalshi markets fit", L.watch("kalshi", "A")[0] and L.watch("kalshi", "B")[0])
    check("a third does not while both are wanted", not L.watch("kalshi", "C")[0])
    L._watch[("kalshi", "A")]["asked"] -= L.ROOM_AFTER + 1
    check("one nobody asks for makes room", L.watch("kalshi", "C")[0] and ("kalshi", "A") not in L._watch)
    L._watch[("kalshi", "B")]["front"] -= L.FRONT_FOR + 1
    check("another tab's market does not push one out", not L.watch("kalshi", "D", background=True)[0] and ("kalshi", "B") in L._watch)
    check("...but a page being looked at takes the room of one only other tabs want",
          L.watch("kalshi", "D")[0] and ("kalshi", "B") not in L._watch and ("kalshi", "C") in L._watch)
    check("...and not of one being looked at", not L.watch("kalshi", "B")[0])
    R = L.ratelimit.client()
    R.set(L.hkey("kalshi", "GONE"), time.time() - 300)
    L._watch.pop(("kalshi", "C"))
    L.watch("kalshi", "GONE")
    g = L.stretches("kalshi", "GONE")
    check("not followed since it was last heard of", len(g) == 1 and abs(g[0][1] - g[0][0] - 300) < 2 and g[0][2] == "unwatched", g)
    L._watch[("kalshi", "GONE")]["alive"] = time.time()
    L.watch("kalshi", "GONE")
    L._watch.pop(("kalshi", "GONE"))                     # a restart
    L.watch("kalshi", "GONE")
    g = L.stretches("kalshi", "GONE")
    check("...and that is still said after a restart", len(g) == 1 and abs(g[0][1] - g[0][0] - 300) < 2, g)
    L._watch.pop(("kalshi", "GONE"))
    L.watch("kalshi", "C")
    L._watch[("kalshi", "D")]["front"] -= L.FRONT_FOR + 1
    L.watch("kalshi", "B")
    reads = []
    keep, L._kalshi_read = L._kalshi_read, lambda ident, w: reads.append(ident)
    for w in L._watch.values():
        w["front"], w["read"] = 0.0, time.time()
    L._watch[("kalshi", "B")].update(front=time.time(), read=time.time() - 2)
    L._kalshi_round()
    check("a market only hidden tabs want is read less often", reads == ["B"], reads)
    L._kalshi_read, L.KALSHI_MOST = keep, most
    L._watch.clear()
    L.watch("kalshi", "T")
    check("opened again: nothing before now is fetched", abs(L._watch[("kalshi", "T")]["from"] - time.time()) < 2)
    g = L.stretches("kalshi", "T")
    check("...and the time away is marked, from the last trade held", [x[2] for x in g] == ["unwatched"]
          and abs(g[0][0] - max(t for t, _ in V)) < 1 and abs(g[0][1] - time.time()) < 2, g)
    L.watch("kalshi", "NEW")
    g = L.stretches("kalshi", "NEW")
    check("a market never opened: from now on, the hour before marked", abs(L._watch[("kalshi", "NEW")]["from"] - time.time()) < 2
          and [x[2] for x in g] == ["unwatched"] and abs(g[0][1] - g[0][0] - L.SHOWN) < 2, g)

    # What an empty stretch on the chart means.
    L._watch.clear()
    L.watch("kalshi", "Q")
    q = L._watch[("kalshi", "Q")]
    check("just opened, nothing is said to be down", "down" not in [g[2] for g in L.stretches("kalshi", "Q")])
    q["before"] = q["since"] - 60
    q["since"] -= 60
    q["front"] = time.time()
    check("never answered: no connection", [g[2] for g in L.stretches("kalshi", "Q")] == ["down"])
    q["alive"] = time.time()
    check("answered, no trades: quiet, not down", L.stretches("kalshi", "Q") == [])
    q["holes"] = [[1.0, 2.0]]
    check("a hole is still filling in", [g[2] for g in L.stretches("kalshi", "Q")] == ["filling"])
    w = L._watch[("poly", "0x2")] = {"asked": time.time(), "front": time.time(), "since": time.time() - 300,
                                     "alive": time.time() - 120, "error": "", "fills": [], "yes": "T1", "tokens": ["T1", "T2"]}
    check("a silent Polymarket feed is down", [g[2] for g in L.stretches("poly", "0x2")] == ["down"])
    L._poly_connected(["0x2"])
    check("once back, what was missed is filling in", [g[2] for g in L.stretches("poly", "0x2")] == ["filling"])
    at = int(time.time())
    tape = [(at + 5, "T1", "BUY"), (at - 60, "T2", "BUY"), (at - 400, "T1", "BUY")]
    L.venues.poly_trades = lambda ident, cursor: ([
        {"timestamp": t, "price": "0.3", "size": "1", "token_id": tok, "side": side, "transaction_hash": str(t)}
        for t, tok, side in tape], None)
    L._poly_fill()
    got, _, _ = L.trades_after("poly", "0x2", 0)
    check("only the missed stretch is taken from the history, turned to the first outcome",
          [(int(t["t"]), t["p"], t["side"]) for t in got] == [(at - 60, 0.7, "SELL")], got)
    check("and it is done once the list is past it", w["fills"] == [] and L.stretches("poly", "0x2") == [])
    sockets()
    clean()
    print("all passed" if not failures else f"{len(failures)} failed")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
