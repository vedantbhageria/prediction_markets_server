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
    last = max(t for t, _ in V if t < time.time())
    check("opened again, it carries on from the last trade held",
          abs(L._watch[("kalshi", "T")]["from"] - max(t for t, _ in V)) < 1, (L._watch[("kalshi", "T")]["from"], last))
    L.watch("kalshi", "NEW")
    check("a market never opened starts 15 minutes back",
          abs(L._watch[("kalshi", "NEW")]["from"] - (time.time() - L.START_BACK)) < 2)

    # What an empty stretch on the chart means.
    L._watch.clear()
    L.watch("kalshi", "Q")
    q = L._watch[("kalshi", "Q")]
    check("just opened, nothing is said to be down", L.stretches("kalshi", "Q") == [])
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
    clean()
    print("all passed" if not failures else f"{len(failures)} failed")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
