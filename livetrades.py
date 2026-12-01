"""Live trades for the viewer's /live page: watched while a page asks for them,
kept a short while in Redis, never written to the database.

    Kalshi       its trade list (GET /markets/trades) and order book (GET
                 /markets/{ticker}/orderbook), each read every KALSHI_EVERY
                 seconds for each watched market, from the shared budget at
                 the viewer's priority -- up to KALSHI_FULL of them; with more
                 (at most KALSHI_MOST) each is read less often, so all of them
                 together never ask for more than KALSHI_FULL would.
    Polymarket   its market WebSocket, which pushes each trade as it happens
                 (its REST trade list runs about 7 minutes behind). The office
                 and mobile networks here cut that connection, so it goes
                 through POLY_WS_PROXY (Cloudflare WARP's local proxy) when set.

A market is followed from the moment it is opened: nothing from before is
fetched. What a Polymarket connection that dropped missed while a market was
being followed (a "fill") is read from the trade history (the venue's REST
trade list, never stored): it runs ~7 minutes behind, so it is read again
every ~20 s until it has caught up. Live and history never overlap -- history
is only taken from inside a fill.

All Polymarket markets share one connection. Opening or closing one is a
command on it (subscribe / unsubscribe), never a new connection; what changes
within POLY_COMMAND seconds goes in one command, as the venue closes a
connection that sends many at once ("command queue full").

stretches() says where a page should not read "no trades" as quiet: not
followed yet, no connection now, or a stretch still being filled.

The order book (YES side, in YES prices) is kept in memory: Kalshi's from its
order book endpoint, Polymarket's from the WebSocket's book and price_change
events. Every change of the best bid or ask is kept in Redis next to the
trades, as pm:live:q:<venue>:<id> {"t", "b", "a"}, for the chart's quote lines.

A market is watched while a page has asked for it in the last IDLE seconds;
then it is dropped, or sooner when its room is wanted (see watch). One that
only hidden tabs ask for is read every BACKGROUND_EVERY seconds instead.
Opened again within KEEP, the trades held from before are still shown; the time
between is marked as not followed. Pages read trades in the order they arrived here (pm:live:n:*,
see trades_after), not by their time: trades filled in late reach them too. Each trade is a member of a sorted set keyed by market,
scored by its time, trimmed to the last KEEP seconds and expiring with them:

    pm:live:kalshi:<ticker>          {"t", "p", "s", "side", "id"}
    pm:live:poly:<condition id>      p is the market's first outcome / YES price

so a viewer restart loses nothing the page has not already drawn, and
nothing outlives two hours.
"""

import asyncio
import itertools
import json
import logging
import os
import threading
import time
from datetime import datetime

import requests

import db
import ratelimit
import settings
import venues

log = logging.getLogger("livetrades")

KEEP = 2 * 3600                 # seconds of trades kept per market
IDLE = 600                      # a market nobody has asked about for this long is dropped
ROOM_AFTER = 30                 # ...or after this long, when another market needs its room
BACKGROUND_EVERY = 10.0         # seconds between reads of one only hidden tabs are asking for
PAGES = 5                       # trade-list pages one read takes; what is left is filled next rounds
FEED_MOST = 5000                # trades one answer to a page holds; it asks again at once for more
KALSHI_EVERY = 2.0              # seconds between reads of a watched Kalshi market
KALSHI_FULL = 2                 # Kalshi markets read at that pace (each ~60 requests a minute)
FRONT_FOR = 15                  # a market counts as looked at for this long after a shown page asked
KALSHI_MOST = 6                 # Kalshi markets watched at once
BOOK_DEPTH = 15                 # price levels kept per side
POLY_MOST = 50                  # Polymarket markets on the WebSocket at once
POLY_COMMAND = 1.0              # seconds between subscribe / unsubscribe commands on it
SHOWN = 3600                    # how far back a page looks
FILL_FOR = 15 * 60              # ...by when Polymarket's trade list is taken to have caught up
KALSHI_QUIET = 8.0              # seconds without an answer that count as no connection
POLY_QUIET = 10.0               # ...(a PING is sent every POLY_PING, so a live line is never silent this long)
POLY_PING = 3.0
POLY_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
POLY_WS_PROXY = os.environ.get("POLY_WS_PROXY", "").strip()
PREFIX = settings.REDIS_PREFIX + "live:"

_lock = threading.Lock()
_store_lock = threading.Lock()
_watch = {}                     # (venue, id) -> {"asked": t, "since": t, "tokens": [...], "error": str}
_books = {}                     # (venue, id) -> {"bids": {price: size}, "asks": {...}, "t": time}
_last_quote = {}                # (venue, id) -> (bid, ask) last kept
_started = False


_turns = itertools.count(1)


def key(venue, ident):
    return f"{PREFIX}{venue}:{ident}"


def _store(venue, ident, trades):
    """Add trades (dicts with t, p, s, side, id) to the market's set; trim and expire it."""
    if not trades:
        return
    r = ratelimit.client()
    k, n, cut = key(venue, ident), nkey(venue, ident), time.time() - KEEP
    members = {json.dumps(t, sort_keys=True, separators=(",", ":")): t["t"] for t in trades}
    members = {m: t for m, t in members.items() if t > cut}
    with _store_lock:                   # so that arrival numbers appear in order
        pipe = r.pipeline()
        for m, t in members.items():
            pipe.zadd(k, {m: t}, nx=True)
        added = [m for m, new in zip(members, pipe.execute()) if new]
        # Numbered from the clock, so they go on rising if Redis is emptied.
        last = r.zrange(n, -1, -1, withscores=True)
        first = max(int(time.time() * 1000), int(last[0][1]) + 1 if last else 0)
        old = r.zrangebyscore(k, "-inf", cut)
        pipe = r.pipeline()
        if added:
            pipe.zadd(n, {m: first + i for i, m in enumerate(added)})
        for i in range(0, len(old), 1000):
            pipe.zrem(n, *old[i:i + 1000])
        pipe.zremrangebyscore(k, "-inf", cut)
        pipe.expire(k, KEEP)
        pipe.expire(n, KEEP)
        pipe.execute()


def nkey(venue, ident):
    return f"{PREFIX}n:{venue}:{ident}"


def _last_held(venue, ident, now):
    """When an earlier watch last heard of it, or the time of the newest trade
    still held from one, if a page would show that; else as far back as a page
    looks."""
    r = ratelimit.client()
    last = r.zrange(key(venue, ident), -1, -1, withscores=True)
    return min(now, max(now - SHOWN, last[0][1] if last else 0, float(r.get(hkey(venue, ident)) or 0)))


def hkey(venue, ident):
    return f"{PREFIX}h:{venue}:{ident}"


def gkey(venue, ident):
    return f"{PREFIX}g:{venue}:{ident}"


def _heard(k, w, now, every=0):
    """Keep when this market was last heard of, for the next watch of it."""
    at = w.get("alive")
    if at and now - w.get("marked", 0) >= every:
        w["marked"] = now
        ratelimit.client().set(hkey(*k), at, ex=KEEP)


def _unwatched(venue, ident, lo, hi):
    """Note a stretch not followed; returns the earlier ones a page may still
    show (a restart or a new watch does not fill those in)."""
    r, k = ratelimit.client(), gkey(venue, ident)
    r.zremrangebyscore(k, "-inf", hi - KEEP)
    gone = [json.loads(m) for m in r.zrange(k, 0, -1)]
    if hi - lo > 1:
        r.zadd(k, {json.dumps([lo, hi]): hi})
        r.expire(k, KEEP)
    return [g for g in gone if g[1] > hi - SHOWN and g[0] < lo]


def _first_outcome_side(side, is_first):
    """A Polymarket side in the first outcome's terms: buying the second
    outcome is selling the first."""
    if is_first or side not in ("BUY", "SELL"):
        return side
    return "SELL" if side == "BUY" else "BUY"


def qkey(venue, ident):
    return f"{PREFIX}q:{venue}:{ident}"


def _best(b):
    bid = max((p for p, sz in b["bids"].items() if sz > 0), default=None)
    ask = min((p for p, sz in b["asks"].items() if sz > 0), default=None)
    return bid, ask


def _book_changed(venue, ident, b, t=None):
    """A new state of this market's book: kept, and its best prices noted."""
    b["t"] = t or time.time()
    _books[(venue, ident)] = b
    best = _best(b)
    if best == _last_quote.get((venue, ident)):
        return
    _last_quote[(venue, ident)] = best
    k = qkey(venue, ident)
    q = {"t": b["t"], "b": best[0], "a": best[1]}
    pipe = ratelimit.client().pipeline()
    pipe.zadd(k, {json.dumps(q, sort_keys=True, separators=(",", ":")): q["t"]})
    pipe.zremrangebyscore(k, "-inf", time.time() - KEEP)
    pipe.expire(k, KEEP)
    pipe.execute()


def book(venue, ident, depth=BOOK_DEPTH):
    """The book now: best bid and ask and up to `depth` levels a side, best first."""
    b = _books.get((venue, ident))
    if not b:
        return None
    bids = sorted(((p, sz) for p, sz in list(b["bids"].items()) if sz > 0), reverse=True)[:depth]
    asks = sorted((p, sz) for p, sz in list(b["asks"].items()) if sz > 0)[:depth]
    return {"bids": bids, "asks": asks, "bid": bids[0][0] if bids else None,
            "ask": asks[0][0] if asks else None, "t": b["t"]}


def quotes_since(venue, ident, since):
    rows = ratelimit.client().zrangebyscore(qkey(venue, ident), f"({since}", "+inf")
    return [json.loads(x) for x in rows]


def watch(venue, ident, background=False):
    """Note that a page wants this market; start watching it if there is room
    -- if need be that of the market longest unasked for, past ROOM_AFTER; a
    page being looked at may also take the room of one only other tabs want.
    Returns (ok, message)."""
    now = time.time()
    with _lock:
        w = _watch.get((venue, ident))
        if w:
            w["asked"] = now
            _heard((venue, ident), w, now, 5)
            if not background:
                w["front"] = now
            return True, w.get("error") or ""
        same = [k for k in _watch if k[0] == venue]
        most = KALSHI_MOST if venue == "kalshi" else POLY_MOST
        if len(same) >= most:
            oldest = min(same, key=lambda k: _watch[k]["asked"])
            if now - _watch[oldest]["asked"] <= ROOM_AFTER and not background:
                oldest = min(same, key=lambda k: _watch[k]["front"])
            w = _watch[oldest]
            if now - w["asked"] > ROOM_AFTER or not background and now - w["front"] > FRONT_FOR:
                _heard(oldest, w, now)
                del _watch[oldest]
                _books.pop(oldest, None)
                _last_quote.pop(oldest, None)
                same.remove(oldest)
        if len(same) >= most:
            return False, (f"{most} {'Kalshi' if venue == 'kalshi' else 'Polymarket'} markets are"
                           " being watched already: close one of their pages first")
        w = {"asked": now, "front": 0.0 if background else now, "since": now, "alive": None, "error": "",
             "before": _last_held(venue, ident, now), "n": next(_turns)}
        _books.pop((venue, ident), None)
        _last_quote.pop((venue, ident), None)
        if venue == "poly":
            row = db.query("SELECT yes_token_id, raw->>'clobTokenIds' AS tokens FROM poly_markets"
                           " WHERE condition_id = %s", (ident,))
            if not row:
                return False, "no such market"
            w["tokens"] = json.loads(row[0]["tokens"] or "[]")
            w["yes"] = row[0]["yes_token_id"] or (w["tokens"][0] if w["tokens"] else None)
            w["fills"] = []             # [from, to] missed while followed, to read from history
        else:
            w["from"], w["holes"] = now, []
        w["gone"] = _unwatched(venue, ident, w["before"], now)
        _watch[(venue, ident)] = w
    _start()
    return True, ""


def trades_since(venue, ident, since):
    """[trade], oldest first, newer than `since` (unix seconds), from Redis."""
    rows = ratelimit.client().zrangebyscore(key(venue, ident), f"({since}", "+inf")
    return [json.loads(x) for x in rows]


def trades_after(venue, ident, cursor, span=3600):
    """(trades, next cursor, whether more wait) for a page that has seen
    everything up to `cursor`, by order of arrival here. Cursor 0: a page that
    has seen nothing, which gets the last `span` seconds, newest FEED_MOST."""
    r = ratelimit.client()
    n = nkey(venue, ident)
    if not cursor:
        last = r.zrange(n, -1, -1, withscores=True)     # before the trades: a repeat is dropped, a miss is not
        return trades_since(venue, ident, time.time() - span)[-FEED_MOST:], int(last[0][1]) if last else 1, False
    got = r.zrangebyscore(n, f"({cursor}", "+inf", start=0, num=FEED_MOST, withscores=True)
    return ([json.loads(m) for m, _ in got], int(got[-1][1]) if got else int(cursor), len(got) == FEED_MOST)


def stretches(venue, ident):
    """[[from, to, "unwatched", "down" or "filling"]], unix seconds: where trades
    may be missing -- not followed then, no connection from then to now, or not
    read yet."""
    now = time.time()
    with _lock:
        w = _watch.get((venue, ident))
        if not w:
            return []
        out = [[lo, hi, "filling"] for lo, hi in w.get("holes", []) + w.get("fills", [])]
        if w["since"] - w.get("before", w["since"]) > 1:
            out.insert(0, [w["before"], w["since"], "unwatched"])
        out = [[lo, hi, "unwatched"] for lo, hi in w.get("gone", []) if hi > now - SHOWN] + out
        heard = w["alive"] or w["since"]
        quiet = POLY_QUIET if venue == "poly" else (
            KALSHI_QUIET + _kalshi_every(now) - KALSHI_EVERY if now - w["front"] < 15
            else BACKGROUND_EVERY + KALSHI_QUIET)
        if now - heard > quiet:
            out.append([heard, now, "down"])
    return out


def status(venue, ident):
    with _lock:
        w = _watch.get((venue, ident))
        return {"watching_since": w["since"] if w else None, "error": (w or {}).get("error", "")}


def _drop_idle():
    now = time.time()
    with _lock:
        for k in [k for k, w in _watch.items() if now - w["asked"] > IDLE]:
            _heard(k, _watch[k], now)
            del _watch[k]
            _books.pop(k, None)
            _last_quote.pop(k, None)


# -- Kalshi: the trade list, read often -------------------------------------
# A kept-alive session of its own, not venues.call: that one pauses every
# request for 30 s once one fails, which suits the collectors and not a page
# refreshing every 2 s on a connection that drops single requests. A failed
# read here is simply tried again next round; the budget still applies.
_ks = requests.Session()


def _kalshi_get(params, path="/markets/trades"):
    if not ratelimit.acquire(None, "kalshi"):
        raise RuntimeError("no budget")
    r = _ks.get(venues.KALSHI + path, params=params, timeout=8)
    if r.status_code == 429:
        ratelimit.throttled("kalshi")
    r.raise_for_status()
    return r.json()


def _kalshi_trades(ident, lo, hi=None):
    """(trades from `lo` on, up to `hi`, whether the list went further back
    than the PAGES read). Kalshi lists newest first."""
    got, cursor = [], None
    for _ in range(PAGES):
        params = {"ticker": ident, "min_ts": int(lo) - 1, "limit": 1000}
        if hi is not None:
            params["max_ts"] = int(hi) + 1
        if cursor:
            params["cursor"] = cursor
        data = _kalshi_get(params)
        for t in data.get("trades") or []:
            ts = datetime.fromisoformat(t["created_time"].replace("Z", "+00:00")).timestamp()
            got.append({"t": ts, "p": float(t["yes_price_dollars"]), "s": float(t["count_fp"]),
                        "side": t.get("taker_side"), "id": t.get("trade_id")})
        cursor = data.get("cursor")
        if not cursor or not data.get("trades"):
            return got, False
    return got, True


def _kalshi_read(ident, w):
    """What is new, then one hole: the stretch a read that stopped at PAGES
    left behind, closed from its newer end over the rounds that follow."""
    got, more = _kalshi_trades(ident, w["from"])
    _store("kalshi", ident, got)
    if got:
        lo, oldest = w["from"], min(t["t"] for t in got)
        w["from"] = max(w["from"], max(t["t"] for t in got))
        if more and oldest > lo:
            w["holes"].append([lo, oldest])
    if w["holes"] and not more:
        lo, hi = w["holes"].pop()
        got, more = _kalshi_trades(ident, lo, hi)
        _store("kalshi", ident, got)
        oldest = min((t["t"] for t in got), default=lo)
        if more and lo < oldest < hi - 1:
            w["holes"].append([lo, oldest])


def _kalshi_every(now):
    """Seconds between reads of one Kalshi market being looked at: longer the
    more of them there are. Called with _lock held."""
    n = sum(1 for (v, _), w in _watch.items() if v == "kalshi" and now - w["front"] < 15)
    return KALSHI_EVERY * max(1.0, n / KALSHI_FULL)


def _kalshi_round():
    now = time.time()
    with _lock:
        # The longest unread first, and no more in a round than the pace allows.
        due = [(ident, w) for (v, ident), w in _watch.items() if v == "kalshi"
               and now - w.get("read", 0) >= (KALSHI_EVERY if now - w["front"] < 15 else BACKGROUND_EVERY) - 0.5]
        todo = sorted(due, key=lambda x: x[1].get("turn", 0))[:KALSHI_FULL]
    for ident, w in todo:
        w["read"], w["turn"] = now, next(_turns)
        try:
            _kalshi_read(ident, w)
            w["alive"] = time.time()
            # The book: YES bids as listed; a NO bid at p is a YES ask at 1 - p.
            ob = (_kalshi_get({"depth": BOOK_DEPTH}, f"/markets/{ident}/orderbook")
                  .get("orderbook_fp") or {})
            _book_changed("kalshi", ident, {
                "bids": {round(float(p), 4): float(q) for p, q in ob.get("yes_dollars") or []},
                "asks": {round(1 - float(p), 4): float(q) for p, q in ob.get("no_dollars") or []}})
            w["error"] = ""
        except Exception as exc:
            w["error"] = f"Kalshi did not answer ({type(exc).__name__}); trying again"


def _poly_fill():
    """Each Polymarket fill read from the venue's trade list (newest first,
    ~7 minutes behind), again each time until the list has got past it: its
    newest trade is later, or FILL_FOR has gone by since."""
    now = time.time()
    with _lock:
        todo = [(ident, w, list(w["fills"])) for (v, ident), w in _watch.items() if v == "poly" and w["fills"]]
    for ident, w, fills in todo:
        got, newest = [], None
        start = min(lo for lo, _ in fills)
        try:
            cursor = None
            while True:
                page, cursor = venues.poly_trades(ident, cursor)
                for t in page:
                    ts = int(t["timestamp"])
                    newest = ts if newest is None else max(newest, ts)
                    if any(lo < ts < hi for lo, hi in fills):
                        p, first = float(t["price"]), str(t["token_id"]) == str(w["yes"])
                        got.append({"t": float(ts), "p": p if first else round(1 - p, 6), "s": float(t["size"]),
                                    "side": _first_outcome_side(t.get("side"), first),
                                    "id": f"{t.get('transaction_hash')}-{t['token_id']}-{t['size']}"})
                if not cursor or not page or int(page[-1]["timestamp"]) < start:
                    break
        except Exception:
            continue
        _store("poly", ident, got)
        with _lock:
            w["fills"] = [f for f in w["fills"] if f not in fills
                          or not (now - f[1] > FILL_FOR or (newest is not None and newest > f[1]))]


def _poly_connected(idents):
    """These are on a connection now. One followed before it dropped missed
    what came since it was last heard from, which becomes a fill; a new one is
    followed from here on."""
    now = time.time()
    with _lock:
        for ident in idents:
            w = _watch.get(("poly", ident))
            if w:
                if w["alive"] is None:
                    w["since"] = now
                elif now - w["alive"] > 1:
                    w["fills"].append([w["alive"], now])
                w["alive"] = now


def _poly_alive(idents):
    now = time.time()
    with _lock:
        for ident in idents:
            if ("poly", ident) in _watch:
                _watch[("poly", ident)]["alive"] = now


def _kalshi_loop():
    rounds = 0
    while True:
        started = time.time()
        _drop_idle()
        _kalshi_round()
        if rounds % 10 == 0:                         # every ~20 s
            _poly_fill()
        rounds += 1
        time.sleep(max(0.2, KALSHI_EVERY - (time.time() - started)))


# -- Polymarket: the market WebSocket -----------------------------------------

def _poly_subscriptions():
    """{condition id: (tokens, the first outcome's, this watch's number)}"""
    with _lock:
        return {ident: (w["tokens"], w["yes"], w["n"]) for (v, ident), w in _watch.items() if v == "poly"}


def _poly_error(text):
    with _lock:
        for (v, _), w in _watch.items():
            if v == "poly":
                w["error"] = text


async def _poly_session():
    """One connection, for as long as it lasts: markets come and go on it as
    they are opened and closed. Returns once none has been wanted for a while."""
    import websockets
    on, token_to, fresh = {}, {}, set()     # what it carries; token -> (market, first outcome?); added, not heard from yet
    kwargs = {"open_timeout": 8, "ping_interval": None, "close_timeout": 1}
    if POLY_WS_PROXY:
        kwargs["proxy"] = POLY_WS_PROXY
    async with websockets.connect(POLY_WS, **kwargs) as ws:
        _poly_error("")
        last_ping = heard = wanted = time.time()
        commanded, begun = 0.0, False
        while True:
            now, want = time.time(), _poly_subscriptions()
            if want:
                wanted = now
            elif now - wanted > 60:
                return
            # Closed, or closed and opened again since (its book is needed anew), first; then opened.
            gone = [i for i in on if on[i] != want.get(i)]
            new = [i for i in want if want[i] != on.get(i)]
            if (gone or new) and now - commanded >= POLY_COMMAND:
                if gone:
                    await ws.send(json.dumps({"assets_ids": [t for i in gone for t in on[i][0]], "operation": "unsubscribe"}))
                    for i in gone:
                        for t in on.pop(i)[0]:
                            token_to.pop(t, None)
                    fresh -= set(gone)
                new = [i for i in new if i not in gone]      # those come with the next command
                if new:
                    tokens = [t for i in new for t in want[i][0]]
                    await ws.send(json.dumps({"assets_ids": tokens, "operation": "subscribe"} if begun
                                             else {"assets_ids": tokens, "type": "market"}))
                    begun = True
                    for i in new:
                        on[i] = want[i]
                        token_to.update({t: (i, t == want[i][1]) for t in want[i][0]})
                    fresh |= set(new)
                commanded = now
            if now - last_ping > POLY_PING:     # the venue expects one every ~10 s at least
                await ws.send("PING")
                last_ping = now
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=0.5)
            except asyncio.TimeoutError:
                if time.time() - heard > POLY_QUIET:    # dead without saying so: not even PONGs
                    raise ConnectionError("silent")
                continue
            heard = time.time()
            if fresh:
                _poly_connected(fresh)
                fresh = set()
            _poly_alive(on)
            if raw.strip() in ("PONG", "[]"):
                continue
            msg = json.loads(raw)
            for e in (msg if isinstance(msg, list) else [msg]):
                kind = e.get("event_type")
                if kind == "book" and e.get("asset_id") in token_to:
                    ident, is_yes = token_to[e["asset_id"]]
                    if is_yes:
                        _book_changed("poly", ident, {
                            "bids": {float(x["price"]): float(x["size"]) for x in e.get("bids") or []},
                            "asks": {float(x["price"]): float(x["size"]) for x in e.get("asks") or []}},
                            int(e.get("timestamp") or 0) / 1000 or None)
                    continue
                if kind == "price_change":
                    for c in e.get("price_changes") or []:
                        if c.get("asset_id") not in token_to:
                            continue
                        ident, is_yes = token_to[c["asset_id"]]
                        b = _books.get(("poly", ident))
                        if not is_yes or not b:
                            continue
                        side = b["bids"] if c.get("side") == "BUY" else b["asks"]
                        side[float(c["price"])] = float(c["size"])
                        _book_changed("poly", ident, b, int(e.get("timestamp") or 0) / 1000 or None)
                    continue
                if kind != "last_trade_price" or e.get("asset_id") not in token_to:
                    continue
                ident, is_yes = token_to[e["asset_id"]]
                p = float(e["price"])
                t = int(e["timestamp"]) / 1000
                _store("poly", ident, [{"t": t, "p": p if is_yes else round(1 - p, 6), "s": float(e["size"]),
                                        "side": _first_outcome_side(e.get("side"), is_yes),
                                        "id": f"{e['asset_id'][-8:]}-{e['timestamp']}-{e['price']}-{e['size']}"}])


def _poly_loop():
    async def run():
        wait = 0.5
        while True:
            if not _poly_subscriptions():
                await asyncio.sleep(0.5)
                continue
            began = time.time()
            try:
                await _poly_session()
            except Exception as exc:
                wait = 0.5 if time.time() - began > 30 else min(wait * 2, 5.0)   # at once after a good one; slower if it keeps failing
                _poly_error(f"Polymarket's live feed dropped ({type(exc).__name__}); reconnecting")
                await asyncio.sleep(wait)
    asyncio.run(run())


def _start():
    global _started
    with _lock:
        if _started:
            return
        _started = True
    threading.Thread(target=_kalshi_loop, daemon=True, name="live-kalshi").start()
    threading.Thread(target=_poly_loop, daemon=True, name="live-poly").start()
