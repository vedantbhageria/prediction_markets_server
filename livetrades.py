"""Live trades for the viewer's /live page: watched while a page asks for them,
kept a short while in Redis, never written to the database.

    Kalshi       its trade list (GET /markets/trades) and order book (GET
                 /markets/{ticker}/orderbook), each read every KALSHI_EVERY
                 seconds for each watched market, from the shared budget at
                 the viewer's priority -- so at most KALSHI_MOST at once.
    Polymarket   its market WebSocket, which pushes each trade as it happens
                 (its REST trade list runs about 7 minutes behind). The office
                 and mobile networks here cut that connection, so it goes
                 through POLY_WS_PROXY (Cloudflare WARP's local proxy) when set.

A Polymarket market's live feed starts when it is first opened, so the
START_BACK before that is read from its trade history (the venue's REST trade
list, never stored): it runs ~7 minutes behind, so it is read again every
~20 s until it reaches the moment the market was opened. Live and history
never overlap -- history is only taken from before the opening.

The order book (YES side, in YES prices) is kept in memory: Kalshi's from its
order book endpoint, Polymarket's from the WebSocket's book and price_change
events. Every change of the best bid or ask is kept in Redis next to the
trades, as pm:live:q:<venue>:<id> {"t", "b", "a"}, for the chart's quote lines.

A market is watched while a page has asked for it in the last IDLE seconds;
then it is dropped. Each trade is a member of a sorted set keyed by market,
scored by its time, trimmed to the last KEEP seconds and expiring with them:

    pm:live:kalshi:<ticker>          {"t", "p", "s", "side", "id"}
    pm:live:poly:<condition id>      p is the market's first outcome / YES price

so a viewer restart loses nothing the page has not already drawn, and
nothing outlives two hours.
"""

import asyncio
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
IDLE = 120                      # a market nobody has asked about for this long is dropped
KALSHI_EVERY = 2.0              # seconds between reads of a watched Kalshi market
KALSHI_MOST = 2                 # Kalshi markets watched at once (each ~60 requests a minute)
BOOK_DEPTH = 15                 # price levels kept per side
POLY_MOST = 10                  # Polymarket markets on the WebSocket at once
START_BACK = 15 * 60            # a newly watched market starts this far back
FILL_FOR = 15 * 60              # how long a Polymarket market's history is read again
POLY_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
POLY_WS_PROXY = os.environ.get("POLY_WS_PROXY", "").strip()
PREFIX = settings.REDIS_PREFIX + "live:"

_lock = threading.Lock()
_watch = {}                     # (venue, id) -> {"asked": t, "since": t, "tokens": [...], "error": str}
_books = {}                     # (venue, id) -> {"bids": {price: size}, "asks": {...}, "t": time}
_last_quote = {}                # (venue, id) -> (bid, ask) last kept
_started = False


def key(venue, ident):
    return f"{PREFIX}{venue}:{ident}"


def _store(venue, ident, trades):
    """Add trades (dicts with t, p, s, side, id) to the market's set; trim and expire it."""
    if not trades:
        return
    r = ratelimit.client()
    k = key(venue, ident)
    pipe = r.pipeline()
    pipe.zadd(k, {json.dumps(t, sort_keys=True, separators=(",", ":")): t["t"] for t in trades})
    pipe.zremrangebyscore(k, "-inf", time.time() - KEEP)
    pipe.expire(k, KEEP)
    pipe.execute()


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


def watch(venue, ident):
    """Note that a page wants this market; start watching it if there is room.
    Returns (ok, message)."""
    now = time.time()
    with _lock:
        w = _watch.get((venue, ident))
        if w:
            w["asked"] = now
            return True, w.get("error") or ""
        same = sum(1 for (v, _) in _watch if v == venue)
        most = KALSHI_MOST if venue == "kalshi" else POLY_MOST
        if same >= most:
            return False, (f"{most} {'Kalshi' if venue == 'kalshi' else 'Polymarket'} markets are"
                           " being watched already: close one of their pages first")
        w = {"asked": now, "since": now, "error": ""}
        _books.pop((venue, ident), None)
        _last_quote.pop((venue, ident), None)
        if venue == "poly":
            row = db.query("SELECT yes_token_id, raw->>'clobTokenIds' AS tokens FROM poly_markets"
                           " WHERE condition_id = %s", (ident,))
            if not row:
                return False, "no such market"
            w["tokens"] = json.loads(row[0]["tokens"] or "[]")
            w["yes"] = row[0]["yes_token_id"] or (w["tokens"][0] if w["tokens"] else None)
            w["filled_to"] = now - START_BACK     # history read up to here
        else:
            w["from"] = now - START_BACK
        _watch[(venue, ident)] = w
    _start()
    return True, ""


def trades_since(venue, ident, since):
    """[trade], oldest first, newer than `since` (unix seconds), from Redis."""
    rows = ratelimit.client().zrangebyscore(key(venue, ident), f"({since}", "+inf")
    return [json.loads(x) for x in rows]


def status(venue, ident):
    with _lock:
        w = _watch.get((venue, ident))
        return {"watching_since": w["since"] if w else None, "error": (w or {}).get("error", "")}


def _drop_idle():
    now = time.time()
    with _lock:
        for k in [k for k, w in _watch.items() if now - w["asked"] > IDLE]:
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


def _kalshi_round():
    with _lock:
        todo = [(ident, w) for (v, ident), w in _watch.items() if v == "kalshi"]
    for ident, w in todo:
        try:
            got, cursor, pages = [], None, 0
            while pages < 5:
                params = {"ticker": ident, "min_ts": int(w["from"]) - 1, "limit": 1000}
                if cursor:
                    params["cursor"] = cursor
                data = _kalshi_get(params)
                for t in data.get("trades") or []:
                    ts = datetime.fromisoformat(t["created_time"].replace("Z", "+00:00")).timestamp()
                    got.append({"t": ts, "p": float(t["yes_price_dollars"]), "s": float(t["count_fp"]),
                                "side": t.get("taker_side"), "id": t.get("trade_id")})
                cursor, pages = data.get("cursor"), pages + 1
                if not cursor or not data.get("trades"):
                    break
            _store("kalshi", ident, got)
            if got:
                w["from"] = max(w["from"], max(t["t"] for t in got))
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
    """Each newly opened Polymarket market's trades from START_BACK before it
    was opened, from the venue's trade list (newest first, ~7 minutes behind):
    read again each round until it reaches the opening, or for FILL_FOR."""
    now = time.time()
    with _lock:
        todo = [(ident, w) for (v, ident), w in _watch.items()
                if v == "poly" and w["filled_to"] < w["since"] and now - w["since"] < FILL_FOR]
    for ident, w in todo:
        got, newest = [], None
        try:
            cursor = None
            while True:
                page, cursor = venues.poly_trades(ident, cursor)
                for t in page:
                    ts = int(t["timestamp"])
                    newest = ts if newest is None else max(newest, ts)
                    if w["filled_to"] < ts < w["since"]:
                        p = float(t["price"])
                        got.append({"t": float(ts), "p": p if str(t["token_id"]) == str(w["yes"])
                                    else round(1 - p, 6), "s": float(t["size"]), "side": t.get("side"),
                                    "id": f"{t.get('transaction_hash')}-{t['token_id']}-{t['size']}"})
                if not cursor or not page or int(page[-1]["timestamp"]) < w["filled_to"]:
                    break
        except Exception:
            continue
        _store("poly", ident, got)
        if newest is not None:
            # Everything before the newest listed trade is in the list now.
            w["filled_to"] = max(w["filled_to"], min(float(newest) - 1, w["since"]))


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
    with _lock:
        return {ident: (w["tokens"], w["yes"]) for (v, ident), w in _watch.items() if v == "poly"}


def _poly_error(text):
    with _lock:
        for (v, _), w in _watch.items():
            if v == "poly":
                w["error"] = text


async def _poly_session(subs):
    """One connection for the markets in `subs`; returns when they change."""
    import websockets
    token_to = {tok: (ident, tok == yes) for ident, (toks, yes) in subs.items() for tok in toks}
    kwargs = {"open_timeout": 20, "ping_interval": None}
    if POLY_WS_PROXY:
        kwargs["proxy"] = POLY_WS_PROXY
    async with websockets.connect(POLY_WS, **kwargs) as ws:
        await ws.send(json.dumps({"assets_ids": list(token_to), "type": "market"}))
        _poly_error("")
        last_ping = time.time()
        while True:
            if _poly_subscriptions().keys() != subs.keys():
                return
            if time.time() - last_ping > 10:            # the venue expects a PING every ~10 s
                await ws.send("PING")
                last_ping = time.time()
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=2)
            except asyncio.TimeoutError:
                continue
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
                                        "side": e.get("side"), "id": f"{e['asset_id'][-8:]}-{e['timestamp']}-{e['price']}-{e['size']}"}])


def _poly_loop():
    async def run():
        while True:
            subs = _poly_subscriptions()
            if not subs:
                await asyncio.sleep(1)
                continue
            try:
                await _poly_session(subs)
            except Exception as exc:
                _poly_error(f"Polymarket's live feed dropped ({type(exc).__name__}); reconnecting")
                await asyncio.sleep(3)
    asyncio.run(run())


def _start():
    global _started
    with _lock:
        if _started:
            return
        _started = True
    threading.Thread(target=_kalshi_loop, daemon=True, name="live-kalshi").start()
    threading.Thread(target=_poly_loop, daemon=True, name="live-poly").start()
