"""Candles made when asked, never stored in the database.

    candles(ident, step, a, b)   -> Got: the traded buckets of `step` seconds
                                    starting in [a, b), and what they cover

Kalshi      its candlestick endpoint, at the coarsest period Kalshi offers
            that divides the step (1 day, 1 hour or 1 minute), up to 10,000
            candles a request
Polymarket  it has no candles: the market's trade list (data API v2, newest
            first, 1,000 a page) is read back to the window's start and made
            into one-minute candles here -- the price of the market's first
            outcome (a trade in the other outcome at p counts as 1 - p),
            volume in shares

What was downloaded is kept in Redis for a while, compressed, so a chart that
is opened twice, zoomed or moved to another interval does not download again:
an open market's is reused as is for REUSE_OPEN seconds, then only what is new
is added; a closed one's is kept KEEP_CLOSED. Coverage is one unbroken stretch
[from, to) from the earliest start asked for up to where the venue can be
known complete -- Kalshi's newest settled minute, Polymarket's trade list's
lag -- so asking for an older start reads from there (Polymarket lists newest
first, so it cannot read only the older part).

A Polymarket read stops after POLY_MAX_TRADES trades; the answer then covers
only the newest part (partial) and that market is not read further back.

Downloads of the same market wait for each other (a Redis lock), so two pages
asking at once download once. A download gives up after DEADLINE seconds and
raises Unavailable.
"""

import json
import logging
import threading
import time
import zlib
from dataclasses import dataclass, field

import redis

import db
import settings
import venues

log = logging.getLogger("ondemand")

KEY = settings.REDIS_PREFIX + "od:"
REUSE_OPEN = 60                 # seconds an open market's download is reused as is
KEEP_OPEN = 6 * 3600            # how long an open market's is kept at all
KEEP_CLOSED = 7 * 86400         # a closed market's history does not change
DEADLINE = settings.ONDEMAND_DEADLINE_SECONDS
POLY_MAX_TRADES = settings.ONDEMAND_POLY_MAX_TRADES
KALSHI_PERIODS = (1440, 60, 1)  # minutes; what Kalshi's candlesticks offer
KALSHI_MAX = venues.KALSHI_MAX_CANDLES


class Unavailable(Exception):
    """The venue did not answer (in time)."""


class Unknown(Exception):
    """No such market in the catalogue."""


@dataclass
class Got:
    rows: list = field(default_factory=list)    # [(t, o, h, l, c, v, oi)], oldest first
    start: float | None = None                  # covered from ...
    end: float | None = None                    # ... to
    partial: bool = False                       # stopped at POLY_MAX_TRADES
    fetched: bool = False                       # downloaded for this request
    before: tuple | None = None                 # (close, oi) of the last bucket before a


def venue_of(ident):
    return "poly" if ident.startswith("0x") else "kalshi"


def minute(ts):
    return int(ts) // 60 * 60


# --- the catalogue's facts --------------------------------------------------

POLY_START = """CASE WHEN m.raw->>'startDate' ~ '^\\d{4}-'
                     THEN (m.raw->>'startDate')::timestamptz END"""
POLY_CLOSE = """CASE WHEN m.closed THEN COALESCE(CASE WHEN m.raw->>'closedTime' ~ '^\\d{4}-'
                     THEN (m.raw->>'closedTime')::timestamptz END, m.end_date) END"""


def _epoch(dt):
    return dt.timestamp() if dt is not None else None


def markets(idents, cur=None):
    """{ident: {"ticker", "venue", "open", "close", "series", "yes"}} for the
    ones the catalogue has. close is None while a market is open."""
    idents = list(idents)
    kalshi = [t for t in idents if venue_of(t) == "kalshi"]
    polys = [t for t in idents if venue_of(t) == "poly"]
    out = {}

    def run(c):
        now = time.time()
        if kalshi:
            c.execute("""SELECT m.ticker, m.open_time, m.close_time, e.series_ticker
                         FROM kalshi_markets m LEFT JOIN kalshi_events e USING (event_ticker)
                         WHERE m.ticker = ANY(%s)""", (kalshi,))
            for r in c.fetchall():
                close = _epoch(r["close_time"])
                out[r["ticker"]] = {"ticker": r["ticker"], "venue": "kalshi",
                                    "open": _epoch(r["open_time"]),
                                    "close": close if close is not None and close <= now else None,
                                    "series": r["series_ticker"], "yes": None}
        if polys:
            c.execute(f"""SELECT m.condition_id, {POLY_START} AS open_time,
                                 {POLY_CLOSE} AS close_time, m.yes_token_id
                          FROM poly_markets m WHERE m.condition_id = ANY(%s)""", (polys,))
            for r in c.fetchall():
                out[r["condition_id"]] = {"ticker": r["condition_id"], "venue": "poly",
                                          "open": _epoch(r["open_time"]),
                                          "close": _epoch(r["close_time"]),
                                          "series": None, "yes": r["yes_token_id"]}

    if cur is not None:
        run(cur)
    else:
        with db.cursor() as c:
            run(c)
    return out


# --- what is held, in Redis ---------------------------------------------------

_client = None


def _redis():
    """Its own client: the shared one (ratelimit.client) decodes to text."""
    global _client
    if _client is None:
        _client = redis.Redis.from_url(settings.REDIS_URL, socket_timeout=5,
                                       socket_connect_timeout=2)
    return _client


def _key(ident, period):
    return f"{KEY}{ident}:{period}"


def _load(ident, period):
    """{"from", "to", "at", "asked", "partial", "rows": {t: [o,h,l,c,v,oi]}}
    or None."""
    try:
        raw = _redis().get(_key(ident, period))
        if not raw:
            return None
        h = json.loads(zlib.decompress(raw))
        h["rows"] = {int(k): v for k, v in h["rows"].items()}
        return h
    except Exception:
        return None


def _save(ident, period, h, closed):
    try:
        _redis().set(_key(ident, period), zlib.compress(json.dumps(h).encode(), 6),
                     ex=KEEP_CLOSED if closed else KEEP_OPEN)
    except Exception as exc:
        log.warning("could not keep %s: %s", ident, exc)


class _Lock:
    """One download per market and period at a time, across processes."""

    def __init__(self, ident, period):
        self.key = _key(ident, period) + ":lock"
        self.mine = False

    def __enter__(self):
        until = time.time() + DEADLINE
        while time.time() < until:
            try:
                if _redis().set(self.key, b"1", nx=True, ex=DEADLINE + 30):
                    self.mine = True
                    return self
            except Exception:
                return self                     # no Redis: go ahead unlocked
            time.sleep(0.5)
        return self

    def __exit__(self, *exc):
        if self.mine:
            try:
                _redis().delete(self.key)
            except Exception:
                pass


def busy(ident):
    """Is a download of this market under way?"""
    try:
        return any(True for _ in _redis().scan_iter(match=f"{KEY}{ident}:*:lock", count=50))
    except Exception:
        return False


def forget(ident):
    """Drop what is held for a market, every period."""
    try:
        keys = list(_redis().scan_iter(match=f"{KEY}{ident}:*", count=100))
        if keys:
            _redis().delete(*keys)
    except Exception:
        pass


# --- downloading --------------------------------------------------------------

def _kalshi(info, period, lo, hi, stop):
    """{bucket start: [o, h, l, c, v, oi]} for `period`-minute buckets starting
    in [lo, hi) that had a trade."""
    step = period * 60
    out, start = {}, lo
    while start < hi:
        end = min(hi, start + KALSHI_MAX * step)
        # Kalshi's window is on each candle's end, both ends inclusive.
        params = {"start_ts": int(start + step), "end_ts": int(end), "period_interval": period}
        if info.get("series"):
            url = f"{venues.KALSHI}/series/{info['series']}/markets/{info['ticker']}/candlesticks"
        else:
            url = venues.KALSHI + "/markets/candlesticks"
            params["market_tickers"] = info["ticker"]
        try:
            data = venues.call("GET", url, params=params, timeout=30, attempts=3, stop=stop) or {}
        except venues.VenueError as exc:
            raise Unavailable(f"Kalshi did not answer: {exc}") from None
        if info.get("series"):
            got = data.get("candlesticks") or []
        else:
            got = next((m.get("candlesticks") or [] for m in data.get("markets") or []
                        if m.get("market_ticker") == info["ticker"]), [])
        for c in got:
            price = c.get("price") or {}
            close = price.get("close_dollars")
            try:
                volume = float(c.get("volume_fp") or 0)
            except (TypeError, ValueError):
                continue
            if close is None or volume <= 0:
                continue                        # quotes only, no trade
            t = int(c["end_period_ts"]) - step
            if not lo <= t < hi:
                continue
            oi = c.get("open_interest_fp")
            out[t] = [float(price.get("open_dollars") or close),
                      float(price.get("high_dollars") or close),
                      float(price.get("low_dollars") or close), float(close), volume,
                      None if oi is None else float(oi)]
        start = end
    return out


def _poly(info, since, stop):
    """One-minute candles {minute: [o, h, l, c, v, None]} from `since` on,
    where they truly start, and whether the read stopped at POLY_MAX_TRADES."""
    yes = info.get("yes")
    trades, cursor, partial = [], None, False
    while True:
        try:
            page, cursor = venues.poly_trades(info["ticker"], cursor, stop)
        except venues.VenueError as exc:
            raise Unavailable(f"Polymarket did not answer: {exc}") from None
        for t in page:
            try:
                ts, p, size = int(t["timestamp"]), float(t["price"]), float(t["size"])
            except (KeyError, TypeError, ValueError):
                continue
            if yes and str(t.get("token_id")) != str(yes):
                p = 1 - p
            trades.append((ts, p, size))
        if not cursor or not page or int(page[-1]["timestamp"]) < since:
            break
        if len(trades) >= POLY_MAX_TRADES:
            partial = True
            break
    trades.reverse()                            # oldest first
    start = since
    if partial and trades:
        start = minute(trades[0][0]) + 60      # its oldest minute may be cut short
    out = {}
    for ts, p, size in trades:
        if ts < start:
            continue
        m = minute(ts)
        bar = out.get(m)
        if bar is None:
            out[m] = [p, p, p, p, size, None]
        else:
            bar[1], bar[2], bar[3], bar[4] = max(bar[1], p), min(bar[2], p), p, bar[4] + size
    return out, start, partial


def reach(info, now):
    """How far coverage can go now: the newest settled minute (Kalshi) or the
    trade list's lag (Polymarket), and not past the close."""
    if info["venue"] == "kalshi":
        r = minute(now - settings.SETTLE_SECONDS)
    else:
        r = now - settings.POLY_LIST_LAG
    return min(r, info["close"] + 120) if info["close"] else r


def period_for(info, step):
    """Kalshi: the coarsest period it offers that divides the step."""
    if info["venue"] != "kalshi":
        return 1
    return next((p for p in KALSHI_PERIODS if step % (p * 60) == 0), 1)


def _from(h):
    """The earliest start a held download stands for: a partial Polymarket
    read was asked to go back further, and will not get there by asking again."""
    return min(h["from"], h.get("asked", h["from"])) if h.get("partial") else h["from"]


def _covers(h, info, lo, hi, now):
    if hi <= lo:
        return True
    if not h or _from(h) > lo:
        return False
    if h["to"] >= hi:
        return True
    # Open market: what is new is fetched at most every REUSE_OPEN seconds.
    return not info["close"] and now - h["at"] < REUSE_OPEN


def _download(info, period, h, lo, now, stop):
    unit = period * 60
    end = reach(info, now)
    if info["venue"] == "kalshi":
        rows = dict(h["rows"]) if h else {}
        if h:
            pieces = [(lo, h["from"])] if lo < h["from"] else []
            pieces.append((h["to"] // unit * unit, -(-end // unit) * unit))
            start = min(lo, h["from"])
        else:
            pieces, start = [(lo, -(-end // unit) * unit)], lo
        for a, b in pieces:
            if b > a:
                got = _kalshi(info, period, a, b, stop)
                for t in [t for t in rows if a <= t < b]:
                    del rows[t]
                rows.update(got)
        return {"from": start, "to": end, "at": now, "asked": start, "partial": False,
                "rows": rows}

    # Polymarket lists newest first: either only what is new since the end
    # held (re-reading the list's lag), or everything back to lo.
    if h and _from(h) <= lo:
        rows, since = dict(h["rows"]), minute(h["to"] - settings.POLY_LIST_LAG)
        got, _, partial = _poly(info, since, stop)
        for t in [t for t in rows if t >= since]:
            del rows[t]
        rows.update(got)
        if partial:                             # more than the cap since the last look
            start, asked = min(got) if got else since, lo
            rows = {t: v for t, v in rows.items() if t >= start}
        else:
            start, asked, partial = h["from"], h.get("asked", h["from"]), h.get("partial", False)
        return {"from": start, "to": end, "at": now, "asked": asked, "partial": partial,
                "rows": rows}
    rows, start, partial = _poly(info, minute(lo), stop)
    return {"from": start, "to": end, "at": now, "asked": minute(lo), "partial": partial,
            "rows": rows}


def _bounds(info, a, b, step, now):
    period = period_for(info, step)
    unit = period * 60
    return period, max(a, info["open"] or a) // unit * unit, min(b, reach(info, now))


def peek(info, a, b, step=60):
    """(what is held for this market at the period the step needs, or None;
    whether [a, b) still needs a download) -- without downloading anything."""
    now = time.time()
    period, lo, hi = _bounds(info, a, b, step, now)
    h = _load(info["ticker"], period)
    return h, not _covers(h, info, lo, hi, now)


def ensure(ident, a, b, step=60, info=None):
    """Download what [a, b) is missing for this market, at the period the step
    needs. Returns (held, period in minutes, downloaded now?). Raises Unknown
    or Unavailable."""
    info = info or markets([ident]).get(ident)
    if not info:
        raise Unknown(ident)
    now = time.time()
    period, lo, hi = _bounds(info, a, b, step, now)

    h = _load(ident, period)
    if _covers(h, info, lo, hi, now):
        return h, period, False
    with _Lock(ident, period):
        h = _load(ident, period)                # another page may have just done it
        if _covers(h, info, lo, hi, now):
            return h, period, False
        stop = threading.Event()
        timer = threading.Timer(DEADLINE, stop.set)
        timer.daemon = True
        timer.start()
        try:
            h = _download(info, period, h, lo, now, stop)
        except Unavailable:
            raise
        except venues.VenueError as exc:
            raise Unavailable(str(exc)) from None
        finally:
            timer.cancel()
        if stop.is_set():
            raise Unavailable(f"the venue took longer than {DEADLINE} s")
        _save(ident, period, h, bool(info["close"]))
    return h, period, True


def bucket(rows, step, a, b):
    """Traded buckets of `step` seconds starting in [a, b), oldest first, from
    {t: [o, h, l, c, v, oi]} at a finer period."""
    out = {}
    for t in sorted(rows):
        k = t // step * step
        if not a <= k < b:
            continue
        o, h, l, c, v, oi = rows[t]
        bar = out.get(k)
        if bar is None:
            out[k] = [o, h, l, c, v, oi]
        else:
            bar[1], bar[2], bar[3] = max(bar[1], h), min(bar[2], l), c
            bar[4] += v
            if oi is not None:
                bar[5] = oi
    return [(k, *out[k]) for k in sorted(out)]


def candles(ident, step, a, b, info=None):
    """Got for the traded buckets of `step` seconds starting in [a, b),
    downloading what is missing first."""
    h, _, fetched = ensure(ident, a, b, step, info)
    if not h:
        return Got(fetched=fetched)
    rows = h["rows"]
    prior = [t for t in rows if t < a]
    before = None
    if prior:
        r = rows[max(prior)]
        before = (r[3], r[5])
    return Got(rows=bucket(rows, step, a, b), start=h["from"], end=h["to"],
               partial=bool(h.get("partial")), fetched=fetched, before=before)
