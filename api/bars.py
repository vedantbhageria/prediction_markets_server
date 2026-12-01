"""Bars shorter than a minute, made from trades when asked and never stored.

    GET /v1/markets/{ticker}/bars?seconds=5&start=...&end=...

Kalshi's candles stop at one minute, so a Kalshi market's bars come from its
trade list (GET /markets/trades), downloaded for the window there and then:
one request per 1,000 trades, from the shared budget at the API's priority.
A Polymarket market's come from its trade list too (data API v2, newest first,
1,000 a page), read back to the window's start.

Prices are on the candles' scale: Kalshi's YES price, and for Polymarket the
market's first outcome (yes_token_id; a trade in the other outcome at p counts
as 1 - p). Volume is contracts on Kalshi and shares on Polymarket; `trades`
counts the fills in the bar. Polymarket stamps trades to the second, so its
1-second bars are as fine as it goes; Kalshi's carry microseconds.

fill=forward (the default) gives a bar for every step from the window's first
trade to its end, a quiet step repeating the last close (filled = true);
before the first trade in the window there is no price. fill=raw gives only
the steps that traded.
"""

import math
import time
from datetime import datetime, timezone

import requests

import venues
from api.common import ApiError, not_found, read

STEPS = (1, 5, 10, 15, 30)              # seconds a bar may cover
MAX_SPAN = 86400                        # one window at most this long...
MAX_BARS = 20_000                       # ...and holding at most this many bars
KALSHI_PAGE = 1000                      # trades per Kalshi request (its most)
KALSHI_MAX_PAGES = 300                  # 300,000 trades: past that, narrow the window
DEFAULT_SPAN = 3600                     # with no start: the hour before end
COLUMNS = ["ts", "open", "high", "low", "close", "volume", "trades", "filled"]


def _kalshi_trades(ticker, a, b):
    """[(unix seconds, yes price, contracts)], oldest first, for [a, b)."""
    out, cursor = [], None
    for _ in range(KALSHI_MAX_PAGES):
        params = {"ticker": ticker, "min_ts": int(a), "max_ts": math.ceil(b), "limit": KALSHI_PAGE}
        if cursor:
            params["cursor"] = cursor
        try:
            data = venues.call("GET", venues.KALSHI + "/markets/trades", params=params,
                               timeout=20, attempts=3)
        except (venues.VenueError, requests.RequestException) as exc:
            raise ApiError(502, "venue_error", f"Kalshi did not answer for its trades: {exc}") from None
        for t in data.get("trades") or []:
            ts = datetime.fromisoformat(t["created_time"].replace("Z", "+00:00")).timestamp()
            if a <= ts < b:
                out.append((ts, float(t["yes_price_dollars"]), float(t["count_fp"])))
        cursor = data.get("cursor")
        if not cursor or not data.get("trades"):
            out.reverse()                   # Kalshi lists newest first
            return out
    raise ApiError(400, "window_too_busy", f"more than {KALSHI_MAX_PAGES * KALSHI_PAGE:,}"
                   " Kalshi trades in this window: ask for a shorter one")


def _poly_trades(cid, yes, a, b):
    """[(unix seconds, first-outcome price, shares)], oldest first, for [a, b)."""
    out, cursor = [], None
    for _ in range(KALSHI_MAX_PAGES):
        try:
            page, cursor = venues.poly_trades(cid, cursor)
        except (venues.VenueError, requests.RequestException) as exc:
            raise ApiError(502, "venue_error", f"Polymarket did not answer for its trades: {exc}") from None
        for t in page:
            ts = int(t["timestamp"])
            if a <= ts < b:
                p = float(t["price"])
                out.append((ts, p if yes is None or str(t.get("token_id")) == str(yes) else 1 - p,
                            float(t["size"])))
        if not cursor or not page or int(page[-1]["timestamp"]) < a:
            out.reverse()                   # the venue lists newest first
            return out
    raise ApiError(400, "window_too_busy", f"more than {KALSHI_MAX_PAGES * KALSHI_PAGE:,}"
                   " Polymarket trades since this window began: ask for a more recent one")


def _window(cur, ticker, start, end):
    """(start, end, venue, facts) with the market's own life as the bounds."""
    if ticker.startswith("0x"):
        cur.execute("SELECT end_date AS closes, yes_token_id AS yes FROM poly_markets"
                    " WHERE condition_id = %s", (ticker,))
        venue = "poly"
    else:
        cur.execute("SELECT close_time AS closes FROM kalshi_markets WHERE ticker = %s", (ticker,))
        venue = "kalshi"
    m = cur.fetchone()
    if not m:
        not_found("market", ticker)
    b = end if end is not None else min(time.time(), m["closes"].timestamp() + 3600
                                        if m["closes"] else time.time())
    a = start if start is not None else b - DEFAULT_SPAN
    return a, b, venue, m


def make(trades, step, a, b, fill):
    """Bars of `step` seconds from (ts, price, size) trades, oldest first."""
    bars = {}
    for ts, price, size in trades:
        k = int(ts // step * step)
        bar = bars.get(k)
        if bar is None:
            bars[k] = [price, price, price, price, size, 1]
        else:
            bar[1], bar[2] = max(bar[1], price), min(bar[2], price)
            bar[3], bar[4], bar[5] = price, bar[4] + size, bar[5] + 1
    if not bars:
        return []
    keys = sorted(bars)
    if fill == "forward":
        # up to the bar holding the window's end (or now, if that is sooner)
        last = (math.ceil(min(b, time.time()) / step) - 1) * step
        keys = range(keys[0], max(last, keys[-1]) + 1, step)
    rows, close = [], None
    for k in keys:
        bar = bars.get(k)
        if bar:
            close = bar[3]
            rows.append({"ts": datetime.fromtimestamp(k, timezone.utc), "open": bar[0],
                         "high": bar[1], "low": bar[2], "close": bar[3],
                         "volume": round(bar[4], 4), "trades": bar[5], "filled": False})
        else:
            rows.append({"ts": datetime.fromtimestamp(k, timezone.utc), "open": close,
                         "high": close, "low": close, "close": close, "volume": 0.0,
                         "trades": 0, "filled": True})
    return rows


def bars(ticker, seconds, start, end, fill):
    """(rows, meta) for one market's bars over [start, end)."""
    if seconds not in STEPS:
        raise ApiError(400, "invalid_parameter", f"seconds: one of {', '.join(map(str, STEPS))}")
    with read() as cur:
        a, b, venue, m = _window(cur, ticker, start, end)
        if b <= a:
            raise ApiError(400, "invalid_parameter", "end must be after start")
        if b - a > MAX_SPAN or (b - a) / seconds > MAX_BARS:
            raise ApiError(400, "window_too_long", f"at most {MAX_SPAN // 3600} hours and"
                           f" {MAX_BARS:,} bars per request: {seconds}-second bars allow"
                           f" {min(MAX_SPAN, MAX_BARS * seconds) / 3600:g} hours")
    # Outside the cursor: downloading can take a while.
    if venue == "kalshi":
        trades = _kalshi_trades(ticker, a, b)
        source = "downloaded from Kalshi for this request"
    else:
        trades = _poly_trades(ticker, m["yes"], a, b)
        source = "downloaded from Polymarket for this request"
    complete = True
    meta = {"ticker": ticker, "venue": venue, "seconds": seconds,
            "start": datetime.fromtimestamp(a, timezone.utc), "end": datetime.fromtimestamp(b, timezone.utc),
            "fill": fill, "trades": len(trades), "source": source, "complete": complete}
    return make(trades, seconds, a, b, fill), meta
