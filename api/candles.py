"""Reading candles: any interval, forward-filled or raw, page by page.

Nothing is stored: each request downloads what its window needs from the
venue (ondemand.py), which keeps what it got in Redis for a while, so paging
through a window or asking again soon downloads nothing more.

Kalshi's come from its candlestick endpoint (1-minute, 1-hour or 1-day,
whichever divides the interval); Polymarket's -- named by condition id,
0x... -- are made from its trade list. They have no open interest.

Forward fill (the default) gives a row for every bucket, repeating the last
close with volume 0 and filled = true where nothing traded -- but only where
that is known to be true:

  - inside what was downloaded (its coverage), the stretch in which every
    trade is known
  - after the first trade in it (before it, there is no price)
  - before the market closed

`fill=raw` gives only the buckets that had a trade. The last bucket may still
be in progress, as with any exchange's candles.
"""

import time
from datetime import datetime, timezone

import ondemand
from api.common import ApiError, iso, make_token

INTERVALS = {"1m": 60, "5m": 300, "15m": 900, "1h": 3600, "4h": 14400, "1d": 86400}
COLUMNS = ["ts", "open", "high", "low", "close", "volume", "open_interest", "filled"]
DEFAULT_WINDOW = 86400          # with no start or end: the last day of the market's life
POLY_START = ondemand.POLY_START
venue_of = ondemand.venue_of


def floor(ts, step):
    return int(ts // step * step)


def ceil(ts, step):
    return int(-(-ts // step) * step)


def market_info(cur, tickers):
    """{ticker: what reading its candles needs}, for the tickers that exist."""
    return ondemand.markets(tickers, cur)


def window(info, start, end, now):
    """The asked-for [start, end), defaulting to the last day of the market's
    life: up to now, or up to its close if it has closed."""
    life_end = min(now, info["close"]) if info["close"] else now
    b = end if end is not None else life_end
    a = start if start is not None else b - DEFAULT_WINDOW
    if a >= b:
        raise ApiError(400, "invalid_parameter", "start must be before end")
    return a, b


def _download(info, step, a, b):
    try:
        return ondemand.candles(info["ticker"], step, a, b, info)
    except ondemand.Unavailable as exc:
        raise ApiError(502, "venue_error", f"{info['ticker']}: {exc}") from None


def coverage(got, info, a, b, now):
    """What was downloaded for this market, and whether it covers [a, b) --
    clipped to the market's life and to what the venue can have yet."""
    if got.start is None:
        return {"from": None, "to": None, "complete": False, "partial": False}
    lo = max(a, info["open"] or a)
    hi = min(b, info["close"] or b, ondemand.reach(info, now))
    complete = hi <= lo or (got.start <= lo and got.end >= hi)
    return {"from": iso(got.start), "to": iso(got.end), "complete": complete,
            "partial": got.partial}


def _row(t, o, h, low, c, v, oi, filled):
    return {"ts": datetime.fromtimestamp(t, timezone.utc), "open": o, "high": h, "low": low,
            "close": c, "volume": v, "open_interest": oi, "filled": filled}


def page(got, info, step, a, b, fill, limit):
    """Up to `limit` candles with bucket start in [a, b), both on bucket
    boundaries. Returns (rows, where the next page starts, or None)."""
    inside = [g for g in got.rows if a <= g[0] < b]
    if fill == "raw":
        nxt = inside[limit][0] if len(inside) > limit else None
        return [_row(*g, False) for g in inside[:limit]], nxt

    # Forward: at most one row per bucket, so a page is `limit` buckets long.
    hi = min(b, a + limit * step)
    have = {g[0]: g for g in inside if g[0] < hi}
    rows, last = [], None
    fill_lo = fill_hi = None
    if got.start is not None:
        fill_lo = floor(got.start, step)
        fill_hi = min(got.end, info["close"]) if info["close"] else got.end
        if fill_lo < a < fill_hi:
            prior = [g for g in got.rows if g[0] < a]
            last = (prior[-1][4], prior[-1][6]) if prior else got.before
    for t in range(a, hi, step):
        g = have.get(t)
        known = fill_lo is not None and fill_lo <= t < fill_hi
        if g:
            rows.append(_row(*g, False))
            # Only a price from inside the coverage may be carried: before
            # it, trades in between could be missing.
            last = (g[4], g[6]) if known else None
        elif last and known:
            rows.append(_row(t, last[0], last[0], last[0], last[0], 0.0, last[1], True))
    return rows, (hi if hi < b else None)


def read(cur, tickers, step, start, end, fill, limit, state):
    """Candles for several markets in one long table, market by market.

    Returns (rows -- each with its ticker --, {ticker: coverage}, next token).
    """
    infos = market_info(cur, tickers)
    missing = [t for t in tickers if t not in infos]
    if missing:
        raise ApiError(404, "not_found", "not in the catalogue: " + ", ".join(missing[:20]))
    now = time.time()
    first, resume = int(state.get("i", 0)), state.get("t")
    windows = {t: window(infos[t], start, end, now) for t in tickers}
    covered, rows = {}, []
    for i, ticker in enumerate(tickers):
        info = infos[ticker]
        a, b = windows[ticker]
        # Nothing before the market opened or after it closed.
        a = floor(max(a, info["open"] or a), step)
        b = ceil(min(b, info["close"] or b, now), step)
        if i < first or len(rows) >= limit:
            covered[ticker] = None              # not read on this page
            continue
        got = _download(info, step, a, b) if a < b else ondemand.Got()
        covered[ticker] = coverage(got, info, *windows[ticker], now)
        if i == first and resume is not None:
            a = max(a, int(resume))
        if a >= b:
            continue
        got_rows, nxt = page(got, info, step, a, b, fill, limit - len(rows))
        rows += [{"ticker": ticker, **r} for r in got_rows]
        if nxt is not None:
            return rows, covered, make_token(i=i, t=nxt)
        if len(rows) >= limit and i + 1 < len(tickers):
            return rows, covered, make_token(i=i + 1)
    return rows, covered, None
