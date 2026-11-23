"""Candles on demand for the API: a candle request first downloads whatever
of the asked-for window is not stored yet, then answers from the store.

Only what is missing is read, always touching what is already covered, so a
market's coverage stays one unbroken stretch:

    Kalshi       its one-minute candles for [start, covered_from) and
                 [covered_to, end), many markets per request (fetch.plan)
    Polymarket   its trade list from the start of the window (or from where
                 its coverage ends) up to now -- the venue lists newest first
                 -- then its candles are made from the trades at once

A window that ends in the last few minutes counts as covered once coverage
reaches the newest settled minute (Kalshi) or the trade list's lag
(Polymarket), so asking again and again does not download again and again;
neither does asking about the same market within RECHECK seconds.

Nothing happens while ALWAYS_COLLECT is on: the collectors keep it current.
"""

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import aggregate
import db
import fetch
import poly
import settings
from api import candles as candle_reader

log = logging.getLogger("api.ondemand")
RECHECK = 30                    # seconds before the same market is looked at again
_recent = {}
_lock = threading.Lock()
_pool = ThreadPoolExecutor(max_workers=6, thread_name_prefix="ondemand-poly")


def _fresh(ticker):
    now = time.time()
    with _lock:
        if now - _recent.get(ticker, 0) < RECHECK:
            return True
        _recent[ticker] = now
        if len(_recent) > 10000:
            for k in [k for k, t in _recent.items() if now - t > RECHECK]:
                del _recent[k]
    return False


def ensure(tickers, start, end):
    """Download what [start, end) (unix seconds or None, as the reader takes
    them) is missing for these markets. Returns how many were downloaded."""
    if settings.ALWAYS_COLLECT:
        return 0
    now = time.time()
    with db.cursor() as cur:
        infos = candle_reader.market_info(cur, tickers)
    kalshi_spans, polys = [], []
    for ticker, info in infos.items():
        try:
            a, b = candle_reader.window(info, start, end, now)
        except Exception:
            continue                                    # the reader reports the bad window
        floor = max(info["open"] or 0, now - settings.BACKFILL_DAYS * 86400)
        a = max(a, floor)
        if info["close"]:
            b = min(b, info["close"] + 120)
        if info["venue"] == "kalshi":
            b = min(b, fetch.minute(now - settings.SETTLE_SECONDS))
            if b <= a:
                continue
            f, t = info["from"], info["to"]
            if f is None or t is None:
                need = [(a, b)]
            else:
                need = [(a, min(b, f))] if a < f else []
                need += [(max(a, t), b)] if b > t + 60 else []
            need = [(fetch.minute(lo), fetch.minute(hi)) for lo, hi in need
                    if fetch.minute(hi) > fetch.minute(lo)]
            if need and not _fresh(ticker):
                kalshi_spans += [(ticker, lo, hi) for lo, hi in need]
        else:
            b = min(b, now - settings.POLY_LIST_LAG)
            f, t = info["from"], info["to"]
            missing = f is None or t is None or a < f or b > t + 60
            if missing and not _fresh(ticker):
                since = None if (f is not None and t is not None and a >= f) else a
                polys.append((ticker, since))

    done = 0
    for request in fetch.plan(kalshi_spans):
        n = fetch.run(request)
        if n is None:
            log.warning("on-demand candles for %d Kalshi markets failed", len(request[0]))
        else:
            done += len(request[0])
    if polys:
        got = list(_pool.map(lambda p: poly.fetch_market(p[0], since=p[1] - 60 if p[1] else None),
                             polys))
        done += sum(1 for g in got if g is not None)
        if any(got):
            try:
                aggregate.drain(threading.Event())
            except Exception as exc:
                log.warning("making Polymarket candles failed: %s: %s", type(exc).__name__, exc)
    return done
