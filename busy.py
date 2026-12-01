"""Which markets are trading now: each venue's open markets by the volume they
traded in the last hour, worked out from the catalogue alone.

Discovery reads every open market's total volume about every minute. After
an open read, snapshot() keeps those totals -- at most one snapshot every
EVERY seconds, for KEEP seconds -- in Redis (compressed; never the database).
top() is then the total now less the total in the snapshot nearest to an hour
ago. Until there is one that old, it says so and the caller falls back to the
last day's volume.

Volume is the venue's own unit: contracts on Kalshi, USDC on Polymarket.
"""

import json
import time
import zlib

import db
import ondemand
import settings

KEY = settings.REDIS_PREFIX + "busy:"
EVERY = 300                     # seconds between snapshots
KEEP = 2 * 3600 + 900           # how long one is kept
WINDOW = 3600                   # "the last hour"

SQL = {"kalshi": "SELECT ticker AS id, volume FROM kalshi_markets"
                 " WHERE close_time > now() AND volume > 0",
       "poly": "SELECT condition_id AS id, volume FROM poly_markets"
               " WHERE closed IS NOT TRUE AND volume > 0"}


def _r():
    return ondemand._redis()


def snapshot(venue, now=None):
    """Keep this venue's open markets' volumes, unless one was kept lately."""
    now = now or time.time()
    stamps = sorted(int(k.rsplit(b":", 1)[1]) for k in _r().scan_iter(match=f"{KEY}{venue}:*", count=100))
    if stamps and now - stamps[-1] < EVERY - 30:
        return False
    rows = {r["id"]: float(r["volume"]) for r in db.query(SQL[venue])}
    _r().set(f"{KEY}{venue}:{int(now)}", zlib.compress(json.dumps(rows).encode(), 6), ex=KEEP)
    return True


def _load(venue, stamp):
    raw = _r().get(f"{KEY}{venue}:{stamp}")
    return json.loads(zlib.decompress(raw)) if raw else None


def top(venue, n=15, window=WINDOW):
    """([(id, volume traded in the window)], seconds the window really spans),
    busiest first; ([], None) while no snapshot is old enough."""
    stamps = sorted(int(k.rsplit(b":", 1)[1]) for k in _r().scan_iter(match=f"{KEY}{venue}:*", count=100))
    if len(stamps) < 2:
        return [], None
    newest = stamps[-1]
    old = [s for s in stamps if newest - s >= window * 0.75]
    if not old:
        return [], None
    then = min(old, key=lambda s: abs(newest - s - window))
    a, b = _load(venue, then), _load(venue, newest)
    if not a or not b:
        return [], None
    moved = sorted(((k, v - a.get(k, 0.0)) for k, v in b.items() if v - a.get(k, 0.0) > 0),
                   key=lambda kv: -kv[1])
    return moved[:n], newest - then
