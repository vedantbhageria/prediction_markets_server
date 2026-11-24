"""A minute-by-minute record of the venues and the server, for the viewer's
/status charts and the daily check's disk forecast. Plain files, kept apart
from the database:

    data/state/monitor/2026-11-01.jsonl     one line a minute, UTC days

    {"t": 1793490000,                       the minute (Unix seconds, its start)
     "used": {"discover": 67, "api": 12},   Kalshi requests in it, by program
     "poly": {"discover": 40},              ...and Polymarket's
     "limit": 240, "factor": 1.0,           Kalshi's budget, and any cut after a 429
     "up": true, "poly_up": true,           each venue reachable
     "db": 8771234816}                      database bytes (every SIZE_EVERY minutes)

About 200 bytes a minute; files older than KEEP_DAYS are deleted. The viewer
runs run() in a thread. If it was stopped, the request counts of the minutes
it missed are filled in from Redis, which keeps them for two hours.
"""

import json
import logging
import time
from datetime import datetime, timedelta, timezone

import db
import paths
import ratelimit
import settings

log = logging.getLogger("monitor")
DIR = paths.STATE / "monitor"
KEEP_DAYS = 30
SIZE_EVERY = 10             # minutes between readings of the database's size
REDIS_KEEPS = 120           # minutes of request counts Redis still has
POLY_HOST = settings.POLY_DATA_URL.split("/")[2]


def _file(minute):
    return DIR / f"{datetime.fromtimestamp(minute, timezone.utc):%Y-%m-%d}.jsonl"


def _used(minute, venue="kalshi"):
    """{program: requests} to a venue in that minute, from Redis; zeros left out."""
    m = minute // 60
    out = {}
    for source in ratelimit.SHARE:
        n = ratelimit.per_minute(source, m, m, venue).get(m, 0)
        if n:
            out[source] = n
    return out


def snapshot(minute, with_size=False):
    """The line for one finished minute."""
    line = {"t": minute, "used": _used(minute), "poly": _used(minute, "poly"),
            "limit": settings.KALSHI_REQUESTS_PER_MIN, "factor": round(ratelimit.factor(), 3)}
    r = ratelimit.client()
    host = settings.KALSHI_API_URL.split("/")[2]
    line["up"] = not r.exists(f"{settings.REDIS_PREFIX}down:{host}")
    line["poly_up"] = not r.exists(f"{settings.REDIS_PREFIX}down:{POLY_HOST}")
    if with_size:
        line["db"] = db.query("SELECT pg_database_size(current_database()) AS n")[0]["n"]
    return line


def append(line):
    DIR.mkdir(parents=True, exist_ok=True)
    with open(_file(line["t"]), "a", encoding="utf-8") as f:
        f.write(json.dumps(line, separators=(",", ":")) + "\n")


def read(since):
    """Every line from `since` (Unix seconds) on, oldest first."""
    out = []
    day = datetime.fromtimestamp(since, timezone.utc).date()
    today = datetime.now(timezone.utc).date()
    while day <= today:
        path = DIR / f"{day:%Y-%m-%d}.jsonl"
        if path.exists():
            for raw in path.read_text(encoding="utf-8").splitlines():
                try:
                    line = json.loads(raw)
                except ValueError:
                    continue            # a line cut short by a crash
                if line.get("t", 0) >= since:
                    out.append(line)
        day += timedelta(days=1)
    return out


def last_minute():
    """The newest minute on file, or None."""
    files = sorted(DIR.glob("*.jsonl")) if DIR.exists() else []
    for path in reversed(files):
        lines = path.read_text(encoding="utf-8").splitlines()
        for raw in reversed(lines):
            try:
                return json.loads(raw)["t"]
            except (ValueError, KeyError):
                continue
    return None


def prune():
    cutoff = f"{datetime.now(timezone.utc) - timedelta(days=KEEP_DAYS):%Y-%m-%d}"
    for path in DIR.glob("*.jsonl") if DIR.exists() else []:
        if path.stem < cutoff:
            path.unlink()


def run(stop):
    """Write a line for each finished minute until `stop` is set."""
    done = last_minute()
    since_size = SIZE_EVERY        # the size on the first line
    while not stop.is_set():
        minute = (int(time.time()) // 60 - 1) * 60          # the last finished one
        if done is None or done < minute - REDIS_KEEPS * 60:
            done = minute - 60
        try:
            # Minutes missed while the viewer was stopped: request counts only.
            for gap in range(done + 60, minute, 60):
                append({"t": gap, "used": _used(gap), "poly": _used(gap, "poly"),
                        "limit": settings.KALSHI_REQUESTS_PER_MIN})
            if minute > done:
                since_size += 1
                append(snapshot(minute, with_size=since_size >= SIZE_EVERY))
                if since_size >= SIZE_EVERY:
                    since_size = 0
                done = minute
            prune()
        except Exception as exc:
            log.warning("monitor line not written: %s: %s", type(exc).__name__, exc)
        stop.wait(60 - time.time() % 60 + 2)       # just after the next minute
