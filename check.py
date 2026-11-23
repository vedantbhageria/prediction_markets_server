"""The daily data check, and a watchdog between checks.

    python check.py            # run forever (the check service): the watchdog
                               # every 5 minutes, the full check once a day
    python check.py --now      # one full check now, then exit
    python check.py --show     # print the newest check

Once a day, at the quietest hour on both venues (09:00 UTC by default), every
check below runs over the day before (UTC) and each gives ok, warn or fail:

    freshness      Kalshi live, the Polymarket feed and the aggregator are current
    programs       every program is running
    kalshi_sample  a sample of yesterday's Kalshi markets downloaded again: every
                   traded minute stored, each with Kalshi's own numbers
    poly_sample    a sample of yesterday's Polymarket markets read again: every
                   trade stored, under the same id
    poly_candles   a sample of Polymarket candles made again from the stored
                   trades: the same open, high, low, close, volume, notional, count
    sanity         impossible values: prices outside 0-1, high below low, empty
                   volume, candles in the future or after a market closed
    venue_api      what the venues answered in the logs since the last run: HTTP
                   4xx (410 = an endpoint retired), deprecation notices, trades
                   missing fields the code needs
    gaps           minutes Kalshi was unreachable or live fell behind; Polymarket
                   feed gaps
    progress       history still to fetch on each venue, against the last run
    matching       open markets without a record, templates without a vector
    api            API errors and response times
    disk           free space, growth per day and days until full

Results go into the `checks` table (one row per check per run) and show on the
viewer's /status page and at GET /v1/checks. Only a check that FAILS is pushed
to the phone (ntfy, https://ntfy.sh: NTFY_TOPIC in .env); warnings stay on the
status page and the viewer's health dot. Nothing is pushed to say all is well.

The watchdog, every WATCH_SECONDS, pushes only what needs looking at, in a
short title and a line or two of plain words:

    programs     a program not running for 10 minutes
    kalshi_live  no new Kalshi prices for 2 hours (shorter gaps fill by themselves)
    poly_feed    no new Polymarket trades for 2 hours
    aggregate    over 50,000 minutes waiting for their candle, not going down
                 for 30 minutes
    disk         less than 10% free
    crashes      a program that crashed 3 times within an hour (systemd
                 restarts it; one crash on its own is not pushed)
    venue_api    a venue retired an endpoint (HTTP 410), sent a deprecation
                 notice, or left out a field the code needs

Each is pushed once when it starts, reminded once a day while it lasts, and a
quiet (silent) note is sent when it clears.

Messages the other way: publish to the same topic from the ntfy app (the
text box under the topic) and the server answers within about 30 seconds:

    status        what is running, how far behind each venue is, open problems
    check         the newest daily check
    note TEXT     adds TEXT to the viewer's log page
    help          this list

Anyone with the topic name can do these too, so keep it private; none of
them changes how the server runs. The same one-off notice is pushed
at most once a day. Set VIEWER_URL in .env to make a push open the viewer's
status page when tapped.
"""

import argparse
import json
import logging
import os
import re
import shutil
import signal
import subprocess
import threading
import time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import requests
from psycopg2.extras import Json

import db
import fetch
import monitor
import paths
import poly
import ratelimit
import settings
import store
import venues

log = logging.getLogger("check")

db.load_env()
CHECK_HOUR = int(os.environ.get("CHECK_HOUR_UTC", "9"))
NTFY_URL = os.environ.get("NTFY_URL", "https://ntfy.sh").rstrip("/")
NTFY_TOPIC = os.environ.get("NTFY_TOPIC", "").strip()
VIEWER_URL = os.environ.get("VIEWER_URL", "").strip().rstrip("/")
PUSH_TRIES = 72                 # every 5 minutes for 6 hours
STATE = paths.state("check.json")
WATCH_STATE = paths.state("watch.json")
WATCH_SECONDS = 300
REMIND_SECONDS = 24 * 3600      # a problem that lasts is pushed again once a day
SAY_AGAIN = 24 * 3600           # the same one-off notice at most once a day
LATE = 2 * 3600                 # Kalshi or Polymarket data this far behind is pushed
# A dead man's switch outside this server (healthchecks.io, HEALTHCHECK_URL in
# .env): pinged every round while collection is healthy. When the pings stop --
# the server off, its connection down, the data behind -- the service raises the
# alarm itself, which no push from here can do when the connection is the
# problem. Set its period to 5 minutes and its grace to an hour there, so a
# short network block never alerts: one message when it goes down, one when it
# comes back.
HEALTHCHECK_URL = os.environ.get("HEALTHCHECK_URL", "").strip()
HEALTHY_WITHIN = 30 * 60        # both venues' data at most this far behind counts as healthy
CONFIRM = {"programs": 2, "aggregate": 6}   # rounds a problem must last first (else 1)
CRASHES = 3                     # crashes of one program within an hour that are pushed
LOCAL_TZ = ZoneInfo(os.environ.get("PGTIMEZONE", "Asia/Kolkata"))
LOGS = os.path.expanduser("~/logs")
PROGRAMS = {"discover": "discover.py", "activity": "activity.py", "live": "live.py",
            "trades": "trades.py", "aggregate": "aggregate.py", "backfill": "backfill.py",
            "match": "match.py", "viewer": "viewer.py", "api": "uvicorn api.main",
            "scan": "scan.py"}
if not settings.ALWAYS_COLLECT:                 # candles on demand: the collectors stay stopped
    PROGRAMS = {k: v for k, v in PROGRAMS.items() if k not in settings.COLLECTORS}
SAMPLE = 12                     # markets re-read per venue
OK, WARN, FAIL = "ok", "warn", "fail"
ORDER = {FAIL: 0, WARN: 1, OK: 2}


def yesterday():
    """[start, end) of yesterday, UTC, as unix seconds."""
    end = int(time.time()) // 86400 * 86400
    return end - 86400, end


def _level(value, warn, fail):
    return FAIL if value >= fail else WARN if value >= warn else OK


# ---------------------------------------------------------------------------
# The checks. Each returns (status, value, detail).
# ---------------------------------------------------------------------------

def freshness():
    """How far behind Kalshi live, the Polymarket feed and the aggregator are."""
    out = {}
    live = ratelimit.client().get(ratelimit.KEY + "live")
    behind = time.time() - json.loads(live)["minute"] if live else None
    if behind is None:
        newest = db.query("SELECT EXTRACT(EPOCH FROM now() - max(ts)) AS s FROM kalshi_candles"
                          " WHERE ts > now() - interval '1 day'")[0]["s"]
        behind = float(newest) if newest is not None else 86400
    out["kalshi_live_s"] = round(behind)
    feed = db.query("SELECT EXTRACT(EPOCH FROM now() - covered_to) AS s FROM poly_feed")
    out["poly_feed_s"] = round(float(feed[0]["s"])) if feed else None
    # Minutes of markets discovery has not listed cannot be made yet (and go
    # after two days if it never lists them): not waiting on the aggregator.
    dirty = db.query("SELECT count(*) AS n, EXTRACT(EPOCH FROM now() - min(minute)) AS s"
                     " FROM poly_dirty d WHERE EXISTS (SELECT 1 FROM poly_markets m"
                     " WHERE m.condition_id = d.condition_id)")[0]
    out["candles_waiting"], out["oldest_waiting_s"] = dirty["n"], round(float(dirty["s"] or 0))
    return out


def check_freshness(ctx):
    out, worst = freshness(), OK
    # Minutes waiting for their candle are counted, not aged: a history
    # backfill marks old minutes, and the aggregator makes ~20,000 a minute.
    for value, warn, fail in ((out["kalshi_live_s"], 300, 1800),
                              (out["poly_feed_s"] if out["poly_feed_s"] is not None else 1e9, 600, 3600),
                              (out["candles_waiting"], 50_000, 500_000)):
        level = _level(value, warn, fail)
        worst = min(worst, level, key=ORDER.get)
    return worst, (f"Kalshi live {out['kalshi_live_s']} s behind, Polymarket feed"
                   f" {out['poly_feed_s']} s, {out['candles_waiting']:,} minutes waiting for their candle"), out


def installed(name):
    """Is this program installed as a service? (A new program is not, until
    install-services.sh has run: it is not missing before then.) True where
    there is no systemd to ask."""
    try:
        out = subprocess.run(["systemctl", "show", f"prediction-markets-{name}", "-p", "LoadState",
                              "--value"], capture_output=True, text=True, timeout=10).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return True
    return out != "not-found"


def not_running():
    return [name for name, pattern in PROGRAMS.items()
            if subprocess.run(["pgrep", "-f", pattern], capture_output=True).returncode != 0
            and installed(name)]


def check_programs(ctx):
    missing = not_running()
    return (FAIL if missing else OK,
            f"not running: {', '.join(missing)}" if missing else f"all {len(PROGRAMS)} running",
            {"missing": missing})


def check_kalshi_sample(ctx):
    """Yesterday's traded minutes of a few covered markets, against Kalshi's."""
    a, b = yesterday()
    tickers = [r["ticker"] for r in db.query("""
        SELECT c.ticker FROM kalshi_candles c JOIN kalshi_tracking t USING (ticker)
        WHERE c.ts >= to_timestamp(%s) AND c.ts < to_timestamp(%s)
          AND t.candles_fetched_from <= to_timestamp(%s) AND t.candles_fetched_to >= to_timestamp(%s)
        GROUP BY c.ticker ORDER BY random() LIMIT %s""", (a, b, a, b, SAMPLE))]
    if not tickers:
        return WARN, "no Kalshi market covered all of yesterday to compare", {}
    missing = extra = wrong = 0
    bad = []
    per = max(1, venues.KALSHI_MAX_CANDLES // 1440)
    with ratelimit.using("warm"):
        for i in range(0, len(tickers), per):
            batch = tickers[i:i + per]
            got = venues.kalshi_candles(batch, a + 60, b, attempts=4)
            for t in batch:
                if t not in got:
                    raise RuntimeError(f"Kalshi did not answer for {t}")
                theirs = {r[1]: tuple(float(x) for x in r[2:7]) for r in fetch._rows(t, got[t], a, b)}
                ours = {r["ts"]: tuple(float(r[k]) for k in ("open", "high", "low", "close", "volume"))
                        for r in db.query("SELECT ts, open, high, low, close, volume FROM kalshi_candles"
                                          " WHERE ticker = %s AND ts >= to_timestamp(%s)"
                                          " AND ts < to_timestamp(%s)", (t, a, b))}
                m = len(set(theirs) - set(ours))
                e = len(set(ours) - set(theirs))
                w = sum(1 for k in set(ours) & set(theirs)
                        if any(abs(x - y) > 1e-6 for x, y in zip(ours[k], theirs[k])))
                missing, extra, wrong = missing + m, extra + e, wrong + w
                if m or e or w:
                    bad.append({"ticker": t, "missing": m, "extra": e, "wrong": w})
    status = FAIL if (missing or extra or wrong) else OK
    return status, (f"{len(tickers)} markets: {missing} minutes missing, {extra} extra,"
                    f" {wrong} different"), {"tickers": tickers, "bad": bad}


def check_poly_sample(ctx):
    """Yesterday's trades of a few covered markets, read again from Polymarket."""
    a, b = yesterday()
    picks = db.query(f"""
        SELECT x.condition_id FROM (
            SELECT condition_id, count(*) AS n FROM poly_trades
            WHERE ts >= to_timestamp(%s) AND ts < to_timestamp(%s) GROUP BY 1) x
        JOIN poly_tracking t USING (condition_id)
        WHERE x.n <= 20000 AND {poly.HISTORY_DONE}
          AND t.trades_from <= to_timestamp(%s) AND poly_covered_to(t.trades_to) >= to_timestamp(%s)
        ORDER BY random() LIMIT %s""", (a, b, a, b, SAMPLE))
    if not picks:
        return WARN, "no Polymarket market covered all of yesterday to compare", {}
    missing = extra = 0
    bad = []
    with ratelimit.using("warm"):
        for r in picks:
            cid = r["condition_id"]
            listed = {x[2] for page in poly.pages(cid, a) for x in map(poly.row, page)
                      if x is not None and a <= x[1].timestamp() < b}
            stored = {x["trade_id"] for x in db.query(
                "SELECT trade_id FROM poly_trades WHERE condition_id = %s AND ts >= to_timestamp(%s)"
                " AND ts < to_timestamp(%s)", (cid, a, b))}
            m, e = len(listed - stored), len(stored - listed)
            missing, extra = missing + m, extra + e
            if m or e:
                bad.append({"market": cid, "missing": m, "extra": e, "listed": len(listed)})
    return (FAIL if missing or extra else OK,
            f"{len(picks)} markets: {missing} trades missing, {extra} extra", {"bad": bad})


CANDLES_AGAIN = """
WITH s AS (SELECT unnest(%(c)s::text[]) AS condition_id),
x AS (
    SELECT t.condition_id, date_trunc('minute', t.ts) AS minute, t.ts, t.trade_id, t.size,
           t.size * t.price AS paid,
           CASE WHEN m.yes_token_id IS NULL OR t.token_id = m.yes_token_id
                THEN t.price ELSE 1 - t.price END AS p
    FROM s JOIN poly_markets m USING (condition_id)
    JOIN poly_trades t ON t.condition_id = s.condition_id
    WHERE t.ts >= to_timestamp(%(a)s) AND t.ts < to_timestamp(%(b)s)),
c AS (
    SELECT condition_id, minute,
           (array_agg(p ORDER BY ts, trade_id))[1] AS o, max(p) AS h, min(p) AS l,
           (array_agg(p ORDER BY ts DESC, trade_id DESC))[1] AS cl,
           sum(size) AS v, sum(paid) AS n, count(*) AS k
    FROM x GROUP BY condition_id, minute),
pc AS (SELECT pc.* FROM poly_candles pc JOIN s USING (condition_id)
       WHERE pc.ts >= to_timestamp(%(a)s) AND pc.ts < to_timestamp(%(b)s))
SELECT count(*) FILTER (WHERE pc.ts IS NULL) AS missing,
       count(*) FILTER (WHERE c.minute IS NULL) AS extra,
       count(*) FILTER (WHERE c.minute IS NOT NULL AND pc.ts IS NOT NULL AND (
           abs(pc.open - c.o) > 1e-6 OR abs(pc.high - c.h) > 1e-6 OR abs(pc.low - c.l) > 1e-6
           OR abs(pc.close - c.cl) > 1e-6 OR abs(pc.volume - c.v) > 1e-4
           OR abs(pc.notional - c.n) > 1e-3 OR pc.trades <> c.k)) AS wrong,
       count(*) AS minutes
FROM c FULL JOIN pc ON pc.condition_id = c.condition_id AND pc.ts = c.minute"""


def check_poly_candles(ctx):
    a, b = yesterday()
    ids = [r["condition_id"] for r in db.query(
        "SELECT condition_id FROM (SELECT DISTINCT condition_id FROM poly_candles"
        " WHERE ts >= to_timestamp(%s) AND ts < to_timestamp(%s)) x ORDER BY random() LIMIT 50",
        (a, b))]
    if not ids:
        return WARN, "no Polymarket candles yesterday", {}
    r = db.query(CANDLES_AGAIN, {"c": ids, "a": a, "b": b})[0]
    bad = r["missing"] + r["extra"] + r["wrong"]
    return (FAIL if bad else OK,
            f"{r['minutes']:,} minutes of {len(ids)} markets: {r['missing']} missing,"
            f" {r['extra']} extra, {r['wrong']} different", dict(r))


SANITY = [
    ("kalshi prices or volumes impossible", """
        SELECT count(*) AS n FROM kalshi_candles WHERE ts >= to_timestamp(%(a)s) AND ts < to_timestamp(%(b)s)
          AND (low > high OR open < low OR open > high OR close < low OR close > high
               OR low < 0 OR high > 1 OR volume <= 0)""", FAIL),
    ("poly prices or volumes impossible", """
        SELECT count(*) AS n FROM poly_candles WHERE ts >= to_timestamp(%(a)s) AND ts < to_timestamp(%(b)s)
          AND (low > high OR open < low OR open > high OR close < low OR close > high
               OR low < 0 OR high > 1 OR volume <= 0 OR trades <= 0)""", FAIL),
    ("poly trades impossible", """
        SELECT count(*) AS n FROM poly_trades WHERE ts >= to_timestamp(%(a)s) AND ts < to_timestamp(%(b)s)
          AND (price <= 0 OR price > 1 OR size <= 0)""", FAIL),
    ("candles in the future", """
        SELECT (SELECT count(*) FROM kalshi_candles WHERE ts > now() + interval '2 minutes')
             + (SELECT count(*) FROM poly_candles WHERE ts > now() + interval '2 minutes') AS n""", FAIL),
    ("kalshi candles after the market closed", """
        SELECT count(*) AS n FROM kalshi_candles c JOIN kalshi_markets m USING (ticker)
        WHERE c.ts >= to_timestamp(%(a)s) AND c.ts < to_timestamp(%(b)s)
          AND c.ts >= m.close_time + interval '2 minutes'""", WARN),
]


def check_sanity(ctx):
    a, b = yesterday()
    found = {}
    status = OK
    for label, sql, level in SANITY:
        n = db.query(sql, {"a": a, "b": b})[0]["n"]
        if n:
            found[label] = n
            status = min(status, level, key=ORDER.get)
    return status, ("; ".join(f"{k}: {v:,}" for k, v in found.items()) or "nothing impossible"), found


def _new_log_lines(ctx):
    """Log lines written since the last run (the last 2 MB of each log the
    first time). The check and the watchdog each keep their own place."""
    if "lines" in ctx:
        return ctx["lines"]
    seen = ctx["state"].setdefault("log_offsets", {})
    lines = {}
    for name in PROGRAMS:
        path = os.path.join(LOGS, f"{name}.log")
        if not os.path.exists(path):
            continue
        size = os.path.getsize(path)
        start = seen.get(name, max(0, size - 2_000_000))
        if start > size:            # the log was rotated
            start = 0
        with open(path, "rb") as f:
            f.seek(start)
            lines[name] = f.read().decode("utf-8", "replace").splitlines()
        seen[name] = size
    ctx["lines"] = lines
    return lines


def venue_answers(ctx):
    """(HTTP 4xx counts by venue, deprecation lines, trades missing fields)
    in the log lines since the last look."""
    counts, deprecated, dropped = {}, [], 0
    for name, lines in _new_log_lines(ctx).items():
        for line in lines:
            m = re.search(r"(kalshi\.com|polymarket\.com)\S*: HTTP (4\d\d)", line)
            if m:
                key = f"{m.group(1).split('.')[0]} {m.group(2)}"
                counts[key] = counts.get(key, 0) + 1
            if "deprecat" in line.lower() or "sunset" in line.lower():
                deprecated.append(line[:200])
            m = re.search(r"trades without the fields needed: (\d+)", line)
            if m:
                dropped += int(m.group(1))
    return counts, deprecated, dropped


def check_venue_api(ctx):
    counts, deprecated, dropped = venue_answers(ctx)
    gone = sum(v for k, v in counts.items() if k.endswith("410"))
    status = (FAIL if gone or dropped else
              WARN if deprecated or sum(counts.values()) > 100 else OK)
    parts = [f"{k}: {v:,}" for k, v in sorted(counts.items())]
    if deprecated:
        parts.append(f"{len(deprecated)} deprecation notices")
    if dropped:
        parts.append(f"{dropped:,} Polymarket trades missing needed fields")
    return status, "; ".join(parts) or "no refusals", {
        "http": counts, "deprecation": deprecated[:10], "trades_missing_fields": dropped}


def check_gaps(ctx):
    a, b = yesterday()
    lines = [x for x in monitor.read(a) if x["t"] < b]
    down = sum(1 for x in lines if x.get("up") is False)
    slow = sum(1 for x in lines if x.get("behind", 0) > 600)
    feed_gaps = sum(1 for x in _new_log_lines(ctx).get("trades", []) if "feed gap" in x)
    detail = {"minutes_recorded": len(lines), "kalshi_down_minutes": down,
              "live_over_10min_behind_minutes": slow, "poly_feed_gaps": feed_gaps}
    status = WARN if down > 60 or slow > 60 or feed_gaps else OK
    if len(lines) < 1200:
        status = WARN
    return status, (f"Kalshi unreachable {down} min, live >10 min behind {slow} min,"
                    f" {feed_gaps} Polymarket feed gaps ({len(lines)} of 1,440 minutes recorded)"), detail


def check_progress(ctx):
    kalshi = monitor.backfill_left()
    p = db.query(f"""SELECT count(*) AS n FROM poly_tracking t JOIN poly_markets m USING (condition_id)
                     WHERE NOT {poly.HISTORY_DONE} AND {poly.TRADED}""")[0]["n"]
    last = ctx["state"].get("progress") or {}
    ctx["state"]["progress"] = {"kalshi": kalshi, "poly": p}
    stuck = [v for v, now in (("kalshi", kalshi), ("poly", p))
             if now and last.get(v) is not None and now >= last[v]]
    done = {v: (last[v] - now) if last.get(v) is not None else None
            for v, now in (("kalshi", kalshi), ("poly", p))}
    return (WARN if stuck else OK,
            f"history left: Kalshi {kalshi:,} markets ({_delta(done['kalshi'])}),"
            f" Polymarket {p:,} ({_delta(done['poly'])})" + (f"; not moving: {', '.join(stuck)}" if stuck else ""),
            {"kalshi_left": kalshi, "poly_left": p, "done_since_last": done})


def _delta(n):
    return "first run" if n is None else f"{n:,} done since the last run"


def check_matching(ctx):
    r = db.query("""
        SELECT (SELECT count(*) FROM kalshi_markets m WHERE m.close_time > now() AND NOT EXISTS
                  (SELECT 1 FROM propositions p WHERE p.venue = 'kalshi' AND p.market_id = m.ticker)) +
               (SELECT count(*) FROM poly_markets m WHERE m.closed IS NOT TRUE AND NOT EXISTS
                  (SELECT 1 FROM propositions p WHERE p.venue = 'poly' AND p.market_id = m.condition_id))
               AS no_record""")[0]
    no_vector = None
    if store.has_vector():
        no_vector = db.query("""SELECT count(DISTINCT p.template) AS n FROM propositions p
                                WHERE NOT p.placeholder AND p.template IS NOT NULL AND NOT EXISTS
                                  (SELECT 1 FROM templates v WHERE v.template = p.template)""")[0]["n"]
    worst = max(r["no_record"], no_vector or 0)
    return (_level(worst, 10_000, 100_000),
            f"open markets without a record: {r['no_record']:,}; templates without a vector:"
            f" {no_vector if no_vector is not None else 'pgvector off'}",
            {"no_record": r["no_record"], "no_vector": no_vector})


def check_api(ctx):
    r = db.query("""SELECT count(*) AS n, count(*) FILTER (WHERE status >= 500) AS e5,
                           percentile_cont(0.95) WITHIN GROUP (ORDER BY ms) AS p95
                    FROM api_requests WHERE at > now() - interval '1 day'""")[0]
    status = WARN if r["e5"] or (r["p95"] or 0) > 5000 else OK
    return status, (f"{r['n']:,} requests, {r['e5']} server errors, slowest 5% at"
                    f" {round(r['p95'] or 0):,} ms"), {k: float(v or 0) for k, v in r.items()}


def check_disk(ctx):
    total, used, free = shutil.disk_usage("/")
    a, b = yesterday()
    # Over a week: one busy day (a history load) must not set the forecast.
    sizes = [(x["t"], x["db"]) for x in monitor.read(a - 6 * 86400) if "db" in x]
    growth = None
    if len(sizes) > 1 and sizes[-1][0] > sizes[0][0]:
        growth = (sizes[-1][1] - sizes[0][1]) / ((sizes[-1][0] - sizes[0][0]) / 86400)
    days = free / growth if growth and growth > 0 else None
    status = (FAIL if free / total < 0.05 or (days is not None and days < 7) else
              WARN if free / total < 0.15 or (days is not None and days < 30) else OK)
    gb = 1024 ** 3
    value = (f"{free / gb:,.0f} GB free of {total / gb:,.0f} GB;"
             + (f" database grows {growth / gb:.1f} GB a day, full in about {days:,.0f} days"
                if days else " growth not measured yet"))
    return status, value, {"free_gb": round(free / gb, 1), "total_gb": round(total / gb, 1),
                           "growth_gb_day": round(growth / gb, 2) if growth else None,
                           "days_left": round(days) if days else None}


CHECKS = [("freshness", check_freshness), ("programs", check_programs),
          ("kalshi_sample", check_kalshi_sample), ("poly_sample", check_poly_sample),
          ("poly_candles", check_poly_candles), ("sanity", check_sanity),
          ("venue_api", check_venue_api), ("gaps", check_gaps), ("progress", check_progress),
          ("matching", check_matching), ("api", check_api), ("disk", check_disk)]
# Without always-on collection there is no fresh data, coverage or backfill to
# check: only what still runs all the time.
if not settings.ALWAYS_COLLECT:
    CHECKS = [(n, f) for n, f in CHECKS
              if n not in ("freshness", "kalshi_sample", "poly_sample", "poly_candles", "gaps", "progress")]


# ---------------------------------------------------------------------------
# A run, its record and the push
# ---------------------------------------------------------------------------

def _load_state():
    try:
        return json.loads(STATE.read_text())
    except (OSError, ValueError):
        return {}


def run_once():
    ctx = {"state": _load_state()}
    run_at = datetime.now(timezone.utc).replace(microsecond=0)
    results = []
    for name, fn in CHECKS:
        started = time.time()
        try:
            status, value, detail = fn(ctx)
        except Exception as exc:
            status, value, detail = FAIL, f"the check itself failed: {type(exc).__name__}: {exc}", {}
        detail = dict(detail or {}, seconds=round(time.time() - started, 1))
        results.append((name, status, value, detail))
        log.info("%-14s %-4s %s", name, status, value)
    with db.cursor(dict_rows=False) as cur:
        for name, status, value, detail in results:
            cur.execute("INSERT INTO checks (run_at, name, status, value, detail)"
                        " VALUES (%s, %s, %s, %s, %s)", (run_at, name, status, value, Json(detail)))
    STATE.write_text(json.dumps(ctx["state"]))
    return run_at, results


# What each daily check is called in a push.
LABELS = {"freshness": "Data freshness", "programs": "Programs",
          "kalshi_sample": "Kalshi spot-check", "poly_sample": "Polymarket spot-check",
          "poly_candles": "Polymarket candles", "sanity": "Impossible values",
          "venue_api": "Venue APIs", "gaps": "Gaps", "progress": "History download",
          "matching": "Market matching", "api": "API", "disk": "Disk"}


def _short(text, n=110):
    text = " ".join(str(text).split())
    return text if len(text) <= n else text[:n - 1].rstrip() + "\u2026"


def _span(seconds):
    return f"{seconds / 3600:.0f} h" if seconds >= 5400 else f"{max(1, round(seconds / 60))} min"


def _clock(seconds_ago):
    return datetime.fromtimestamp(time.time() - seconds_ago, LOCAL_TZ).strftime("%H:%M")


def message(results):
    """(title, body, priority) for the daily push, or None when no check
    failed: warnings are on the status page, not the phone."""
    fails = [r for r in results if r[1] == FAIL]
    if not fails:
        return None
    title = f"Daily check: {len(fails)} problem{'s' if len(fails) != 1 else ''}"
    return title, "\n".join(f"\u2022 {LABELS.get(n, n)}: {_short(v)}" for n, _, v, _ in fails), 4


def _headers(title, priority, tag=None):
    # "robot" marks everything the server sends, so it never reads its own
    # messages back as commands.
    out = {"Title": title, "Priority": str(priority),
           "Tags": (tag or ("warning" if priority >= 4 else "white_check_mark")) + ",robot"}
    if VIEWER_URL:
        out["Click"] = VIEWER_URL + "/status"
    return out


def push(results, stop=None):
    msg = message(results)
    if msg is None:
        log.info("daily check: nothing failed, nothing pushed")
        return True
    if not NTFY_TOPIC:
        log.warning("NTFY_TOPIC is not set in .env: nothing pushed")
        return False
    title, body, priority = msg
    for attempt in range(PUSH_TRIES):
        try:
            r = requests.post(f"{NTFY_URL}/{NTFY_TOPIC}", data=body.encode("utf-8"), timeout=30,
                              headers=_headers(title, priority))
            if r.status_code < 300:
                log.info("pushed to ntfy: %s", title)
                return True
            log.warning("ntfy answered %s: %s", r.status_code, r.text[:120])
        except requests.RequestException as exc:
            log.warning("ntfy unreachable (%s); trying again in 5 minutes", type(exc).__name__)
        if stop is not None and stop.wait(300):
            return False
        if stop is None:
            time.sleep(300)
    return False


def _load(path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return {}


FAILED = re.compile(r"prediction-markets-(\w+)\.service: Failed with result '([^']+)'")


def crashes(since):
    """{program: [how it failed, ...]} for every time systemd saw one of the
    services fail since `since` (unix seconds). A stop that was asked for
    (a deploy, a restart) is not a failure and is not listed. Empty where
    there is no systemd journal to read (a laptop)."""
    try:
        out = subprocess.run(["journalctl", "--no-pager", "-o", "short", "--since", f"@{int(since)}",
                              "-u", "prediction-markets-*"],
                             capture_output=True, text=True, timeout=30).stdout
    except (OSError, subprocess.SubprocessError):
        return {}
    found = {}
    for name, result in FAILED.findall(out):
        found.setdefault(name, []).append(result)
    return found


def last_error(name):
    """The last line of the newest traceback in a program's log, or ''."""
    try:
        with open(os.path.join(LOGS, f"{name}.log"), "rb") as f:
            f.seek(max(0, os.path.getsize(f.name) - 60_000))
            lines = f.read().decode("utf-8", "replace").replace("\x00", "").splitlines()
    except OSError:
        return ""
    starts = [i for i, line in enumerate(lines) if line.startswith("Traceback")]
    if not starts:
        return ""
    for line in lines[starts[-1] + 1:]:
        if line and not line.startswith((" ", "\t", "Traceback")):
            return line[:220]
    return ""


def watch_problems(ctx):
    """({condition: (title, body) or None}, [(key, title, body) one-off])
    right now."""
    state = ctx["state"]
    f = freshness()
    ctx["fresh"] = f
    missing = not_running()
    total, _, free = shutil.disk_usage("/")
    k, p = f["kalshi_live_s"], f["poly_feed_s"]
    stuck = f["candles_waiting"] > 50_000 and f["candles_waiting"] >= state.get("waiting", 0)
    state["waiting"] = f["candles_waiting"]
    collecting = settings.ALWAYS_COLLECT
    problems = {
        "programs": (f"Stopped: {', '.join(missing)}",
                     "Not running for 10 min and not restarted by itself."
                     f" Look at ~/logs/{missing[0]}.log.") if missing else None,
        "kalshi_live": (f"Kalshi data {_span(k)} behind",
                        f"No new Kalshi prices since {_clock(k)}. If the network is blocking"
                        " Kalshi, the gap fills by itself once it is back.") if collecting and k > LATE else None,
        "poly_feed": (f"Polymarket data {_span(p)} behind",
                      f"No new Polymarket trades since {_clock(p)}. If the network is blocking"
                      " Polymarket, the gap fills by itself once it is back.")
                     if collecting and p is not None and p > LATE else None,
        "aggregate": ("Polymarket candles stuck",
                      f"{f['candles_waiting']:,} minutes waiting for their candle and not going"
                      " down for 30 min. The aggregate program may be stuck.") if collecting and stuck else None,
        "disk": (f"Disk {100 - 100 * free / total:.0f}% full",
                 f"{free / 1024 ** 3:.0f} GB free.") if free / total < 0.10 else None,
    }

    events = []
    counts, deprecated, dropped = venue_answers(ctx)
    gone = sorted({key.split()[0].title() for key in counts if key.endswith("410")})
    if gone:
        n = sum(v for key, v in counts.items() if key.endswith("410"))
        events.append(("gone", f"{' and '.join(gone)} retired an endpoint",
                       f"{n} requests answered 410 (gone). The code needs updating."))
    if deprecated:
        events.append(("deprecated", "A venue sent a deprecation notice", _short(deprecated[0], 160)))
    if dropped:
        events.append(("fields", "Polymarket trades missing fields",
                       f"{dropped:,} trades came without a field the code needs and were skipped."))

    now = time.time()
    since = state.get("journal_at") or now - WATCH_SECONDS
    state["journal_at"] = now
    seen = state.setdefault("crashes", {})
    for name, results in crashes(since).items():
        seen.setdefault(name, []).extend([now] * len(results))
    for name in list(seen):
        seen[name] = [t for t in seen[name] if now - t < 3600]
        if not seen[name]:
            del seen[name]
        elif len(seen[name]) >= CRASHES:
            why = last_error(name)
            events.append((f"crash {name}", f"{name} keeps crashing",
                           f"Crashed {len(seen[name])} times in the last hour; it is restarted each"
                           " time." + (f" Last error: {_short(why, 140)}" if why else "")))
    return problems, events


# The quiet note when a pushed problem clears.
CLEARED = {"programs": "All programs running again", "kalshi_live": "Kalshi data caught up",
           "poly_feed": "Polymarket data caught up", "aggregate": "Polymarket candles moving again",
           "disk": "Disk space OK again"}


def watch_round(state, problems, events, now):
    """What to push after one round: [(title, body, priority)]. A problem is
    pushed once it has lasted CONFIRM rounds, again once a day while it
    lasts, and quietly when it clears (only if it was pushed). A one-off
    notice is pushed at most once a day (crashes every 6 hours)."""
    out = []
    active = state.setdefault("active", {})
    for name, found in problems.items():
        entry = active.get(name)
        if found:
            title, body = found
            if entry is None:
                entry = active[name] = {"since": now, "rounds": 0, "pushed": None}
            entry["rounds"] += 1
            entry["what"] = title           # the viewer's health dot shows it
            if entry["pushed"] is None and entry["rounds"] >= CONFIRM.get(name, 1):
                entry["pushed"] = now
                out.append((title, body, 4))
            elif entry["pushed"] and now - entry["pushed"] > REMIND_SECONDS:
                entry["pushed"] = now
                out.append((f"Still: {title}", f"For {_span(now - entry['since'])}. {body}", 4))
        elif entry is not None:
            del active[name]
            if entry["pushed"]:
                out.append((CLEARED.get(name, f"{name} OK again"),
                            f"After {_span(now - entry['since'])}.", 2))
    said = state.setdefault("said", {})
    for key, title, body in events:
        if now - said.get(key, 0) > (6 * 3600 if key.startswith("crash") else SAY_AGAIN):
            said[key] = now
            out.append((title, body, 4))
    return out


def _push_once(title, body, priority, tag=None):
    if not NTFY_TOPIC:
        return True                     # nowhere to push: nothing to keep
    try:
        r = requests.post(f"{NTFY_URL}/{NTFY_TOPIC}", data=body.encode("utf-8"), timeout=30,
                          headers=_headers(title, priority, tag))
        return r.status_code < 300
    except requests.RequestException:
        return False


def ping_healthcheck(problems, fresh):
    """One ping to HEALTHCHECK_URL if collection is healthy; nothing otherwise,
    so the service notices the silence. Never retried: a ping that cannot get
    out is exactly what the service is there to notice."""
    if not HEALTHCHECK_URL or problems.get("programs"):
        return
    if settings.ALWAYS_COLLECT and (fresh is None or fresh["kalshi_live_s"] > HEALTHY_WITHIN
                                    or (fresh["poly_feed_s"] or 0) > HEALTHY_WITHIN):
        return
    try:
        requests.get(HEALTHCHECK_URL, timeout=10)
    except requests.RequestException:
        pass


def watch(stop):
    """The watchdog loop (a thread of the service). Pushes that fail -- the
    network blocked -- are kept and sent on a later round."""
    state = _load(WATCH_STATE)
    if state.get("version") != 2:       # problems recorded under the old rules: start clean
        state = {"version": 2, "journal_at": state.get("journal_at")}
    pending = []
    while not stop.wait(WATCH_SECONDS):
        try:
            ctx = {"state": state}
            problems, events = watch_problems(ctx)
            for found in problems.values():
                if found:
                    log.warning("watch: %s", found[0])
            for _, title, body in events:
                log.warning("watch: %s: %s", title, body)
            pending += watch_round(state, problems, events, time.time())
            ping_healthcheck(problems, ctx.get("fresh"))
            WATCH_STATE.write_text(json.dumps(state))
            pending = [m for m in pending if not _push_once(*m)][-20:]
        except Exception as exc:
            log.warning("watch round failed: %s: %s", type(exc).__name__, exc)


LISTEN_STATE = paths.state("ntfy_listen.json")
LISTEN_SECONDS = 30
HELP = ("status: what is running and how far behind\ncheck: the newest daily check\n"
        "note TEXT: add TEXT to the log page\nhelp: this list")


def status_text():
    f = freshness()
    missing = not_running()
    total, _, free = shutil.disk_usage("/")
    active = (_load(WATCH_STATE).get("active") or {})
    problems = [v.get("what") or k for k, v in active.items() if (v or {}).get("pushed")]
    lines = [("All programs running" if not missing else "Not running: " + ", ".join(missing)),
             f"Kalshi data {_span(f['kalshi_live_s'])} behind",
             (f"Polymarket data {_span(f['poly_feed_s'])} behind" if f["poly_feed_s"] is not None
              else "Polymarket feed: no record"),
             f"Disk {free / 1024 ** 3:.0f} GB free ({100 * free / total:.0f}%)"]
    lines.append("Open problems: " + "; ".join(problems) if problems else "No open problems")
    return "\n".join(lines)


def check_text():
    rows = latest()
    if not rows:
        return "No daily check has run yet."
    bad = [r for r in rows if r["status"] != OK]
    head = f"Daily check of {rows[0]['run_at']:%d %b %H:%M} UTC: "
    if not bad:
        return head + f"all {len(rows)} passed."
    return head + f"{len(bad)} not OK\n" + "\n".join(
        f"\u2022 {LABELS.get(r['name'], r['name'])} ({r['status']}): {_short(r['value'], 90)}" for r in bad)


def answer(text):
    """(title, body) answering one message from the phone."""
    words = text.strip().split(None, 1)
    cmd = words[0].lower().strip("/!") if words else ""
    rest = words[1].strip() if len(words) > 1 else ""
    if cmd in ("status", "s"):
        return "Status", status_text()
    if cmd in ("check", "c"):
        return "Daily check", check_text()
    if cmd in ("note", "log"):
        if not rest:
            return "Nothing added", "Send: note what you want written down"
        import logbook
        logbook.add("note", rest[:200], rest if len(rest) > 200 else None, author="phone")
        return "Added to the log", _short(rest, 120)
    if cmd in ("help", "?", "hi", "hello"):
        return "Commands", HELP
    return "Not a command", "Send help for the list."


def listen(stop):
    """Read what has been published to the topic since the last look and
    answer each message that did not come from the server itself."""
    if not NTFY_TOPIC:
        return
    since = _load(LISTEN_STATE).get("since") or str(int(time.time()))
    while not stop.wait(LISTEN_SECONDS):
        try:
            r = requests.get(f"{NTFY_URL}/{NTFY_TOPIC}/json", params={"poll": "1", "since": since},
                             timeout=25)
            if r.status_code >= 300:
                continue
            answered = 0
            for line in r.text.splitlines():
                try:
                    m = json.loads(line)
                except ValueError:
                    continue
                since = m.get("id") or since
                if m.get("event") != "message" or "robot" in (m.get("tags") or []):
                    continue
                if answered >= 5:               # a burst gets five answers, no more
                    continue
                title, body = answer(m.get("message") or "")
                log.info("ntfy: %r -> %s", (m.get("message") or "")[:60], title)
                _push_once(title, body, 3, tag="speech_balloon")
                answered += 1
            LISTEN_STATE.write_text(json.dumps({"since": since}))
        except Exception as exc:
            log.warning("ntfy listen failed: %s: %s", type(exc).__name__, exc)


def latest():
    return db.query("SELECT * FROM checks WHERE run_at = (SELECT max(run_at) FROM checks)"
                    " ORDER BY CASE status WHEN 'fail' THEN 0 WHEN 'warn' THEN 1 ELSE 2 END, name")


def next_run(now=None):
    now = now or time.time()
    at = now // 86400 * 86400 + CHECK_HOUR * 3600
    return at if at > now else at + 86400


def main():
    parser = argparse.ArgumentParser(description="The daily data check.")
    parser.add_argument("--now", action="store_true", help="one run now, then exit")
    parser.add_argument("--show", action="store_true", help="print the newest run")
    parser.add_argument("--no-push", action="store_true", help="do not push to ntfy")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s",
                        datefmt="%H:%M:%S")
    if args.show:
        for r in latest():
            print(f"{r['run_at']:%Y-%m-%d %H:%M}  {r['status']:<4}  {r['name']:<14} {r['value']}")
        return
    if args.now:
        store.ensure_schema()
        _, results = run_once()
        msg = message(results)
        print(f"{msg[0]}\n{msg[1]}" if msg else "nothing failed: nothing to push")
        if not args.no_push:
            push(results)
        return
    store.ensure_schema()
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    threading.Thread(target=watch, args=(stop,), name="watch", daemon=True).start()
    threading.Thread(target=listen, args=(stop,), name="listen", daemon=True).start()
    while not stop.is_set():
        at = next_run()
        log.info("next check at %s UTC", time.strftime("%Y-%m-%d %H:%M", time.gmtime(at)))
        if stop.wait(max(0, at - time.time())):
            break
        try:
            _, results = run_once()
            if not args.no_push:
                push(results, stop)
        except Exception as exc:
            log.warning("check run failed: %s: %s", type(exc).__name__, exc)


if __name__ == "__main__":
    main()
