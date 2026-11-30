"""The daily data check, and a watchdog between checks.

    python check.py            # run forever (the check service): the watchdog
                               # every 5 minutes, the full check once a day
    python check.py --now      # one full check now, then exit
    python check.py --show     # print the newest check

Once a day, at the quietest hour on both venues (09:00 UTC by default), every
check below runs and each gives ok, warn or fail:

    catalogue      each venue's open markets were read in full lately
    programs       every program is running
    ondemand       candles of the busiest open market on each venue download
                   now, with prices between 0 and 1
    venue_api      what the venues answered in the logs since the last run: HTTP
                   4xx (410 = an endpoint retired), deprecation notices
    matching       open markets without a record, templates without a vector
    pairs          the same market on both venues: how many, found in the last
                   day, waiting for a review
    scanner        the scanner's last round finished lately
    api            API errors and response times
    disk           free space, growth per day and days until full

Results go into the `checks` table (one row per check per run) and show on the
viewer's /status page and at GET /v1/checks. Only a check that FAILS is pushed
to the phone (ntfy, https://ntfy.sh: NTFY_TOPIC in .env); warnings stay on the
status page and the viewer's health dot. Nothing is pushed to say all is well.

The watchdog, every WATCH_SECONDS, pushes only what needs looking at, in a
short title and a line or two of plain words:

    programs     a program not running for 10 minutes
    catalogue    a venue's open markets not read in full for 2 hours
    disk         less than 10% free
    crashes      a program that crashed 3 times within an hour (systemd
                 restarts it; one crash on its own is not pushed)
    venue_api    a venue retired an endpoint (HTTP 410) or sent a deprecation
                 notice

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
import monitor
import ondemand
import paths
import ratelimit
import settings
import stake
import store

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
LATE = 2 * 3600                 # a venue's catalogue this far behind is pushed
READ_AT_KEY = settings.REDIS_PREFIX + "catalogue:read_at"   # written by discover.py
NAMES = {"kalshi": "Kalshi", "poly": "Polymarket"}
# A dead man's switch outside this server (healthchecks.io, HEALTHCHECK_URL in
# .env): pinged every round while all is well. When the pings stop -- the
# server off, its connection down, the catalogue behind -- the service raises
# the alarm itself, which no push from here can do when the connection is the
# problem. Set its period to 5 minutes and its grace to an hour there, so a
# short network block never alerts: one message when it goes down, one when it
# comes back.
HEALTHCHECK_URL = os.environ.get("HEALTHCHECK_URL", "").strip()
HEALTHY_WITHIN = 30 * 60        # both catalogues read at most this long ago counts as healthy
CONFIRM = {"programs": 2}       # rounds a problem must last first (else 1)
CRASHES = 3                     # crashes of one program within an hour that are pushed
LOCAL_TZ = ZoneInfo(os.environ.get("PGTIMEZONE", "Asia/Kolkata"))
LOGS = os.path.expanduser("~/logs")
PROGRAMS = {"discover": "discover.py", "match": "match.py", "viewer": "viewer.py",
            "api": "uvicorn api.main", "scan": "scan.py"}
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
    """Seconds since each venue's open markets were last read in full by
    discovery (None: never, as far as Redis knows)."""
    try:
        raw = ratelimit.client().get(READ_AT_KEY)
        read_at = json.loads(raw) if raw else {}
    except Exception:
        read_at = {}
    now = time.time()
    return {f"{v}_s": round(now - read_at[v]) if read_at.get(v) else None for v in settings.VENUES}


def _age(seconds):
    return "never" if seconds is None else f"{_span(seconds)} ago"


def check_catalogue(ctx):
    out, worst = freshness(), OK
    for v in settings.VENUES:
        s = out.get(f"{v}_s")
        worst = min(worst, _level(s if s is not None else 1e9, 900, LATE), key=ORDER.get)
    return worst, ", ".join(f"{NAMES.get(v, v)} read {_age(out.get(f'{v}_s'))}"
                            for v in settings.VENUES), out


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


def check_ondemand(ctx):
    """The busiest open market on each venue: its last two hours of candles
    downloaded now, as a chart would, and every price between 0 and 1."""
    now = time.time()
    picks = db.query("""
        (SELECT ticker AS id FROM kalshi_markets WHERE close_time > now()
         ORDER BY (raw->>'volume_24h_fp')::numeric DESC NULLS LAST LIMIT 1)
        UNION ALL
        (SELECT condition_id FROM poly_markets WHERE closed IS NOT TRUE
         ORDER BY (raw->>'volume24hr')::numeric DESC NULLS LAST LIMIT 1)""")
    detail, worst, parts = {}, OK, []
    for r in picks:
        ident = r["id"]
        venue = NAMES.get(ondemand.venue_of(ident))
        started = time.time()
        try:
            got = ondemand.candles(ident, 60, now - 7200, now)
        except Exception as exc:
            worst = FAIL
            parts.append(f"{venue}: {type(exc).__name__}: {_short(exc, 60)}")
            detail[ident] = {"error": str(exc)}
            continue
        bad = sum(1 for _, o, h, l, c, v, _ in got.rows
                  if not (0 <= l <= min(o, c) <= max(o, c) <= h <= 1) or v <= 0)
        took = time.time() - started
        detail[ident] = {"candles": len(got.rows), "impossible": bad, "seconds": round(took, 1)}
        if bad:
            worst = FAIL
        elif not got.rows:
            worst = min(worst, WARN, key=ORDER.get)
        parts.append(f"{venue}: {len(got.rows)} candles in {took:.1f} s"
                     + (f", {bad} impossible" if bad else ""))
    if not picks:
        return WARN, "no open markets to try", {}
    return worst, "; ".join(parts), detail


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


def check_pairs(ctx):
    """The same market on both venues (links.py): how many, how many the
    last day found, and how many still wait for a person's review."""
    r = db.query("""
        SELECT count(*) FILTER (WHERE status <> 'rejected') AS linked,
               count(*) FILTER (WHERE status = 'confirmed') AS confirmed,
               count(*) FILTER (WHERE status = 'auto') AS unreviewed,
               count(*) FILTER (WHERE first_seen > now() - interval '1 day') AS new_today,
               EXTRACT(EPOCH FROM now() - max(last_seen)) AS since_seen
        FROM market_links""")[0]
    since = float(r["since_seen"]) if r["since_seen"] is not None else None
    status = WARN if since is None or since > 6 * 3600 else OK
    return status, (f"{r['linked']:,} pairs ({r['confirmed']:,} confirmed, {r['unreviewed']:,}"
                    f" not reviewed), {r['new_today']:,} new in the last day; matcher last saw"
                    f" one {_age(since)}"), {k: (float(v) if v is not None else None)
                                             for k, v in r.items()}


def check_scanner(ctx):
    """The scanner's last price round: when it finished, and what it found."""
    try:
        state = json.loads(paths.state("scan.json").read_text())
        at = datetime.fromisoformat(state["round_at"]).timestamp()
    except (OSError, ValueError, KeyError, TypeError):
        return (WARN if installed("scan") else OK), "no round recorded yet", {}
    age = time.time() - at
    return (_level(age, 1800, 6 * 3600),
            f"last round {_age(age)}, {sum((state.get('findings') or {}).values()):,} findings,"
            f" {state.get('after_fees', 0) or 0} after fees, {state.get('pairs', 0):,} pairs priced",
            {"age_s": round(age), "after_fees": state.get("after_fees")})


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


def check_stake(ctx):
    """Stake's odds, when a source is set: how old they are."""
    if not stake.enabled():
        return OK, "off", {}
    s = stake.summary()
    age = s["age_s"]
    return (_level(age if age is not None else 1e9, 3600, 6 * 3600),
            f"odds read {_age(age)}, {s['events']:,} events, {s['linked']:,} outcomes linked",
            {"age_s": age, "events": s["events"], "linked": s["linked"]})


CHECKS = [("catalogue", check_catalogue), ("programs", check_programs),
          ("ondemand", check_ondemand), ("venue_api", check_venue_api),
          ("matching", check_matching), ("pairs", check_pairs), ("scanner", check_scanner),
          ("stake", check_stake), ("api", check_api), ("disk", check_disk)]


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
LABELS = {"catalogue": "Catalogue", "programs": "Programs",
          "ondemand": "Candle downloads", "venue_api": "Venue APIs",
          "matching": "Market matching", "pairs": "Pairs", "scanner": "Scanner",
          "api": "API", "disk": "Disk"}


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
    late = [v for v in settings.VENUES if f.get(f"{v}_s") is not None and f[f"{v}_s"] > LATE]
    problems = {
        "programs": (f"Stopped: {', '.join(missing)}",
                     "Not running for 10 min and not restarted by itself."
                     f" Look at ~/logs/{missing[0]}.log.") if missing else None,
        "catalogue": (f"{' and '.join(NAMES.get(v, v) for v in late)} markets not read for"
                      f" {_span(max(f[f'{v}_s'] for v in late))}",
                      f"Discovery last read them in full at {_clock(max(f[f'{v}_s'] for v in late))}."
                      " If the network is blocking the venue, it carries on by itself once it"
                      " is back.") if late else None,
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
CLEARED = {"programs": "All programs running again", "catalogue": "Catalogue current again",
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
    """One ping to HEALTHCHECK_URL if all is well; nothing otherwise, so the
    service notices the silence. Never retried: a ping that cannot get out is
    exactly what the service is there to notice."""
    if not HEALTHCHECK_URL or problems.get("programs"):
        return
    if fresh is None or any(fresh.get(f"{v}_s") is None or fresh[f"{v}_s"] > HEALTHY_WITHIN
                            for v in settings.VENUES):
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
HELP = ("status: what is running and when each venue was last read\ncheck: the newest daily check\n"
        "note TEXT: add TEXT to the log page\nhelp: this list")


def status_text():
    f = freshness()
    missing = not_running()
    total, _, free = shutil.disk_usage("/")
    active = (_load(WATCH_STATE).get("active") or {})
    problems = [v.get("what") or k for k, v in active.items() if (v or {}).get("pushed")]
    try:
        pairs = db.query("SELECT count(*) AS n FROM market_links WHERE status <> 'rejected'")[0]["n"]
    except Exception:
        pairs = None
    lines = [("All programs running" if not missing else "Not running: " + ", ".join(missing))]
    lines += [f"{NAMES.get(v, v)} markets read {_age(f.get(f'{v}_s'))}" for v in settings.VENUES]
    if pairs is not None:
        lines.append(f"{pairs:,} pairs linked across the venues")
    lines.append(f"Disk {free / 1024 ** 3:.0f} GB free ({100 * free / total:.0f}%)")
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
