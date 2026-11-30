"""Stake.com's sportsbook odds beside the two venues: read-only, off by default.

    python stake.py --check FILE     # is this file in the form below? (writes nothing)
    python stake.py --report         # what is stored

Nothing here signs in to Stake, keeps an account or places a bet. Stake has no
public odds API, so the odds come from a *source*: one function in SOURCES
that returns (read_at, events). STAKE_SOURCE in .env picks it; empty means
off, and then nothing runs.

  oddspapi   oddspapi.py: the OddsPapi service, with ODDSPAPI_KEY
  file       STAKE_FILE, a JSON file something else writes (the form below)

The form every source returns (the file is exactly this):

    {"read_at": "2026-12-01T18:00:00Z",
     "events": [{"id": "123", "sport": "basketball", "league": "nba",
                 "home": "Boston Celtics", "away": "Los Angeles Lakers",
                 "starts_at": "2026-12-02T00:30:00Z",
                 "outcomes": [
                   {"market": "winner", "side": "home", "odds": 1.65},
                   {"market": "winner", "side": "away", "odds": 2.30},
                   {"market": "spread", "line": -3.5, "side": "home", "odds": 1.91},
                   {"market": "spread", "line": -3.5, "side": "away", "odds": 1.91},
                   {"market": "total", "line": 224.5, "side": "over", "odds": 1.91},
                   {"market": "total", "line": 224.5, "side": "under", "odds": 1.91}]}]}

  odds   decimal: what one dollar staked pays back, the stake included
  line   spread: the home team's handicap, on both of its sides; total: the
         number; winner: none
  side   home, away, draw (winner only); over, under (total)
  suspended   true when it cannot be bet on just now

Every read is the whole list: an outcome that is no longer in it is deleted.
Links to Kalshi are made by stakelinks.py.
"""

import argparse
import json
import math
from datetime import datetime, timedelta, timezone
from pathlib import Path

from psycopg2.extras import execute_values

import db
import oddspapi
import paths
import settings

SIDES = {"winner": ("home", "away", "draw"), "spread": ("home", "away"), "total": ("over", "under")}
STATUSES = ("auto", "confirmed", "rejected")
STALE_SECONDS = 900             # odds older than this are shown, but not compared
KEEP_DAYS = 7                   # events this long past their start are deleted
NOTE = ("Not checked: Stake's rules on overtime, ties, abandoned and postponed games"
        " may differ from Kalshi's.")


class BadFeed(ValueError):
    pass


def enabled():
    return bool(settings.STAKE_SOURCE)


# ---------------------------------------------------------------------------
# Sources
# ---------------------------------------------------------------------------

def _when(value, what):
    try:
        t = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        raise BadFeed(f"{what}: not a time: {value!r}") from None
    if t.tzinfo is None:
        raise BadFeed(f"{what}: no time zone: {value!r}")
    return t.astimezone(timezone.utc)


def _outcome(o, where):
    if not isinstance(o, dict):
        raise BadFeed(f"{where}: an outcome is not an object")
    market, side = o.get("market"), o.get("side")
    if side not in SIDES.get(market, ()):
        raise BadFeed(f"{where}: no such market and side: {market!r} {side!r}")
    try:
        odds = float(o["odds"])
        line = 0.0 if market == "winner" else float(o["line"])
    except (KeyError, TypeError, ValueError):
        raise BadFeed(f"{where}: {market} {side} needs a number for odds"
                      + ("" if market == "winner" else " and line")) from None
    if not (math.isfinite(odds) and odds > 1 and math.isfinite(line)):
        raise BadFeed(f"{where}: decimal odds are above 1: {o.get('odds')!r}")
    return {"market": market, "line": line, "side": side, "odds": odds,
            "suspended": bool(o.get("suspended"))}


def parse(doc):
    """(read_at, events) from the form above, or BadFeed saying what is wrong."""
    if not isinstance(doc, dict) or not isinstance(doc.get("events"), list):
        raise BadFeed("not a feed: no list of events")
    read_at = _when(doc.get("read_at"), "read_at")
    if read_at > datetime.now(timezone.utc) + timedelta(minutes=5):
        raise BadFeed(f"read_at is in the future: {read_at}")
    events, seen = [], set()
    for e in doc["events"]:
        where = f"event {e.get('id')!r}" if isinstance(e, dict) else "an event"
        if not isinstance(e, dict) or not all(e.get(k) for k in ("id", "sport", "league", "home", "away",
                                                                 "starts_at")):
            raise BadFeed(f"{where}: needs id, sport, league, home, away, starts_at")
        if str(e["id"]) in seen:
            raise BadFeed(f"{where}: listed twice")
        seen.add(str(e["id"]))
        outs = {}
        for o in e.get("outcomes") or []:
            o = _outcome(o, where)
            outs[(o["market"], o["line"], o["side"])] = o
        events.append({"id": str(e["id"]), "sport": str(e["sport"]).lower(), "league": str(e["league"]).lower(),
                       "home": str(e["home"]), "away": str(e["away"]),
                       "starts_at": _when(e["starts_at"], where), "outcomes": list(outs.values())})
    return read_at, events


def read_file(path=None):
    path = Path(path) if path else paths.ROOT / settings.STAKE_FILE
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise BadFeed(f"no such file: {path}") from None
    except ValueError as exc:
        raise BadFeed(f"{path}: not JSON: {exc}") from None
    return parse(doc)


SOURCES = {"file": read_file, "oddspapi": lambda: parse(oddspapi.read())}


def due_in(last):
    """Seconds until the next read is due, `last` being when one was last
    tried (unix seconds, or None). OddsPapi keeps its own, across restarts."""
    if settings.STAKE_SOURCE == "oddspapi":
        return oddspapi.due_in()
    return max(0.0, last + settings.STAKE_POLL_SECONDS - datetime.now(timezone.utc).timestamp()) if last else 0.0


def every():
    """About how long there is between reads, in seconds."""
    return (oddspapi.every() if settings.STAKE_SOURCE == "oddspapi" else None) or settings.STAKE_POLL_SECONDS


def fetch():
    if settings.STAKE_SOURCE not in SOURCES:
        raise BadFeed(f"STAKE_SOURCE={settings.STAKE_SOURCE!r}: there is only {', '.join(SOURCES)}")
    return SOURCES[settings.STAKE_SOURCE]()


# ---------------------------------------------------------------------------
# Storing
# ---------------------------------------------------------------------------

def sync():
    """Read the source once and make the tables match it. Returns
    (read_at, events, outcomes)."""
    read_at, events = fetch()
    outs = [(e["id"], o["market"], o["line"], o["side"], o["odds"], o["suspended"], read_at)
            for e in events for o in e["outcomes"]]
    with db.connection() as conn:
        with conn.cursor() as cur:
            if events:
                execute_values(cur, """
                    INSERT INTO stake_events (event_id, sport, league, home, away, starts_at, last_seen)
                    VALUES %s ON CONFLICT (event_id) DO UPDATE SET
                        sport = EXCLUDED.sport, league = EXCLUDED.league, home = EXCLUDED.home,
                        away = EXCLUDED.away, starts_at = EXCLUDED.starts_at,
                        last_seen = EXCLUDED.last_seen""",
                    [(e["id"], e["sport"], e["league"], e["home"], e["away"], e["starts_at"], read_at)
                     for e in events])
            cur.execute("DELETE FROM stake_outcomes")
            if outs:
                execute_values(cur, "INSERT INTO stake_outcomes (event_id, market, line, side, odds,"
                                    " suspended, read_at) VALUES %s", outs, page_size=1000)
            cur.execute("DELETE FROM stake_events WHERE starts_at < now() - make_interval(days => %s)",
                        (KEEP_DAYS,))
    return read_at, len(events), len(outs)


# ---------------------------------------------------------------------------
# Reading: for the viewer, the API and the checks
# ---------------------------------------------------------------------------

SELECT = """
    SELECT e.event_id, e.sport, e.league, e.home, e.away, e.starts_at,
           o.market, o.line, o.side, o.odds, o.suspended, o.read_at,
           l.kalshi_ticker, l.kalshi_side, l.why, l.status,
           m.title AS k_title, m.raw->>'yes_sub_title' AS k_sub,
           (m.raw->>'yes_bid_dollars')::float AS k_bid, (m.raw->>'yes_ask_dollars')::float AS k_ask,
           (SELECT array_agg(p.condition_id) FROM market_links p
            WHERE p.kalshi_ticker = l.kalshi_ticker AND p.status <> 'rejected') AS poly_ids
    FROM stake_events e JOIN stake_outcomes o USING (event_id)
    LEFT JOIN stake_links l ON (l.event_id, l.market, l.line, l.side)
                             = (o.event_id, o.market, o.line, o.side)
    LEFT JOIN kalshi_markets m ON m.ticker = l.kalshi_ticker AND m.close_time > now()"""


def expected_sides(market, sides):
    """The sides that together cover everything that can happen."""
    if market == "winner":
        return {"home", "away", "draw"} if "draw" in sides else {"home", "away"}
    return set(SIDES[market])


def price(group):
    """Adds to one market's outcomes: implied (1 / odds), margin (what the book
    keeps) and fair (implied with the margin taken out in proportion). No
    margin when a side is missing or suspended."""
    sides = {o["side"] for o in group}
    whole = sides == expected_sides(group[0]["market"], sides) and not any(o["suspended"] for o in group)
    total = sum(1 / o["odds"] for o in group)
    for o in group:
        o["implied"] = round(1 / o["odds"], 4)
        o["margin"] = round(total - 1, 4) if whole else None
        o["fair"] = round(1 / o["odds"] / total, 4) if whole else None


def shape(r, now):
    """One outcome, with the linked Kalshi market in this outcome's terms."""
    o = {"event_id": r["event_id"], "sport": r["sport"], "league": r["league"], "home": r["home"],
         "away": r["away"], "starts_at": r["starts_at"], "market": r["market"], "line": float(r["line"]),
         "side": r["side"], "odds": float(r["odds"]), "suspended": r["suspended"], "read_at": r["read_at"],
         "stale": (now - r["read_at"]).total_seconds() > STALE_SECONDS, "started": r["starts_at"] <= now,
         "kalshi": None, "edge": None}
    if r["kalshi_ticker"] and r["k_title"] is not None:
        bid = r["k_bid"] or None
        ask = r["k_ask"] if r["k_ask"] and r["k_ask"] < 1 else None
        if r["kalshi_side"] == "no":
            bid, ask = (round(1 - ask, 4) if ask else None), (round(1 - bid, 4) if bid else None)
        o["kalshi"] = {"ticker": r["kalshi_ticker"], "side": r["kalshi_side"], "title": r["k_title"],
                       "yes": r["k_sub"], "bid": bid, "ask": ask, "status": r["status"], "why": r["why"],
                       "settles": "unknown", "note": NOTE, "poly_condition_ids": r["poly_ids"] or []}
        # Stake's side plus the opposite on Kalshi (costs 1 - bid): what is
        # left of a dollar, before fees and limits. Stake cannot be sold on.
        if bid and r["status"] != "rejected" and not (o["stale"] or o["started"] or o["suspended"]):
            o["edge"] = round(bid - 1 / o["odds"], 4)
    return o


def outcomes(league=None, q=None, linked=None, status=None, include_started=False):
    where, params = [], []
    if not include_started:
        where.append("e.starts_at > now()")
    if league:
        where.append("e.league = %s")
        params.append(league.lower())
    if q:
        where.append("(e.home ILIKE %s OR e.away ILIKE %s)")
        params += [f"%{q}%"] * 2
    rows = db.query(SELECT + (" WHERE " + " AND ".join(where) if where else "")
                    + " ORDER BY e.starts_at, e.event_id, o.market DESC, o.line, o.side DESC", tuple(params))
    now = datetime.now(timezone.utc)
    out, groups = [], {}
    for r in rows:
        o = shape(r, now)
        out.append(o)
        groups.setdefault((o["event_id"], o["market"], o["line"]), []).append(o)
    for g in groups.values():
        price(g)
    # Filtered only now: the margin needs every side of its market. A rejected
    # link is hidden unless asked for.
    for o in out:
        if o["kalshi"] and o["kalshi"]["status"] not in (status or ("auto", "confirmed")):
            o["kalshi"] = o["edge"] = None
    if status:
        linked = True
    if linked is not None:
        out = [o for o in out if (o["kalshi"] is not None) == linked]
    return out


def review(event_id, market, line, side, status):
    if status not in STATUSES:
        raise ValueError(status)
    db.execute("UPDATE stake_links SET status = %s, reviewed_at = CASE WHEN %s = 'auto' THEN NULL ELSE now() END"
               " WHERE event_id = %s AND market = %s AND line = %s AND side = %s",
               (status, status, str(event_id), str(market), float(line), str(side)))


def summary():
    """For the status page, the API and the daily check."""
    r = db.query("""SELECT (SELECT count(DISTINCT event_id) FROM stake_outcomes JOIN stake_events USING (event_id)
                            WHERE starts_at > now()) AS events,
                           (SELECT count(*) FROM stake_outcomes) AS outcomes,
                           (SELECT count(*) FROM stake_links l
                            JOIN stake_outcomes o USING (event_id, market, line, side)
                            WHERE l.status <> 'rejected') AS linked,
                           (SELECT max(read_at) FROM stake_outcomes) AS read_at""")[0]
    age = (datetime.now(timezone.utc) - r["read_at"]).total_seconds() if r["read_at"] else None
    late = 0 if age is not None and age < 2 * every() + 3600 else 1 if age is not None and age < 6 * every() + 6 * 3600 else 2
    return {"late": late, "every_s": round(every()), "enabled": enabled(), "source": settings.STAKE_SOURCE or None, "events": r["events"],
            "outcomes": r["outcomes"], "linked": r["linked"], "read_at": r["read_at"],
            "age_s": round(age) if age is not None else None}


def main():
    p = argparse.ArgumentParser(description="Stake odds: read-only, off by default.")
    p.add_argument("--check", metavar="FILE")
    p.add_argument("--report", action="store_true")
    args = p.parse_args()
    if args.check:
        try:
            read_at, events = read_file(args.check)
        except BadFeed as exc:
            raise SystemExit(f"not usable: {exc}")
        print(f"usable: read at {read_at:%Y-%m-%d %H:%M} UTC, {len(events):,} events,"
              f" {sum(len(e['outcomes']) for e in events):,} outcomes")
    elif args.report:
        print(json.dumps(summary(), default=str, indent=1))
    else:
        p.print_help()


if __name__ == "__main__":
    main()
