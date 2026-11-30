"""Stake's odds through OddsPapi (api.oddspapi.io, v4): one of stake.py's sources.

    python oddspapi.py               # is the key good, what is left, what a read costs
                                     # (uses no requests)

Written from its docs (oddspapi.io/en/docs) on 30 Nov 2026. What shapes it:

  - every call counts against a monthly allowance (250 on the free plan),
    failed ones too; only /account is free. So it is asked first, and reads
    are spaced to make what is left last until the allowance resets, keeping
    RESERVE back. What a restart must not forget (when the next read is due,
    the lists below) is in data/state/oddspapi.json.
  - /odds-by-tournaments answers for five leagues and one bookmaker at once:
    two calls a read while Kalshi has six or more of LEAGUES, one up to five.
  - it names teams, markets and outcomes by number: /markets and /participants
    are read once and kept LIST_DAYS.
  - a price is live only if the bookmaker, the market and the price all are.
  - a handicap is stated for participant 1, the home team, as in stake.py.

The key is ODDSPAPI_KEY in .env. It can only be sent in the address, so no
address is ever logged or put into an error. Requests only ever go through
ODDSPAPI_PROXY (else VPN_PROXY, else POLY_WS_PROXY), where the name is looked
up too: no proxy, no request.
"""

import json
import math
import os
import time
from datetime import datetime, timezone
from urllib.parse import urlsplit

import requests

import db
import paths
import settings

STATE = paths.state("oddspapi.json")
BOOKMAKER = "stake"
PER_CALL = 5                    # leagues in one /odds-by-tournaments
PAUSE = 1.2                     # between calls to one endpoint (it asks for 1 s)
RESERVE = 0.10                  # of the allowance, never planned for
LIST_DAYS = 30
NEW_TEAMS_DAYS = 7              # an unknown team re-reads its sport's list at most this often
FREE_RETRY_SECONDS = 300        # after a failure before any counted request
RETRY_SECONDS = 3600            # after a failed read: it may have cost requests
TRIES = 4                       # of a connection that never got through (costs nothing)
SOCCER = 10
# league: (sport, tournament), as its site lists them; Kalshi's name is stakelinks'.
LEAGUES = {"nba": (11, 132), "nfl": (14, 31), "nhl": (15, 234), "ncaab": (11, 648), "ncaaf": (14, 27653),
           "epl": (10, 17), "mlb": (13, 109), "wnba": (11, 486)}
KALSHI = {"nba": "KXNBAGAME", "nfl": "KXNFLGAME", "nhl": "KXNHLGAME", "ncaab": "KXNCAAMBGAME",
          "ncaaf": "KXNCAAFGAME", "epl": "KXEPLGAME", "mlb": "KXMLBGAME", "wnba": "KXWNBAGAME"}


class Failed(Exception):
    """What went wrong, without the address (it holds the key)."""


# ---------------------------------------------------------------------------
# State and requests
# ---------------------------------------------------------------------------

def _load():
    try:
        return json.loads(STATE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def _save(state):
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state), encoding="utf-8")
    os.replace(tmp, STATE)


def get(path, **params):
    """One call. Raises Failed; a 404 is None (it means "nothing there")."""
    if not settings.ODDSPAPI_KEY:
        raise Failed("no ODDSPAPI_KEY in .env")
    proxy = settings.ODDSPAPI_PROXY
    local = urlsplit(settings.ODDSPAPI_URL).hostname == "127.0.0.1"         # the tests' own server
    if not local and not proxy.startswith("socks5h://"):        # socks5 without h looks names up here
        raise Failed("no socks5h:// proxy is set, and it does not connect without one")
    proxies = None if local else {"https": proxy, "http": proxy}
    for attempt in range(TRIES):
        try:
            with requests.Session() as s:
                s.trust_env = False
                r = s.get(f"{settings.ODDSPAPI_URL}/v4/{path}", params={**params, "apiKey": settings.ODDSPAPI_KEY},
                          headers={"User-Agent": "odds-reader/1.0"}, proxies=proxies, timeout=(15, 60),
                          allow_redirects=False)
            break
        except (requests.ConnectTimeout, requests.ConnectionError) as exc:
            # Mostly never reached it; one that was cut off midway may count.
            if attempt == TRIES - 1:
                raise Failed(f"{path}: cannot connect ({type(exc).__name__})") from None
            time.sleep(2 * (attempt + 1))
        except requests.RequestException as exc:
            raise Failed(f"{path}: {type(exc).__name__}") from None
    if r.status_code == 404:
        return None
    try:
        doc = r.json()
    except ValueError:
        doc = None
    if r.status_code != 200 or doc is None:
        error = doc.get("error") if isinstance(doc, dict) else None
        error = error if isinstance(error, dict) else {}
        text = f"{path}: {r.status_code} {error.get('code') or ''} {error.get('message') or ''}".strip()
        raise Failed(text.replace(settings.ODDSPAPI_KEY, "<key>")[:200])
    return doc


# ---------------------------------------------------------------------------
# The plan, and how often it allows a read
# ---------------------------------------------------------------------------

def _time(text):
    t = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def account(now=None):
    """{"limit", "used", "resets", "sports"}: the active subscription."""
    now = now or datetime.now(timezone.utc)
    doc = get("account") or {}
    subs = doc.get("subscriptions") or []
    live = [s for s in subs if s.get("is_active")]
    chosen = [s for s in live if s.get("subscription_id") == doc.get("current_subscription_id")] or live
    if not chosen:
        raise Failed("account: no active subscription")
    s = chosen[0]
    books = s.get("bookmakers") or {}
    if books and BOOKMAKER not in books:
        raise Failed(f"account: the plan does not include {BOOKMAKER}")
    # The free allowance resets on the 1st; a paid one when it renews.
    first = datetime(now.year + now.month // 12, now.month % 12 + 1, 1, tzinfo=timezone.utc)
    until = _time(s["valid_until"]) if s.get("valid_until") else None
    return {"limit": int(s.get("request_limit") or 0), "used": int(s.get("request_count") or 0),
            "resets": until if until and until > now else first, "sports": s.get("sport_ids") or []}


def spacing(plan, calls, now=None):
    """Seconds between reads of `calls` calls that make what is left last, or
    None when not even one more fits."""
    now = now or datetime.now(timezone.utc)
    usable = plan["limit"] - plan["used"] - max(5, math.ceil(plan["limit"] * RESERVE))
    if usable < calls:
        return None
    left = max(60.0, (plan["resets"] - now).total_seconds())
    return max(settings.STAKE_POLL_SECONDS, left / (usable // calls))


def due_in():
    return max(0.0, _load().get("next_at", 0) - time.time())


def every():
    """Seconds between reads, as last worked out (None: not yet)."""
    return _load().get("every")


def usage():
    """For the viewer: {"used", "limit", "next_at"} as of the last read."""
    s = _load()
    return {k: s.get(k) for k in ("used", "limit", "next_at")} if s.get("limit") else None


def wanted(sports=()):
    """The leagues to ask for: those Kalshi has games in now (nothing else can
    be linked), in LEAGUES' order, inside STAKE_LEAGUES and the plan."""
    rows = db.query("""SELECT DISTINCT e.series_ticker AS s FROM kalshi_events e
                       JOIN kalshi_markets m USING (event_ticker)
                       WHERE e.series_ticker = ANY(%s) AND m.close_time > now()""", (list(KALSHI.values()),))
    on = {r["s"] for r in rows}
    return [lg for lg, (sport, _) in LEAGUES.items()
            if KALSHI[lg] in on and (not settings.STAKE_LEAGUES or lg in settings.STAKE_LEAGUES)
            and (not sports or sport in sports)]


# ---------------------------------------------------------------------------
# Its lists: markets and teams
# ---------------------------------------------------------------------------

NAMES = {"winner": ({"1": "home", "2": "away"}, {"1": "home", "X": "draw", "2": "away"}),
         "spread": ({"1": "home", "2": "away"},), "total": ({"Over": "over", "Under": "under"},)}


def kind(m):
    """"winner", "spread", "total" or None. Full games only: soccer's are 90
    minutes, every other sport's include overtime."""
    if m.get("playerProp"):
        return None
    if m.get("sportId") == SOCCER:
        types, period = {"1x2": "winner", "spreads": "spread", "totals": "total"}, "fulltime"
    else:
        types, period = {"moneyline": "winner", "spreads": "spread", "totals": "total"}, "result"
    return types.get(m.get("marketType")) if m.get("period") == period else None


def market_map(rows):
    """{marketId: [kind, line, {outcomeId: side}]} for the ones used here."""
    out = {}
    for m in rows:
        k = kind(m)
        if not k:
            continue
        names = {o["outcomeName"]: str(o["outcomeId"]) for o in m.get("outcomes") or []}
        for sides in NAMES[k]:          # its names must be exactly these
            if set(names) == set(sides):
                out[str(m["marketId"])] = [k, float(m.get("handicap") or 0), {names[n]: s for n, s in sides.items()}]
    return out


def _old(at, days):
    return time.time() - (at or 0) > days * 86400


def missing(state, sports):
    """The list calls a read needs first."""
    todo = ["markets"] if not state.get("markets") or _old(state.get("markets_at"), LIST_DAYS) else []
    return todo + [s for s in sorted(sports) if _old(state.get("teams_at", {}).get(str(s)), LIST_DAYS)]


def _fetch_list(state, what):
    if what == "markets":
        doc = get("markets", language="en")
        if not isinstance(doc, list) or not market_map(doc):
            raise Failed("markets: not the list its docs describe")
        state["markets"], state["markets_at"] = market_map(doc), time.time()
    else:
        doc = get("participants", sportId=what, language="en")
        if not isinstance(doc, dict) or not doc:
            raise Failed("participants: not the list its docs describe")
        state.setdefault("teams", {})[str(what)] = doc
        state.setdefault("teams_at", {})[str(what)] = time.time()
    _save(state)                # kept even if the read after it fails


# ---------------------------------------------------------------------------
# A read
# ---------------------------------------------------------------------------

def outcomes(book, markets):
    """One fixture's Stake prices, in stake.py's form."""
    out = []
    book_on = book.get("bookmakerIsActive") is True and not book.get("suspended")
    for mid, m in (book.get("markets") or {}).items():
        if str(mid) not in markets:
            continue
        k, line, sides = markets[str(mid)]
        for oid, o in (m.get("outcomes") or {}).items():
            p = (o.get("players") or {}).get("0")
            side = sides.get(str(oid))
            try:
                price = float(p["price"])
            except (KeyError, TypeError, ValueError):
                continue
            if side is None or not (math.isfinite(price) and price > 1):
                continue
            on = book_on and m.get("marketActive") is True and p.get("active") is True
            out.append({"market": k, "line": line, "side": side, "odds": price, "suspended": not on})
    return out


def events(fixtures, markets, teams, now):
    """(events in stake.py's form, sports with a team it has no name for)."""
    league = {t: lg for lg, (_, t) in LEAGUES.items()}
    out, unknown, seen = [], set(), set()
    for f in fixtures:
        book = (f.get("bookmakerOdds") or {}).get(BOOKMAKER)
        lg = league.get(f.get("tournamentId"))
        if not book or not lg or f.get("statusId") in (1, 2, 3) or f.get("fixtureId") in seen:
            continue                    # (its status is missing on some games yet to start)
        starts = _time(f["startTime"])
        offered = outcomes(book, markets)
        if starts <= now or not offered:
            continue
        sport = LEAGUES[lg][0]
        names = [teams.get(str(sport), {}).get(str(f.get(p))) for p in ("participant1Id", "participant2Id")]
        if not all(names):
            unknown.add(sport)
            continue
        seen.add(f["fixtureId"])
        out.append({"id": str(f["fixtureId"]), "sport": str(sport), "league": lg, "home": names[0], "away": names[1],
                    "starts_at": starts.isoformat(), "outcomes": offered})
    return out, unknown


def read():
    """The whole feed as stake.parse takes it. Whatever happens, the state
    says when the next try is due."""
    state = _load()
    state["next_at"] = time.time() + FREE_RETRY_SECONDS
    _save(state)
    now = datetime.now(timezone.utc)
    plan = account(now)
    leagues = wanted(plan["sports"])
    if not leagues:
        raise Failed("Kalshi has no games open in the leagues asked for")
    sports = {LEAGUES[lg][0] for lg in leagues}
    lists = missing(state, sports)
    calls = math.ceil(len(leagues) / PER_CALL)
    state.update(used=plan["used"], limit=plan["limit"])
    if spacing(plan, calls + len(lists), now) is None:
        state["next_at"] = plan["resets"].timestamp() + 60
        _save(state)
        raise Failed(f"{plan['used']} of {plan['limit']} requests used: nothing more until"
                     f" {plan['resets']:%d %b %H:%M} UTC")
    state["next_at"] = time.time() + RETRY_SECONDS      # from here on a failure may have cost
    _save(state)
    for i, what in enumerate(lists):
        time.sleep(PAUSE if i else 0)
        _fetch_list(state, what)
    read_at, fixtures = datetime.now(timezone.utc), []
    for i in range(calls):
        time.sleep(PAUSE if i else 0)
        ids = [str(LEAGUES[lg][1]) for lg in leagues[i * PER_CALL:(i + 1) * PER_CALL]]
        doc = get("odds-by-tournaments", tournamentIds=",".join(ids), bookmaker=BOOKMAKER, language="en")
        doc = [] if doc is None else [doc] if isinstance(doc, dict) else doc
        if not isinstance(doc, list) or not all(isinstance(f, dict) for f in doc):
            raise Failed("odds-by-tournaments: not the list its docs describe")
        fixtures += doc
    spent = len(lists) + calls
    found, unknown = events(fixtures, state["markets"], state["teams"], now)
    for sport in sorted(unknown):
        if _old(state["teams_at"].get(str(sport)), NEW_TEAMS_DAYS):
            time.sleep(PAUSE)
            _fetch_list(state, sport)
            spent += 1
            found, _ = events(fixtures, state["markets"], state["teams"], now)
    plan["used"] += spent
    gap = spacing(plan, calls, now)
    state.update(used=plan["used"], every=gap,
                 next_at=time.time() + gap if gap else plan["resets"].timestamp() + 60)
    _save(state)
    return {"read_at": read_at.isoformat(), "events": found}


def main():
    try:
        plan = account()
    except Failed as exc:
        raise SystemExit(f"not working: {exc}")
    leagues = wanted(plan["sports"])
    calls = math.ceil(len(leagues) / PER_CALL)
    lists = missing(_load(), {LEAGUES[lg][0] for lg in leagues})
    gap = spacing(plan, max(1, calls))
    print(f"the key works: {plan['used']} of {plan['limit']} requests used, resets {plan['resets']:%d %b %H:%M} UTC")
    print(f"leagues Kalshi has open: {', '.join(leagues) or 'none'}; {calls} requests a read,"
          f" {len(lists)} more the first time")
    print(f"a read about every {gap / 3600:.1f} hours" if gap else "not enough left for a read before the reset")


if __name__ == "__main__":
    main()
