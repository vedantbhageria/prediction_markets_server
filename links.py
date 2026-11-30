"""The same market on both venues: which Polymarket market (and which of its
outcomes) pays exactly when a Kalshi market's YES pays.

    python links.py            # one linking pass, then a summary
    python links.py --report   # what market_links holds

Each link in market_links says

    kalshi_ticker, condition_id
    poly_index    the Polymarket outcome (0 or 1) that pays exactly when
                  Kalshi's YES pays: 0 is "the same market", 1 "the exact
                  opposite" for a Yes/No market (for a two-team market it is
                  simply that team's outcome)
    relation      same | opposite, from poly_index and the outcome names
    settles       same     both settle on the same fact
                  differs  the same question settled from different sources
                           (crypto: CF Benchmarks' index against Binance's
                           candle) -- usually equal, not always; `note` says how
                  unknown  not checked (the general matcher)
    method        sports | crypto | fed | events | general
    confidence    1.0 for a structured match, less for the general one
    status        auto | confirmed | rejected -- a person's review, which no
                  later pass changes

Matchers, strongest first:

  sports   games by league, date and teams: Polymarket's slug
           (league-teamA-teamB-date[-...]) against Kalshi's event ticker
           (KX<LEAGUE>GAME-<date><codes>). Leagues are paired by the venues'
           own codes; teams by code where the venues share them, else by
           name ("Wright St." / "Wright State Raiders"). Full-game winner
           (with the draw), spreads and totals, at the same line.
           Tennis (and nothing else) by its two players' full names, as the
           venues share no codes for them: singles matches, same day or two.
  crypto   "above" strikes of one coin at the same moment and the same level
           (Kalshi's 61,999.99 is "62,000 or above"). "Reach X by" markets
           are never paired: see K_TOUCH.
  fed      a Fed decision at the same meeting by the same move.
  events   people or parties both venues list under one question, for the
           event pairs in EVENTS, whose rules were read by hand.
  general  everything else: nearest question wordings (embeddings), then
           relate.py's rules and a word-by-word check of what is asked
           (see scan.search_pairs) -- which is why it says "unknown" for
           how it settles and carries a lower confidence.

A link is kept until either market closes; one the matchers stop finding is
dropped after a day unless a person reviewed it. Rejected links are never
offered again.
"""

import argparse
import json
import logging
import re
import time
import unicodedata
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

from psycopg2.extras import execute_values

import db
import store

log = logging.getLogger("links")
ET = ZoneInfo("America/New_York")
GENERAL_EVERY = 3600            # the general matcher (slow) runs at most this often
_general_at = 0.0
_general_cache = []


# ---------------------------------------------------------------------------
# Names
# ---------------------------------------------------------------------------

DROP = {"fc", "afc", "cf", "sc", "ac", "club", "de", "the", "cd", "sk", "fk", "bk", "if", "ud",
        "rcd", "ssc", "as", "sv", "vfb", "vfl", "tsg", "us", "and", "&"}
EXPAND = {"st": "state", "intl": "international", "utd": "united", "mt": "mount", "n": "north",
          "s": "south", "e": "east", "w": "west"}


def name_words(text):
    t = unicodedata.normalize("NFKD", text or "").encode("ascii", "ignore").decode().lower()
    t = re.sub(r"[^a-z0-9 ]+", " ", t)
    out = []
    for w in t.split():
        w = EXPAND.get(w, w)
        if w not in DROP:
            out.append(w)
    return out


def names_match(a, b):
    """One name is a run of the other's words, each word possibly cut short
    ("Los Angeles L" / "Los Angeles Lakers", "Wright St." / "Wright State
    Raiders", "Brentford" / "Brentford FC")."""
    wa, wb = name_words(a), name_words(b)
    if not wa or not wb:
        return False
    short, long_ = (wa, wb) if len(wa) <= len(wb) else (wb, wa)
    # From the first word only: "Virginia" is not "West Virginia".
    if all(long_[j].startswith(s) if j == len(short) - 1 or len(s) <= 2 else long_[j] == s
           for j, s in enumerate(short)):
        # A single short word ("LA") is too weak on its own.
        return len(short) > 1 or len(short[0]) >= 4
    return False


# ---------------------------------------------------------------------------
# Sports
# ---------------------------------------------------------------------------

K_SERIES = re.compile(r"^KX(?P<lg>[A-Z0-9]+?)(?P<kind>GAME|SPREAD|TOTAL|MATCH)$")
K_PART = re.compile(r"(1H|2H|1Q|2Q|3Q|4Q|TEAMTOTAL|BOWL|FIRST|1P|2P|3P|EXTRA|SET|MAP)")
K_EVENT = re.compile(r"^[A-Z0-9]+-(?P<y>\d{2})(?P<m>[A-Z]{3})(?P<d>\d{2})(?P<hm>\d{4})?(?P<codes>[A-Z0-9]+)$")
P_SLUG = re.compile(r"^(?P<lg>[a-z0-9]+)-(?P<a>[a-z0-9]+)-(?P<b>[a-z0-9]+)-(?P<date>\d{4}-\d{2}-\d{2})(?:-(?P<rest>.+))?$")
P_PART = re.compile(r"(^|-)(1h|2h|half|first|q[1-4]|[1-4]q|team|exact|corner|card|btts|both)")
MONTHS = {m: i for i, m in enumerate(["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP",
                                      "OCT", "NOV", "DEC"], 1)}
# Leagues whose pairing the codes alone cannot tell apart (men's and women's
# college basketball share team codes and dates): fixed here, the rest learnt.
SEED_LEAGUES = {"NCAAMB": "cbb", "NCAAWB": "cwbb", "NCAAF": "cfb", "NBA": "nba", "WNBA": "wnba",
                "NFL": "nfl", "NHL": "nhl", "MLB": "mlb", "EPL": "epl"}
CODE_LEAGUES = {"NBA", "NFL", "NHL", "MLB", "WNBA", "MLS"}
GAME_SQL_K = """
    SELECT m.ticker, m.event_ticker, e.series_ticker, m.raw->>'yes_sub_title' AS sub,
           (m.raw->>'floor_strike')::float AS strike, m.title
    FROM kalshi_markets m JOIN kalshi_events e USING (event_ticker)
    WHERE m.close_time > now() AND e.series_ticker ~ '^KX[A-Z0-9]+(GAME|SPREAD|TOTAL|MATCH)$'"""
GAME_SQL_P = """
    SELECT condition_id, question, raw->>'slug' AS slug, raw->>'sportsMarketType' AS kind,
           raw->>'outcomes' AS outcomes, (raw->>'line')::float AS line
    FROM poly_markets
    WHERE closed IS NOT TRUE AND raw->>'sportsMarketType' IN ('moneyline', 'spreads', 'totals')"""
WIN = re.compile(r"^Will (?P<team>.+?) win(?: on \d{4}-\d{2}-\d{2})?\?$", re.I)
SPREAD_Q = re.compile(r"^Spread:\s*(?P<team>.+?)\s*\((?P<line>[-+]?\d+(?:\.\d+)?)\)", re.I)


def _kalshi_games():
    """{(league, date, codes): {"kind": {...markets}, "teams": {code: name}}}"""
    games = defaultdict(lambda: {"GAME": [], "SPREAD": [], "TOTAL": [], "teams": {}})
    for r in db.query(GAME_SQL_K):
        s = K_SERIES.match(r["series_ticker"])
        if not s or K_PART.search(s.group("lg")):
            continue
        e = K_EVENT.match(r["event_ticker"])
        if not e or e.group("m") not in MONTHS:
            continue
        try:
            d = date(2000 + int(e.group("y")), MONTHS[e.group("m")], int(e.group("d")))
        except ValueError:
            continue
        kind = "GAME" if s.group("kind") in ("GAME", "MATCH") else s.group("kind")
        g = games[(s.group("lg"), d, e.group("codes"))]
        g[kind].append(r)
        if kind == "GAME":
            code = r["ticker"].rsplit("-", 1)[1]
            if code != "TIE" and r["sub"]:
                g["teams"][code] = r["sub"]
    return games


def _poly_games():
    """{(league, a, b, date): {"markets": [...], "names": [name a, name b] or None}}"""
    games = defaultdict(lambda: {"markets": [], "names": [None, None]})
    for r in db.query(GAME_SQL_P):
        s = P_SLUG.match(r["slug"] or "")
        if not s:
            continue
        rest = s.group("rest") or ""
        if rest and P_PART.search(rest):
            continue
        try:
            d = date.fromisoformat(s.group("date"))
        except ValueError:
            continue
        key = (s.group("lg"), s.group("a"), s.group("b"), d)
        g = games[key]
        try:
            r["outcomes"] = json.loads(r["outcomes"] or "[]")
        except ValueError:
            continue
        r["rest"] = rest
        g["markets"].append(r)
        if r["kind"] == "moneyline":
            if len(r["outcomes"]) == 2 and r["outcomes"] != ["Yes", "No"] and not rest:
                g["names"] = list(r["outcomes"])
            elif rest in (s.group("a"), s.group("b")):
                m = WIN.match(r["question"] or "")
                if m:
                    g["names"][0 if rest == s.group("a") else 1] = m.group("team")
    return games


def _team_index(code, name, pkey, pgame):
    """Which Polymarket team (0 = a, 1 = b) a Kalshi team is, or None."""
    _, a, b, _ = pkey
    if code.lower() == a:
        return 0
    if code.lower() == b:
        return 1
    return name_index(name, pgame["names"])


def name_index(name, names):
    """Which of two names this one is, or None: the same words first ("Texas
    A&M" is "Texas A&M", not "Texas"), then the one it is short for."""
    if not name:
        return None
    same = [i for i, n in enumerate(names) if n and name_words(n) == name_words(name)]
    if len(same) == 1:
        return same[0]
    hits = [i for i, n in enumerate(names) if n and names_match(name, n)]
    return hits[0] if len(hits) == 1 else None


def _learn_leagues(kgames, by_date):
    """Kalshi league -> Polymarket league, from games whose codes agree
    exactly on both venues (on the same day, give or take one)."""
    votes = defaultdict(Counter)
    for (klg, d, codes), g in kgames.items():
        for dd in (d, d - timedelta(days=1), d + timedelta(days=1)):
            for pkey in by_date.get(dd, ()):
                plg, a, b, _ = pkey
                if codes in ((a + b).upper(), (b + a).upper()):
                    votes[klg][plg] += 1
    out = dict(SEED_LEAGUES)
    for klg, c in votes.items():
        if klg in out:
            continue
        (plg, n), *rest = c.most_common(2) + [(None, 0)]
        if n >= 2 and n >= 3 * rest[0][1]:
            out[klg] = plg
    return out


def match_sports():
    kgames, pgames = _kalshi_games(), _poly_games()
    by_date = defaultdict(list)
    for pkey in pgames:
        by_date[pkey[3]].append(pkey)
    leagues = _learn_leagues(kgames, by_date)
    links = []
    for (klg, d, codes), kg in kgames.items():
        plg = leagues.get(klg)
        if not plg or len(kg["teams"]) < 2:
            continue
        found, half = [], []
        for dd in (d, d - timedelta(days=1), d + timedelta(days=1)):
            for pkey in by_date.get(dd, ()):
                if pkey[0] != plg:
                    continue
                idx = {c: _team_index(c, n, pkey, pgames[pkey]) for c, n in kg["teams"].items()}
                got = sorted(i for i in idx.values() if i is not None)
                if got == [0, 1] and not _names_contradict(kg, pgames[pkey], idx, klg):
                    found.append((pkey, idx))
                elif len(got) == 1:
                    half.append((pkey, idx))
        # Only a team recognised by its exact code counts here: a name can
        # be near enough to a different team's.
        # And only where codes are a league standard (US leagues), or the
        # names agree too: elsewhere three letters can be two clubs ("BRA" is
        # Braga on Kalshi, SK Brann on Polymarket).
        half = [(pk, ix) for pk, ix in half
                if any(i is not None and c.lower() == (pk[1], pk[2])[i]
                       and (klg in CODE_LEAGUES or (pgames[pk]["names"][i]
                                                    and names_match(kg["teams"][c], pgames[pk]["names"][i])))
                       for c, i in ix.items())]
        if not found and len(half) == 1 and len(kg["teams"]) == 2:
            # One team recognised ("CGY" is "cal" on Polymarket, and "Calgary"
            # is "Flames"): a team plays one game a day in its league, so the
            # other team is that game's other side.
            pkey, idx = half[0]
            known = next(i for i in idx.values() if i is not None)
            idx = {c: (i if i is not None else 1 - known) for c, i in idx.items()}
            found = [(pkey, idx)]
        if len(found) != 1:
            continue                    # none, or ambiguous: leave it to a person
        pkey, idx = found[0]
        links += _game_links(kg, pkey, pgames[pkey], idx)
    return links


TENNIS_K = """
    SELECT m.ticker, m.event_ticker, m.raw->>'yes_sub_title' AS sub, m.raw->>'rules_secondary' AS rules
    FROM kalshi_markets m JOIN kalshi_events e USING (event_ticker) JOIN kalshi_series s USING (series_ticker)
    WHERE m.close_time > now() AND 'Tennis' = ANY(s.tags) AND s.series_ticker ~ 'MATCH$'"""
TENNIS_P = """
    SELECT p.condition_id, p.raw->>'slug' AS slug, p.raw->>'outcomes' AS outcomes, p.raw->>'gameStartTime' AS start,
           p.raw->>'description' AS rules
    FROM poly_markets p JOIN poly_events e USING (event_id)
    WHERE p.closed IS NOT TRUE AND p.raw->>'sportsMarketType' = 'moneyline'
      AND EXISTS (SELECT 1 FROM unnest(e.tags) t WHERE lower(t) = 'tennis')
      AND NOT EXISTS (SELECT 1 FROM unnest(e.tags) t WHERE lower(t) = 'table-tennis')"""
TENNIS_NOTE = ("Alike once the match is finished. One never played (walkover, cancelled): Kalshi pays a fair price,"
               " Polymarket 50-50. Kalshi's rules do not say what a retirement does; Polymarket pays the player who advances.")
TENNIS_UNREAD = "Alike once the match is finished; the rules for one cut short or never played have not been read."
SLUG_DAY = re.compile(r"(\d{4})-(\d{2})-(\d{2})(?:$|-)")


def _player(name):
    return frozenset(name_words(name)) if name and "/" not in name else frozenset()


def _same_player(a, b):
    """The same words in any order, or one name with more of them than the
    other ("Alessio Vasquez" / "Alessio Vasquez Gehrke"): two shared at least."""
    return len(a & b) >= 2 and (a <= b or b <= a)


def tennis_settles(k, p):
    """(settles, note) from the two markets' own words. Read 30 Nov 2026: ITF
    matches say the same on both (never played: half each; a player who stops
    after it began loses); Kalshi's ATP and WTA ones pay "a fair price" instead."""
    k, p = (k or "").lower(), (p or "").lower()
    half = "50-50" in p and "walkover" in p and "retirement" in p
    if half and "resolve to $0.50" in k and "withdraws or forfeits after a match has started" in k:
        return "same", None
    return "differs", TENNIS_NOTE if half and "fair price" in k else TENNIS_UNREAD


def _said(k, p, why):
    settles, note = tennis_settles(k["rules"], p["rules"])
    return settles, why, note


def match_tennis():
    matches = defaultdict(dict)
    for r in db.query(TENNIS_K):
        matches[r["event_ticker"]][r["ticker"]] = r
    games = []
    for p in db.query(TENNIS_P):
        try:
            names = json.loads(p["outcomes"] or "[]")
            day = SLUG_DAY.search(p["slug"] or "")
            day = date(*map(int, day.groups())) if day else date.fromisoformat((p["start"] or "")[:10])
        except ValueError:
            continue
        who = [_player(n) for n in names]
        if len(who) == 2 and all(len(w) >= 2 for w in who):
            games.append((p, names, who, day))
    found, used = [], Counter()
    for event, ks in matches.items():
        e = K_EVENT.match(event)
        ks = list(ks.values())
        if not e or e.group("m") not in MONTHS or len(ks) != 2:
            continue
        d = date(2000 + int(e.group("y")), MONTHS[e.group("m")], int(e.group("d")))
        mine = [_player(k["sub"]) for k in ks]
        hits = []
        for p, names, who, day in games:
            if abs((day - d).days) > 2:
                continue
            ways = [(i, 1 - i) for i in (0, 1) if _same_player(mine[0], who[i]) and _same_player(mine[1], who[1 - i])]
            if len(ways) == 1:
                hits.append((p, names, ways[0], all(mine[j] == who[ways[0][j]] for j in (0, 1))))
        exact = [h for h in hits if h[3]]
        hits = exact or hits
        if len(hits) == 1:                  # none, or more than one: left alone
            found.append((ks, hits[0]))
            used[hits[0][0]["condition_id"]] += 1
    return [_link(k, p, way[j], "sports", 1.0 if exact else 0.9, *_said(k, p, f"tennis {names[0]} v {names[1]}: {names[way[j]]} wins"))
            for ks, (p, names, way, exact) in found if used[p["condition_id"]] == 1
            for j, k in enumerate(ks)]


def _names_contradict(kg, pg, idx, klg):
    """Codes said these are the teams; outside the US leagues, a pair of
    names that plainly differ ("Braga" / "SK Brann") says otherwise."""
    if klg in CODE_LEAGUES:
        return False
    for c, i in idx.items():
        k, p = kg["teams"].get(c), pg["names"][i] if i is not None else None
        if k and p and not (names_match(k, p) or set(name_words(k)) & set(name_words(p))):
            return True
    return False


def _game_links(kg, pkey, pg, idx):
    out = []
    _, a, b, _ = pkey
    why = f"{pkey[0]} {a}-{b} {pkey[3]}"
    for k in kg["GAME"]:
        code = k["ticker"].rsplit("-", 1)[1]
        for p in pg["markets"]:
            if p["kind"] != "moneyline":
                continue
            o = p["outcomes"]
            if code == "TIE":
                if p["rest"] == "draw" and o == ["Yes", "No"]:
                    out.append(_link(k, p, 0, "sports", 1.0, "same", why + ": draw"))
                continue
            i = idx.get(code)
            if i is None:
                continue
            if len(o) == 2 and o != ["Yes", "No"] and not p["rest"]:
                # Two-way game: the team's own outcome. A three-way game (one
                # with a Kalshi tie market) is not two-way on Polymarket.
                if not any(x["ticker"].endswith("-TIE") for x in kg["GAME"]):
                    out.append(_link(k, p, i, "sports", 1.0, "same", why + f": {o[i]} wins"))
            elif o == ["Yes", "No"] and p["rest"] == (a, b)[i]:
                out.append(_link(k, p, 0, "sports", 1.0, "same", why + f": {kg['teams'][code]} wins"))
    for k in kg["SPREAD"]:
        code = re.sub(r"\d+$", "", k["ticker"].rsplit("-", 1)[1])
        i = idx.get(code)
        if i is None or k["strike"] is None:
            continue
        for p in pg["markets"]:
            if p["kind"] != "spreads" or p["line"] is None or abs(abs(p["line"]) - k["strike"]) > 1e-6:
                continue
            m = SPREAD_Q.match(p["question"] or "")
            if not m or float(m.group("line")) >= 0:
                continue
            fav = p["outcomes"].index(m.group("team")) if m.group("team") in p["outcomes"] else None
            if fav is None:
                continue
            # "Spread: X (-5.5)": X's outcome pays when X wins by more than 5.5.
            fav_team = name_index(m.group("team"), pg["names"])
            if fav_team == i:
                out.append(_link(k, p, fav, "sports", 1.0, "same", why + f": {m.group('team')} by over {k['strike']}"))
    for k in kg["TOTAL"]:
        if k["strike"] is None or "over" not in (k["sub"] or k["title"] or "").lower():
            continue
        for p in pg["markets"]:
            if (p["kind"] == "totals" and p["line"] is not None and abs(p["line"] - k["strike"]) < 1e-6
                    and p["outcomes"] == ["Over", "Under"]):
                out.append(_link(k, p, 0, "sports", 1.0, "same", why + f": over {k['strike']}"))
    return out


# ---------------------------------------------------------------------------
# Crypto: "above" strikes at one moment
# ---------------------------------------------------------------------------

ASSETS = {"BTC": "bitcoin", "ETH": "ethereum", "SOL": "solana", "XRP": "xrp", "DOGE": "dogecoin",
          "BNB": "bnb", "HYPE": "hyperliquid"}
K_MOMENT_SERIES = re.compile(r"^KX(?P<a>BTC|ETH|SOL|XRP|DOGE|BNB|HYPE)(?:D|EVENT)$")
K_RULE_TIME = re.compile(r"(?:at|before) (\d{1,2})(?::(\d{2}))? ?(AM|PM) E[DS]T on"
                         r" ([A-Z][a-z]{2})[a-z]* (\d{1,2}), (\d{4})", re.I)
_P_ASSET = r"(?P<asset>Bitcoin|Ethereum|Solana|XRP|Dogecoin|BNB|Hyperliquid)"
_P_LEVEL = r"\$?(?P<n>[\d,]+(?:\.\d+)?)"
_P_DAY = r"(?P<mon>[A-Za-z]+) (?P<d>\d{1,2})"
# "Bitcoin above 62,400 on November 30, 12AM ET?": the hour that ends then.
P_HOURLY = re.compile(rf"^{_P_ASSET} above {_P_LEVEL} on {_P_DAY},?"
                      r" (?P<h>\d{1,2})(?::(?P<mi>\d{2}))? ?(?P<ap>AM|PM) ET\??$", re.I)
# "Will the price of Bitcoin be above $54,000 on November 30?": noon ET.
P_DAILY = re.compile(rf"^Will the price of {_P_ASSET} be above {_P_LEVEL} on {_P_DAY}\??$", re.I)
CRYPTO_NOTE = ("Kalshi settles on CF Benchmarks' real-time index (a 60-second average);"
               " Polymarket on one Binance USDT candle's close. Usually equal, not always.")
# Not the same market, however alike they read: Kalshi's "ever above / below"
# markets settle on a trimmed mean since the market opened, Polymarket's
# "reach" / "dip to" on any one-minute high or low.
K_TOUCH = re.compile(r"^KX[A-Z]+(MAX|MIN)(MON|M|Y|\d+)?-")


def _et(y, mon, d, h, mi, ap):
    h = int(h) % 12 + (12 if ap.upper() == "PM" else 0)
    return datetime(int(y), mon, int(d), h, int(mi or 0), tzinfo=ET)


def strike_level(text):
    """The level a "greater than" strike stands for: 61999.99 is "62,000 or
    above" and 0.1599 "0.16 or above" -- one unit of its own last place up,
    when it ends in 99 -- and any other strike is itself."""
    s = str(text)
    v = Decimal(s)
    if re.search(r"\.\d*99$", s):
        v += Decimal(1).scaleb(v.as_tuple().exponent)
    return v.normalize()


def poly_moment(question, end):
    """(asset, level, the moment it is read) for a Polymarket "above" market,
    or None. The question names no year: `end`, when the market ends, does."""
    m = P_HOURLY.match(question or "") or P_DAILY.match(question or "")
    if not m or end is None or m.group("mon")[:3].upper() not in MONTHS:
        return None
    g = m.groupdict()
    try:
        at = _et(end.astimezone(ET).year, MONTHS[g["mon"][:3].upper()], g["d"], g.get("h") or 12,
                 g.get("mi"), g.get("ap") or "PM")
    except ValueError:
        return None
    if abs((at - end).total_seconds()) > 3600:      # says one moment, ends at another
        return None
    return g["asset"].lower(), Decimal(g["n"].replace(",", "")).normalize(), at


def kalshi_moment(series, strike, rules):
    """The same for a Kalshi "greater than" market, or None."""
    s, t = K_MOMENT_SERIES.match(series or ""), K_RULE_TIME.search(rules or "")
    if not s or not t or strike is None:
        return None
    return (ASSETS[s.group("a")], strike_level(strike),
            _et(t.group(6), MONTHS[t.group(4).upper()], t.group(5), t.group(1), t.group(2), t.group(3)))


def match_crypto():
    kal = defaultdict(list)
    for r in db.query("""
            SELECT m.ticker, m.raw->>'floor_strike' AS strike, m.raw->>'rules_primary' AS rules, e.series_ticker
            FROM kalshi_markets m JOIN kalshi_events e USING (event_ticker)
            WHERE m.close_time > now() AND e.series_ticker ~ '^KX(BTC|ETH|SOL|XRP|DOGE|BNB|HYPE)(D|EVENT)$'
              AND m.raw->>'strike_type' = 'greater'"""):
        key = kalshi_moment(r["series_ticker"], r["strike"], r["rules"])
        if key:
            kal[key].append(r)
    out = []
    for r in db.query("""SELECT condition_id, question, end_date, raw->>'outcomes' AS outcomes FROM poly_markets
                         WHERE closed IS NOT TRUE AND end_date > now()
                           AND question ~* '(bitcoin|ethereum|solana|xrp|dogecoin|bnb|hyperliquid)( be)? above '"""):
        key = poly_moment(r["question"], r["end_date"])
        if key and json.loads(r["outcomes"] or "[]") == ["Yes", "No"]:
            for k in kal.get(key, ()):
                out.append(_link(k, r, 0, "crypto", 1.0, "differs",
                                 f"{key[0]} above {key[1]:f} at {key[2]:%b %d %H:%M} ET", CRYPTO_NOTE))
    return out


# ---------------------------------------------------------------------------
# Fed decisions
# ---------------------------------------------------------------------------

FED_K = {"C25": ("decrease", "25"), "C26": ("decrease", "50+"), "H0": ("hold", ""),
         "H25": ("increase", "25"), "H26": ("increase", "50+")}
FED_P = [
    (re.compile(r"^Will the Fed (decrease|increase) interest rates by (25|50\+) bps after the "
                r"([A-Z][a-z]+) (\d{4}) meeting\?$"), lambda m: (m.group(1), m.group(2), m.group(3), m.group(4))),
    (re.compile(r"^No change in Fed interest rates after (?:the )?([A-Z][a-z]+) (\d{4}) meeting\?$"),
     lambda m: ("hold", "", m.group(1), m.group(2))),
]


def match_fed():
    kal = {}
    for r in db.query("""SELECT m.ticker, m.title, m.raw->>'yes_sub_title' AS sub FROM kalshi_markets m
                         WHERE m.close_time > now() AND m.ticker LIKE 'KXFEDDECISION-%'"""):
        parts = r["ticker"].split("-")
        if len(parts) != 3 or parts[2] not in FED_K or not re.fullmatch(r"\d{2}[A-Z]{3}", parts[1]):
            continue
        kal[(FED_K[parts[2]], 2000 + int(parts[1][:2]), MONTHS.get(parts[1][2:]))] = r
    out = []
    for r in db.query("""SELECT condition_id, question, raw->>'outcomes' AS outcomes FROM poly_markets
                         WHERE closed IS NOT TRUE AND question ~* 'fed' AND question ~* 'meeting'"""):
        for rx, get in FED_P:
            m = rx.match(r["question"] or "")
            if not m:
                continue
            move, size, mon, y = get(m)
            k = kal.get(((move, size), int(y), MONTHS.get(mon[:3].upper())))
            if k and json.loads(r["outcomes"] or "[]") == ["Yes", "No"]:
                out.append(_link(k, r, 0, "fed", 1.0, "same", f"Fed {move} {size} bps, {mon} {y} meeting"))
    return out


# ---------------------------------------------------------------------------
# Events listing the same people on both venues: elections and the like
# ---------------------------------------------------------------------------

# A hand-checked table, because names cannot tell a vice-presidential list from
# a presidential one. Both venues' rules were read for each row (30 Nov 2026):
# (Kalshi event, Polymarket event, how they settle, what differs). Rows drop
# out by themselves when their events close. Read and left out:
# KXTRUMPADMINLEAVE / "leave Trump Administration" (an actual departure from
# one post, against an announcement of leaving).
EVENTS = [
    ("KXPRESNOMD-28", "30829", "same", None),
    ("KXPRESNOMR-28", "31875", "same", None),
    ("KXPRESPERSON-28", "31552", "differs",
     "Kalshi: whoever is inaugurated; Polymarket: whoever AP, Fox and NBC call as the winner"),
    ("KXPRESPARTY-2028", "33228", "differs",
     "Kalshi: the party inaugurated; Polymarket: the party AP, Fox and NBC call as the winner"),
    ("KXVPRESNOMD-28", "378769", "differs",
     "Polymarket: the first nominee only; Kalshi does not say a replacement would not count"),
    ("KXVPRESNOMR-28", "378881", "differs",
     "Polymarket: the first nominee only; Kalshi does not say a replacement would not count"),
    ("KXISRAELPM-26OCT27", "81557", "differs",
     "no government: Kalshi waits until 27 Oct 2027, Polymarket until 31 Dec 2027"),
    ("KXFRENCHPRES-27", "79987", "differs",
     "Polymarket resolves to Other if the result is not known by 31 Dec 2027"),
    ("KXSWEDENPM-26SEP13", "166435", "differs",
     "no government: Kalshi waits until 1 Jan 2028, Polymarket until 30 Jun 2027"),
    ("KXSPANISHPM-27AUG22", "637442", "differs",
     "Kalshi: the government formed after the next election; Polymarket: the next person to take"
     " office by 31 Mar 2028, election or not"),
    ("KXVENEZUELALEADER-26DEC31", "143443", "differs",
     "read at 10:00 ET on Kalshi and 12:00 ET on Polymarket; their fallbacks for an unclear office differ"),
    ("KXSENMAJ-27", "289908", "differs",
     "Polymarket: the first leader announced, Other if none by 30 Jun 2027"),
    ("KXSPEAKER120-27", "354609", "same", None),
    ("KXNEXTPRESSECPERM-29JAN20", "1200884", "differs",
     "Kalshi: takes the post by 20 Jan 2029; Polymarket: is announced for it by 31 Dec 2027"),
    ("KXARREST-27JAN", "431592", "differs",
     "Kalshi counts only after the market opened; what counts as an arrest is worded differently"),
    ("KXTRUMPPARDON-27JAN01", "83804", "differs",
     "Kalshi counts only after the market opened, Polymarket from 17 Nov 2025"),
    ("KXTRUMPMEETING-27JAN01", "73871", "differs",
     "Kalshi counts only after the market opened, Polymarket from 1 Jan 2026"),
]
PLACEHOLDER = re.compile(r"^(other|another|none|no one|nobody|person|candidate|party|someone else|field"
                         r"|any other)\b")


def person_key(name):
    """A name to compare exactly: accents and punctuation gone, leading
    initials joined ("J.D." is "jd"), a middle initial dropped. Jr. stays:
    Donald Trump Jr. is not Donald Trump."""
    t = unicodedata.normalize("NFKD", name or "").encode("ascii", "ignore").decode().lower()
    words = re.sub(r"[^a-z0-9 ]+", " ", t.replace("'", "")).split()
    if len(words) > 1 and words[-1] == "party":     # "Democratic party"
        words.pop()
    lead = []
    while words and len(words[0]) == 1:
        lead.append(words.pop(0))
    return " ".join((["".join(lead)] if lead else []) + words[:1] + [w for w in words[1:] if len(w) > 1])


def _only(rows, name):
    """{name key: row} for the names one row alone carries; placeholders out."""
    seen = defaultdict(list)
    for r in rows:
        key = person_key(r[name])
        if key and not PLACEHOLDER.match((r[name] or "").lower()):
            seen[key].append(r)
    return {k: v[0] for k, v in seen.items() if len(v) == 1}


def match_events():
    kal, pol = defaultdict(list), defaultdict(list)
    for r in db.query("""SELECT event_ticker AS ev, ticker, raw->>'yes_sub_title' AS name FROM kalshi_markets
                         WHERE event_ticker = ANY(%s) AND close_time > now()""", ([e[0] for e in EVENTS],)):
        kal[r["ev"]].append(r)
    for r in db.query("""SELECT event_id AS ev, condition_id, raw->>'groupItemTitle' AS name,
                                raw->>'outcomes' AS outcomes FROM poly_markets
                         WHERE event_id = ANY(%s) AND closed IS NOT TRUE""", ([e[1] for e in EVENTS],)):
        if json.loads(r["outcomes"] or "[]") == ["Yes", "No"]:
            pol[r["ev"]].append(r)
    out = []
    for kev, pev, settles, note in EVENTS:
        ks, ps = _only(kal[kev], "name"), _only(pol[pev], "name")
        for key in sorted(ks.keys() & ps.keys()):
            out.append(_link(ks[key], ps[key], 0, "events", 1.0, settles, f"{kev}: {ks[key]['name']}", note))
    return out


# ---------------------------------------------------------------------------
# Everything else
# ---------------------------------------------------------------------------

INCLUSIVE = re.compile(r"\b(at least|or more|or above|or higher|or over|no less than|minimum of)\b|≥|\d\+", re.I)
STRICT = re.compile(r"\b(above|over|more than|greater than|exceeds?|higher than)\b", re.I)


def match_general(stop):
    """The wording matcher (scan.search_pairs), at most every GENERAL_EVERY."""
    global _general_at, _general_cache
    if time.time() - _general_at < GENERAL_EVERY:
        return _general_cache
    import scan
    pairs = scan.search_pairs(stop)
    if pairs is None:
        return _general_cache
    text = {}
    if pairs:
        for r in db.query("""SELECT m.ticker, concat_ws(' ', m.title, m.raw->>'yes_sub_title') AS k, p.question AS p,
                                    p.condition_id
                             FROM unnest(%s::text[], %s::text[]) AS x(k, c)
                             JOIN kalshi_markets m ON m.ticker = x.k JOIN poly_markets p ON p.condition_id = x.c""",
                          ([k for k, _ in pairs], [c for _, c in pairs])):
            text[(r["ticker"], r["condition_id"])] = (r["k"], r["p"])
    out = []
    for (kt, cid), (label, why, d) in pairs.items():
        if K_TOUCH.match(kt):
            continue
        settles, note = "unknown", None
        a, b = text.get((kt, cid), ("", ""))
        if bool(INCLUSIVE.search(a)) != bool(INCLUSIVE.search(b)) and (STRICT.search(a) or STRICT.search(b)):
            # "Above 65" against "at least 65": apart when it lands on 65.
            settles, note = "differs", "one includes the level itself and the other does not"
        out.append({"kalshi_ticker": kt, "condition_id": cid, "poly_index": 1 if label == "complement" else 0,
                    "method": "general", "confidence": round(max(0.5, 0.9 - d), 3), "settles": settles,
                    "why": f"{label}: {why}", "note": note})
    _general_at, _general_cache = time.time(), out
    return out


# ---------------------------------------------------------------------------
# Storing
# ---------------------------------------------------------------------------

def _link(k, p, poly_index, method, confidence, settles, why, note=None):
    return {"kalshi_ticker": k["ticker"], "condition_id": p["condition_id"], "poly_index": poly_index,
            "method": method, "confidence": confidence, "settles": settles, "why": why, "note": note}


METHOD_RANK = {"sports": 0, "fed": 0, "events": 0, "crypto": 1, "general": 2}


def save(links):
    """Upsert this pass's links; reviews stay as they are."""
    best = {}
    for l in links:
        key = (l["kalshi_ticker"], l["condition_id"])
        if key not in best or METHOD_RANK[l["method"]] < METHOD_RANK[best[key]["method"]]:
            best[key] = l
    rows = [(l["kalshi_ticker"], l["condition_id"], l["poly_index"], l["method"], l["confidence"],
             l["settles"], l["why"], l["note"]) for l in best.values()]
    with db.connection() as conn:
        with conn.cursor() as cur:
            if rows:
                execute_values(cur, """
                    INSERT INTO market_links (kalshi_ticker, condition_id, poly_index, method, confidence,
                                              settles, why, note)
                    SELECT v.* FROM (VALUES %s) AS v(k, c, i, m, conf, s, w, n)
                    WHERE EXISTS (SELECT 1 FROM kalshi_markets WHERE ticker = v.k)
                      AND EXISTS (SELECT 1 FROM poly_markets WHERE condition_id = v.c)
                    ON CONFLICT (kalshi_ticker, condition_id) DO UPDATE SET
                        poly_index = EXCLUDED.poly_index, method = EXCLUDED.method,
                        confidence = EXCLUDED.confidence, settles = EXCLUDED.settles,
                        why = EXCLUDED.why, note = EXCLUDED.note, last_seen = now()""",
                    rows, template="(%s, %s, %s::smallint, %s, %s::real, %s, %s, %s)", page_size=1000)
            # Not found again for a day and never reviewed: gone.
            cur.execute("""DELETE FROM market_links WHERE status = 'auto'
                           AND last_seen < now() - interval '1 day'""")
            dropped = cur.rowcount
    return len(rows), dropped


def run(stop=None):
    import threading
    stop = stop or threading.Event()
    started, links, counts = time.time(), [], {}
    for name, fn in (("sports", match_sports), ("tennis", match_tennis), ("crypto", match_crypto), ("fed", match_fed),
                     ("events", match_events)):
        try:
            got = fn()
        except Exception as exc:
            log.warning("%s matcher failed: %s: %s", name, type(exc).__name__, exc)
            got = []
        counts[name] = len(got)
        links += got
    try:
        got = match_general(stop)
    except Exception as exc:
        log.warning("general matcher failed: %s: %s", type(exc).__name__, exc)
        got = []
    counts["general"] = len(got)
    links += got
    n, dropped = save(links)
    try:
        flagged = price_check()
    except Exception as exc:
        log.warning("price check failed: %s: %s", type(exc).__name__, exc)
        flagged = 0
    counts["price-flagged"] = flagged
    log.info("links: %s (%s); %s dropped; %.0fs", f"{n:,}",
             ", ".join(f"{k} {v:,}" for k, v in counts.items()), dropped, time.time() - started)
    return n


TIGHT = 0.06                    # both books at most this wide...
DISAGREE = 0.25                 # ...and middles further apart than this: a suspect pair


def price_check():
    """Two venues pricing the same market agree within a few cents; tight
    books far apart mean the pair is probably wrong. Such an unreviewed link
    is marked (low confidence, a note) so the scanner leaves it alone until a
    person confirms it; one that has come back into line is restored."""
    import linkview
    rows, _ = linkview.pairs(status=["auto"], limit=10 ** 6, sort=None)
    bad, good = [], []
    for r in rows:
        k, p = r["kalshi"], r["poly"]
        tight = (None not in (k["bid"], k["ask"], p["bid"], p["ask"])
                 and k["ask"] - k["bid"] <= TIGHT and p["ask"] - p["bid"] <= TIGHT)
        key = (k["ticker"], p["condition_id"])
        if (r["why"] or "").startswith("tennis"):
            continue                # matched on both full names; in play its prices move faster than they are listed
        if p.get("game_start"):
            try:
                g = p["game_start"].replace(" ", "T")
                g = g + ":00" if re.search(r"[+-]\d{2}$", g) else g.replace("Z", "+00:00")
                started = datetime.fromisoformat(g) <= datetime.now(timezone.utc)
            except ValueError:
                started = False
            if started:
                continue            # in play: one venue's listing can be minutes behind the other
        if tight and r["gap"] is not None and r["gap"] > DISAGREE:
            bad.append(key + (f"the venues' prices disagree by {r['gap'] * 100:.0f} cents: check the pair",))
        elif r["confidence"] is not None and r["confidence"] < 0.5 and (r["note"] or "").startswith("the venues' prices"):
            good.append(key)
    with db.connection() as conn:
        with conn.cursor() as cur:
            for kt, cid, note in bad:
                cur.execute("UPDATE market_links SET confidence = 0.2, note = %s WHERE kalshi_ticker = %s"
                            " AND condition_id = %s AND status = 'auto'", (note, kt, cid))
    return len(bad)


def report():
    for r in db.query("""SELECT method, status, settles, count(*) AS n FROM market_links
                         GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"""):
        print(f"{r['method']:8} {r['status']:9} {r['settles']:8} {r['n']:>7,}")


def main():
    parser = argparse.ArgumentParser(description="Link the same market across the venues.")
    parser.add_argument("--report", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s", datefmt="%H:%M:%S")
    store.ensure_schema()
    if not args.report:
        run()
    report()


if __name__ == "__main__":
    main()
