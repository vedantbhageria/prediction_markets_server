"""Which Kalshi market each Stake outcome is: games by league, day and teams.

The same strictness as links.py: one game or none, never a guess. Only full
games, and only half-point lines (a whole-number line can push on Stake, which
Kalshi's cannot). Polymarket is reached through the Kalshi market's own pairs.
Every link's settlement is unknown until someone reads both rules.

scan.py runs this after the pairs, when a source is configured.
"""

import logging
import re
from collections import defaultdict

from psycopg2.extras import execute_values

import db
import links

log = logging.getLogger("stakelinks")

# Stake's league (as the source names it) -> Kalshi's. Others stay unlinked.
LEAGUES = {"nba": "NBA", "wnba": "WNBA", "nfl": "NFL", "nhl": "NHL", "mlb": "MLB", "ncaab": "NCAAMB",
           "ncaaf": "NCAAF", "epl": "EPL", "premier league": "EPL"}


def team_codes(event, kg):
    """{"home": code, "away": code}, or None unless the two Kalshi teams are
    this event's two, one each."""
    got = {}
    for code, name in kg["teams"].items():
        i = links.name_index(name, [event["home"], event["away"]])
        if i is not None:
            got.setdefault(("home", "away")[i], []).append(code)
    if len(kg["teams"]) != 2 or sorted(got) != ["away", "home"] or any(len(v) != 1 for v in got.values()):
        return None
    return {k: v[0] for k, v in got.items()}


def game_links(event, outcomes, kg, codes):
    """[(outcome, Kalshi market, "yes" or "no", why)] for one game."""
    out = []
    at = {m["ticker"].rsplit("-", 1)[1]: m for m in kg["GAME"]}
    three_way = "TIE" in at
    draw_offered = any(o["market"] == "winner" and o["side"] == "draw" for o in outcomes)
    for o in outcomes:
        line, side = float(o["line"]), o["side"]
        if o["market"] == "winner":
            # Two-way on one and three-way on the other are different bets.
            if three_way != draw_offered:
                continue
            m = at.get("TIE" if side == "draw" else codes[side])
            if m:
                out.append((o, m, "yes", "draw" if side == "draw" else f"{event[side]} wins"))
        elif abs(line) % 1 != 0.5:
            continue
        elif o["market"] == "total":
            for m in kg["TOTAL"]:
                if (m["strike"] is not None and abs(m["strike"] - line) < 1e-6
                        and "over" in (m["sub"] or m["title"] or "").lower()):
                    out.append((o, m, "yes" if side == "over" else "no", f"{side} {line:g}"))
        else:
            # Kalshi asks "X wins by over 3.5": YES is X at -3.5, NO the other
            # team at +3.5. `line` is the home team's handicap.
            giving = "home" if line < 0 else "away"
            for m in kg["SPREAD"]:
                code = re.sub(r"\d+$", "", m["ticker"].rsplit("-", 1)[1])
                if code == codes[giving] and m["strike"] is not None and abs(m["strike"] - abs(line)) < 1e-6:
                    out.append((o, m, "yes" if side == giving else "no",
                                f"{event[giving]} {'' if side == giving else 'not '}by over {abs(line):g}"))
    return out


def match():
    # Only what is still offered: an event the source dropped must not look
    # like a double-header with its replacement.
    events = db.query("SELECT * FROM stake_events e WHERE starts_at > now() AND EXISTS"
                      " (SELECT 1 FROM stake_outcomes o WHERE o.event_id = e.event_id)")
    if not events:
        return []
    offered = defaultdict(list)
    for o in db.query("SELECT * FROM stake_outcomes"):
        offered[o["event_id"]].append(o)
    games = defaultdict(list)
    for (league, day, codes), kg in links._kalshi_games().items():
        games[(league, day)].append(((league, day, codes), kg))
    found, taken = [], defaultdict(int)
    for e in events:
        # Kalshi names a game by its date in New York.
        day = e["starts_at"].astimezone(links.ET).date()
        hits = []
        for key, kg in games.get((LEAGUES.get(e["league"]), day), ()):
            codes = team_codes(e, kg)
            if codes and len({m["event_ticker"] for m in kg["GAME"]}) == 1:
                hits.append((key, kg, codes))
        if len(hits) == 1:
            found.append((e, *hits[0]))
            taken[hits[0][0]] += 1
    # Two Stake events on one Kalshi game (a double-header): neither is linked.
    return [(e["event_id"], o["market"], o["line"], o["side"], m["ticker"], k_side, why)
            for e, key, kg, codes in found if taken[key] == 1
            for o, m, k_side, why in game_links(e, offered[e["event_id"]], kg, codes)]


def run():
    """One pass: store the links, keep every review, drop what is not found."""
    rows = match()
    with db.connection() as conn:
        with conn.cursor() as cur:
            if rows:
                # A review was of one Kalshi market: for another it starts again.
                execute_values(cur, """
                    INSERT INTO stake_links AS l (event_id, market, line, side, kalshi_ticker, kalshi_side, why)
                    VALUES %s ON CONFLICT (event_id, market, line, side) DO UPDATE SET
                        status = CASE WHEN (l.kalshi_ticker, l.kalshi_side)
                                         = (EXCLUDED.kalshi_ticker, EXCLUDED.kalshi_side)
                                      THEN l.status ELSE 'auto' END,
                        reviewed_at = CASE WHEN (l.kalshi_ticker, l.kalshi_side)
                                              = (EXCLUDED.kalshi_ticker, EXCLUDED.kalshi_side)
                                           THEN l.reviewed_at END,
                        kalshi_ticker = EXCLUDED.kalshi_ticker, kalshi_side = EXCLUDED.kalshi_side,
                        why = EXCLUDED.why, last_seen = now()""", rows, page_size=1000)
            # last_seen of the rows just written is this transaction's now().
            cur.execute("DELETE FROM stake_links WHERE status = 'auto' AND last_seen < now()")
    log.info("stake: %s outcomes linked to Kalshi", f"{len(rows):,}")
    return len(rows)
