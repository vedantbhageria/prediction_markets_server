"""Reading market_links (links.py) for the API and the viewer: each link with
both markets' titles and their latest listed prices, in Kalshi-YES terms.

Prices are the venues' own best bid and ask as discovery last listed them
(about a minute old): Kalshi's YES, and Polymarket's first outcome turned
round when the link is to its second (a bid at b for the first outcome is an
ask at 1 - b for the second).
"""

import json
from datetime import datetime, timedelta, timezone

import db

STATUSES = ("auto", "confirmed", "rejected")
WIDE = 0.20                     # a spread wider than this gives no middle price
SELECT = """
    SELECT l.kalshi_ticker, l.condition_id, l.poly_index, l.method, l.confidence, l.settles,
           l.why, l.note, l.status, l.reviewed_at, l.first_seen, l.last_seen,
           m.title AS k_title, m.raw->>'yes_sub_title' AS k_sub, m.close_time AS k_close,
           m.volume AS k_volume, e.category AS k_category,
           (m.raw->>'yes_bid_dollars')::float AS k_bid, (m.raw->>'yes_ask_dollars')::float AS k_ask,
           p.question AS p_title, p.raw->>'outcomes' AS p_outcomes, p.end_date AS p_close,
           p.volume AS p_volume, (p.raw->>'bestBid')::float AS p_bid0, (p.raw->>'bestAsk')::float AS p_ask0,
           p.raw->>'slug' AS p_slug, p.raw->>'gameStartTime' AS p_start,
           (m.raw->>'volume_24h_fp')::float AS k_24h, (p.raw->>'volume24hr')::float AS p_24h,
           m.status AS k_status, m.raw->>'result' AS k_result, m.raw->>'settlement_value_dollars' AS k_value,
           p.closed AS p_closed, p.raw->>'umaResolutionStatus' AS p_uma, p.raw->>'outcomePrices' AS p_prices
    FROM market_links l
    JOIN kalshi_markets m ON m.ticker = l.kalshi_ticker
    JOIN kalshi_events e ON e.event_ticker = m.event_ticker
    JOIN poly_markets p ON p.condition_id = l.condition_id"""


def _num(x):
    return float(x) if x is not None else None


def terms(kb, ka, b0, a0, i):
    """(Kalshi bid, ask, Polymarket bid, ask, gap, edge), all in Kalshi-YES terms,
    from Kalshi's YES prices and those of Polymarket's first outcome, the link
    being to outcome `i`."""
    if i == 0:
        pb, pa = b0, a0
    else:
        pb = round(1 - a0, 4) if a0 is not None else None
        pa = round(1 - b0, 4) if b0 is not None else None
    kb = kb if kb else None
    ka = ka if ka and ka < 1 else None
    pb = pb if pb else None
    pa = pa if pa and pa < 1 else None
    # A middle only where the book is real: a 1 / 99 listing has no price in it.
    km = (kb + ka) / 2 if kb is not None and ka is not None and ka - kb <= WIDE else None
    pm = (pb + pa) / 2 if pb is not None and pa is not None and pa - pb <= WIDE else None
    # Buying YES on the cheaper venue and its opposite on the other: what is
    # left of a dollar, before fees.
    edge = None
    if ka is not None and pb is not None:
        edge = round(pb - ka, 4)                       # Kalshi YES + Polymarket other side
    if pa is not None and kb is not None:
        e2 = round(kb - pa, 4)                         # Polymarket outcome + Kalshi NO
        edge = e2 if edge is None or e2 > edge else edge
    return kb, ka, pb, pa, (round(abs(km - pm), 4) if km is not None and pm is not None else None), edge


def in_play(start, now=None):
    """Whether a game Polymarket says starts then has begun."""
    try:
        g = (start or "").replace(" ", "T").replace("Z", "+00:00")
        g = datetime.fromisoformat(g + ":00" if g[-3:-2] in "+-" else g)
        return g <= (now or datetime.now(timezone.utc))
    except (ValueError, TypeError):
        return False


# -- before, in play, over ----------------------------------------------------
# A phase is (kind, words, how it is known): kind "play", "over" or "paused";
# None before a game starts, and for anything that is no game and not over.
PLAY_FOR = 5 * 86400            # a game begun longer ago than this and never settled is not said to be in play


def _list(text):
    try:
        got = json.loads(text or "[]")
        return got if isinstance(got, list) else []
    except (ValueError, TypeError):
        return []


def kalshi_over(status, result, yes, value=None):
    """(words, how, whether YES won -- None: neither), or None while it trades. "inactive"
    is a pause (a suspended match keeps it for days), not an end."""
    yes = "" if (yes or "").strip().lower() in ("yes", "no") else (yes or "").strip()
    how = "settled by Kalshi" if status in ("finalized", "settled") else "decided by Kalshi, not paid yet"
    if result == "yes":
        return f"result: {yes or 'Yes'}", how, True
    if result == "no":
        return f"result: not {yes}" if yes else "result: No", how, False
    if result:
        v = _num(value) if value else None
        return "result: pays " + (f"{v * 100:.0f}%" if v is not None else "a part"), how, None
    if status in ("closed", "determined", "finalized", "settled"):
        return "over", "closed on Kalshi, the result not given yet", None
    return None


def poly_over(closed, uma, outcomes, prices):
    """(words, how, the index of the outcome that won -- None: not clear), or None while it trades."""
    won = None
    for i, p in enumerate(prices):
        try:
            if float(p) >= (0.999 if closed else 0.95) and i < len(outcomes):
                won = i
        except (TypeError, ValueError):
            pass
    if closed:
        return (f"result: {outcomes[won]}" if won is not None else "over"), "settled by Polymarket", won
    if uma == "proposed":
        return ((f"result: {outcomes[won]} (proposed)" if won is not None else "result proposed"),
                "put forward on Polymarket, not final: it can still be disputed", won)
    if uma == "disputed":
        return "result disputed", "a result was put forward on Polymarket and disputed", None
    return None


def playing(start, now=None):
    now = now or datetime.now(timezone.utc)
    return in_play(start, now) and not in_play(start, now - timedelta(seconds=PLAY_FOR))


PLAYING = ("play", "in play", "the game's start, as Polymarket lists it, has passed and no result is known")
PAUSED = ("paused", "paused", "Kalshi has paused trading: not over as far as it says")


def pair_phase(r):
    """One link's phase, from a SELECT row."""
    outcomes = _list(r["p_outcomes"])
    k = kalshi_over(r["k_status"], r["k_result"], r["k_sub"], r["k_value"])
    p = poly_over(r["p_closed"], r["p_uma"], outcomes, _list(r["p_prices"]))
    if k and p and k[2] is not None and p[2] is not None and k[2] != (p[2] == r["poly_index"]):
        return "over", "results differ", f"Kalshi: {k[0]}. Polymarket: {p[0]}"
    if k and p:                                     # Polymarket names the winner where Kalshi only says who lost
        best = p if k[2] is False and p[2] is not None and outcomes[p[2]].lower() not in ("yes", "no") else k if k[0] != "over" else p
        return "over", best[0].replace(" (proposed)", "") if k[2] is not None else best[0], f"Kalshi: {k[0]} ({k[1]}). Polymarket: {p[0]} ({p[1]})"
    if k:
        named = len(outcomes) == 2 and k[2] is not None and {o.lower() for o in outcomes} != {"yes", "no"}
        return "over", f"result: {outcomes[r['poly_index'] if k[2] else 1 - r['poly_index']]}" if named else k[0], k[1]
    if p:
        return "over", p[0], p[1]
    return PAUSED if r["k_status"] == "inactive" else PLAYING if playing(r["p_start"]) else None


def phases(idents):
    """{id: phase} of markets on either venue: its own result, else its pair's on
    the other; a game's start from its pair, or from one of its event's."""
    ks, ps = [i for i in idents if not i.startswith("0x")], [i for i in idents if i.startswith("0x")]
    out, links, start, event = {}, {}, {}, {}
    for r in db.query(SELECT + " WHERE (l.kalshi_ticker = ANY(%s) OR l.condition_id = ANY(%s)) AND l.status <> 'rejected'"
                      " ORDER BY l.confidence DESC", (ks, ps)):
        for i in (r["kalshi_ticker"], r["condition_id"]):
            if i in idents:
                links.setdefault(i, []).append(r)
    for r in db.query("""SELECT condition_id, closed, raw->>'umaResolutionStatus' AS uma, raw->>'outcomes' AS o,
                                raw->>'outcomePrices' AS p, raw->>'gameStartTime' AS s
                         FROM poly_markets WHERE condition_id = ANY(%s)""", (ps,)) if ps else []:
        start[r["condition_id"]] = r["s"]
        own = poly_over(r["closed"], r["uma"], _list(r["o"]), _list(r["p"]))
        if own:
            out[r["condition_id"]] = ("over", own[0], own[1])
    for r in db.query("""SELECT ticker, event_ticker, status, raw->>'result' AS result, raw->>'yes_sub_title' AS yes,
                                raw->>'settlement_value_dollars' AS value
                         FROM kalshi_markets WHERE ticker = ANY(%s)""", (ks,)) if ks else []:
        event[r["ticker"]] = r["event_ticker"]
        own = kalshi_over(r["status"], r["result"], r["yes"], r["value"])
        if own:
            out[r["ticker"]] = ("over", own[0], own[1])
        elif r["status"] == "inactive":
            out[r["ticker"]] = PAUSED
    begun = {r["event_ticker"]: r["s"] for r in db.query("""
        SELECT m.event_ticker, min(p.raw->>'gameStartTime') AS s FROM kalshi_markets m
        JOIN market_links l ON l.kalshi_ticker = m.ticker AND l.status <> 'rejected'
        JOIN poly_markets p ON p.condition_id = l.condition_id
        WHERE m.event_ticker = ANY(%s) GROUP BY 1""", (list(set(event.values())),))} if event else {}
    for i in idents:
        if i in out and out[i][0] == "over":
            continue
        there = next((x for x in map(pair_phase, links.get(i, [])) if x and x[0] == "over"), None)
        if there:
            out[i] = ("over", there[1], ("its pair on Kalshi: " if i.startswith("0x") else "its pair on Polymarket: ") + there[2])
        elif i not in out and playing(start.get(i) or begun.get(event.get(i))):
            out[i] = PLAYING
    return out


def shape(r):
    """One link as the API and the viewer show it."""
    try:
        outcomes = json.loads(r["p_outcomes"] or "[]")
    except ValueError:
        outcomes = []
    i = r["poly_index"]
    kb, ka, pb, pa, gap, edge = terms(_num(r["k_bid"]), _num(r["k_ask"]), _num(r["p_bid0"]), _num(r["p_ask0"]), i)
    outcome = outcomes[i] if i < len(outcomes) else None
    relation = "opposite" if (i == 1 and outcomes == ["Yes", "No"]) else "same"
    return {
        "kalshi": {"ticker": r["kalshi_ticker"], "title": r["k_title"], "yes": r["k_sub"],
                   "category": r["k_category"], "close_time": r["k_close"], "volume": _num(r["k_volume"]),
                   "bid": kb, "ask": ka},
        "poly": {"condition_id": r["condition_id"], "title": r["p_title"], "outcome": outcome,
                 "outcome_index": i, "outcomes": outcomes, "close_time": r["p_close"], "slug": r["p_slug"],
                 "volume": _num(r["p_volume"]), "bid": pb, "ask": pa,
                 "game_start": r["p_start"]},
        "relation": relation, "method": r["method"], "confidence": r["confidence"],
        "settles": r["settles"], "note": r["note"], "why": r["why"], "status": r["status"],
        "reviewed_at": r["reviewed_at"], "first_seen": r["first_seen"], "last_seen": r["last_seen"],
        "gap": gap,
        "edge": edge,
    }


def _price(r):
    """A Kalshi contract's price now, for turning contracts into dollars."""
    b, a = _num(r["k_bid"]), _num(r["k_ask"])
    b, a = b if b else None, a if a and a < 1 else None
    return (a + b) / 2 if a is not None and b is not None else b if b is not None else a if a is not None else 0.5


def traded(r):
    """(Kalshi, Polymarket) dollars traded in the last day. Kalshi counts
    contracts: each is taken at its price now. Polymarket counts dollars."""
    return round((_num(r["k_24h"]) or 0) * _price(r), 2), round(_num(r["p_24h"]) or 0, 2)


def pairs(status=None, method=None, settles=None, q=None, topics=False, category=None, open_only=True,
          sort="gap", limit=500, offset=0, hour=None, active=False, recent=False):
    where, params = [], []
    if status:
        where.append("l.status = ANY(%s)")
        params.append(list(status))
    else:
        where.append("l.status <> 'rejected'")
    if method:
        where.append("l.method = ANY(%s)")
        params.append(list(method))
    if settles:
        where.append("l.settles = ANY(%s)")
        params.append(list(settles))
    if category:
        where.append("e.category = %s")
        params.append(category)
    if q:
        # With `topics`, also what the Kalshi market is about: its series' title and tags, its category.
        about = (" OR e.category ILIKE %s OR EXISTS (SELECT 1 FROM kalshi_series s WHERE s.series_ticker = e.series_ticker"
                 " AND (s.title ILIKE %s OR array_to_string(s.tags, ' ') ILIKE %s))") if topics else ""
        where.append("(m.title ILIKE %s OR p.question ILIKE %s OR l.kalshi_ticker ILIKE %s" + about + ")")
        params += [f"%{q}%"] * (6 if topics else 3)
    if open_only:
        # With `recent`, also games that ended in the last hours.
        where.append("((m.close_time > now() AND p.closed IS NOT TRUE)" + (
            " OR (p.raw->>'gameStartTime' IS NOT NULL AND m.close_time > now() - interval '3 hours' AND m.close_time <= now()))"
            if recent else ")"))
    rows = db.query(SELECT + (" WHERE " + " AND ".join(where) if where else ""), tuple(params))
    out = [shape(r) for r in rows]
    if hour is not None or sort in ("liquid", "now"):
        # For the viewer: dollars traded on each side in the last day, and in the
        # last hour (`hour`: {ticker: contracts}, {condition id: dollars}).
        hk, hp = hour or ({}, {})
        for x, r in zip(out, rows):
            x["kalshi"]["traded"], x["poly"]["traded"] = traded(r)
            x["kalshi"]["hour"] = round((hk.get(r["kalshi_ticker"]) or 0) * _price(r), 2)
            x["poly"]["hour"] = round(hp.get(r["condition_id"]) or 0, 2)
            x["phase"] = pair_phase(r)
        if active:
            out = [x for x in out if min(x["kalshi"]["hour"], x["poly"]["hour"]) > 0]
    # A pair is only as busy as its quieter side.
    # One that is over comes after those still trading, before those that are not.
    def over(x):
        return bool(x["phase"]) and x["phase"][0] == "over"
    key = {"now": lambda x: (1 if over(x) else 0 if min(x["kalshi"]["hour"], x["poly"]["hour"]) > 0 else 2, -min(x["kalshi"]["hour"], x["poly"]["hour"]), -min(x["kalshi"]["traded"], x["poly"]["traded"]),
                             -(x["kalshi"]["hour"] + x["poly"]["hour"])),
           "liquid": lambda x: (over(x), -min(x["kalshi"]["traded"], x["poly"]["traded"]),
                                -(x["kalshi"]["traded"] + x["poly"]["traded"])),
           "gap": lambda x: -(x["gap"] if x["gap"] is not None else -1),
           "edge": lambda x: -(x["edge"] if x["edge"] is not None else -9),
           "closes": lambda x: (x["kalshi"]["close_time"] is None, x["kalshi"]["close_time"]),
           "volume": lambda x: -((x["kalshi"]["volume"] or 0) + (x["poly"]["volume"] or 0))}.get(sort)
    if key:
        out.sort(key=key)
    return out[offset:offset + limit], len(out)


def linked(ident):
    """Every link (not rejected) of one market, either venue's id."""
    col = "l.condition_id" if ident.startswith("0x") else "l.kalshi_ticker"
    return [shape(r) for r in db.query(SELECT + f" WHERE {col} = %s AND l.status <> 'rejected'"
                                       " ORDER BY l.confidence DESC", (ident,))]


def review(kalshi_ticker, condition_id, status):
    if status not in STATUSES:
        raise ValueError(status)
    db.execute("UPDATE market_links SET status = %s, reviewed_at = CASE WHEN %s = 'auto' THEN NULL"
               " ELSE now() END WHERE kalshi_ticker = %s AND condition_id = %s",
               (status, status, kalshi_ticker, condition_id))


def counts():
    return db.query("""SELECT l.method, l.status, l.settles, count(*) AS n FROM market_links l
                       JOIN kalshi_markets m ON m.ticker = l.kalshi_ticker
                       WHERE m.close_time > now() GROUP BY 1, 2, 3""")
