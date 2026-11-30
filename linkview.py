"""Reading market_links (links.py) for the API and the viewer: each link with
both markets' titles and their latest listed prices, in Kalshi-YES terms.

Prices are the venues' own best bid and ask as discovery last listed them
(about a minute old): Kalshi's YES, and Polymarket's first outcome turned
round when the link is to its second (a bid at b for the first outcome is an
ask at 1 - b for the second).
"""

import json
from datetime import datetime, timezone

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
           (m.raw->>'volume_24h_fp')::float AS k_24h, (p.raw->>'volume24hr')::float AS p_24h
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
          sort="gap", limit=500, offset=0, hour=None, active=False):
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
        where.append("m.close_time > now() AND p.closed IS NOT TRUE")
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
            x["in_play"] = in_play(r["p_start"])
        if active:
            out = [x for x in out if min(x["kalshi"]["hour"], x["poly"]["hour"]) > 0]
    # A pair is only as busy as its quieter side.
    key = {"now": lambda x: (-min(x["kalshi"]["hour"], x["poly"]["hour"]), -min(x["kalshi"]["traded"], x["poly"]["traded"]),
                             -(x["kalshi"]["hour"] + x["poly"]["hour"])),
           "liquid": lambda x: (-min(x["kalshi"]["traded"], x["poly"]["traded"]),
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
