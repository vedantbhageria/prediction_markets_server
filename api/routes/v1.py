"""Version 1 of the data API. Every endpoint needs a key (X-API-Key).

Lists take `limit` and `page_token` (the previous page's next_page_token) and
`format` = json, csv or parquet. Times go in as ISO 8601 or Unix seconds and
come out as ISO 8601 in UTC; a candle is stamped with the start of its bucket.

Both venues, one API. A Polymarket market is named by its condition id (0x...)
wherever a ticker goes, so candles, bars and latest take either venue's
markets, mixed. Lists of markets take `venue` (kalshi by default, poly, or
all); Polymarket's raw trades are at /v1/markets/{condition_id}/trades.

Nothing but the catalogue is stored: candles, bars and trades are downloaded
from the venue when asked (ondemand.py keeps them in Redis for a while), and
`latest` is the catalogue's own last traded price, read every minute.
"""

import json
import logging
import time
from typing import Literal

from fastapi import APIRouter, Depends, Path, Query

import db
import linkview
import ratelimit
import settings
import stake
import venues
from api import bars as bar_maker
from api import candles as candle_reader
from api import similar as similar_markets
from api import config
from api.common import (ApiError, clean, iso, json_response, make_token, not_found,
                        parse_time, read, read_token, require_key,
                        split_list, table)

router = APIRouter(prefix="/v1", dependencies=[Depends(require_key)])
log = logging.getLogger("api")

Format = Literal["json", "csv", "parquet"]
FORMAT = Query("json", description="json, csv or parquet")
LIMIT = Query(config.DEFAULT_ROWS, ge=1, le=config.MAX_ROWS)
TOKEN = Query(None, description="next_page_token from the previous page")
TICKER = Path(description="a Kalshi market ticker, e.g. KXBTCD-26NOV0117-T70000, or a"
                          " Polymarket condition id, 0x...")
VENUE = Query("kalshi", description="kalshi, poly or all")


def _offset(page_token):
    return int(read_token(page_token).get("o", 0))


def _paged(rows, limit, offset):
    """Rows were fetched with limit + 1: is there another page?"""
    more = len(rows) > limit
    return rows[:limit], (make_token(o=offset + limit) if more else None)


def _names(value):
    return [p.strip() for p in value.split(",") if p.strip()] if value else None


# ---------------------------------------------------------------------------
# Index
# ---------------------------------------------------------------------------

@router.get("", tags=["meta"], summary="What this version offers")
def index():
    return {"version": 1, "docs": "/docs", "endpoints": [
        "GET /v1/markets", "GET /v1/markets/{ticker}", "GET /v1/markets/{ticker}/candles",
        "GET /v1/markets/{ticker}/latest", "GET /v1/markets/{ticker}/similar",
        "GET /v1/markets/{condition_id}/trades",
        "GET /v1/candles", "GET /v1/latest",
        "GET /v1/events", "GET /v1/events/{event}", "GET /v1/series", "GET /v1/series/{series}",
        "GET /v1/markets/{ticker}/bars", "GET /v1/markets/{ticker}/linked", "GET /v1/links",
        "GET /v1/categories", "GET /v1/status", "GET /v1/checks"]}


# ---------------------------------------------------------------------------
# Markets, events, series, categories
# ---------------------------------------------------------------------------

MARKET_COLUMNS = ["ticker", "event_ticker", "series_ticker", "category", "title", "status",
                  "result", "open_time", "close_time", "strike_type", "strike", "floor_strike",
                  "cap_strike", "volume", "open_interest", "activity_score", "venue"]
MARKET_SELECT = """
    SELECT m.ticker, m.event_ticker, e.series_ticker, e.category, m.title, m.status, m.result,
           m.open_time, m.close_time, m.strike_type, m.strike, m.floor_strike, m.cap_strike,
           m.volume, m.open_interest, (m.raw->>'volume_24h_fp')::numeric AS activity_score,
           'kalshi' AS venue
    FROM kalshi_markets m
    JOIN kalshi_events e USING (event_ticker)"""
# activity_score is the last 24 hours' volume as the venue gives it (Kalshi:
# contracts). Polymarket in the same columns: the condition id is the ticker,
# the event id the event, the question the title; status is open or closed;
# volume is Polymarket's (USDC) and activity_score its last 24 hours' volume.
POLY_SELECT = f"""
    SELECT m.condition_id AS ticker, m.event_id AS event_ticker, NULL::text AS series_ticker,
           e.category, m.question AS title,
           CASE WHEN m.closed THEN 'closed' ELSE 'open' END AS status, NULL::text AS result,
           {candle_reader.POLY_START} AS open_time, m.end_date AS close_time, m.strike_type,
           m.strike, NULL::numeric AS floor_strike, NULL::numeric AS cap_strike,
           m.volume, NULL::numeric AS open_interest,
           (m.raw->>'volume24hr')::numeric AS activity_score, 'poly' AS venue
    FROM poly_markets m
    LEFT JOIN poly_events e USING (event_id)"""
SORTS = {"volume": "m.volume", "open_interest": "m.open_interest",
         "activity": "(m.raw->>'volume_24h_fp')::numeric", "close_time": "m.close_time",
         "open_time": "m.open_time", "ticker": "m.ticker"}


def _status(where, params, status, table_alias="m"):
    if status == "open":
        where.append(f"{table_alias}.close_time > now()")
    elif status == "closed":
        where.append(f"{table_alias}.close_time <= now()")
    elif status:
        where.append(f"{table_alias}.status = ANY(%s)")
        params.append(_names(status))


def _poly_markets(status, event, q, tickers, tag, closes_after, closes_before, min_volume, sort):
    """WHERE and ORDER BY for Polymarket, from the same filters."""
    where, params = [], []
    if status == "open":
        where.append("m.closed IS NOT TRUE")
    elif status == "closed":
        where.append("m.closed IS TRUE")
    elif status:
        raise ApiError(400, "invalid_parameter", "status: open or closed for Polymarket")
    if event:
        where.append("m.event_id = ANY(%s)")
        params.append(_names(event))
    if q:
        # Words in the question (the slug is the question again, and has no
        # text index), or the start of a condition id.
        if q.lower().startswith("0x"):
            where.append("m.condition_id LIKE %s")
            params.append(q.lower().replace("%", "").replace("_", "") + "%")
        else:
            where.append("m.question ILIKE %s")
            params.append(f"%{q}%")
    if tickers:
        where.append("m.condition_id = ANY(%s)")
        params.append(split_list(tickers, "tickers", config.MAX_ROWS))
    if tag:
        where.append("e.tags && %s::text[]")
        params.append([t.lower() for t in _names(tag)])
    for name, value, op in (("closes_after", closes_after, ">="),
                            ("closes_before", closes_before, "<")):
        ts = parse_time(value, name)
        if ts is not None:
            where.append(f"m.end_date {op} to_timestamp(%s)")
            params.append(ts)
    if min_volume is not None:
        where.append("m.volume >= %s")
        params.append(min_volume)
    sorts = {"volume": "m.volume", "activity": "(m.raw->>'volume24hr')::numeric", "close_time": "m.end_date",
             "open_time": "open_time", "ticker": "m.condition_id", "open_interest": "m.volume"}
    field = sorts.get(sort.lstrip("-"))
    if field is None:
        raise ApiError(400, "invalid_parameter", f"sort: one of {', '.join(SORTS)}")
    order = f"{field} {'DESC' if sort.startswith('-') else 'ASC'} NULLS LAST, ticker"
    return " AND ".join(where) or "true", params, order


@router.get("/markets", tags=["markets"], summary="Search and filter markets")
def markets(venue: Literal["kalshi", "poly", "all"] = VENUE,
            status: str | None = Query(None, description="open, closed, or Kalshi's own"
                                       " status (active, settled, ...)"),
            series: str | None = Query(None, description="series tickers, comma-separated"),
            event: str | None = Query(None, description="event tickers, comma-separated"),
            category: str | None = Query(None, description="e.g. Crypto, Sports"),
            q: str | None = Query(None, description="words in the title, or a ticker prefix"),
            tickers: str | None = Query(None, description="these markets, comma-separated"),
            closes_after: str | None = None, closes_before: str | None = None,
            min_volume: float | None = None,
            tag: str | None = Query(None, description="Polymarket tags (slugs), comma-separated:"
                                    " markets with any of them"),
            sort: str = Query("-volume", description="volume, open_interest, activity,"
                              " close_time, open_time or ticker; a leading - for descending"),
            limit: int = LIMIT, page_token: str | None = TOKEN, format: Format = FORMAT):
    offset = _offset(page_token)
    if venue != "kalshi":
        pw, pp, porder = _poly_markets(status if venue == "poly" or status in ("open", "closed")
                                       else None, event, q, tickers, tag, closes_after,
                                       closes_before, min_volume, sort)
        if venue == "poly":
            with read() as cur:
                cur.execute(f"{POLY_SELECT} WHERE {pw} ORDER BY {porder} LIMIT %s OFFSET %s",
                            pp + [limit + 1, offset])
                rows, nxt = _paged([clean(r) for r in cur.fetchall()], limit, offset)
            return table(rows, MARKET_COLUMNS, format, key="markets", next_token=nxt)
    where, params = [], []
    _status(where, params, status)
    if series:
        where.append("e.series_ticker = ANY(%s)")
        params.append(_names(series))
    if event:
        where.append("m.event_ticker = ANY(%s)")
        params.append(_names(event))
    if category:
        where.append("lower(e.category) = ANY(%s)")
        params.append([c.lower() for c in _names(category)])
    if q:
        where.append("(m.title ILIKE %s OR m.ticker ILIKE %s)")
        params += [f"%{q}%", f"{q}%"]
    if tickers:
        where.append("m.ticker = ANY(%s)")
        params.append(split_list(tickers, "tickers", config.MAX_ROWS))
    for name, value, op in (("closes_after", closes_after, ">="),
                            ("closes_before", closes_before, "<")):
        ts = parse_time(value, name)
        if ts is not None:
            where.append(f"m.close_time {op} to_timestamp(%s)")
            params.append(ts)
    if min_volume is not None:
        where.append("m.volume >= %s")
        params.append(min_volume)
    field = SORTS.get(sort.lstrip("-"))
    if field is None:
        raise ApiError(400, "invalid_parameter", f"sort: one of {', '.join(SORTS)}")
    order = f"{field} {'DESC' if sort.startswith('-') else 'ASC'} NULLS LAST, m.ticker"
    with read() as cur:
        if venue == "all":
            # Both lists, merged on the sort: each side sorted and cut to the
            # page's end, then the two put together and the page taken.
            both = f"""({MARKET_SELECT} WHERE {' AND '.join(where) or 'true'}
                         ORDER BY {order} LIMIT %s)
                       UNION ALL
                       ({POLY_SELECT} WHERE {pw} ORDER BY {porder} LIMIT %s)"""
            outer = sort.lstrip("-") if sort.lstrip("-") != "activity" else "activity_score"
            cur.execute(f"SELECT * FROM ({both}) x ORDER BY {outer}"
                        f" {'DESC' if sort.startswith('-') else 'ASC'} NULLS LAST, ticker"
                        f" LIMIT %s OFFSET %s",
                        params + [offset + limit + 1] + pp + [offset + limit + 1,
                                                             limit + 1, offset])
        else:
            cur.execute(f"{MARKET_SELECT} WHERE {' AND '.join(where) or 'true'}"
                        f" ORDER BY {order} LIMIT %s OFFSET %s", params + [limit + 1, offset])
        rows, nxt = _paged([clean(r) for r in cur.fetchall()], limit, offset)
    return table(rows, MARKET_COLUMNS, format, key="markets", next_token=nxt)


PROPOSITION = """
    SELECT kind, subject, entity, comparator, low, high, unit, when_at AS "when", when_kind,
           template, topic, placeholder FROM propositions WHERE venue = %s AND market_id = %s"""


def _proposition(cur, venue, market_id):
    """The market as the similar-markets search reads it (propositions.py), or
    None before match.py has made its record."""
    cur.execute(PROPOSITION, (venue, market_id))
    row = cur.fetchone()
    return clean(row) if row else None


def _num(value):
    try:
        return None if value is None else float(value)
    except (TypeError, ValueError):
        return None


def _poly_market(cid, include_raw):
    with read() as cur:
        cur.execute(f"""
            SELECT m.*, {candle_reader.POLY_START} AS open_time, e.slug AS event_slug,
                   e.title AS event_title, e.category, e.tags
            FROM poly_markets m
            LEFT JOIN poly_events e USING (event_id)
            WHERE m.condition_id = %s""", (cid,))
        row = cur.fetchone()
        proposition = _proposition(cur, "poly", cid) if row else None
    if not row:
        not_found("market", cid)
    r = clean(row)
    raw = row["raw"] or {}

    def parsed(key):
        try:
            return json.loads(raw.get(key) or "null")
        except (TypeError, ValueError):
            return None
    volume_24h = raw.get("volume24hr")
    out = {"ticker": cid, "venue": "poly", "slug": r["slug"], "title": r["question"],
           "status": "closed" if r["closed"] else "open", "open_time": r["open_time"],
           "close_time": r["end_date"], "strike_type": r["strike_type"], "strike": r["strike"],
           "volume": r["volume"], "volume_24h": volume_24h, "liquidity": r["liquidity"],
           "outcomes": parsed("outcomes"), "token_ids": parsed("clobTokenIds"),
           "outcome_prices": parsed("outcomePrices"), "yes_token_id": r["yes_token_id"],
           "last_price": raw.get("lastTradePrice"),
           "rules": raw.get("description"), "resolution_source": raw.get("resolutionSource"),
           "event": {"event_ticker": r["event_id"], "slug": r["event_slug"],
                     "title": r["event_title"], "category": r["category"], "tags": r["tags"]},
           "proposition": proposition}
    if include_raw:
        out["raw"] = raw
    out["linked"] = linkview.linked(cid)
    return json_response(out)


@router.get("/markets/{ticker}", tags=["markets"], summary="One market in full")
def market(ticker: str = TICKER,
           include_raw: bool = Query(False, description="add the venue's own payload")):
    if candle_reader.venue_of(ticker) == "poly":
        return _poly_market(ticker, include_raw)
    with read() as cur:
        cur.execute("""
            SELECT m.*, e.series_ticker, e.title AS event_title, e.sub_title, e.category,
                   e.mutually_exclusive, e.strike_period, s.title AS series_title, s.frequency
            FROM kalshi_markets m
            JOIN kalshi_events e USING (event_ticker)
            LEFT JOIN kalshi_series s ON s.series_ticker = e.series_ticker
            WHERE m.ticker = %s""", (ticker,))
        row = cur.fetchone()
        proposition = _proposition(cur, "kalshi", ticker) if row else None
    if not row:
        not_found("market", ticker)
    r = clean(row)
    raw = row["raw"] or {}
    out = {k: r[k] for k in ("ticker", "title", "status", "result", "open_time", "close_time",
                             "strike_type", "strike", "floor_strike", "cap_strike",
                             "volume", "open_interest")}
    out.update({
        "yes_sub_title": raw.get("yes_sub_title"), "no_sub_title": raw.get("no_sub_title"),
        "rules_primary": raw.get("rules_primary"), "rules_secondary": raw.get("rules_secondary"),
        "event": {"event_ticker": r["event_ticker"], "title": r["event_title"],
                  "sub_title": r["sub_title"], "category": r["category"],
                  "mutually_exclusive": r["mutually_exclusive"],
                  "strike_period": r["strike_period"]},
        "series": {"series_ticker": r["series_ticker"], "title": r["series_title"],
                   "frequency": r["frequency"]},
        "volume_24h": _num(raw.get("volume_24h_fp")),
        "last_price": _num(raw.get("last_price_dollars")),
        "proposition": proposition,
        "linked": linkview.linked(ticker),
    })
    if include_raw:
        out["raw"] = raw
    return json_response(out)


EVENT_COLUMNS = ["event_ticker", "series_ticker", "category", "title", "sub_title",
                 "mutually_exclusive", "strike_period", "market_count", "open_market_count",
                 "close_time", "venue"]
EVENT_COUNTS = """
    LEFT JOIN LATERAL (
        SELECT count(*) AS market_count,
               count(*) FILTER (WHERE m.close_time > now()) AS open_market_count,
               max(m.close_time) AS close_time
        FROM kalshi_markets m WHERE m.event_ticker = e.event_ticker) c ON true"""
# Polymarket's events in the same columns: the event id is the ticker, tags
# instead of a series; a market is open until it resolves.
POLY_EVENT_SELECT = """
    SELECT e.event_id AS event_ticker, NULL::text AS series_ticker, e.category, e.title,
           e.slug AS sub_title, NULL::boolean AS mutually_exclusive, NULL::text AS strike_period,
           c.market_count, c.open_market_count, c.close_time, 'poly' AS venue
    FROM {source} e
    LEFT JOIN LATERAL (
        SELECT count(*) AS market_count,
               count(*) FILTER (WHERE m.closed IS NOT TRUE) AS open_market_count,
               max(m.end_date) AS close_time
        FROM poly_markets m WHERE m.event_id = e.event_id) c ON true"""


@router.get("/events", tags=["markets"], summary="Search and filter events")
def events(venue: Literal["kalshi", "poly"] = Query("kalshi", description="kalshi or poly"),
           series: str | None = Query(None, description="series tickers, comma-separated"),
           category: str | None = None,
           q: str | None = Query(None, description="words in the title"),
           status: Literal["open", "closed"] | None = Query(
               None, description="open: has a market still open; closed: has none"),
           limit: int = LIMIT, page_token: str | None = TOKEN, format: Format = FORMAT):
    if venue == "poly":
        return _poly_events(category, q, status, limit, page_token, format)
    where, params = [], []
    if series:
        where.append("e.series_ticker = ANY(%s)")
        params.append(_names(series))
    if category:
        where.append("lower(e.category) = ANY(%s)")
        params.append([c.lower() for c in _names(category)])
    if q:
        where.append("e.title ILIKE %s")
        params.append(f"%{q}%")
    if status:
        where.append(("" if status == "open" else "NOT ") + "EXISTS (SELECT 1 FROM kalshi_markets"
                     " m WHERE m.event_ticker = e.event_ticker AND m.close_time > now())")
    offset = _offset(page_token)
    with read() as cur:
        cur.execute(f"""
            SELECT e.event_ticker, e.series_ticker, e.category, e.title, e.sub_title,
                   e.mutually_exclusive, e.strike_period, c.market_count, c.open_market_count,
                   c.close_time, 'kalshi' AS venue
            FROM (SELECT * FROM kalshi_events e WHERE {' AND '.join(where) or 'true'}
                  ORDER BY e.event_ticker LIMIT %s OFFSET %s) e
            {EVENT_COUNTS}
            ORDER BY e.event_ticker""", params + [limit + 1, offset])
        rows, nxt = _paged([clean(r) for r in cur.fetchall()], limit, offset)
    return table(rows, EVENT_COLUMNS, format, key="events", next_token=nxt)


def _poly_events(category, q, status, limit, page_token, format):
    where, params = [], []
    if category:
        where.append("lower(e.category) = ANY(%s)")
        params.append([c.lower() for c in _names(category)])
    if q:
        where.append("(e.title ILIKE %s OR e.slug ILIKE %s)")
        params += [f"%{q}%", f"%{q}%"]
    if status:
        where.append(("" if status == "open" else "NOT ") + "EXISTS (SELECT 1 FROM poly_markets m"
                     " WHERE m.event_id = e.event_id AND m.closed IS NOT TRUE)")
    offset = _offset(page_token)
    source = (f"(SELECT * FROM poly_events e WHERE {' AND '.join(where) or 'true'}"
              " ORDER BY e.event_id LIMIT %s OFFSET %s)")
    with read() as cur:
        cur.execute(POLY_EVENT_SELECT.format(source=source) + " ORDER BY e.event_id",
                    params + [limit + 1, offset])
        rows, nxt = _paged([clean(r) for r in cur.fetchall()], limit, offset)
    return table(rows, EVENT_COLUMNS, format, key="events", next_token=nxt)


@router.get("/events/{event}", tags=["markets"], summary="An event and all its markets")
def event(event: str = Path(description="a Kalshi event ticker or a Polymarket event id")):
    with read() as cur:
        cur.execute(f"""
            SELECT e.event_ticker, e.series_ticker, e.category, e.title, e.sub_title,
                   e.mutually_exclusive, e.strike_period, c.market_count, c.open_market_count,
                   c.close_time, 'kalshi' AS venue
            FROM kalshi_events e {EVENT_COUNTS} WHERE e.event_ticker = %s""", (event,))
        row = cur.fetchone()
        select = MARKET_SELECT + " WHERE m.event_ticker = %s ORDER BY m.strike NULLS LAST, m.ticker"
        if not row:
            cur.execute(POLY_EVENT_SELECT.format(source="poly_events") + " WHERE e.event_id = %s",
                        (event,))
            row = cur.fetchone()
            select = POLY_SELECT + " WHERE m.event_id = %s ORDER BY m.strike NULLS LAST, ticker"
        if not row:
            not_found("event", event)
        cur.execute(select, (event,))
        markets = [clean(r) for r in cur.fetchall()]
    return json_response({**clean(row), "markets": markets})


SERIES_COLUMNS = ["series_ticker", "category", "title", "frequency"]


@router.get("/series", tags=["markets"], summary="Search and filter series")
def series_list(category: str | None = None,
                frequency: str | None = Query(None, description="e.g. daily, hourly, one_off"),
                q: str | None = Query(None, description="words in the title, or a ticker prefix"),
                limit: int = LIMIT, page_token: str | None = TOKEN, format: Format = FORMAT):
    where, params = [], []
    if category:
        where.append("lower(category) = ANY(%s)")
        params.append([c.lower() for c in _names(category)])
    if frequency:
        where.append("frequency = ANY(%s)")
        params.append(_names(frequency))
    if q:
        where.append("(title ILIKE %s OR series_ticker ILIKE %s)")
        params += [f"%{q}%", f"{q}%"]
    offset = _offset(page_token)
    with read() as cur:
        cur.execute(f"SELECT series_ticker, category, title, frequency FROM kalshi_series"
                    f" WHERE {' AND '.join(where) or 'true'} ORDER BY series_ticker"
                    f" LIMIT %s OFFSET %s", params + [limit + 1, offset])
        rows, nxt = _paged([clean(r) for r in cur.fetchall()], limit, offset)
    return table(rows, SERIES_COLUMNS, format, key="series", next_token=nxt)


@router.get("/series/{series}", tags=["markets"],
            summary="A series, with its counts and latest 100 events")
def series(series: str = Path(description="a series ticker, e.g. KXBTCD")):
    with read() as cur:
        cur.execute("SELECT series_ticker, category, title, frequency FROM kalshi_series"
                    " WHERE series_ticker = %s", (series,))
        row = cur.fetchone()
        if not row:
            not_found("series", series)
        cur.execute("""
            SELECT count(DISTINCT e.event_ticker) AS event_count, count(m.ticker) AS market_count,
                   count(m.ticker) FILTER (WHERE m.close_time > now()) AS open_market_count
            FROM kalshi_events e LEFT JOIN kalshi_markets m USING (event_ticker)
            WHERE e.series_ticker = %s""", (series,))
        counts = cur.fetchone()
        cur.execute(f"""
            SELECT e.event_ticker, e.title, e.sub_title, c.market_count, c.open_market_count,
                   c.close_time
            FROM kalshi_events e {EVENT_COUNTS}
            WHERE e.series_ticker = %s ORDER BY c.close_time DESC NULLS LAST LIMIT 100""",
                    (series,))
        latest = [clean(r) for r in cur.fetchall()]
    return json_response({**clean(row), **counts, "events": latest})


# Counting three million markets takes seconds, so the counts are kept ready,
# in Redis: one API process at a time counts them (whichever takes the lock),
# every CATEGORIES_EVERY seconds, and every process answers from that copy.
CATEGORIES_EVERY = 600
CATEGORIES_SECONDS = 180        # the count's own time limit, not a request's
CATEGORIES_KEY = settings.REDIS_PREFIX + "api:categories"
CATEGORY_COLUMNS = ["category", "series_count", "event_count", "market_count",
                    "open_market_count"]
_categories = {"at": 0.0, "rows": None}


def count_categories():
    with db.cursor() as cur:
        cur.execute(f"SET LOCAL statement_timeout = {CATEGORIES_SECONDS * 1000}")
        # Markets counted per event first, then per category: a third of the
        # time of joining every market to its event.
        cur.execute("""
            SELECT e.category, count(DISTINCT e.series_ticker) AS series_count,
                   count(*) AS event_count, sum(c.n)::bigint AS market_count,
                   sum(c.open)::bigint AS open_market_count
            FROM kalshi_events e
            JOIN (SELECT event_ticker, count(*) AS n,
                         count(*) FILTER (WHERE close_time > now()) AS open
                  FROM kalshi_markets GROUP BY event_ticker) c USING (event_ticker)
            GROUP BY e.category ORDER BY market_count DESC""")
        return [clean(r) for r in cur.fetchall()]


def refresh_categories(force=False):
    """Count again if no other process is, and share the result. Without
    Redis each process keeps its own. `force`: count whoever holds the lock
    (a process just started must not answer from a copy of unknown age)."""
    try:
        r = ratelimit.client()
        took = r.set(CATEGORIES_KEY + ":lock", "1", nx=True, ex=CATEGORIES_EVERY - 30)
        if not took and not force:
            return
    except Exception:
        r = None
    rows = count_categories()
    _categories.update(at=time.time(), rows=rows)
    if r is not None:
        try:
            r.set(CATEGORIES_KEY, json.dumps(rows))
        except Exception:
            pass


def _stored_categories():
    """The shared copy, re-read from Redis at most every 30 seconds."""
    if time.time() - _categories["at"] > 30:
        try:
            raw = ratelimit.client().get(CATEGORIES_KEY)
            if raw:
                _categories.update(at=time.time(), rows=json.loads(raw))
        except Exception:
            pass
    return _categories["rows"]


def keep_categories_fresh(stop):
    """Run in a thread for the life of the API."""
    first = True
    while not stop.is_set():
        try:
            refresh_categories(force=first)
            first = False
        except Exception as exc:
            log.warning("could not count categories: %s: %s", type(exc).__name__, exc)
            try:        # let another process, or the next round, try sooner
                ratelimit.client().delete(CATEGORIES_KEY + ":lock")
            except Exception:
                pass
            stop.wait(60)
            continue
        stop.wait(CATEGORIES_EVERY / 4)


@router.get("/categories", tags=["markets"], summary="Every category, with counts")
def categories(format: Format = FORMAT):
    rows = _stored_categories()
    if rows is None:            # only until the first count after a start finishes
        raise ApiError(503, "not_ready", "the category counts are being made; try again"
                       " in a minute", {"Retry-After": "30"})
    return table(rows, CATEGORY_COLUMNS, format, key="categories")


# ---------------------------------------------------------------------------
# Candles
# ---------------------------------------------------------------------------

Interval = Literal["1m", "5m", "15m", "1h", "4h", "1d"]
INTERVAL = Query("1m", description="1m, 5m, 15m, 1h, 4h or 1d")
FILL = Query("forward", description="forward: a row for every bucket, quiet ones repeating"
             " the last close (filled = true); raw: only buckets with a trade")
START = Query(None, description="ISO 8601 or Unix seconds; default: a day before end")
END = Query(None, description="ISO 8601 or Unix seconds, not included; default: now, or the"
            " market's close")
CANDLE_LIMIT = Query(config.MAX_ROWS, ge=1, le=config.MAX_ROWS)


def _candles(tickers, interval, start, end, fill, limit, page_token):
    a, b = parse_time(start, "start"), parse_time(end, "end")
    with read() as cur:
        return candle_reader.read(cur, tickers, candle_reader.INTERVALS[interval], a, b, fill,
                                  limit, read_token(page_token))


@router.get("/markets/{ticker}/candles", tags=["candles"], summary="Candles for one market")
def market_candles(ticker: str = TICKER, interval: Interval = INTERVAL,
                   start: str | None = START, end: str | None = END,
                   fill: Literal["forward", "raw"] = FILL, limit: int = CANDLE_LIMIT,
                   page_token: str | None = TOKEN, format: Format = FORMAT):
    rows, covered, nxt = _candles([ticker], interval, start, end, fill, limit, page_token)
    for r in rows:
        del r["ticker"]
    cov = covered[ticker]
    headers = {"X-Coverage-From": cov["from"] or "", "X-Coverage-To": cov["to"] or "",
               "X-Coverage-Complete": str(cov["complete"]).lower()}
    return table(rows, candle_reader.COLUMNS, format, key="candles", next_token=nxt,
                 meta={"ticker": ticker, "interval": interval, "fill": fill, "coverage": cov},
                 headers=headers if format != "json" else None)


@router.get("/candles", tags=["candles"],
            summary="Candles for up to 100 markets, as one long table")
def many_candles(tickers: str = Query(description="up to 100, comma-separated"),
                 interval: Interval = INTERVAL, start: str | None = START,
                 end: str | None = END, fill: Literal["forward", "raw"] = FILL,
                 limit: int = CANDLE_LIMIT, page_token: str | None = TOKEN,
                 format: Format = FORMAT):
    names = split_list(tickers, "tickers", 100)
    rows, covered, nxt = _candles(names, interval, start, end, fill, limit, page_token)
    return table(rows, ["ticker"] + candle_reader.COLUMNS, format, key="candles", next_token=nxt,
                 meta={"interval": interval, "fill": fill, "coverage": covered})


@router.get("/markets/{ticker}/bars", tags=["candles"],
            summary="Bars of a few seconds, made from trades when asked (not stored)")
def market_bars(ticker: str = TICKER,
                seconds: int = Query(5, description="seconds per bar: 1, 5, 10, 15 or 30"),
                start: str | None = Query(None, description="ISO 8601 or Unix seconds;"
                                          " default: an hour before end"),
                end: str | None = END, fill: Literal["forward", "raw"] = FILL,
                format: Format = FORMAT):
    """Kalshi's candles stop at a minute, so these are made from the market's
    trades for this request, downloaded from the venue (one request per 1,000
    trades). Nothing is saved. A window is at most 24 hours and 20,000 bars.
    Prices are on the candles' scale (Polymarket: its first outcome); volume
    is contracts on Kalshi, shares on Polymarket; `trades` counts the fills."""
    rows, meta = bar_maker.bars(ticker, seconds, parse_time(start, "start"),
                                parse_time(end, "end"), fill)
    return table(rows, bar_maker.COLUMNS, format, key="bars", meta=meta)


LATEST_COLUMNS = ["ticker", "status", "close_time", "volume", "volume_24h", "open_interest",
                  "last_price", "as_of"]


def _latest(tickers):
    """The catalogue's own view of each market. Discovery reads every open
    market about once a minute and keeps a market's copy whenever its volume
    moves, so last_price is the last trade's price as of `as_of`. (Quotes are
    not kept fresh this way: the venues' own order books have them.)"""
    with read() as cur:
        cur.execute("""
            SELECT q.n, m.ticker, m.status, m.close_time, m.volume,
                   (m.raw->>'volume_24h_fp')::numeric AS volume_24h, m.open_interest,
                   (m.raw->>'last_price_dollars')::numeric AS last_price
            FROM unnest(%s::text[]) WITH ORDINALITY AS q(ticker, n)
            JOIN kalshi_markets m USING (ticker)
            UNION ALL
            SELECT q.n, m.condition_id, CASE WHEN m.closed THEN 'closed' ELSE 'open' END,
                   m.end_date, m.volume, (m.raw->>'volume24hr')::numeric, NULL::numeric,
                   (m.raw->>'lastTradePrice')::numeric
            FROM unnest(%s::text[]) WITH ORDINALITY AS q(ticker, n)
            JOIN poly_markets m ON m.condition_id = q.ticker
            ORDER BY n""", (tickers, tickers))
        rows = [{k: v for k, v in clean(r).items() if k != "n"} for r in cur.fetchall()]
    as_of = catalogue_read_at()
    for r in rows:
        r["as_of"] = as_of.get("poly" if r["ticker"].startswith("0x") else "kalshi")
    return rows


def catalogue_read_at():
    """When discovery last finished reading each venue's open markets."""
    try:
        raw = ratelimit.client().get(settings.REDIS_PREFIX + "catalogue:read_at")
        return {k: iso(v) for k, v in json.loads(raw).items()} if raw else {}
    except Exception:
        return {}


@router.get("/markets/{ticker}/latest", tags=["markets"],
            summary="The market's last traded price and volume, as the catalogue last read them")
def market_latest(ticker: str = TICKER):
    rows = _latest([ticker])
    if not rows:
        not_found("market", ticker)
    return json_response(rows[0])


@router.get("/latest", tags=["markets"], summary="The last traded price of up to 1,000 markets")
def latest(tickers: str = Query(description="up to 1,000, comma-separated"),
           format: Format = FORMAT):
    names = split_list(tickers, "tickers", 1000)
    rows = _latest(names)
    found = {r["ticker"] for r in rows}
    missing = [t for t in names if t not in found]
    if missing:
        raise ApiError(404, "not_found", "not in the catalogue: " + ", ".join(missing[:20]))
    return table(rows, LATEST_COLUMNS, format, key="latest")


LINK_COLUMNS = ["kalshi_ticker", "kalshi_title", "kalshi_yes", "poly_condition_id", "poly_title",
                "poly_outcome", "poly_outcome_index", "relation", "method", "confidence", "settles",
                "note", "status", "kalshi_bid", "kalshi_ask", "poly_bid", "poly_ask", "gap", "edge",
                "kalshi_close_time", "poly_close_time", "category"]


def _flat(l):
    k, p = l["kalshi"], l["poly"]
    return {"kalshi_ticker": k["ticker"], "kalshi_title": k["title"], "kalshi_yes": k["yes"],
            "poly_condition_id": p["condition_id"], "poly_title": p["title"], "poly_outcome": p["outcome"],
            "poly_outcome_index": p["outcome_index"], "relation": l["relation"], "method": l["method"],
            "confidence": l["confidence"], "settles": l["settles"], "note": l["note"], "status": l["status"],
            "kalshi_bid": k["bid"], "kalshi_ask": k["ask"], "poly_bid": p["bid"], "poly_ask": p["ask"],
            "gap": l["gap"], "edge": l["edge"], "kalshi_close_time": k["close_time"],
            "poly_close_time": p["close_time"], "category": k["category"]}


@router.get("/links", tags=["links"], summary="The same market on both venues")
def links_list(status: str | None = Query(None, description="auto, confirmed, rejected (comma-separated);"
                                                            " default: all but rejected"),
               method: str | None = Query(None, description="sports, crypto, fed, events, general"),
               settles: str | None = Query(None, description="same, differs, unknown"),
               q: str | None = Query(None, description="words in either title, or a Kalshi ticker"),
               category: str | None = None,
               include_closed: bool = Query(False, description="also links whose markets have closed"),
               sort: Literal["gap", "edge", "closes", "volume"] = Query("gap"),
               limit: int = Query(500, ge=1, le=20000), offset: int = Query(0, ge=0),
               format: Format = FORMAT):
    """Each link: a Kalshi market and the Polymarket outcome that pays exactly
    when its YES pays (`relation` opposite: Polymarket's No), how it settles on
    each venue, a person's review, and both venues' listed best bid and ask in
    Kalshi-YES terms. `edge` is what buying the cheaper side on each venue
    leaves of a dollar before fees (negative: no arbitrage)."""
    rows, total = linkview.pairs(
        status=_names(status) if status else None, method=_names(method) if method else None,
        settles=_names(settles) if settles else None, q=q, category=category,
        open_only=not include_closed, sort=sort, limit=limit, offset=offset)
    if format == "json":
        return json_response({"total": total, "links": rows})
    return table([_flat(l) for l in rows], LINK_COLUMNS, format, key="links")


STAKE_COLUMNS = ["event_id", "sport", "league", "home", "away", "starts_at", "market", "line", "side", "odds",
                 "implied", "margin", "fair", "suspended", "stale", "started", "read_at", "kalshi_ticker",
                 "kalshi_side", "kalshi_bid", "kalshi_ask", "status", "settles", "edge"]


def _flat_stake(o):
    k = o["kalshi"] or {}
    return {**o, "kalshi_ticker": k.get("ticker"), "kalshi_side": k.get("side"), "kalshi_bid": k.get("bid"),
            "kalshi_ask": k.get("ask"), "status": k.get("status"), "settles": k.get("settles")}


@router.get("/stake/odds", tags=["stake"], summary="Stake's odds, beside the Kalshi market that asks the same")
def stake_odds(league: str | None = None,
               q: str | None = Query(None, description="words in either team's name"),
               linked: bool | None = Query(None, description="only outcomes with (or without) a Kalshi market"),
               status: str | None = Query(None, description="the link's review: auto, confirmed, rejected"),
               include_started: bool = Query(False, description="also games that have begun"),
               limit: int = Query(5000, ge=1, le=20000), offset: int = Query(0, ge=0),
               format: Format = FORMAT):
    """One row per outcome. Empty while no source is set (`enabled` false).
    `implied` is 1 / odds, `fair` the same with the book's `margin` taken out.
    Kalshi's bid and ask are in this outcome's terms. `edge` is what backing
    the outcome on Stake and buying its opposite on Kalshi leaves of a dollar,
    before fees, and only if both settle alike, which nobody has checked
    (`settles` is unknown); none once the odds are over 15 minutes old."""
    rows = stake.outcomes(league=league, q=q, linked=linked, status=_names(status) if status else None,
                          include_started=include_started)
    page = rows[offset:offset + limit]
    if format == "json":
        return json_response({**stake.summary(), "total": len(rows), "odds": page})
    return table([_flat_stake(o) for o in page], STAKE_COLUMNS, format, key="odds")


@router.get("/markets/{ticker}/linked", tags=["links"],
            summary="The same market on the other venue")
def market_linked(ticker: str = TICKER):
    return json_response({"ticker": ticker, "linked": linkview.linked(ticker)})


@router.get("/markets/{ticker}/similar", tags=["markets"],
            summary="The markets nearest to this one, on either venue")
def market_similar(ticker: str = TICKER,
                   limit: int = Query(50, ge=1, le=1000),
                   venue: Literal["kalshi", "poly", "all"] = Query(
                       "all", description="search Kalshi, Polymarket or both"),
                   status: Literal["open", "closed", "all"] = Query(
                       "open", description="markets still open, closed, or both"),
                   max_cosine: float | None = Query(
                       0.3, ge=0, le=2, description="largest text distance (cosine) kept;"
                       " 0 = same wording"),
                   max_days: float | None = Query(
                       None, ge=0, description="largest gap in days between the dates the"
                       " questions turn on"),
                   max_level: float | None = Query(
                       None, ge=0, description="largest relative gap between thresholds,"
                       " e.g. 0.1 = 10%"),
                   gates: str | None = Query(
                       None, description="subject, keywords (comma-separated): drop pairs"
                       " about a different subject, or whose key words or names differ"),
                   w_wording: float = Query(1.0, ge=0, le=10, description="weight of the"
                                            " wording gap (cosine)"),
                   w_days: float = Query(0.10, ge=0, le=10, description="weight per year"
                                         " between the dates the questions turn on"),
                   w_strike: float = Query(0.50, ge=0, le=10, description="weight of the"
                                           " relative gap between thresholds"),
                   w_opposite: float = Query(0.05, ge=0, le=10, description="added where"
                                             " one asks above and the other below"),
                   w_name: float = Query(0.40, ge=0, le=10, description="weight of the gap"
                                         " between named outcomes; 0 = names do not count"),
                   format: Format = FORMAT):
    """Nearest first, by one distance made of the text, timing, level, side and
    name gaps (each also given on its own), each with a weight you can set. See /docs for the formula. `relation` reads
    how the two questions relate, from their fields; it filters nothing."""
    wanted = set(_names(gates) or [])
    unknown = wanted - {"subject", "keywords"}
    if unknown:
        raise ApiError(400, "invalid_parameter",
                       f"gates: subject and/or keywords, not {', '.join(sorted(unknown))}")
    with read() as cur:
        weights = {"text": w_wording, "days": w_days, "level": w_strike,
                   "opposite": w_opposite, "name": w_name}
        rows, me = similar_markets.similar(cur, ticker, limit, venue, status, max_cosine,
                                           max_days, max_level, wanted, weights)
    asked = {k: me.get(k) for k in ("venue", "kind", "subject", "entity", "comparator", "low",
                                     "high", "unit", "when", "when_kind", "template")}
    return table(rows, similar_markets.COLUMNS, format, key="markets",
                 meta={"ticker": ticker, "market": clean(asked),
                       "limits": {"max_cosine": max_cosine, "max_days": max_days,
                                  "max_level": max_level, "gates": sorted(wanted),
                                  "venue": venue, "status": status},
                       "weights": {"wording": w_wording, "days": w_days, "strike": w_strike,
                                   "opposite": w_opposite, "name": w_name}})


TRADE_COLUMNS = ["ts", "outcome", "side", "price", "yes_price", "size", "notional", "wallet",
                 "tx_hash"]


@router.get("/markets/{ticker}/trades", tags=["candles"],
            summary="One Polymarket market's trades, downloaded when asked, oldest first")
def market_trades(ticker: str = TICKER, start: str | None = START, end: str | None = END,
                  limit: int = CANDLE_LIMIT, format: Format = FORMAT):
    """Each row is one taker's order as filled: `price` in the token traded,
    `yes_price` the same trade as a price of the market's first outcome,
    `size` in shares, `notional` the USDC paid. `wallet` is the taker's
    Polymarket proxy wallet; `tx_hash` the Polygon transaction. Read from
    Polymarket's trade list (newest first) back to `start` -- default: an
    hour before `end` -- and at most `limit` of the newest come back."""
    if candle_reader.venue_of(ticker) != "poly":
        raise ApiError(400, "invalid_parameter", "trades are for Polymarket markets"
                       " (condition ids, 0x...); for Kalshi use /bars or /candles")
    b = parse_time(end, "end") or time.time()
    a = parse_time(start, "start") or b - 3600
    if a >= b:
        raise ApiError(400, "invalid_parameter", "start must be before end")
    with read() as cur:
        cur.execute("SELECT yes_token_id FROM poly_markets WHERE condition_id = %s", (ticker,))
        m = cur.fetchone()
    if not m:
        not_found("market", ticker)
    got, cursor, more = [], None, False
    while True:
        try:
            page, cursor = venues.poly_trades(ticker, cursor)
        except venues.VenueError as exc:
            raise ApiError(502, "venue_error", f"Polymarket did not answer: {exc}") from None
        got += [t for t in page if a <= int(t["timestamp"]) < b]
        if len(got) > limit:
            more = True
            break
        if not cursor or not page or int(page[-1]["timestamp"]) < a:
            break
    got = got[:limit]
    got.reverse()                                   # oldest first
    rows = []
    for t in got:
        yes = m["yes_token_id"] is None or str(t.get("token_id")) == str(m["yes_token_id"])
        price, size = float(t["price"]), float(t["size"])
        rows.append({"ts": iso(int(t["timestamp"])), "outcome": 0 if yes else 1,
                     "side": t.get("side"), "price": price,
                     "yes_price": price if yes else round(1 - price, 6),
                     "size": size, "notional": round(size * price, 6),
                     "wallet": t.get("proxy_wallet"), "tx_hash": t.get("transaction_hash")})
    return table(rows, TRADE_COLUMNS, format, key="trades",
                 meta={"ticker": ticker, "start": iso(a), "end": iso(b), "truncated": more,
                       "source": "downloaded from Polymarket for this request"})


# ---------------------------------------------------------------------------
# Collection state
# ---------------------------------------------------------------------------

@router.get("/checks", tags=["collection"], summary="The daily data check's newest runs")
def checks(runs: int = Query(1, ge=1, le=60, description="how many daily runs, newest first"),
           format: Format = FORMAT):
    """One row per check per run (check.py): ok, warn or fail, a one-line
    value and the detail behind it."""
    with read() as cur:
        cur.execute("""
            SELECT run_at, name, status, value, detail FROM checks
            WHERE run_at IN (SELECT DISTINCT run_at FROM checks ORDER BY run_at DESC LIMIT %s)
            ORDER BY run_at DESC,
                     CASE status WHEN 'fail' THEN 0 WHEN 'warn' THEN 1 ELSE 2 END, name""", (runs,))
        rows = [clean(r) for r in cur.fetchall()]
    if format != "json":                # one text column; the details differ per check
        for r in rows:
            r["detail"] = json.dumps(r["detail"])
    return table(rows, ["run_at", "name", "status", "value", "detail"], format, key="checks")


@router.get("/status", tags=["collection"],
            summary="Can the venues be reached, and how current is the catalogue?")
def status():
    now = time.time()
    out = {"time": iso(now), "catalogue_read_at": catalogue_read_at()}
    r = ratelimit.client()
    for venue, host in (("kalshi", settings.KALSHI_API_URL.split("/")[2]),
                        ("poly", "data-api.polymarket.com")):
        try:
            down = r.get(f"{settings.REDIS_PREFIX}down:{host}")
            used = {s: ratelimit.used(s, 1, venue) for s in ratelimit.SHARE}
            factor = ratelimit.factor(venue)
        except Exception as exc:
            down, used, factor = None, {}, None
            out["redis_error"] = type(exc).__name__
        limit = (settings.KALSHI_REQUESTS_PER_MIN if venue == "kalshi"
                 else settings.POLY_REQUESTS_PER_MIN)
        out[venue] = {"reachable": down is None,
                      "unreachable_since": iso(float(down)) if down else None,
                      "budget": {"requests_per_min": limit, "factor": factor,
                                 "used_last_minute": used}}
    with read() as cur:
        cur.execute("""
            SELECT (SELECT reltuples::bigint FROM pg_class
                    WHERE oid = 'kalshi_markets'::regclass) AS kalshi,
                   (SELECT reltuples::bigint FROM pg_class
                    WHERE oid = 'poly_markets'::regclass) AS poly,
                   (SELECT count(*) FROM market_links WHERE status <> 'rejected') AS links""")
        c = cur.fetchone()
    out["catalogue"] = {"kalshi_markets_about": c["kalshi"], "poly_markets_about": c["poly"],
                        "linked_pairs": c["links"]}
    return json_response(out)
