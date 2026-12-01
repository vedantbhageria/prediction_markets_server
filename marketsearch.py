"""Finding open markets by any word: title, ticker, or what the market is about.

    python marketsearch.py tennis        # what the index answers
    python marketsearch.py --build       # make it now

"tennis" is in few titles ("Simona Ogescu wins"), but it is on the market's
series (Kalshi: title, tags, category) or event (Polymarket: tags, category).
All of that is put into one small full-text index (SQLite FTS5, a file in
data/state) of every open market on both venues, made anew every REBUILD
seconds by the viewer. Each word typed matches the start of a word, in any
order, accents ignored; the busiest in the last day come first. Asking takes
milliseconds and never touches PostgreSQL.

Prices are the venues' listed best bid and ask as of the last catalogue read
before the index was made, so up to REBUILD and a read old.
"""

import json
import os
import re
import sqlite3
import sys
import threading
import time
from contextlib import closing

import db
import paths

FILE = paths.state("search.db")
REBUILD = 600
# Labels that say nothing of what a market is about.
JUNK = {"hide-from-new", "recurring", "games", "all", "featured", "up-or-down", "pre-market", "rewards-20-4pt5-50"}
KALSHI = """
    SELECT m.ticker AS id, m.title, COALESCE(m.raw->>'yes_sub_title', '') AS sub, e.title AS about,
           COALESCE(s.title, '') || ' ' || COALESCE(e.category, '') AS topic, s.tags, e.category,
           (m.raw->>'volume_24h_fp')::float AS v24, EXTRACT(EPOCH FROM m.close_time) AS closes,
           (m.raw->>'yes_bid_dollars')::float AS bid, (m.raw->>'yes_ask_dollars')::float AS ask
    FROM kalshi_markets m JOIN kalshi_events e USING (event_ticker)
    LEFT JOIN kalshi_series s USING (series_ticker)
    WHERE m.close_time > now()"""
POLY = """
    SELECT m.condition_id AS id, m.question AS title, '' AS sub, e.title AS about,
           COALESCE(e.category, '') AS topic, e.tags, e.category,
           (m.raw->>'volume24hr')::float AS v24, EXTRACT(EPOCH FROM m.end_date) AS closes,
           (m.raw->>'bestBid')::float AS bid, (m.raw->>'bestAsk')::float AS ask
    FROM poly_markets m LEFT JOIN poly_events e USING (event_id)
    WHERE m.closed IS NOT TRUE"""
# Two words that are another thing together: "tennis" must not bring table tennis.
COMPOUND = re.compile(r"\b(table)[\s_-]+(tennis)\b", re.I)
# The picker's buttons, in this order, where there is anything under them.
BUTTONS = ("Tennis", "Football", "Basketball", "Soccer", "Baseball", "Hockey", "Golf", "Cricket", "MMA", "Esports", "Politics",
           "Elections", "Crypto", "Bitcoin", "Fed", "Economics", "Financials", "Weather", "AI", "Entertainment")
WORD = re.compile(r"[^\W_]+", re.UNICODE)
_building = threading.Lock()


def _rows(venue, sql):
    """The open markets, read a few thousand at a time."""
    with db.connection() as conn:
        with conn.cursor(name=f"search_{venue}") as cur:
            cur.itersize = 5000
            cur.execute(sql)
            for r in cur:
                yield (venue, *r)


def build(path=None):
    """Make the index anew and put it in the old one's place. Returns the
    number of markets."""
    path = str(path or FILE)
    tmp = f"{path}.{os.getpid()}.tmp"
    if os.path.exists(tmp):
        os.remove(tmp)
    with _building, closing(sqlite3.connect(tmp)) as c:
        c.executescript("""
            PRAGMA journal_mode = OFF; PRAGMA synchronous = OFF;
            CREATE TABLE m (n INTEGER PRIMARY KEY, id TEXT, venue TEXT, title TEXT, sub TEXT, v24 REAL,
                            closes REAL, bid REAL, ask REAL);
            CREATE VIRTUAL TABLE f USING fts5(t, content='', tokenize='unicode61 remove_diacritics 2', prefix='2 3 4');
            CREATE TABLE made (at REAL, n INTEGER);""")
        n = 0
        for venue, sql in (("kalshi", KALSHI), ("poly", POLY)):
            for _, ident, title, sub, about, topic, tags, category, v24, closes, bid, ask in _rows(venue, sql):
                n += 1
                tags = [t for t in (tags or []) if t and t.lower() not in JUNK]
                sub = "" if (sub or "").lower() in ("yes", "no") else (sub or "")
                if sub and sub.lower() in (title or "").lower():
                    sub = ""
                c.execute("INSERT INTO m VALUES (?,?,?,?,?,?,?,?,?)",
                          (n, ident, venue, title or ident, sub, float(v24 or 0), float(closes) if closes else None,
                           float(bid) if bid else None, float(ask) if ask and float(ask) < 1 else None))
                c.execute("INSERT INTO f (rowid, t) VALUES (?, ?)",
                          (n, joined(" ".join(x for x in (title, sub, about, topic, " ".join(tags), ident) if x))))
        c.execute("CREATE INDEX m_v24 ON m (v24 DESC)")
        c.execute("INSERT INTO made VALUES (?, ?)", (time.time(), n))
        c.commit()
    os.replace(tmp, path)
    return n


def joined(text):
    return COMPOUND.sub(lambda m: m.group(1) + m.group(2), text)


def words(q):
    """What was typed as an FTS query: every word, each as the start of one."""
    return " ".join(f'"{w}"*' for w in WORD.findall(joined(q or ""))[:8])


def _open(path=None):
    c = sqlite3.connect(f"file:{path or FILE}?mode=ro&immutable=1", uri=True)
    c.row_factory = sqlite3.Row
    return c


def find(q="", venue=None, limit=50, offset=0, path=None):
    """{"rows", "total", "kalshi", "poly", "made"}: the open markets for these
    words (all, when none), busiest first. None when there is no index."""
    match = words(q)
    if (q or "").strip() and not match:
        return {"rows": [], "total": 0, "kalshi": 0, "poly": 0, "made": None}
    source = "f JOIN m ON m.n = f.rowid WHERE f MATCH ?" if match else "m WHERE 1"
    args = [match] if match else []
    try:
        with closing(_open(path)) as c:
            counts = {r["venue"]: r["k"] for r in c.execute(
                f"SELECT m.venue, count(*) AS k FROM {source} GROUP BY 1", args)}
            only, more = (" AND m.venue = ?", [venue]) if venue in ("kalshi", "poly") else ("", [])
            rows = [dict(r) for r in c.execute(
                f"SELECT m.id, m.venue, m.title, m.sub, m.v24, m.closes, m.bid, m.ask FROM {source}{only}"
                " ORDER BY m.v24 DESC, m.n LIMIT ? OFFSET ?", args + more + [limit, offset])]
            made = c.execute("SELECT at FROM made").fetchone()["at"]
    except sqlite3.Error:
        return None
    k, p = counts.get("kalshi", 0), counts.get("poly", 0)
    return {"rows": rows, "total": {"kalshi": k, "poly": p}.get(venue, k + p), "kalshi": k, "poly": p, "made": made}


def topics(path=None):
    """The picker's buttons that have open markets under them."""
    try:
        with closing(_open(path)) as c:
            return [b for b in BUTTONS if c.execute("SELECT 1 FROM f WHERE f MATCH ? LIMIT 1", (words(b),)).fetchone()]
    except sqlite3.Error:
        return []


def age(path=None):
    """Seconds since the index was made, or None."""
    try:
        with closing(_open(path)) as c:
            return time.time() - c.execute("SELECT at FROM made").fetchone()["at"]
    except sqlite3.Error:
        return None


def keep(stop):
    """Made anew every REBUILD seconds, for as long as the viewer runs."""
    while not stop.is_set():
        old = age()
        wait = REBUILD - old if old is not None else 0
        if wait > 0:
            stop.wait(min(wait, 60))
            continue
        try:
            build()
        except Exception as exc:
            print(f"search index not made: {type(exc).__name__}: {exc}", flush=True)
            stop.wait(60)


if __name__ == "__main__":
    if "--build" in sys.argv:
        s = time.time()
        print(f"{build():,} markets in {time.time() - s:.1f}s")
    else:
        s = time.time()
        got = find(" ".join(sys.argv[1:]), limit=15)
        print(json.dumps(got and {**got, "rows": [(r["venue"], r["title"], r["sub"]) for r in got["rows"]]}, indent=1),
              f"{(time.time() - s) * 1000:.0f} ms")
