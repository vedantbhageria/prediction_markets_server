"""Database side of the catalogue: schema setup, upserts, old rows out.

Only the catalogue (markets, events, series), the pairs and the search's
records are stored. Candles and trades are downloaded when asked for and kept
in Redis for a while (ondemand.py), never here.
"""

import hashlib
import time
from datetime import datetime, timedelta, timezone

from psycopg2 import errors
from psycopg2.extras import execute_values

import db
import paths
from db import connection

SCHEMA_LOCK = 72405210          # pg_advisory_lock key: one schema check at a time
SCHEMA_TRIES = 5
SCHEMA_WAIT = "20s"             # the longest a layout change waits for a table

VECTOR_SQL = paths.ROOT / "vector.sql"


def _schema_mark():
    """What the layout files say now (and which extensions they apply to)."""
    h = hashlib.sha256()
    for path in (paths.SCHEMA, VECTOR_SQL):
        h.update(path.read_bytes())
    h.update(f"{has_vector()}".encode())
    return h.hexdigest()


def _schema_applied():
    """The mark of the layout this schema last had applied, or None.

    Looked up in the current schema only: the tests put their own schema in
    front of public on the search path, and an unqualified name would find
    public's mark -- the layout would then never be made in the test's schema,
    and every write would land in the real tables (25 Nov 2026)."""
    r = db.query("SELECT current_schema() AS s,"
                 " to_regclass(quote_ident(current_schema()) || '.schema_applied') AS t")[0]
    if not r["t"]:
        return None
    rows = db.query(f'SELECT mark FROM "{r["s"]}".schema_applied')
    return rows[0]["mark"] if rows else None


def ensure_schema():
    """Tables, then the vector search's layer if pgvector is enabled.

    The layout files are applied only when they have changed since they were
    last applied here (schema_applied remembers), so a program starting does
    not touch the layout at all: applying it takes exclusive locks, and doing
    that on every start deadlocked with programs that were writing. When they
    have changed, programs starting together take turns, the change gives up
    on a table it cannot have within SCHEMA_WAIT rather than queueing every
    reader behind it, and is tried again.
    """
    mark = _schema_mark()
    if _schema_applied() == mark:
        return
    pool = db.get_pool()
    holder = pool.getconn()
    holder.autocommit = True
    try:
        with holder.cursor() as cur:
            cur.execute("SELECT pg_advisory_lock(%s)", (SCHEMA_LOCK,))
        if _schema_applied() == mark:       # another program applied it while this one waited
            return
        for attempt in range(1, SCHEMA_TRIES + 1):
            try:
                _ensure_schema()
                break
            except (errors.DeadlockDetected, errors.LockNotAvailable) as exc:
                if attempt == SCHEMA_TRIES:
                    raise
                print(f"layout change could not get a table ({type(exc).__name__});"
                      f" trying again in {5 * attempt}s", flush=True)
                time.sleep(5 * attempt)
        with connection() as conn:
            with conn.cursor() as cur:
                cur.execute("CREATE TABLE IF NOT EXISTS schema_applied (only_row boolean PRIMARY KEY"
                            " DEFAULT true CHECK (only_row), mark text NOT NULL,"
                            " at timestamptz NOT NULL DEFAULT now())")
                cur.execute("INSERT INTO schema_applied (mark) VALUES (%s) ON CONFLICT (only_row)"
                            " DO UPDATE SET mark = EXCLUDED.mark, at = now()", (mark,))
    finally:
        try:
            with holder.cursor() as cur:
                cur.execute("SELECT pg_advisory_unlock(%s)", (SCHEMA_LOCK,))
        finally:
            holder.autocommit = False
            pool.putconn(holder)


def has_vector():
    """Is pgvector enabled in this database? (Enabling it needs a superuser.)"""
    return bool(db.query("SELECT 1 FROM pg_extension WHERE extname = 'vector'"))


def _ensure_schema():
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute(f"SET LOCAL lock_timeout = '{SCHEMA_WAIT}'")
            cur.execute(paths.SCHEMA.read_text(encoding="utf-8"))
    if has_vector():
        with connection() as conn:
            with conn.cursor() as cur:
                cur.execute(f"SET LOCAL lock_timeout = '{SCHEMA_WAIT}'")
                cur.execute(VECTOR_SQL.read_text(encoding="utf-8"))


def upsert(cur, table, columns, rows, key, watch):
    """Insert rows, refreshing existing ones only if a `watch` column differs.

    The catalogue is re-read every few minutes and most of it has not moved;
    rewriting 100k unchanged rows each time would be pure table bloat.
    """
    rows = list({row[columns.index(key)]: row for row in rows}.values())
    if not rows:
        return 0
    sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns if c != key)
    guard = " OR ".join(f"t.{c} IS DISTINCT FROM EXCLUDED.{c}" for c in watch)
    execute_values(cur, f"INSERT INTO {table} AS t ({', '.join(columns)}) VALUES %s"
                        f" ON CONFLICT ({key}) DO UPDATE SET {sets} WHERE {guard}",
                   rows, page_size=500)
    return len(rows)


def _has_table(cur, name):
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (name,))
    return cur.fetchone()[0]


PRUNE_BATCH = 500           # markets deleted per transaction


def _prune_markets(cutoff, counts, stop=None):
    """Markets closed before `cutoff`, a batch at a time: each batch is its
    own short transaction, so a pass that is interrupted keeps what it has
    done.

    Polymarket's end_date is nominal -- plenty of markets trade on past it --
    so there the market also has to be marked closed.
    """
    venues = [
        ("SELECT ticker FROM kalshi_markets WHERE close_time < %s ORDER BY close_time LIMIT %s",
         "kalshi markets", "DELETE FROM kalshi_markets WHERE ticker = ANY(%s)"),
        ("SELECT condition_id FROM poly_markets WHERE closed IS TRUE AND end_date < %s"
         " ORDER BY end_date LIMIT %s",
         "poly markets", "DELETE FROM poly_markets WHERE condition_id = ANY(%s)"),
    ]
    for pick, label, delete in venues:
        while stop is None or not stop.is_set():      # a stop is taken between batches
            with connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(pick, (cutoff, PRUNE_BATCH))
                    ids = sorted(r[0] for r in cur.fetchall())
                    if not ids:
                        break
                    cur.execute(delete, (ids,))
                    counts[label] = counts.get(label, 0) + cur.rowcount


def prune(days, stop=None):
    """Drop every market that closed more than `days` ago, and what was only
    there for it. Returns {what: rows deleted}. Every step commits by itself."""
    if days <= 0:
        return {}
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    counts = {}
    _prune_markets(cutoff, counts, stop)
    if stop is not None and stop.is_set():
        return {k: v for k, v in counts.items() if v}   # the rest on the next pass
    steps = [
        ("kalshi events", "DELETE FROM kalshi_events e WHERE NOT EXISTS"
                          " (SELECT 1 FROM kalshi_markets m WHERE m.event_ticker = e.event_ticker)", False),
        ("poly events", "DELETE FROM poly_events e WHERE NOT EXISTS"
                        " (SELECT 1 FROM poly_markets p WHERE p.event_id = e.event_id)", False),
        ("api requests", "DELETE FROM api_requests WHERE at < now() - interval '30 days'", False),
    ]
    # The search records (match.py) of markets that went: only looked for when
    # markets did, as each is a pass over every record.
    if counts.get("kalshi markets"):
        steps.append(("kalshi records",
                      "DELETE FROM propositions p WHERE p.venue = 'kalshi' AND NOT EXISTS"
                      " (SELECT 1 FROM kalshi_markets m WHERE m.ticker = p.market_id)", False))
    if counts.get("poly markets"):
        steps.append(("poly records",
                      "DELETE FROM propositions p WHERE p.venue = 'poly' AND NOT EXISTS"
                      " (SELECT 1 FROM poly_markets m WHERE m.condition_id = p.market_id)", False))
    for label, sql, dated in steps:
        with connection() as conn:
            with conn.cursor() as cur:
                if label.endswith("records") and not _has_table(cur, "propositions"):
                    continue
                cur.execute(sql, (cutoff,) if dated else None)
                if cur.rowcount:
                    counts[label] = cur.rowcount
    return {k: v for k, v in counts.items() if v}
