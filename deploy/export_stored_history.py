"""Copy the tables of the always-on collection (until 25 Nov 2026) to
compressed CSV files before they are dropped. Reads only.

    nice -n 19 ionice -c3 .venv/bin/python deploy/export_stored_history.py [DIR]

DIR defaults to ~/archive/stored_history. One <table>.csv.gz per table (a
header row, then every row, as PostgreSQL's COPY writes CSV), all read in one
transaction so they are one moment's snapshot, and manifest.json with each
table's row count, size and columns -- which drop_stored_history.py checks
before it drops anything. A table already exported (in the manifest) is not
read again, so a run cut short carries on.

To load one back:   CREATE TABLE ... ; \\copy t FROM PROGRAM 'zcat t.csv.gz' CSV HEADER
"""

import gzip
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import db  # noqa: E402

TABLES = ["kalshi_tracking", "kalshi_scans", "poly_tracking", "poly_feed", "poly_last_price",
          "poly_dirty", "api_jobs", "kalshi_observations", "poly_candles", "kalshi_candles",
          "poly_trades"]


class Counting:
    """A file-like sink for COPY: gzips what it is given and counts lines."""

    def __init__(self, path):
        self.f = gzip.open(path, "wb", compresslevel=6)
        self.lines = 0
        self.bytes = 0

    def write(self, data):
        if isinstance(data, str):
            data = data.encode()
        self.lines += data.count(b"\n")
        self.bytes += len(data)
        self.f.write(data)

    def close(self):
        self.f.close()


def main():
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else Path.home() / "archive" / "stored_history"
    out.mkdir(parents=True, exist_ok=True)
    manifest_path = out / "manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {"tables": {}}
    conn = db.get_pool().getconn()
    try:
        conn.set_session(isolation_level="REPEATABLE READ", readonly=True)
        with conn.cursor() as cur:
            cur.execute("SET statement_timeout = 0")
            cur.execute("SET timescaledb.max_tuples_decompressed_per_dml_transaction = 0")
            for table in TABLES:
                if table in manifest["tables"]:
                    print(f"{table}: done before, skipped", flush=True)
                    continue
                cur.execute("SELECT to_regclass(%s) IS NOT NULL", (table,))
                if not cur.fetchone()[0]:
                    print(f"{table}: not in this database", flush=True)
                    continue
                cur.execute("SELECT column_name FROM information_schema.columns WHERE"
                            " table_schema = current_schema() AND table_name = %s"
                            " ORDER BY ordinal_position", (table,))
                columns = [r[0] for r in cur.fetchall()]
                started = time.time()
                tmp = out / f"{table}.csv.gz.part"
                sink = Counting(tmp)
                cur.copy_expert(f'COPY (SELECT * FROM "{table}") TO STDOUT WITH (FORMAT csv, HEADER)', sink)
                sink.close()
                os.replace(tmp, out / f"{table}.csv.gz")
                manifest["tables"][table] = {
                    "rows": sink.lines - 1, "csv_bytes": sink.bytes,
                    "gz_bytes": (out / f"{table}.csv.gz").stat().st_size,
                    "columns": columns, "seconds": round(time.time() - started)}
                manifest["exported_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
                manifest_path.write_text(json.dumps(manifest, indent=1))
                print(f"{table}: {sink.lines - 1:,} rows, {sink.bytes / 1e9:.2f} GB as CSV,"
                      f" {manifest['tables'][table]['gz_bytes'] / 1e9:.2f} GB compressed,"
                      f" {time.time() - started:.0f}s", flush=True)
        conn.rollback()
    finally:
        db.get_pool().putconn(conn)
    print("EXPORT-DONE", flush=True)


if __name__ == "__main__":
    main()
