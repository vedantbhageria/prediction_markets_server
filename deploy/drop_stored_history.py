"""Drop the tables of the always-on collection, once they are exported.

    .venv/bin/python deploy/drop_stored_history.py           # says what it would drop
    .venv/bin/python deploy/drop_stored_history.py --yes     # drops them

Refuses unless:
  - the programs that wrote them (activity, live, trades, aggregate,
    backfill) are stopped: sudo bash deploy/install-services.sh --force
  - every one of them that is still in the database was exported by
    export_stored_history.py, its file is there and not empty

Candles and trades are downloaded when asked since 25 Nov 2026 (ondemand.py);
nothing reads these tables. Dropping them cannot be undone except by loading
the export back.
"""

import argparse
import json
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import db  # noqa: E402

TABLES = ["kalshi_candles", "poly_candles", "poly_trades", "poly_last_price", "poly_dirty",
          "poly_tracking", "poly_feed", "kalshi_tracking", "kalshi_scans", "kalshi_observations",
          "api_jobs"]
VIEWS = ["kalshi_candle_counts", "poly_candle_counts"]
WRITERS = ["activity", "live", "trades", "aggregate", "backfill"]


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--yes", action="store_true", help="drop them (otherwise only say what)")
    parser.add_argument("--archive", default=str(Path.home() / "archive" / "stored_history"))
    args = parser.parse_args()

    running = [n for n in WRITERS if subprocess.run(
        ["systemctl", "is-active", f"prediction-markets-{n}"],
        capture_output=True, text=True).stdout.strip() in ("active", "activating")]
    if running:
        sys.exit(f"still running: {', '.join(running)}. Stop them first:"
                 " sudo bash deploy/install-services.sh --force")

    present = [t for t in TABLES if db.query("SELECT to_regclass(%s) IS NOT NULL AS ok", (t,))[0]["ok"]]
    archive = Path(args.archive)
    try:
        exported = json.loads((archive / "manifest.json").read_text())["tables"]
    except (OSError, ValueError, KeyError):
        exported = {}
    missing = [t for t in present if t not in exported
               or not (archive / f"{t}.csv.gz").exists()
               or (archive / f"{t}.csv.gz").stat().st_size == 0]
    if missing:
        sys.exit(f"not exported to {archive}: {', '.join(missing)}. Run"
                 " deploy/export_stored_history.py first.")

    size = db.query("SELECT pg_database_size(current_database()) AS n")[0]["n"]
    print(f"database now {size / 1e9:.1f} GB")
    for t in present:
        print(f"  {t}: exported, {exported[t]['rows']:,} rows,"
              f" {exported[t]['gz_bytes'] / 1e9:.2f} GB compressed")
    if not args.yes:
        print("nothing dropped: run again with --yes")
        return
    with db.connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SET lock_timeout = '60s'")
            for v in VIEWS:
                cur.execute(f"DROP MATERIALIZED VIEW IF EXISTS {v}")
            for t in present:
                cur.execute(f'DROP TABLE IF EXISTS "{t}" CASCADE')
            cur.execute("DROP FUNCTION IF EXISTS poly_covered_to(timestamptz)")
    size = db.query("SELECT pg_database_size(current_database()) AS n")[0]["n"]
    print(f"dropped {len(present)} tables; database now {size / 1e9:.1f} GB")


if __name__ == "__main__":
    main()
