"""The logbook behind the viewer's /log page: what changed on the server, and why.

    python logbook.py add KIND "title" ["body"] [--author NAME] [--at 2026-11-13T14:08Z]
    python logbook.py list

KIND is one of: design (how something is built or laid out), code (a change
to the programs), ops (the server and how it runs), incident (something went
wrong), note (anything else). Entries are rows in the `logbook` table, so they
survive deploys; the page also lists every commit in the repository, so code
changes are on record without anyone writing them up.
"""

import argparse
import subprocess
import time
from datetime import datetime, timezone

import db
import paths

KINDS = ("design", "code", "ops", "incident", "note")
_ready = False
_commits = {"at": 0.0, "rows": []}


def ensure():
    """The table, made on first use (schema.sql has it too)."""
    global _ready
    if not _ready:
        db.execute("""CREATE TABLE IF NOT EXISTS logbook (
                          entry_id BIGSERIAL PRIMARY KEY,
                          at       TIMESTAMPTZ NOT NULL DEFAULT now(),
                          kind     TEXT NOT NULL DEFAULT 'note',
                          title    TEXT NOT NULL,
                          body     TEXT,
                          author   TEXT)""")
        _ready = True


def add(kind, title, body=None, author=None, at=None):
    ensure()
    kind = kind if kind in KINDS else "note"
    return db.query("INSERT INTO logbook (at, kind, title, body, author)"
                    " VALUES (COALESCE(%s, now()), %s, %s, %s, %s) RETURNING entry_id",
                    (at, kind, title.strip()[:200], (body or "").strip() or None,
                     (author or "").strip()[:60] or None))[0]["entry_id"]


def delete(entry_id):
    ensure()
    return db.execute("DELETE FROM logbook WHERE entry_id = %s", (entry_id,))


def entries():
    ensure()
    return db.query("SELECT entry_id, at, kind, title, body, author FROM logbook ORDER BY at DESC")


def commits(limit=1000):
    """The repository's commits, newest first, read again at most once a minute.
    Empty where the code is not in a git checkout."""
    if time.time() - _commits["at"] < 60:
        return _commits["rows"]
    rows = []
    try:
        out = subprocess.run(
            ["git", "log", f"-{limit}", "--no-merges", "--format=%h%x1f%aI%x1f%an%x1f%s%x1f%b%x1e"],
            cwd=paths.ROOT, capture_output=True, text=True, timeout=20, encoding="utf-8",
            errors="replace").stdout
        for raw in out.split("\x1e"):
            parts = raw.strip("\n").split("\x1f")
            if len(parts) != 5:
                continue
            body = "\n".join(line for line in parts[4].strip().splitlines()
                             if not line.startswith("Co-Authored-By:")).strip()
            rows.append({"hash": parts[0], "at": datetime.fromisoformat(parts[1]),
                         "author": parts[2], "title": parts[3], "body": body or None})
    except (OSError, subprocess.SubprocessError, ValueError):
        rows = []
    _commits.update(at=time.time(), rows=rows)
    return rows


def main():
    parser = argparse.ArgumentParser(description="The logbook: what changed, and why.")
    sub = parser.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("add", help="write an entry")
    a.add_argument("kind", choices=KINDS)
    a.add_argument("title")
    a.add_argument("body", nargs="?")
    a.add_argument("--author")
    a.add_argument("--at", help="when it happened (ISO 8601, UTC unless it says); default now")
    sub.add_parser("list", help="every written entry, newest first")
    args = parser.parse_args()
    if args.cmd == "add":
        at = None
        if args.at:
            at = datetime.fromisoformat(args.at.replace("Z", "+00:00"))
            at = at if at.tzinfo else at.replace(tzinfo=timezone.utc)
        print("entry", add(args.kind, args.title, args.body, args.author, at))
    else:
        for e in entries():
            print(f"{e['at']:%Y-%m-%d %H:%M}  {e['kind']:<8} {e['title']}"
                  + (f"  ({e['author']})" if e["author"] else ""))


if __name__ == "__main__":
    main()
