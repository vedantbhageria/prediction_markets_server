"""Bring the running programs up to the code on disk (run on the server).

    bash deploy/apply.sh                 # restart the programs whose code changed
    bash deploy/apply.sh --dry-run       # say what would restart, change nothing
    bash deploy/apply.sh --all           # restart all six
    bash deploy/apply.sh --force         # ...even discovery while the venues are unreachable

deploy.sh on the laptop pushes and then runs this. In order:

  1. the database layout, if schema.sql or vector.sql changed
     (store.ensure_schema: nothing at all when they have not);
  2. for each program, the files changed between the commit it was started
     on and the commit on disk, against the files that program imports
     (worked out from the import statements, so the list is never stale);
     a program none of whose files changed is left running;
  3. each program that needs it is asked to stop (SIGINT: it finishes the
     request in hand), and systemd starts it again on the new code;
  4. an entry in the viewer's log, when a title was given.

Discovery is not restarted while the venues are unreachable (a restart closes
the connections it is getting by on); the next run restarts it once they are
back. What each program runs is kept
in data/state/deployed.json, so running this twice does nothing the second
time.
"""

import argparse
import ast
import base64
import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))

PROGRAMS = {"discover": "discover.py", "match": "match.py", "check": "check.py",
            "api": "api/main.py", "viewer": "viewer.py", "scan": "scan.py"}
# Programs that collected candles and trades all the time, until 25 Nov 2026:
# their code is gone, and their services are stopped and removed by
# install-services.sh.
RETIRED = ("activity", "live", "trades", "aggregate", "backfill")
NEEDS_VENUES = {"discover"}
LAYOUT = {"schema.sql", "vector.sql"}
STATE = ROOT / "data" / "state" / "deployed.json"
STOP_SECONDS = 150              # the services allow 90 to stop, then start


def sh(*args):
    return subprocess.run(args, capture_output=True, text=True).stdout.strip()


def unit(name):
    return f"prediction-markets-{name}"


def _files(module):
    """The files a dotted module name can mean, inside this repository."""
    base = ROOT.joinpath(*module.split("."))
    return [p for p in (base.with_suffix(".py"), base / "__init__.py") if p.exists()]


def imports(entry):
    """Every file of this repository a program loads, from its import
    statements (followed through the modules it imports)."""
    seen, todo = set(), [ROOT / entry] + _files(entry.split("/")[0]) * ("/" in entry)
    while todo:
        path = todo.pop()
        if path in seen:
            continue
        seen.add(path)
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"))
        except SyntaxError:
            continue
        package = path.parent.relative_to(ROOT).parts
        for node in ast.walk(tree):
            names = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                base = list(package[:len(package) - node.level + 1]) if node.level else []
                module = ".".join(base + ([node.module] if node.module else []))
                names = ([module] + [f"{module}.{a.name}" for a in node.names] if module
                         else [a.name for a in node.names])
            for name in names:
                parts = name.split(".")
                for i in range(1, len(parts) + 1):
                    todo += _files(".".join(parts[:i]))
    return {p.relative_to(ROOT).as_posix() for p in seen}


def started_on(name):
    """The commit a service was started on when nothing recorded it: the
    newest commit made before it started."""
    since = sh("systemctl", "show", unit(name), "-p", "ActiveEnterTimestamp", "--value")
    epoch = sh("date", "-d", since, "+%s") if since else ""
    if not epoch.isdigit():
        return None
    return sh("git", "log", "-1", "--format=%H", f"--before={epoch} +0000") or None


def changed(old, new):
    if not old or old == new:
        return set()
    return set(sh("git", "diff", "--name-only", old, new).split())


def venues_reachable():
    """Are the venues answering discovery? Judged by when it last finished
    reading Kalshi's open markets (it does every minute or so): a connection
    test from here would need a DNS lookup, which some networks block."""
    try:
        import discover
        import ratelimit
        read_at = ratelimit.client().get(discover.READ_AT_KEY)
        if read_at:
            return time.time() - json.loads(read_at).get("kalshi", 0) < 600
    except Exception:
        pass
    try:
        socket.create_connection(("external-api.kalshi.com", 443), timeout=8).close()
        return True
    except OSError:
        return False


def restart(name):
    """Ask the program to stop and wait for systemd's new copy to be up and
    to stay up. True when it is."""
    old = sh("systemctl", "show", unit(name), "-p", "MainPID", "--value")
    if not old.isdigit() or old == "0":
        return False
    try:
        os.kill(int(old), signal.SIGINT)
    except OSError:
        return False
    deadline = time.time() + STOP_SECONDS
    while time.time() < deadline:
        time.sleep(2)
        new = sh("systemctl", "show", unit(name), "-p", "MainPID", "--value")
        if new not in ("", "0", old) and sh("systemctl", "is-active", unit(name)) == "active":
            time.sleep(8)           # a program that cannot start fails within seconds
            return (sh("systemctl", "show", unit(name), "-p", "MainPID", "--value") == new
                    and sh("systemctl", "is-active", unit(name)) == "active")
    try:
        os.kill(int(old), 0)
        return "busy"           # still finishing what it was doing; it restarts when done
    except OSError:
        return False


def text(value):
    return base64.b64decode(value).decode("utf-8", "replace").strip() if value else ""


def main():
    parser = argparse.ArgumentParser(description="Restart the programs whose code changed.")
    parser.add_argument("--all", action="store_true", help="restart every program")
    parser.add_argument("--force", action="store_true",
                        help="restart the venue programs even while Kalshi is unreachable")
    parser.add_argument("--dry-run", action="store_true", help="say what would happen, change nothing")
    parser.add_argument("--title-b64", default="")
    parser.add_argument("--body-b64", default="")
    parser.add_argument("--author-b64", default="")
    args = parser.parse_args()

    head = sh("git", "rev-parse", "HEAD")
    print(f"code on disk: {head[:7]}  {sh('git', 'log', '-1', '--format=%s')}")
    try:
        state = json.loads(STATE.read_text())
    except (OSError, ValueError):
        state = {}
    running = {n: state.get(n) or started_on(n) for n in PROGRAMS}

    plan, every_change = {}, set()
    for name, entry in PROGRAMS.items():
        diff = changed(running[name], head)
        every_change |= diff
        mine = sorted(diff & imports(entry))
        if args.all or mine or running[name] is None:
            plan[name] = mine

    if every_change & LAYOUT:
        print("database layout files changed: " + ", ".join(sorted(every_change & LAYOUT)))
    if "requirements.txt" in every_change:
        print("NOTE requirements.txt changed: install the packages before the programs need them")
    services = sorted(f for f in every_change if f.startswith("deploy/") and
                      f.endswith((".service", ".conf")))
    retired = [n for n in RETIRED
               if sh("systemctl", "is-active", unit(n)) in ("active", "activating")]
    if retired:
        print("NOTE retired programs still running (" + ", ".join(retired) + "): run"
              "  sudo bash deploy/install-services.sh --force  to stop and remove them")
    if services:
        print("NOTE service files changed (" + ", ".join(services)
              + "): run  sudo bash deploy/install-services.sh --force  to install them")

    if args.dry_run:
        for name in PROGRAMS:
            print(f"  {name:<10} " + (("would restart: " + (", ".join(plan[name]) or "asked for"))
                                       if name in plan else "unchanged"))
        print("DEPLOY-DONE (dry run)")
        return

    import store
    try:
        store.ensure_schema()
        print("database layout: up to date")
    except Exception as exc:
        print(f"database layout NOT applied: {type(exc).__name__}: {exc}")
        print("nothing restarted. DEPLOY-DONE (failed)")
        sys.exit(1)

    held = set()
    if any(n in NEEDS_VENUES for n in plan) and not args.force and not venues_reachable():
        held = {n for n in plan if n in NEEDS_VENUES}
        print("the venues look unreachable from the server right now: not restarting "
              + ", ".join(sorted(held)) + " (run the deploy again later, or with --force)")

    restarted, failed, busy = [], [], []
    for name in PROGRAMS:
        if name not in plan:
            state[name] = head
            print(f"  {name:<10} unchanged, left running")
        elif sh("systemctl", "show", unit(name), "-p", "LoadState", "--value") == "not-found":
            print(f"  {name:<10} new program, not installed as a service yet: run"
                  "  sudo bash deploy/install-services.sh --force  on the server")
        elif name in held:
            state[name] = running[name]
            print(f"  {name:<10} HELD (needs: {', '.join(plan[name]) or 'asked for'})")
        else:
            ok = restart(name)
            if ok == "busy":
                busy.append(name)
                state[name] = head      # it starts on this code once it has stopped
                print(f"  {name:<10} still finishing its current work: it restarts on the new"
                      " code by itself when done (nothing to do)")
                STATE.write_text(json.dumps(state, indent=1))
                continue
            (restarted if ok else failed).append(name)
            if ok:
                state[name] = head
            print(f"  {name:<10} " + ("restarted" if ok else "DID NOT COME BACK: see ~/logs/"
                                       f"{name}.log and systemctl status {unit(name)}")
                  + (f"  ({', '.join(plan[name])})" if plan[name] else ""))
        STATE.parent.mkdir(parents=True, exist_ok=True)
        STATE.write_text(json.dumps(state, indent=1))

    title = text(args.title_b64)
    if title and state.get("logged") != head:
        import logbook
        note = "Restarted: " + (", ".join(restarted) or "nothing") + "."
        if held:
            note += " Held until the venues are reachable: " + ", ".join(sorted(held)) + "."
        if busy:
            note += " Restarting once they finish their current work: " + ", ".join(busy) + "."
        if failed:
            note += " Did not come back: " + ", ".join(failed) + "."
        body = text(args.body_b64)
        logbook.add("code", title, (body + "\n\n" if body else "") + f"Commit {head[:7]}. {note}",
                    author=text(args.author_b64) or sh("git", "log", "-1", "--format=%an"))
        state["logged"] = head
        STATE.write_text(json.dumps(state, indent=1))
        print("log entry added")

    print(f"restarted {len(restarted)}, finishing first {len(busy)}, held {len(held)},"
          f" failed {len(failed)}")
    print("DEPLOY-DONE" + (" (with failures)" if failed else ""))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
