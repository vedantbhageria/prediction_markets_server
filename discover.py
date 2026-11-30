"""Market discovery: keep the catalogue current, pass after pass.

    python discover.py              # run forever (the discovery service)
    python discover.py --once       # one pass of each venue, then exit
    python discover.py --no-prune   # never delete expired markets

Each venue runs on its own clock, in its own thread, so a slow Polymarket
pass never holds Kalshi back. Every OPEN_SYNC_SECONDS after the last pass
started (or at once, if a pass takes longer):

  1. open      everything open now is added or updated, and stored markets
               that left the open list are re-read for their final state
  2. closed    every MARKET_SYNC_MINUTES, markets that closed since the last
               import are taken in -- on the very first pass, everything
               closed inside the retention window

and, for both venues together:

  3. series    Kalshi's series list, once a day
  4. prune     markets closed longer ago than MARKET_RETENTION_DAYS are
               deleted, with any event left empty, once an hour
  5. stake     Stake's odds (stake.py), if a source is set

When each venue's open list was last read in full goes to Redis
(catalogue:read_at), for the status page and the API's `latest`; and every
5 minutes its markets' volumes, so the Live page can rank them by what they
traded in the last hour (busy.py).

Progress is saved to data/state/discovery.json as it goes, so a restart picks
up where the last run stopped:
  - the open sync and the closed-market import both resume from the last
    page they finished; the closed import covers exactly the time the
    service was down -- no gap, no full re-read
  - while a venue cannot be reached, requests wait and resume the moment it
    can (see venues.Link), so an outage pauses a pass instead of ending it

Nothing here downloads candles or trades: those are fetched when asked for
(ondemand.py).
"""

import argparse
import json
import logging
import os
import signal
import threading
import time

import busy
import catalogue
import paths
import ratelimit
import settings
import stake
import store

log = logging.getLogger("discovery")

STATE_FILE = paths.state("discovery.json")
READ_AT_KEY = settings.REDIS_PREFIX + "catalogue:read_at"
OVERLAP = 3600          # each closed import re-reads the hour before the last one
ABANDON_AFTER = 2 * 3600    # an open sync this old is started again, not resumed
PRUNE_EVERY = 3600
TICK = 30               # seconds between looks at what is due (series, prune)


def load_state():
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        return {}


_save_lock = threading.Lock()


def save_state(state):
    """Write atomically, so a crash mid-write never leaves a broken file.
    The venues' threads share the state: one writes at a time, and a dump
    caught mid-change by the other thread is simply taken again."""
    with _save_lock:
        for _ in range(5):
            try:
                text = json.dumps(state, indent=1)
                break
            except RuntimeError:
                time.sleep(0.01)
        else:
            return
        tmp = STATE_FILE.with_suffix(".tmp")
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, STATE_FILE)


def _publish(state):
    """When each venue's open list was last read in full, for other programs."""
    try:
        ratelimit.client().set(READ_AT_KEY, json.dumps(
            {v: state[v]["open_synced_at"] for v in settings.VENUES
             if state.get(v, {}).get("open_synced_at")}))
    except Exception:
        pass


def _window_start(now):
    return now - (settings.MARKET_RETENTION_DAYS or 30) * 86400


def _closed_import(venue, state, stop):
    """Import markets closed since the last completed import, resuming an
    interrupted one where it stopped."""
    v = state.setdefault(venue, {})
    job = v.get("closed_import")
    if not job:
        now = time.time()
        since = max(v.get("closed_synced_at", 0) - OVERLAP, _window_start(now))
        job = v["closed_import"] = {"since": since, "started": now}
        save_state(state)
    else:
        log.info("%s: resuming closed import from %s", venue,
                 job.get("status") or "the last saved page")
    started = time.time()
    try:
        n = catalogue.IMPORT_CLOSED[venue](stop, job["since"], progress=job,
                                           checkpoint=lambda: save_state(state))
    except Exception:
        # A saved cursor the venue no longer accepts would fail every time;
        # start that import over on the next pass instead.
        job.pop("cursor", None)
        job.pop("status", None)
        save_state(state)
        raise
    if stop.is_set():
        return
    v["closed_synced_at"] = job["started"]
    v.pop("closed_import", None)
    save_state(state)
    log.info("%s: closed markets imported, %s rows written, %.0fs",
             venue, f"{n:,}", time.time() - started)


def _open_job(venue, state):
    """The open sync in progress for this venue -- resumed if one was cut
    short -- or a new one."""
    v = state.setdefault(venue, {})
    job = v.get("open_sync")
    if job and time.time() - job["started"] > ABANDON_AFTER:
        log.info("%s: giving up on the open sync from %.0f min ago; starting afresh",
                 venue, (time.time() - job["started"]) / 60)
        job = None
    if job:
        log.info("%s: resuming the open sync from %s", venue,
                 "the last saved page" if job.get("cursor") else "the start")
    else:
        job = {"started": time.time()}
    v["open_sync"] = job
    save_state(state)
    return job


def venue_pass(venue, stop, state, closed=True):
    """One venue's pass: the open sync, then (if `closed`) the closed import."""
    if stop.is_set():
        return
    started = time.time()
    job = _open_job(venue, state)
    try:
        if venue == "kalshi":
            n = catalogue.SYNC[venue](stop, progress=job, checkpoint=lambda: save_state(state))
        else:
            n = catalogue.SYNC[venue](stop)
        if stop.is_set():
            return
        v = state[venue]
        v["open_synced_at"] = job["started"]
        v["open_sync_seconds"] = round(time.time() - started)
        v.pop("open_sync", None)
        save_state(state)
        _publish(state)
        log.info("%s: open markets synced, %s rows written, %.0fs",
                 venue, f"{n:,}", time.time() - started)
        try:
            busy.snapshot(venue)            # for "traded in the last hour"
        except Exception as exc:
            log.warning("%s: volume snapshot failed: %s: %s", venue, type(exc).__name__, exc)
    except Exception as exc:
        # The job stays saved: the next pass carries on from its last page.
        log.warning("%s: open sync failed: %s: %s", venue, type(exc).__name__, exc)
    if stop.is_set() or not (closed or state[venue].get("closed_import")):
        return
    try:
        _closed_import(venue, state, stop)
    except Exception as exc:
        log.warning("%s: closed import failed: %s: %s", venue, type(exc).__name__, exc)


def _venue_loop(venue, stop, state):
    """This venue's catalogue, pass after pass, on its own clock."""
    interval = settings.OPEN_SYNC_SECONDS
    v = state.get(venue, {})
    last = v.get("open_synced_at", 0)
    due = time.time() if time.time() - last >= interval or v.get("open_sync") else last + interval
    while not stop.wait(max(0.0, due - time.time())):
        started = time.time()
        # Markets that closed are taken in every MARKET_SYNC_MINUTES (each
        # import re-reads the hour before the last one).
        closed = (time.time() - state.get(venue, {}).get("closed_synced_at", 0)
                  >= settings.MARKET_SYNC_MINUTES * 60)
        venue_pass(venue, stop, state, closed)
        log.info("%s: pass finished in %.0fs", venue, time.time() - started)
        due = max(started + interval, time.time() + 5)


def _series(state, stop=None):
    if "kalshi" not in settings.VENUES or time.time() - state.get("series_synced_at", 0) <= 86400:
        return
    try:
        n = catalogue.sync_series(stop)
        state["series_synced_at"] = time.time()
        save_state(state)
        log.info("kalshi: series list synced, %s series", f"{n:,}")
    except Exception as exc:
        log.warning("kalshi: series sync failed: %s: %s", type(exc).__name__, exc)


def _prune(stop):
    try:
        dropped = store.prune(settings.MARKET_RETENTION_DAYS, stop)
        log.info("pruned %s", ", ".join(f"{n:,} {k}" for k, n in dropped.items())
                 if dropped else "nothing")
    except Exception as exc:
        log.warning("prune failed: %s: %s", type(exc).__name__, exc)


def _series_loop(state, stop):
    """The series list, in a thread of its own: while Kalshi cannot be reached
    its request waits for as long as that lasts, and pruning must not wait
    with it (it did for four days, 26-30 Nov 2026)."""
    while not stop.wait(TICK):
        _series(state, stop)


def _stake(state):
    """Stake's odds, read once. A source that fails leaves the last odds where
    they are, with their own time: they go stale, they are not deleted."""
    v = state.setdefault("stake", {})
    v["tried_at"] = time.time()
    try:
        read_at, events, outcomes = stake.sync()
        v.update(synced_at=time.time(), error="")
        log.info("stake: %s events, %s outcomes", f"{events:,}", f"{outcomes:,}")
    except Exception as exc:
        v["error"] = f"{type(exc).__name__}: {exc}"[:300]
        log.warning("stake: read failed: %s", v["error"])
    save_state(state)


def _stake_loop(state, stop):
    while not stop.wait(stake.due_in(state.get("stake", {}).get("tried_at"))):
        _stake(state)
        stop.wait(5)


def run(stop, prune=True, after_pass=None):
    """Both venues, each on its own clock, until `stop` is set. `after_pass`
    runs every 30 seconds alongside."""
    state = load_state()
    _publish(state)
    threads = [threading.Thread(target=_venue_loop, args=(v, stop, state), daemon=True,
                                name=f"discover-{v}") for v in settings.VENUES]
    threads.append(threading.Thread(target=_series_loop, args=(state, stop), daemon=True,
                                    name="discover-series"))
    if stake.enabled():
        threads.append(threading.Thread(target=_stake_loop, args=(state, stop), daemon=True,
                                        name="discover-stake"))
    for t in threads:
        t.start()
    pruned = 0.0
    while not stop.wait(TICK):
        if prune and settings.MARKET_RETENTION_DAYS > 0 and time.time() - pruned > PRUNE_EVERY:
            pruned = time.time()
            _prune(stop)
        if after_pass:
            try:
                after_pass()
            except Exception as exc:
                log.warning("after-pass step failed: %s: %s", type(exc).__name__, exc)
    for t in threads:
        t.join(timeout=60)
    log.info("stopped")


def run_once(stop, prune=True):
    """One pass of each venue, side by side, then series and prune."""
    state = load_state()
    _series(state, stop)
    threads = [threading.Thread(target=venue_pass, args=(v, stop, state), name=f"discover-{v}")
               for v in settings.VENUES]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if stake.enabled() and not stop.is_set() and not stake.due_in(None):
        _stake(state)
    if prune and settings.MARKET_RETENTION_DAYS > 0 and not stop.is_set():
        _prune(stop)


def main():
    parser = argparse.ArgumentParser(description="Keep the catalogue current.")
    parser.add_argument("--once", action="store_true", help="one pass, then exit")
    parser.add_argument("--no-prune", action="store_true",
                        help="keep expired markets instead of deleting them")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(name)s %(message)s", datefmt="%H:%M:%S")
    ratelimit.DEFAULT = "discover"
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    store.ensure_schema()
    if args.once:
        run_once(stop, prune=not args.no_prune)
    else:
        run(stop, prune=not args.no_prune)


if __name__ == "__main__":
    main()
