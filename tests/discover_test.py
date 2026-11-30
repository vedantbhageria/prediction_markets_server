"""Discovery keeps pruning while Kalshi's series list is stuck waiting.

    .venv/bin/python tests/discover_test.py          # a few seconds

Nothing real is touched: the venue loops, the series request, the prune and
the saved state are all replaced.
"""

import os
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.environ.update(REDIS_PREFIX="pmdisctest:", PM_STATE_DIR="/tmp/pmdisctest")
sys.path.insert(0, str(ROOT))

import discover                 # noqa: E402

failures = []


def check(name, ok):
    print(("PASS " if ok else "FAIL ") + name, flush=True)
    if not ok:
        failures.append(name)


def main():
    asked, pruned = threading.Event(), []

    def stuck(stop=None):               # as a request does while the venue is unreachable
        asked.set()
        (stop or threading.Event()).wait()
        raise RuntimeError("stopped")

    discover.load_state = dict
    discover.save_state = discover._publish = lambda state: None
    discover._venue_loop = lambda venue, stop, state: None
    discover.catalogue.sync_series = stuck
    discover.store.prune = lambda days, stop=None: pruned.append(1) or {}
    discover.TICK, discover.PRUNE_EVERY = 0.05, 0.1
    stop = threading.Event()
    t = threading.Thread(target=discover.run, args=(stop,), daemon=True)
    t.start()
    check("the series list is asked for", asked.wait(5))
    time.sleep(1)
    check("pruning goes on while that request waits", len(pruned) >= 2)
    stop.set()
    t.join(timeout=5)
    check("and discovery still stops promptly", not t.is_alive())
    print("all passed" if not failures else f"{len(failures)} failed")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
