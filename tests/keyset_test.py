"""Polymarket markets by condition id through the keyset listing, open and
closed, against the simulated Polymarket (which refuses the retired /markets).

    .venv/bin/python tests/keyset_test.py
"""

import os
import sys
import threading
import time
from http.server import ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PORT = 18420
os.environ.update(POLY_GAMMA_URL=f"http://127.0.0.1:{PORT}", POLY_DATA_URL=f"http://127.0.0.1:{PORT}",
                  REDIS_PREFIX="pmkeyset:")
os.environ.pop("VPN_PROXY", None)
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))

import mock_poly                # noqa: E402
import venues                   # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f"  ({detail})" if detail and not ok else ""))
    if not ok:
        failures.append(name)


def main():
    t0 = time.time()
    mock_poly.Handler.universe = universe = mock_poly.Universe(t0)
    server = ThreadingHTTPServer(("127.0.0.1", PORT), mock_poly.Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()

    listed = [m for m in universe.markets if m["start"] <= time.time() and universe.listing(m, time.time())]
    open_ = [m["cid"] for m in listed if not m["closed"]]
    closed = [m["cid"] for m in listed if m["closed"]]
    check("the simulated venue has open and closed markets", open_ and closed, (len(open_), len(closed)))
    want = open_[:70] + closed[:40] + ["0xdoesnotexist"]
    got = venues.poly_markets(want)
    ids = [m["conditionId"] for m in got]
    check("every open and closed market comes back, over several batches",
          set(ids) == set(open_[:70] + closed[:40]), (len(set(ids)), len(set(open_[:70] + closed[:40]))))
    check("none twice", len(ids) == len(set(ids)))
    check("an unknown id is simply absent", "0xdoesnotexist" not in ids)
    check("payloads carry the fields the code reads",
          all("conditionId" in m and "clobTokenIds" in m for m in got) if got else False)
    try:
        venues.call("GET", venues.GAMMA + "/markets", params={"condition_ids": open_[:2]}, attempts=1)
        check("the retired /markets is not used (the mock refuses it)", False)
    except venues.VenueError as exc:
        check("the retired /markets is not used (the mock refuses it)", exc.status == 410, exc)
    server.shutdown()
    print(f"\n{len(failures)} failed, {time.time() - t0:.0f}s")
    if failures:
        sys.exit(1)
    print("PASSED: every check")


if __name__ == "__main__":
    main()
