"""The viewer's kept pages, ETags, and the chart library's files.

    .venv/bin/python tests/webcache_test.py          # seconds; its own empty schema
"""

import gzip
import os
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.environ.update(PGSCHEMA="pm_webcache_test", REDIS_PREFIX="pmwebtest:", PM_STATE_DIR=tempfile.mkdtemp(),
                  VIEWER_USER="someone",
                  VIEWER_PASSWORD_HASH="")
sys.path.insert(0, str(ROOT))

from werkzeug.security import generate_password_hash  # noqa: E402

os.environ["VIEWER_PASSWORD_HASH"] = generate_password_hash("made up for this test")

import db                       # noqa: E402
import store                    # noqa: E402

failures = []


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f"  ({detail})" if detail and not ok else ""), flush=True)
    if not ok:
        failures.append(name)


def main():
    db.execute("DROP SCHEMA IF EXISTS pm_webcache_test CASCADE")
    db.execute("CREATE SCHEMA pm_webcache_test")
    store.ensure_schema()
    import viewer
    app = viewer.app
    made = []

    @app.route("/stats-test")
    def made_page():
        made.append(1)
        return f"page {len(made)} " + "x" * 2000
    @app.route("/change-test", methods=["POST"])
    def change():
        return "changed"

    @app.route("/live/feed-test")
    def feed():
        made.append(1)
        return "feed"

    viewer.KEEP_PAGES = (("/stats-test", 1, 2),) + viewer.KEEP_PAGES

    stranger = app.test_client()
    check("a stranger gets no page", stranger.get("/stats-test").status_code == 401 and not made)
    c = app.test_client()
    c.set_cookie(viewer.SESSION_COOKIE, viewer._signer().dumps(["someone", viewer._hash_mark()]))

    first = c.get("/stats-test?")
    again = c.get("/stats-test?")
    check("a kept page is not made again", first.data == again.data and len(made) == 1 and "X-Kept" in again.headers)
    check("...and still not given to a stranger", stranger.get("/stats-test").status_code == 401)
    check("...nor kept by anything between", "private" in again.headers["Cache-Control"], again.headers["Cache-Control"])
    tag = again.headers["ETag"]
    same = c.get("/stats-test?", headers={"If-None-Match": tag})
    check("unchanged: 304 and no body", same.status_code == 304 and same.data == b"" and same.headers["ETag"] == tag, same.status)
    z = c.get("/stats-test?", headers={"Accept-Encoding": "gzip"})
    check("gzipped when asked for, the same page", gzip.decompress(z.data) == first.data and z.headers["Content-Encoding"] == "gzip")
    z = c.get("/stats-test?", headers={"Accept-Encoding": "gzip", "If-None-Match": tag})
    check("...and 304 then too, not marked gzipped", z.status_code == 304 and "Content-Encoding" not in z.headers)
    check("another query is another page", c.get("/stats-test?a=1").data != first.data)
    n = len(made)
    check("a reload makes it again", c.get("/stats-test?", headers={"Cache-Control": "max-age=0"}).data.startswith(b"page %d" % (n + 1)))
    time.sleep(1.2)
    n = len(made)
    stale = c.get("/stats-test?")
    for _ in range(40):
        if len(made) > n:
            break
        time.sleep(0.05)
    time.sleep(0.1)
    check("past its time: the old one at once, a new one behind it",
          stale.data.startswith(b"page %d " % n) and len(made) == n + 1
          and c.get("/stats-test?").data.startswith(b"page %d " % (n + 1)), (n, len(made), stale.data[:10]))
    time.sleep(3.2)
    n = len(made)
    check("far past it: made while you wait", c.get("/stats-test?").data.startswith(b"page %d " % (n + 1)))

    c.post("/change-test")
    n = len(made)
    check("any change empties what is kept", c.get("/stats-test?").data.startswith(b"page %d " % (n + 1)))
    turn = viewer._pages_turn[0]
    viewer.forget_pages()
    viewer._keep("/stats-test?", b"from before the change", "text/html", turn)
    check("a page begun before a change is not kept", c.get("/stats-test?").data != b"from before the change")

    viewer.KEEP_MOST = 5
    for i in range(20):
        c.get(f"/stats-test?i={i}")
    check("never more than so many", len(viewer._pages) <= 5, len(viewer._pages))

    viewer.NEVER_TAG = {"/live/feed-test"}
    f = c.get("/live/feed-test")
    check("a feed is never kept or tagged", f.headers["Cache-Control"] == "no-store" and "ETag" not in f.headers)
    check("a market's own page and the live feed have no rule", not any(
        viewer._keeps(p) for p in ("/table/kalshi_candles", "/table/poly_candles", "/live", "/live/feed", "/status", "/fetch", "/visualise/data")))
    p = c.get("/docs", headers={"Sec-Purpose": "prefetch"})
    check("a page fetched ahead may be used for seconds", p.headers["Cache-Control"] == "private, max-age=15")
    check("...any other is asked about", c.get("/docs").headers["Cache-Control"] == "private, no-cache")
    check("the sign-in page is not stored", stranger.get("/login").headers["Cache-Control"] == "no-store")

    for name in viewer.WEB_FILES:
        r = c.get("/static/web/" + name, headers={"Accept-Encoding": "gzip"})
        check(f"{name}: kept for good, gzipped", r.status_code == 200 and "immutable" in r.headers["Cache-Control"]
              and gzip.decompress(r.data) == (ROOT / "web" / name).read_bytes())
    check("no other file", c.get("/static/web/LICENSE-lightweight-charts").status_code == 404
          and c.get("/static/web/..%2fviewer.py").status_code == 404)
    for path in ("/live", "/visualise"):
        html = c.get(path).get_data(as_text=True)
        check(f"{path}: the library is named but not loaded with the page",
              "/static/web/lightweight-charts.js?v=" in html and '<script src="/static/web/lightweight' not in html
              and '<script src="/static/web/tv.js' not in html)
    if failures:
        print(f"{len(failures)} failed")
        sys.exit(1)
    db.execute("DROP SCHEMA IF EXISTS pm_webcache_test CASCADE")
    print("all passed")


if __name__ == "__main__":
    main()
