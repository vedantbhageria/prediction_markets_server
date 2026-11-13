"""The viewer's sign-in, home-screen icon and CSV downloads; the database
layout applied once; crash detection; which programs a deploy restarts.

    .venv/bin/python tests/access_test.py

Runs in its own schema with a made-up login, beside the real data. Drops the
schema when it passes.
"""

import importlib.util
import json
import os
import struct
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = "pm_accesstest"
os.environ.update(PGSCHEMA=SCHEMA, PGAPPNAME="pm-accesstest")
sys.path.insert(0, str(ROOT))

from werkzeug.security import generate_password_hash  # noqa: E402

import db                       # noqa: E402
import store                    # noqa: E402

failures = []
BROWSER = {"User-Agent": "Mozilla/5.0 (test)", "Accept": "text/html,application/xhtml+xml"}
FETCH = {"User-Agent": "Mozilla/5.0 (test)", "Accept": "*/*"}


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f"  ({detail})" if detail and not ok else ""))
    if not ok:
        failures.append(name)


def main():
    t0 = time.time()
    with db.connection() as conn:
        with conn.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
            cur.execute(f"CREATE SCHEMA {SCHEMA}")

    # ---- the layout: applied once, then left alone
    store.ensure_schema()
    check("the layout's mark is recorded", store._schema_applied() == store._schema_mark())
    real = store._ensure_schema

    def boom():
        raise AssertionError("the layout was applied again")
    store._ensure_schema = boom
    try:
        store.ensure_schema()
        check("a second start does not touch the layout", True)
    except AssertionError as exc:
        check("a second start does not touch the layout", False, str(exc))
    db.execute("UPDATE schema_applied SET mark = 'old'")
    try:
        store.ensure_schema()
        check("a changed layout is applied", False)
    except AssertionError:
        check("a changed layout is applied", True)
    store._ensure_schema = real
    store.ensure_schema()
    check("...and recorded", store._schema_applied() == store._schema_mark())

    # ---- sign-in
    import viewer
    secret = "test-" + os.urandom(6).hex()
    viewer.LOGIN_USER, viewer.LOGIN_HASH = "tester", generate_password_hash(secret)
    viewer._verified["digest"] = None
    c = viewer.app.test_client()

    r = c.get("/log?kind=ops", headers=BROWSER)
    check("a browser without a session is sent to the sign-in page",
          r.status_code == 302 and r.headers["Location"].startswith("/login?next=%2Flog%3Fkind%3Dops"),
          r.headers.get("Location"))
    r = c.get("/visualise/search?q=ab", headers=FETCH)
    check("a page's background request gets 401 with no password pop-up",
          r.status_code == 401 and "WWW-Authenticate" not in r.headers)
    r = c.get("/docs/raw")
    check("a script is challenged", r.status_code == 401 and "WWW-Authenticate" in r.headers)
    check("a script with the login gets in",
          c.get("/docs/raw", auth=("tester", secret)).status_code == 200)
    check("the sign-in page opens without a login", c.get("/login", headers=BROWSER).status_code == 200)
    for path in ("/manifest.webmanifest", "/icon-192.png", "/icon-180.png", "/icon-512.png", "/favicon.ico"):
        check(f"{path} opens without a login", c.get(path).status_code == 200)

    r = c.post("/login", data={"username": "tester", "password": "wrong", "next": "/log"})
    check("a wrong password is refused and sets nothing",
          r.status_code == 401 and "Set-Cookie" not in r.headers)
    r = c.post("/login", data={"username": "tester", "password": secret, "next": "/log?kind=ops"})
    cookie = r.headers.get("Set-Cookie", "")
    check("the right one signs in and goes where it was headed",
          r.status_code == 302 and r.headers["Location"] == "/log?kind=ops", r.headers.get("Location"))
    check("the session cookie is HttpOnly, SameSite=Lax, 30 days and holds no password",
          "HttpOnly" in cookie and "SameSite=Lax" in cookie and "Max-Age=2592000" in cookie
          and secret not in cookie)
    check("the session opens pages", c.get("/docs/raw", headers=BROWSER).status_code == 200)
    r = c.post("/login", data={"username": "tester", "password": secret, "next": "//evil.example/x"})
    check("it never redirects off the site", r.headers.get("Location") == "/")
    r = c.post("/login", data={"username": "tester", "password": secret, "next": "https://evil.example"})
    check("...whatever the address looks like", r.headers.get("Location") == "/")

    value = cookie.split(";")[0].split("=", 1)[1]
    forged = viewer.app.test_client()
    forged.set_cookie(viewer.SESSION_COOKIE, value[:-3] + ("abc" if not value.endswith("abc") else "xyz"))
    check("a tampered cookie is refused", forged.get("/docs/raw").status_code == 401)
    old_hash = viewer.LOGIN_HASH
    viewer.LOGIN_HASH = generate_password_hash("another")
    check("changing the password signs every device out",
          c.get("/docs/raw", headers=FETCH).status_code == 401)
    viewer.LOGIN_HASH = old_hash
    check("(and back)", c.get("/docs/raw", headers=FETCH).status_code == 200)
    c.get("/logout")
    check("signing out ends the session", c.get("/docs/raw", headers=FETCH).status_code == 401)

    # ---- icon and manifest
    png = c.get("/icon-192.png").data
    check("the icon is a 192x192 PNG",
          png[:8] == b"\x89PNG\r\n\x1a\n" and struct.unpack(">II", png[16:24]) == (192, 192))
    m = json.loads(c.get("/manifest.webmanifest").data)
    check("the manifest opens as an app with icons",
          m["display"] == "standalone" and m["start_url"] == "/" and len(m["icons"]) >= 2)

    # ---- pages, the top bar, CSV
    c.post("/login", data={"username": "tester", "password": secret})
    check("no icon of another size", c.get("/icon-64.png").status_code == 404)
    for view in viewer.COUNT_VIEWS:         # filled by the viewer's background thread when it runs
        db.execute(f"REFRESH MATERIALIZED VIEW {view}")
    page = c.get("/log", headers=BROWSER)
    html = page.get_data(as_text=True)
    check("pages have the search box, the health dot and sign-out",
          page.status_code == 200 and 'id="pm-q"' in html and 'class="pm-dot' in html
          and 'href="/logout"' in html and 'rel="manifest"' in html)
    html = c.get("/visualise", headers=BROWSER).get_data(as_text=True)
    check("the charts page keeps its own box only", 'id="pm-q"' not in html and 'id="find"' in html)
    r = c.get("/query?" + "sql=SELECT+1+AS+a,+'x,y'+AS+b,+NULL+AS+c&format=csv")
    body = r.get_data(as_text=True)
    check("a query downloads as CSV",
          r.status_code == 200 and r.mimetype == "text/csv" and "attachment" in r.headers["Content-Disposition"]
          and body.lstrip("﻿").splitlines() == ["a,b,c", '1,"x,y",'], repr(body))
    r = c.get("/csv/kalshi_markets?q=nothing")
    lines = r.get_data(as_text=True).lstrip("﻿").splitlines()
    check("a table downloads as CSV, headings first and no raw column",
          r.status_code == 200 and len(lines) == 1 and lines[0].startswith("ticker,")
          and "raw" not in lines[0].split(","), repr(lines[:1]))
    check("no CSV of a table that is not listed", c.get("/csv/pg_authid").status_code == 404)
    level, label, what = viewer._health()
    check("the health dot has a state", level in ("ok", "warn", "bad", "unknown") and what)

    # ---- crash detection
    import check as daily
    line = ("Nov 13 15:03:00 host systemd[1]: prediction-markets-discover.service:"
            " Failed with result 'exit-code'.")
    check("a failed service is read from the journal",
          daily.FAILED.findall(line) == [("discover", "exit-code")])
    check("a restart that was asked for is not a failure", daily.FAILED.findall(
        "Nov 13 15:02:20 host systemd[1]: prediction-markets-discover.service:"
        " Scheduled restart job, restart counter is at 1.") == [])
    with tempfile.TemporaryDirectory() as tmp:
        Path(tmp, "discover.log").write_text(
            "15:01:49 discovery stopped\nTraceback (most recent call last):\n"
            '  File "discover.py", line 286, in <module>\n    main()\n'
            "psycopg2.errors.DeadlockDetected: deadlock detected\nDETAIL:  Process 1 waits\n")
        kept, daily.LOGS = daily.LOGS, tmp
        check("the error's own line is picked out of the log",
              daily.last_error("discover") == "psycopg2.errors.DeadlockDetected: deadlock detected",
              daily.last_error("discover"))
        check("no traceback, no line", daily.last_error("nothing") == "")
        daily.LOGS = kept
    check("nothing is pushed when no check failed",
          daily.message([("disk", "ok", "plenty", {}), ("gaps", "warn", "a little", {})]) is None)
    title, text, _ = daily.message([("disk", "ok", "plenty", {}),
                                    ("kalshi_sample", "fail", "12 markets: 3 minutes missing", {})])
    check("a failed check is pushed, short and in plain words",
          title == "Daily check: 1 problem" and text == "\u2022 Kalshi spot-check: 12 markets: 3 minutes missing",
          repr((title, text)))

    st, t = {}, 1_000_000.0
    late = {"kalshi_live": ("Kalshi data 3 h behind", "No new Kalshi prices since 10:00."),
            "programs": None}
    first = daily.watch_round(st, late, [], t)
    check("a late feed is pushed once", [m[0] for m in first] == ["Kalshi data 3 h behind"], first)
    check("...not again the next round", daily.watch_round(st, late, [], t + 300) == [])
    later = daily.watch_round(st, late, [], t + 25 * 3600)
    check("...reminded after a day", len(later) == 1 and later[0][0].startswith("Still:"), later)
    done = daily.watch_round(st, {"kalshi_live": None, "programs": None}, [], t + 26 * 3600)
    check("...and a quiet note when it clears",
          len(done) == 1 and done[0][0] == "Kalshi data caught up" and done[0][2] == 2, done)
    blip = {"programs": ("Stopped: live", "x"), "kalshi_live": None}
    check("a program missing for one round is not pushed", daily.watch_round(st, blip, [], t) == [])
    check("...nor when it comes back",
          daily.watch_round(st, {"programs": None, "kalshi_live": None}, [], t + 300) == [])
    daily.watch_round(st, blip, [], t)
    check("...but two rounds in a row are", len(daily.watch_round(st, blip, [], t + 300)) == 1)
    ev = [("gone", "Kalshi retired an endpoint", "3 requests answered 410")]
    check("a one-off notice is pushed", len(daily.watch_round(st, {}, ev, t)) == 1)
    check("...at most once a day", daily.watch_round(st, {}, ev, t + 3600) == [])

    # ---- which programs a deploy restarts
    spec = importlib.util.spec_from_file_location("apply", ROOT / "deploy" / "apply.py")
    apply = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(apply)
    v, a, live = apply.imports("viewer.py"), apply.imports("api/main.py"), apply.imports("live.py")
    check("the viewer's files include what it imports",
          {"viewer.py", "store.py", "db.py", "logbook.py"} <= v and "live.py" not in v)
    check("the API's include its routes", {"api/main.py", "api/routes/v1.py", "db.py"} <= a
          and "viewer.py" not in a)
    check("live does not restart for a viewer change", "viewer.py" not in live and "live.py" in live)

    print(f"\n{len(failures)} failed, {time.time() - t0:.0f}s")
    if failures:
        sys.exit(1)
    db.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
    print("PASSED: every check")


if __name__ == "__main__":
    main()
