"""Browse the database in a web browser.

    python viewer.py          ->  http://127.0.0.1:8080
    python viewer.py --host ADDRESS --port 8080     (the server: its Tailscale address)

The query box is read-only. The manage page can delete markets; set
VIEWER_USER and VIEWER_PASSWORD_HASH (below) wherever others can reach it.
"""

import argparse
import csv
import gzip
import io
import json
import hashlib
import hmac
import math
import pickle
import re
import secrets
import struct
import threading
import time
import zlib
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from urllib.parse import quote, urlencode, urlsplit
from zoneinfo import ZoneInfo

from flask import (Flask, Response, jsonify, redirect, render_template_string,
                   request)
from itsdangerous import URLSafeTimedSerializer
from markupsafe import Markup

import db
import monitor
import paths
from db import connection
import aggregate
import fetch as candle_fetch
import linkview
import logbook
import poly
import ratelimit
import settings
import store

app = Flask(__name__)


# ---------------------------------------------------------------------------
# Login. When VIEWER_USER and VIEWER_PASSWORD_HASH are set (in .env), every
# page asks for them; unset, the viewer is open, as for local use. Only a hash
# of the password is stored: make one with
#   python -c "from werkzeug.security import generate_password_hash as g; print(g('PASSWORD'))"
# ---------------------------------------------------------------------------

import os
from werkzeug.security import check_password_hash

db.load_env()
LOGIN_USER = os.environ.get("VIEWER_USER")
LOGIN_HASH = os.environ.get("VIEWER_PASSWORD_HASH")
_failures = []                  # times of recent failed logins, all clients
_failures_lock = threading.Lock()
FAILURE_WINDOW, FAILURE_LIMIT = 300, 10


_verified = {"digest": None}


def _password_ok(user, password):
    """Is this the login? The stored hash is slow by design (about 150 ms):
    once it has matched, later checks are compared with a digest of what
    matched, kept in memory only."""
    if not user or not LOGIN_USER or user != LOGIN_USER:
        return False
    digest = hashlib.sha256(f"{user}\0{password or ''}".encode()).digest()
    if _verified["digest"] is not None and hmac.compare_digest(digest, _verified["digest"]):
        return True
    if check_password_hash(LOGIN_HASH, password or ""):
        _verified["digest"] = digest
        return True
    return False


def _login_ok(auth):
    """The same, for a request that carries the login itself (curl, scripts)."""
    return bool(auth) and _password_ok(auth.username, auth.password)


# A browser signs in once on /login and is remembered by a signed cookie. The
# cookie holds no password: the name, and a mark of the stored hash so that
# changing the password signs every device out.
SESSION_COOKIE, SESSION_DAYS = "pm_session", 30
SECRET_FILE = paths.state("viewer.secret")
OPEN_PATHS = {"/login", "/logout", "/manifest.webmanifest", "/favicon.ico",
              "/static/pm.css", "/static/pm.js",
              "/icon-180.png", "/icon-192.png", "/icon-512.png"}


@lru_cache(maxsize=None)
def _signer():
    try:
        secret = SECRET_FILE.read_text(encoding="utf-8").strip()
    except OSError:
        secret = ""
    if len(secret) < 32:
        secret = secrets.token_urlsafe(48)
        SECRET_FILE.write_text(secret, encoding="utf-8")
        try:
            os.chmod(SECRET_FILE, 0o600)
        except OSError:
            pass
    return URLSafeTimedSerializer(secret, salt="pm-viewer-session")


def _hash_mark():
    return hashlib.sha256((LOGIN_HASH or "").encode()).hexdigest()[:16]


def _session_ok():
    value = request.cookies.get(SESSION_COOKIE)
    if not value:
        return False
    try:
        user, mark = _signer().loads(value, max_age=SESSION_DAYS * 86400)
    except Exception:
        return False
    return (hmac.compare_digest(str(user).encode(), LOGIN_USER.encode())
            and hmac.compare_digest(str(mark).encode(), _hash_mark().encode()))


def _failed_login():
    """Behind a public link every client can look the same, so failures are
    counted together: past the limit, every attempt waits, which makes
    guessing the password slow without locking the owner out."""
    now = time.time()
    with _failures_lock:
        _failures[:] = [t for t in _failures if now - t < FAILURE_WINDOW] + [now]
        slow = len(_failures) > FAILURE_LIMIT
    time.sleep(5 if slow else 1)


def _safe_next(target):
    """Where to go after signing in: a path on this site, nothing else."""
    target = target or "/"
    if not target.startswith("/") or target.startswith("//") or "\\" in target[:2]:
        return "/"
    return "/" if target.startswith(("/login", "/logout")) else target


SHARE_FILE = paths.state("progress.token")


def share_token(new=False):
    """The secret in the progress page's address (/progress/<token>): whoever
    has the link can read that one page without the login. Made on first use;
    `new` replaces it, which ends the old link."""
    if not new:
        try:
            token = SHARE_FILE.read_text(encoding="utf-8").strip()
            if len(token) >= 20:
                return token
        except OSError:
            pass
    token = secrets.token_urlsafe(24)
    SHARE_FILE.write_text(token, encoding="utf-8")
    return token


@app.before_request
def require_login():
    if not (LOGIN_USER and LOGIN_HASH) or request.path in OPEN_PATHS:
        return None
    if request.method == "GET" and request.path.startswith("/progress/") and hmac.compare_digest(
            request.path[len("/progress/"):], share_token()):
        return None
    if _session_ok():
        return None
    auth = request.authorization
    if _login_ok(auth):
        return None
    challenge = {"WWW-Authenticate": 'Basic realm="prediction_markets", charset="UTF-8"'}
    if auth:
        _failed_login()
        return Response("Login required.", 401, challenge)
    # A person in a browser gets the sign-in page; a page's own background
    # requests get a plain 401 (a challenge would make the browser pop its
    # own password box); anything else (curl, scripts) is challenged.
    if "Mozilla" in request.headers.get("User-Agent", ""):
        if request.method == "GET" and "text/html" in request.headers.get("Accept", ""):
            return redirect("/login?" + urlencode({"next": request.full_path.rstrip("?")}))
        return Response("Signed out: open the viewer and sign in again.", 401)
    return Response("Login required.", 401, challenge)


LOGIN_PAGE = """<!doctype html>
{{ THEME|safe }}
<title>Sign in</title>
<style>
 .login { max-width: 340px; margin: 12vh auto 0; padding: 0 16px; }
 .login h1 { font-size: 20px; margin: 0 0 4px; }
 .login .sub { color: var(--muted); margin: 0 0 18px; font-size: 13px; }
 .login label { display: block; font-size: 13px; color: var(--muted); margin: 12px 0 4px; }
 .login input { width: 100%; padding: 10px; font-size: 16px; }
 .login button { width: 100%; margin-top: 18px; padding: 11px; font-size: 15px; border: 0;
                 border-radius: 6px; background: #2a6099; color: #fff; cursor: pointer; }
 .login .err { color: var(--bad); background: var(--bad-soft); border: 1px solid var(--bad-line);
               border-radius: 6px; padding: 8px 10px; font-size: 13px; }
</style>
<main class="login">
  <h1>prediction_markets</h1>
  <p class="sub">Sign in once; this device is remembered for {{ days }} days.</p>
  {% if error %}<p class="err" role="alert">{{ error }}</p>{% endif %}
  <form method="post" action="/login">
    <input type="hidden" name="next" value="{{ next }}">
    <label for="u">Name</label>
    <input id="u" name="username" autocomplete="username" autocapitalize="none" autocorrect="off"
           spellcheck="false" required autofocus>
    <label for="p">Password</label>
    <input id="p" name="password" type="password" autocomplete="current-password" required>
    <button type="submit">Sign in</button>
  </form>
</main>
"""


@app.route("/login", methods=["GET", "POST"])
def login():
    target = _safe_next(request.values.get("next"))
    if not (LOGIN_USER and LOGIN_HASH) or (request.method == "GET" and _session_ok()):
        return redirect(target)
    error, status = None, 200
    if request.method == "POST":
        if _password_ok((request.form.get("username") or "").strip(), request.form.get("password")):
            answer = redirect(target)
            secure = request.is_secure or request.headers.get("X-Forwarded-Proto") == "https"
            answer.set_cookie(SESSION_COOKIE, _signer().dumps([LOGIN_USER, _hash_mark()]),
                              max_age=SESSION_DAYS * 86400, httponly=True, samesite="Lax",
                              secure=secure)
            return answer
        _failed_login()
        error, status = "That name or password is not right.", 401
    answer = Response(render_template_string(LOGIN_PAGE, next=target, error=error,
                                             days=SESSION_DAYS), status)
    answer.headers["Cache-Control"] = "no-store"
    return answer


@app.route("/logout")
def logout():
    answer = redirect("/login")
    answer.delete_cookie(SESSION_COOKIE)
    return answer


# ---------------------------------------------------------------------------
# The home-screen icon and what a phone needs to add the viewer as an app.
# ---------------------------------------------------------------------------

@lru_cache(maxsize=None)
def _icon_png(size):
    """A dark tile with three candlesticks, drawn here so there is no image
    file to ship. Full-bleed, so a phone can crop it to its own shape."""
    bg, up, down = bytes((21, 23, 27)), bytes((92, 200, 120)), bytes((235, 104, 104))
    # centre x, wick top, wick bottom, body top, body bottom (fractions), colour
    candles = [(0.30, 0.44, 0.76, 0.52, 0.70, up), (0.50, 0.34, 0.66, 0.40, 0.58, down),
               (0.70, 0.22, 0.58, 0.28, 0.48, up)]
    rows = []
    for y in range(size):
        fy = (y + 0.5) / size
        row = bytearray(bg * size)
        for cx, wt, wb, bt, bb, colour in candles:
            half = 0.07 if bt <= fy < bb else 0.012 if wt <= fy < wb else 0
            if half:
                x0, x1 = round((cx - half) * size), max(round((cx + half) * size), round((cx - half) * size) + 1)
                row[3 * x0:3 * x1] = colour * (x1 - x0)
        rows.append(b"\x00" + bytes(row))

    def chunk(kind, data):
        return (struct.pack(">I", len(data)) + kind + data
                + struct.pack(">I", zlib.crc32(kind + data) & 0xFFFFFFFF))
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", size, size, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(b"".join(rows), 9)) + chunk(b"IEND", b""))


@app.route("/icon-<int:size>.png")
def icon(size):
    if size not in (180, 192, 512):
        return Response("no such icon", 404)
    return Response(_icon_png(size), mimetype="image/png",
                    headers={"Cache-Control": "public, max-age=604800"})


@app.route("/favicon.ico")
def favicon():
    return icon(192)


@app.route("/manifest.webmanifest")
def manifest():
    return Response(json.dumps({
        "name": "prediction_markets", "short_name": "Markets", "start_url": "/", "scope": "/",
        "display": "standalone", "background_color": "#15171b", "theme_color": "#15171b",
        "icons": [{"src": "/icon-192.png", "sizes": "192x192", "type": "image/png"},
                  {"src": "/icon-512.png", "sizes": "512x512", "type": "image/png"},
                  {"src": "/icon-512.png", "sizes": "512x512", "type": "image/png",
                   "purpose": "maskable"}]}),
        mimetype="application/manifest+json", headers={"Cache-Control": "public, max-age=3600"})


@app.before_request
def same_site_only():
    """Anything that changes data must come from the viewer's own pages. The
    browser sends the saved login with every request, whichever site made it,
    so without this any page open in the same browser could post a delete.
    Browsers say where a request came from (Sec-Fetch-Site, Origin); a request
    with neither is not from a browser page (curl, the tests)."""
    if request.method in ("GET", "HEAD", "OPTIONS"):
        return None
    site = request.headers.get("Sec-Fetch-Site")
    if site:
        ok = site in ("same-origin", "none")
    else:
        origin = request.headers.get("Origin") or request.headers.get("Referer")
        ours = {request.host, request.headers.get("X-Forwarded-Host")}
        ok = not origin or urlsplit(origin).netloc in ours
    return None if ok else Response("Refused: this request came from another site.", 403)


# Pages run to 200-600 KB of HTML and the viewer is often reached over a slow
# relay, so whatever compresses well is sent gzipped (8-12x smaller). Streamed
# responses (the CSV exports) are left alone: they go out row by row.
GZIP_TYPES = {"text/html", "text/plain", "text/css", "text/csv", "text/javascript",
              "application/javascript", "application/json", "application/manifest+json",
              "image/svg+xml"}


@app.after_request
def gzip_response(response):
    if (response.status_code != 200 or response.is_streamed or response.direct_passthrough
            or response.mimetype not in GZIP_TYPES or "Content-Encoding" in response.headers):
        return response
    response.vary.add("Accept-Encoding")
    if "gzip" not in request.headers.get("Accept-Encoding", "").lower():
        return response
    data = response.get_data()
    if len(data) < 1024:
        return response
    response.set_data(gzip.compress(data, compresslevel=6))
    response.headers["Content-Encoding"] = "gzip"
    return response


# Polymarket keys on condition_id where Kalshi keys on ticker.
POLY = {"poly_events", "poly_markets", "poly_candles"}

# The bar at the top of every page: where you are, and everywhere else.
NAV_LINKS = [("overview", "Overview", "/"),
             ("markets", "Markets", "/table/kalshi_markets?dim=category"),
             ("charts", "Charts", "/visualise"), ("live", "Live", "/live"), ("pairs", "Pairs", "/pairs"),
             ("scanner", "Scanner", "/scan"),
             ("coverage", "Coverage", "/stats"),
             ("status", "Status", "/status"), ("manage", "Manage", "/manage"),
             ("log", "Log", "/log"), ("docs", "Docs", "/docs")]


WATCH_FILE = paths.state("watch.json")     # written by check.py's watchdog


def _health():
    """(level, label, what) for the dot in the top bar: bad while the
    watchdog has a problem open, warn when the last daily check did not pass
    cleanly or the watchdog itself has gone quiet, ok otherwise."""
    def compute():
        notes, level = [], "ok"
        try:
            age = time.time() - WATCH_FILE.stat().st_mtime
            active = json.loads(WATCH_FILE.read_text()).get("active") or {}
        except (OSError, ValueError):
            age, active = None, {}
        # Only what has lasted long enough to be pushed to the phone.
        active = {k: v for k, v in active.items() if (v or {}).get("pushed")}
        for name, entry in active.items():
            notes.append((entry or {}).get("what") or name.replace("_", " "))
        if active:
            level = "bad"
        elif age is None:
            level = "unknown"
            notes.append("the watchdog has not written its record yet")
        if age is not None and age > 900:
            notes.append(f"the watchdog last ran {int(age // 60)} min ago")
            level = level if level == "bad" else "warn"
        bad = [c for c in _checks() if c["status"] != "ok"]
        if bad:
            notes.append("daily check: " + ", ".join(f"{c['name']} {c['status']}" for c in bad[:6]))
            level = level if level == "bad" else "warn"
        label = {"bad": f"{len(active)} problem{'s' if len(active) != 1 else ''}",
                 "warn": "check"}.get(level, "")
        return level, label, "; ".join(notes) or "Everything is running."
    try:
        return _cached(("health",), 30, compute)
    except Exception:
        return "unknown", "", "The state could not be read."


_ICON = ('<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor"'
         ' stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">')
SEARCH_ICON = _ICON + '<circle cx="11" cy="11" r="7"/><path d="M21 21l-4.3-4.3"/></svg>'
OUT_ICON = (_ICON + '<path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4"/><path d="M16 17l5-5-5-5"/>'
            '<path d="M21 12H9"/></svg>')


def topbar(active=""):
    links = "".join(f'<a href="{href}"{" class=on" if key == active else ""}>{label}</a>'
                    for key, label, href in NAV_LINKS)
    level, label, what = _health()
    dot = Markup('<a class="pm-dot {}" href="/status" title="{}" aria-label="Server state: {}">'
                 '<i></i><span>{}</span></a>').format(level, what.rstrip(".") + ". Click for the status page.",
                                                      what, label)
    # The charts page has this box already (its own, with the bar size).
    search = "" if active == "charts" else (
        '<form class="pm-search" action="/visualise" method="get" role="search">'
        '<input name="ticker" id="pm-q" type="search" placeholder="Search markets   /"'
        ' autocomplete="off" aria-label="Search markets by title, ticker or condition id">'
        '<span class="pm-sugg" id="pm-sugg"></span></form>')
    out = (f'<a href="/logout" title="sign out" aria-label="Sign out">{OUT_ICON}</a>'
           if LOGIN_USER and LOGIN_HASH else "")
    return Markup(
        '<div class="pm-top"><a class="pm-brand" href="/">prediction_markets</a>'
        f'{dot}<nav class="pm-nav">{links}</nav>{search}<span class="pm-tools">'
        '<button type="button" class="pm-searchbtn" onclick="pmSearch()" title="search markets"'
        f' aria-label="Search markets">{SEARCH_ICON}</button>'
        '<button type="button" class="pm-helpbtn" onclick="pmHelp()"'
        ' title="show or hide the explanations on this page">?</button>'
        '<button type="button" onclick="pmTheme()" title="light or dark">&#9680;</button>'
        f'{out}</span></div>')


app.jinja_env.globals["topbar"] = topbar
# Colours, the top bar and the parts every page shares: explanations that
# stay hidden until asked for (.help, the ? button) and sections that fold
# (details.fold, remembered per page in the browser). Dark follows the
# system unless the theme button picked one.
# The look and the shared script of every page live in two files the browser
# keeps (/static/pm.css, /static/pm.js), named by their content so a change is
# fetched at once and nothing else ever is. Only the theme stays inline: it has
# to be set before the page first paints.
PM_CSS = """ .linkbox { line-height: 1.6; }
 .linkbox .btn { margin-right: 4px; }
 .lk { display: inline-block; font-size: 10.5px; padding: 0 6px; border-radius: 8px; background: var(--soft);
       color: var(--muted); margin-left: 4px; white-space: nowrap; }
 .lk-opp { background: var(--accent-soft); color: var(--accent); }
 .lk-warn { background: var(--warn-soft); color: var(--warn); }
 .lk-confirmed { background: var(--ok-soft); color: var(--ok); }
 .lk-rejected { background: var(--bad-soft, var(--soft)); color: var(--bad); }
 :root { --bg:#fff; --ink:#222; --muted:#666; --faint:#999; --line:#ddd; --line2:#eee;
         --soft:#f4f4f4; --soft2:#fafafa; --link:#0645ad; --accent:#2a6099;
         --accent-soft:#f6f9ff; --accent-line:#ccd8ee; --ok:#262; --ok-soft:#e6f6e6;
         --warn:#8a5a00; --warn-soft:#fff4d6; --bad:#a33; --bad-soft:#fff2f2;
         --bad-line:#f0c0c0; --down:#f6d5d4; color-scheme: light; }
 @media (prefers-color-scheme: dark) { :root:not([data-theme="light"]) {
         --bg:#15171b; --ink:#e4e6ea; --muted:#a3aab4; --faint:#7f8791; --line:#363b44;
         --line2:#2a2e35; --soft:#1f2228; --soft2:#1a1d22; --link:#8cb4ff; --accent:#6fa0d8;
         --accent-soft:#1a2433; --accent-line:#30476a; --ok:#80d38c; --ok-soft:#1b3121;
         --warn:#e9c46e; --warn-soft:#382e14; --bad:#ff8f8f; --bad-soft:#3b1d1d;
         --bad-line:#6d2f2f; --down:#4a2727; color-scheme: dark; } }
 :root[data-theme="dark"] {
         --bg:#15171b; --ink:#e4e6ea; --muted:#a3aab4; --faint:#7f8791; --line:#363b44;
         --line2:#2a2e35; --soft:#1f2228; --soft2:#1a1d22; --link:#8cb4ff; --accent:#6fa0d8;
         --accent-soft:#1a2433; --accent-line:#30476a; --ok:#80d38c; --ok-soft:#1b3121;
         --warn:#e9c46e; --warn-soft:#382e14; --bad:#ff8f8f; --bad-soft:#3b1d1d;
         --bad-line:#6d2f2f; --down:#4a2727; color-scheme: dark; }
 *, *::before, *::after { box-sizing: border-box; }
 html { scroll-padding-top: 60px; }
 html, body { background: var(--bg); color: var(--ink); }
 body { font-family: system-ui, -apple-system, "Segoe UI", sans-serif; margin: 0;
        font-size: 14px; line-height: 1.45; }
 a { color: var(--link); }
 input, select, textarea { background: var(--soft2); color: var(--ink);
                           border: 1px solid var(--line); border-radius: 4px; }
 .pm-top { position: sticky; top: 0; z-index: 50; display: flex; align-items: center; gap: 14px;
           height: 48px; padding: 0 18px; background: var(--bg); border-bottom: 1px solid var(--line); }
 .pm-brand { font-weight: 700; color: var(--ink); text-decoration: none; white-space: nowrap; }
 .pm-nav { display: flex; gap: 2px; flex: 1; min-width: 0; overflow-x: auto; scrollbar-width: none; }
 .pm-nav::-webkit-scrollbar { display: none; }
 .pm-nav a { padding: 6px 10px; border-radius: 6px; color: var(--muted); text-decoration: none;
             font-size: 13.5px; white-space: nowrap; }
 .pm-nav a:hover { background: var(--soft); color: var(--ink); }
 .pm-nav a.on { background: var(--accent-soft); color: var(--accent); font-weight: 600; }
 .pm-tools { display: flex; gap: 6px; flex: none; }
 .pm-tools button, .pm-tools a { width: 30px; height: 30px; border-radius: 50%;
                    border: 1px solid var(--line); background: var(--bg); color: var(--muted);
                    cursor: pointer; font-size: 14px; padding: 0; line-height: 1;
                    display: inline-flex; align-items: center; justify-content: center;
                    text-decoration: none; }
 .pm-tools button:hover, .pm-tools a:hover { color: var(--ink); border-color: var(--muted); }
 .pm-tools .pm-searchbtn { display: none; }
 .pm-dot { flex: none; display: inline-flex; align-items: center; gap: 6px; padding: 4px 6px;
           border-radius: 6px; text-decoration: none; font-size: 12px; color: var(--muted); }
 .pm-dot:hover { background: var(--soft); }
 .pm-dot i { display: block; width: 9px; height: 9px; border-radius: 50%; background: var(--faint); }
 .pm-dot.ok i { background: #3a9a5b; }
 .pm-dot.warn i { background: #d9a400; }
 .pm-dot.bad i { background: #d64545; box-shadow: 0 0 0 3px var(--bad-soft); }
 .pm-dot.bad span { color: var(--bad); font-weight: 600; }
 .pm-dot span:empty { display: none; }
 .pm-search { position: relative; flex: none; margin: 0; }
 .pm-search input { width: 190px; height: 30px; padding: 0 12px; border-radius: 15px;
                    font-size: 13px; transition: width .15s; }
 .pm-search input:focus { width: 280px; outline: 2px solid var(--accent-line); }
 .pm-sugg { display: none; position: absolute; right: 0; top: 37px; width: min(480px, 94vw);
            max-height: 65vh; overflow-y: auto; background: var(--bg); border: 1px solid var(--line);
            border-radius: 8px; box-shadow: 0 8px 24px rgba(0,0,0,.18); z-index: 60; }
 .pm-sugg a { display: block; padding: 7px 10px; color: var(--ink); text-decoration: none;
              font-size: 13px; border-bottom: 1px solid var(--line2); }
 .pm-sugg a:hover, .pm-sugg a.on { background: var(--accent-soft); }
 .pm-sugg small { display: block; color: var(--faint); font-size: 11.5px; overflow: hidden;
                  text-overflow: ellipsis; white-space: nowrap; }
 .pm-sugg .none { display: block; padding: 8px 10px; color: var(--faint); font-size: 13px; }
 .pm-sugg b { display: inline-block; min-width: 16px; margin-right: 6px; padding: 0 3px;
              font-size: 10.5px; text-align: center; border-radius: 3px; background: var(--soft);
              color: var(--muted); }
 html[data-help="on"] .pm-helpbtn { background: var(--accent); color: #fff; border-color: var(--accent); }
 .pm-main { padding: 16px 20px 60px; }
 .pm-main.narrow { max-width: 1150px; margin: 0 auto; }
 .pm-head { display: flex; align-items: baseline; gap: 12px; flex-wrap: wrap; margin: 0 0 14px; }
 .pm-head h1 { font-size: 20px; margin: 0; }
 .pm-head .sub { color: var(--muted); font-size: 13px; }
 .help { display: none; }
 html[data-help="on"] .help { display: block; }
 html[data-help="on"] span.help, html[data-help="on"] small.help { display: inline; }
 div.help, p.help { background: var(--accent-soft); border-left: 3px solid var(--accent-line);
                    border-radius: 0 6px 6px 0; padding: 8px 12px; margin: 8px 0; font-size: 13px;
                    color: var(--muted); }
 details.fold { border: 1px solid var(--line); border-radius: 8px; margin: 12px 0; background: var(--bg); }
 details.fold > summary { list-style: none; cursor: pointer; padding: 10px 14px; font-weight: 600;
                          font-size: 15px; }
 details.fold > summary::-webkit-details-marker { display: none; }
 details.fold > summary::before { content: "\\25B8"; color: var(--faint); display: inline-block;
                                  width: 16px; }
 details.fold[open] > summary::before { content: "\\25BE"; }
 details.fold[open] > summary { border-bottom: 1px solid var(--line2); }
 details.fold > summary small { font-weight: normal; color: var(--faint); font-size: 12.5px;
                                margin-left: 6px; }
 details.fold > .in { padding: 12px 14px 14px; }
 @media (max-width: 1200px) {
   .pm-search { display: none; position: absolute; left: 0; right: 0; top: 48px; padding: 8px 10px;
                background: var(--bg); border-bottom: 1px solid var(--line); }
   .pm-top.searching .pm-search { display: block; }
   .pm-search input, .pm-search input:focus { width: 100%; height: 38px; font-size: 16px; }
   .pm-sugg { left: 10px; right: 10px; top: 52px; width: auto; }
   .pm-tools .pm-searchbtn { display: inline-flex; }
 }
 @media (max-width: 700px) {
   .pm-top { padding: 0 10px; gap: 8px; }
   .pm-main { padding: 12px 10px 50px; }
   .pm-dot span { display: none; }
 }
 /* Subcategory search on the category panel (see /tags). */
 .tagfind { margin: 4px 0 8px; padding-bottom: 8px; border-bottom: 1px solid var(--line2); }
 .tagfind .tagq { width: 100%; }
 .tagfind .taghits a small, .tagfind > a small { color: var(--faint); }
 /* Collection behind: one quiet line under the top bar (see /freshness). */
 .pm-stale { font-size: 12px; line-height: 1.4; padding: 4px 20px; color: var(--bad);
             background: var(--bad-soft); border-bottom: 1px solid var(--bad-line); }
 .pm-stale a { color: inherit; text-decoration: underline; }
 @media (max-width: 700px) { .pm-stale { padding: 4px 10px; } }
"""

PM_JS = """function pmHelp() {
  var root = document.documentElement, on = root.getAttribute('data-help') === 'on';
  root.setAttribute('data-help', on ? 'off' : 'on');
  try { localStorage.setItem('pm-help', on ? 'off' : 'on'); } catch (e) {}
}
// Folding sections remember, per page, whether they were left open.
function pmFolds() {
  document.querySelectorAll('details.fold[id]').forEach(function (d) {
    var key = 'pm-fold:' + location.pathname + '#' + d.id, was = null;
    try { was = localStorage.getItem(key); } catch (e) {}
    if (was === '1') d.open = true; else if (was === '0') d.open = false;
    if (d._pm) return;
    d._pm = true;
    d.addEventListener('toggle', function () {
      try { localStorage.setItem(key, d.open ? '1' : '0'); } catch (e) {}
    });
  });
}
function pmFoldAll(open) {
  document.querySelectorAll('details.fold').forEach(function (d) { d.open = open; });
  return false;
}
function pmOpenHash(hash) {
  var el = hash && hash.length > 1 && document.getElementById(hash.slice(1));
  if (el && el.tagName === 'DETAILS') el.open = true;
}
document.addEventListener('DOMContentLoaded', function () { pmFolds(); pmOpenHash(location.hash); });
document.addEventListener('click', function (e) {
  var a = e.target.closest && e.target.closest('a[href^="#"]');
  if (a) pmOpenHash(a.getAttribute('href'));
});
// The search box in the top bar: words from a title, a ticker or a condition
// id, with suggestions as you type. "/" jumps to it from anywhere.
function pmSearch(open) {
  var bar = document.querySelector('.pm-top'), box = document.getElementById('pm-q') ||
      document.getElementById('find');
  if (!bar || !box) return;
  var on = open === true || !bar.classList.contains('searching');
  bar.classList.toggle('searching', on);
  if (on) { box.focus(); box.select(); }
}
document.addEventListener('keydown', function (e) {
  if (e.key !== '/' || e.ctrlKey || e.metaKey || e.altKey) return;
  var t = e.target, tag = t && t.tagName;
  if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT' || (t && t.isContentEditable)) return;
  if (!document.getElementById('pm-q') && !document.getElementById('find')) return;
  e.preventDefault();
  pmSearch(true);
});
document.addEventListener('DOMContentLoaded', function () {
  var box = document.getElementById('pm-q'), list = document.getElementById('pm-sugg');
  if (!box || !list) return;
  var timer = null, ctrl = null, at = -1;
  function esc(t) { return (t || '').replace(/[&<>"]/g, function (c) {
    return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]; }); }
  function hide() { list.style.display = 'none'; at = -1; }
  function items() { return list.querySelectorAll('a'); }
  function mark(i) {
    var a = items(); if (!a.length) return;
    at = (i + a.length) % a.length;
    a.forEach(function (x, k) { x.classList.toggle('on', k === at); });
    a[at].scrollIntoView({block: 'nearest'});
  }
  function ask() {
    var q = box.value.trim();
    if (q.length < 2) { hide(); return; }
    if (ctrl) ctrl.abort();
    ctrl = new AbortController();
    fetch('/visualise/search?q=' + encodeURIComponent(q), {signal: ctrl.signal})
      .then(function (r) { return r.json(); })
      .then(function (rows) {
        at = -1;
        if (!rows.length) list.innerHTML = '<span class="none">nothing matches</span>';
        else list.innerHTML = rows.map(function (m) {
          var href = m.n ? '/visualise?ticker=' + encodeURIComponent(m.id) : m.page;
          return '<a href="' + href + '"><b>' + (m.venue === 'poly' ? 'P' : 'K') + '</b>' + esc(m.title) +
            (m.sub ? ' &mdash; ' + esc(m.sub) : '') + '<small>' + esc(m.id.slice(0, 46)) + ' &middot; ' +
            (m.n ? m.n.toLocaleString() + ' candles' : 'no candles yet') + '</small></a>';
        }).join('');
        list.style.display = 'block';
      }).catch(function () {});
  }
  box.addEventListener('input', function () { clearTimeout(timer); timer = setTimeout(ask, 250); });
  box.addEventListener('focus', function () {
    if (list.innerHTML && box.value.trim().length >= 2) list.style.display = 'block'; });
  box.addEventListener('keydown', function (e) {
    if (e.key === 'ArrowDown') { e.preventDefault(); mark(at + 1); }
    else if (e.key === 'ArrowUp') { e.preventDefault(); mark(at - 1); }
    else if (e.key === 'Enter' && at >= 0 && items()[at]) { e.preventDefault(); location.href = items()[at].href; }
    else if (e.key === 'Escape') { hide(); box.blur(); }
  });
  document.addEventListener('click', function (e) {
    if (!e.target.closest('.pm-search') && !e.target.closest('.pm-searchbtn')) hide(); });
});
function pmTheme() {
  var root = document.documentElement, now = root.getAttribute('data-theme') ||
      (matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light');
  var next = now === 'dark' ? 'light' : 'dark';
  root.setAttribute('data-theme', next);
  try { localStorage.setItem('pm-theme', next); } catch (e) {}
  window.dispatchEvent(new Event('themechange'));
  return false;
}
// Subcategory search on a table's category panel: tags from /tags as you type.
document.addEventListener('DOMContentLoaded', function () {
  document.querySelectorAll('.tagq').forEach(function (box) {
    var hits = box.parentNode.querySelector('.taghits'), timer = null, ctrl = null;
    function esc(t) { return String(t).replace(/[&<>"]/g, function (c) {
      return {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c]; }); }
    function ask() {
      var q = box.value.trim();
      if (!q) { hits.innerHTML = ''; return; }
      if (ctrl) ctrl.abort();
      ctrl = new AbortController();
      var table = box.getAttribute('data-table');
      fetch('/tags?table=' + encodeURIComponent(table) + '&q=' + encodeURIComponent(q), {signal: ctrl.signal})
        .then(function (r) { return r.json(); })
        .then(function (rows) {
          hits.innerHTML = rows.length ? rows.map(function (r) {
            return '<a href="/table/' + encodeURIComponent(table) + '?dim=tag&asset=' + encodeURIComponent(r.tag) + '">' +
              esc(r.tag) + ' <small>' + r.n.toLocaleString() + '</small></a>'; }).join('')
            : '<small style="color:var(--faint)">no subcategory matches</small>';
        }).catch(function () {});
    }
    box.addEventListener('input', function () { clearTimeout(timer); timer = setTimeout(ask, 200); });
  });
});
// When collection has fallen behind, say so in one quiet line under the top bar.
document.addEventListener('DOMContentLoaded', function () {
  var top = document.querySelector('.pm-top');
  if (!top || !window.fetch) return;
  fetch('/freshness').then(function (r) { return r.ok ? r.json() : null; }).then(function (f) {
    if (!f || !f.stale) return;
    var d = document.createElement('div');
    d.className = 'pm-stale'; d.setAttribute('role', 'status');
    d.textContent = f.text + ' ';
    var a = document.createElement('a'); a.href = '/status'; a.textContent = 'Status';
    d.appendChild(a);
    top.insertAdjacentElement('afterend', d);
  }).catch(function () {});
});
"""

PM_CSS_VERSION = hashlib.sha256(PM_CSS.encode()).hexdigest()[:10]
PM_JS_VERSION = hashlib.sha256(PM_JS.encode()).hexdigest()[:10]


@app.route("/static/pm.css")
def static_css():
    return Response(PM_CSS, mimetype="text/css",
                    headers={"Cache-Control": "public, max-age=31536000, immutable"})


@app.route("/static/pm.js")
def static_js():
    return Response(PM_JS, mimetype="text/javascript",
                    headers={"Cache-Control": "public, max-age=31536000, immutable"})


app.jinja_env.globals["THEME"] = ("""<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark">
<link rel="manifest" href="/manifest.webmanifest">
<link rel="icon" href="/icon-192.png">
<link rel="apple-touch-icon" href="/icon-180.png">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-title" content="Markets">
<meta name="theme-color" content="#ffffff" media="(prefers-color-scheme: light)">
<meta name="theme-color" content="#15171b" media="(prefers-color-scheme: dark)">
<link rel="stylesheet" href="/static/pm.css?v=""" + PM_CSS_VERSION + """">
<script>
(function () {
  try {
    var t = localStorage.getItem('pm-theme'); if (t) document.documentElement.setAttribute('data-theme', t);
    if (localStorage.getItem('pm-help') === 'on') document.documentElement.setAttribute('data-help', 'on');
  } catch (e) {}
})();
</script>
<script src="/static/pm.js?v=""" + PM_JS_VERSION + """"></script>
""")


@lru_cache(maxsize=None)
def _columns(name):
    return [r["column_name"] for r in db.query(
        "SELECT column_name FROM information_schema.columns"
        " WHERE table_schema = current_schema() AND table_name = %s"
        " ORDER BY ordinal_position", (name,))]


def key_col(name):
    # The grouping tables key on their own column, not a market id. A table
    # with neither (the API's own, say) is ordered by its first column.
    grouping = {"kalshi_series": "series_ticker", "kalshi_events": "event_ticker",
                "poly_events": "event_id"}
    key = grouping.get(name, "condition_id" if name in POLY else "ticker")
    columns = _columns(name)
    return key if not columns or key in columns else columns[0]


def dim_source(name, dim):
    """(FROM clause, column, key) for slicing table `name` by `dim`.

    A market's category, series and event slug live on its event, so market
    and candle tables slice through a join to the event table.
    """
    if name in ("kalshi_markets", "kalshi_candles"):
        col = {"category": "e.category", "series_ticker": "e.series_ticker"}.get(dim, f"m.{dim}")
        return "kalshi_markets m JOIN kalshi_events e USING (event_ticker)", col, "m.ticker"
    if name in ("poly_markets", "poly_candles"):
        col = {"category": "e.category", "event_slug": "e.slug"}.get(dim, f"m.{dim}")
        return "poly_markets m LEFT JOIN poly_events e USING (event_id)", col, "m.condition_id"
    return f'"{name}" m', f"m.{dim}", f"m.{key_col(name)}"

# Nav order: general -> specific, one group per instrument type. Anything not
# listed here is appended in its own group.
TABLE_GROUPS = [
    ["kalshi_series", "kalshi_events", "kalshi_markets", "kalshi_candles"],
    ["poly_events", "poly_markets", "poly_candles", "poly_trades"],
]

PAGE = """
<!doctype html>
{{ THEME|safe }}
<title>prediction_markets</title>
<style>
 table { border-collapse: collapse; font-size: 13px; }
 th, td { border: 1px solid var(--line); padding: 4px 8px; text-align: left; }
 th { background: var(--line2); position: sticky; top: 0; }
 td { max-width: 320px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
 nav a { margin-right: 4px; }
 nav small { margin-right: 12px; color: var(--muted); }
 nav a.on { font-weight: 700; }
 nav .sep { margin: 0 14px 0 2px; color: var(--line); }
 textarea { width: 100%; height: 60px; font-family: monospace; }
 .tabs { display: flex; flex-wrap: wrap; gap: 6px 16px; align-items: center; margin-bottom: 12px; }
 .tabs .grp { display: flex; flex-wrap: wrap; gap: 4px; align-items: center; }
 .tabs .grp > b { font-size: 11px; text-transform: uppercase; color: var(--faint); margin-right: 2px; }
 .tabs a { padding: 4px 9px; border-radius: 6px; font-size: 13px; text-decoration: none;
           color: var(--ink); background: var(--soft); }
 .tabs a small { color: var(--faint); margin-left: 3px; }
 .tabs a.on { background: var(--link); color: #fff; }
 .tabs a.on small { color: #fff; opacity: .8; }
 details.fold[data-sql] { margin: 0 0 12px; }
 details.fold[data-sql] > summary { font-size: 13px; padding: 7px 12px; }
 .err { color: var(--bad); }
 .cols { display: flex; gap: 18px; align-items: flex-start; }
 .cols.no-filters .side { display: none; }
 .cols.no-nearby .nearby { display: none; }
 .toggles { margin-left: auto; }
 .toggles button { font-size: 12px; padding: 3px 9px; margin-left: 6px;
   border: 1px solid var(--line); background: var(--soft); border-radius: 3px; cursor: pointer; }
 .toggles button.off { opacity: .45; }
 .toggles button:disabled { opacity: .35; cursor: help; }
 .side { width: 250px; flex: none; border-right: 1px solid var(--line); padding-right: 12px;
         max-height: 78vh; overflow-y: auto; }
 .side b { display: block; font-size: 12px; text-transform: uppercase;
           color: var(--muted); margin-bottom: 4px; }
 .side small { color: var(--faint); }
 .detail { background: var(--soft); border-left: 3px solid var(--link); padding: 8px 12px;
           margin-bottom: 10px; }
 header { display: flex; align-items: baseline; gap: 18px; }
 header h2 { margin: 0 0 6px; }
 header .links a { font-size: 13px; margin-right: 12px; }
 .okc { color: var(--ok); }
 .sentinel { padding: 10px 4px; font-size: 12px; color: var(--muted); cursor: pointer;
             text-align: center; border: 1px solid var(--line); border-radius: 4px;
             margin-top: 8px; background: var(--soft2); }
 .msg { background: var(--ok-soft); border-left: 3px solid #4a4; padding: 6px 10px;
        margin-bottom: 8px; font-size: 13px; }
 .msg.err { background: var(--bad-soft); border-left-color: var(--bad); }
 .spin { display: inline-block; width: 9px; height: 9px; margin-right: 5px;
         border: 2px solid #4a4; border-right-color: transparent;
         border-radius: 50%; animation: spin .7s linear infinite; }
 @keyframes spin { to { transform: rotate(360deg); } }
 .search { margin-bottom: 10px; }
 .search input[name=q] { width: 320px; padding: 4px 7px; }
 .search button, .search select { padding: 4px 8px; }
 .search a { font-size: 12px; margin-left: 8px; }
 @media (max-width: 700px) { .search { display: flex; flex-wrap: wrap; gap: 6px; align-items: center; }
   .search input[name=q] { width: auto; flex: 1 1 160px; min-width: 0; } }
 .fetch { margin-bottom: 10px; }
 .raw { margin-top: 14px; }
 .raw summary { cursor: pointer; font-size: 12px; color: var(--muted); }
 .raw table { margin-top: 6px; font-size: 12px; }
 .raw th { text-align: left; white-space: nowrap; vertical-align: top; }
 .raw td { max-width: 620px; white-space: normal; }
 .btn { display: inline-block; background: var(--link); color: #fff; padding: 5px 11px;
        border-radius: 3px; font-size: 12px; text-decoration: none; }
 .btn:hover { background: var(--link); }
 .idx { color: var(--faint); font-size: 11px; text-align: right; width: 1%;
        white-space: nowrap; }
 th.idx { text-align: right; }
 .main td a { text-decoration: none; }
 .side a { display: block; padding: 2px 4px; font-size: 12px; text-decoration: none;
           white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
 .side a.on { background: var(--link); color: #fff; border-radius: 3px; }
 .side input { width: 100%; margin-bottom: 6px; }
 .dims { margin-bottom: 8px; padding-bottom: 6px; border-bottom: 1px solid var(--line2); }
 .dims a { display: inline-block; font-size: 11px; margin: 0 6px 2px 0;
           padding: 1px 5px; border-radius: 3px; background: var(--soft);
           color: var(--ink); }
 .dims a.on { background: var(--link); color: #fff; }
 .main { flex: 1; overflow-x: auto; min-width: 0; }
 .matching { width: 300px; flex: none; border-left: 1px solid var(--line); padding-left: 12px;
             max-height: 78vh; overflow-y: auto; }
 .matching > b { display: block; font-size: 12px; text-transform: uppercase; color: var(--muted); }
 .matching .anchor { font-size: 11px; color: var(--faint); margin-bottom: 6px; }
 .matching a.m { display: block; font-size: 12px; text-decoration: none; margin-top: 6px; }
 .matching .meta { font-size: 11px; color: var(--muted); }
 .wrow { display: grid; grid-template-columns: 78px 1fr 30px; gap: 6px; align-items: center;
         margin: 2px 0; font-size: 11px; color: var(--muted); }
 .wrow input { width: 100%; }
 .wrow span { text-align: right; }
 .mctl { margin: 6px 0 8px; font-size: 11px; }
 .mctl a { cursor: pointer; margin-right: 6px; }
 .mctl a.on { font-weight: 700; color: var(--ink); text-decoration: none; }
 .chip { font-size: 10px; padding: 0 5px; border-radius: 6px; background: var(--soft); color: var(--muted); }
 .chip.same { background: var(--ok-soft); color: var(--ok); }
 .matching .mnote { font-size: 10.5px; line-height: 1.35; color: var(--faint); margin: 2px 0 6px; }
 .wrow.wlim { margin-top: 8px; }
 .cols.no-matching .matching { display: none; }
 .cols.no-series .series { display: none; }
 .series { width: 320px; flex: none; border-left: 1px solid var(--line); padding-left: 12px; }
 .series > b { display: block; font-size: 12px; text-transform: uppercase; color: var(--muted); }
 .series .anchor { font-size: 11px; color: var(--faint); margin-bottom: 6px; }
 .series .fl { display: grid; grid-template-columns: 46px 1fr; gap: 4px; align-items: baseline;
               font-size: 11px; color: var(--muted); margin: 3px 0; }
 .series .fl span a { display: inline-block; padding: 1px 6px; margin: 0 3px 3px 0; border-radius: 3px;
                      background: var(--soft); color: var(--ink); text-decoration: none; cursor: pointer; }
 .series .fl span a.on { background: var(--link); color: #fff; }
 .series input.sq { width: 100%; margin: 6px 0 4px; padding: 3px 6px; font-size: 12px; }
 .series .scroll { max-height: 62vh; overflow-y: auto; border-top: 1px solid var(--line2); margin-top: 4px; }
 .series .sr { display: block; padding: 5px 2px; border-bottom: 1px solid var(--line2);
               text-decoration: none; font-size: 12px; color: var(--ink); }
 .series .sr:hover { background: var(--soft); }
 .series .sr.me { background: var(--accent-soft); }
 .series .sr b { float: right; margin-left: 6px; }
 .series .sr small { display: block; color: var(--faint); font-size: 10.5px; }
 .series .meta { font-size: 11px; color: var(--muted); }
 .nearby { width: 300px; flex: none; border-left: 1px solid var(--line); padding-left: 12px;
           max-height: 78vh; overflow-y: auto; }
 .nearby b { display: block; font-size: 12px; text-transform: uppercase;
             color: var(--muted); }
 .nearby .anchor { font-size: 11px; color: var(--faint); margin-bottom: 8px; }
 .nearby a { display: block; font-size: 12px; text-decoration: none;
             margin-top: 6px; }
 .nearby .meta { font-size: 11px; color: var(--muted); }
 .byrow { margin: 6px 0 10px; }
 a.nctl { cursor: pointer; }
 .byrow a { display: inline-block; font-size: 11px; margin: 0 4px 3px 0;
            padding: 2px 6px; border-radius: 3px; background: var(--soft); color: var(--ink);
            text-decoration: none; }
 .byrow a.on { background: var(--link); color: #fff; }
 .widen { margin-top: 12px; border-top: 1px solid var(--line2); padding-top: 6px; }
 .widen a { display: inline-block; margin-right: 8px; font-size: 11px; }
 .widen a.on { font-weight: 700; text-decoration: none; }
 .venue { display: inline-block; width: 13px; height: 13px; line-height: 13px;
          text-align: center; border-radius: 2px; font-size: 9px; font-weight: 700;
          color: #fff; margin-right: 5px; vertical-align: 1px; }
 .v-k { background: var(--accent); }
 .v-p { background: #99542a; }
 /* On a tablet or phone the columns stack, and a nested scrolling panel is
    unusable, so the panels grow with the page instead. */
 @media (max-width: 900px) {
   .cols { flex-direction: column; }
   .side, .nearby, .series, .matching { width: auto; max-width: none; max-height: none;
                    overflow-y: visible; border: 0; padding: 0; }
   .series .scroll { max-height: 60vh; }
   .nearby { border-top: 1px solid var(--line); padding-top: 10px; }
 }
</style>

{{ topbar('markets') }}
<main class="pm-main">
<div class="tabs">
{% for group in groups %}
  <span class="grp">{% set first = group[0][0] %}<b>{{ 'Kalshi' if first.startswith('kalshi_') else 'Polymarket' if first.startswith('poly_') else 'other' }}</b>
  {% for t, n in group %}<a href="/table/{{ t }}" class="{{ 'on' if t == table_name else '' }}"
     title="{{ t }}">{{ t.replace('kalshi_', '').replace('poly_', '') }}<small>{{ '{:,}'.format(n) }}</small></a>{% endfor %}
  </span>
{% endfor %}
  <span class="toggles">
    <button type="button" onclick="panel('filters')">filters</button>
    {% if near %}<button type="button" onclick="panel('nearby')">odds / expiry</button>{% else
    %}<button type="button" disabled title="open a market (click a ticker) to filter by odds and expiry">odds / expiry</button>{% endif %}
    {% if matching %}<button type="button" onclick="panel('matching')">title matching</button>{% else
    %}<button type="button" disabled title="open a market (click a ticker) to see markets asking the same thing">title matching</button>{% endif %}
    {% if matching %}<button type="button" onclick="panel('series')">series</button>{% else
    %}<button type="button" disabled title="open a market (click a ticker) to see the other markets in its series">series</button>{% endif %}
  </span>
</div>
<p class="help">Pick a table above, then narrow it with the filters on the left or the search box. Click a
  ticker to open that market: its candles, the same question on the other venue (title matching) and
  markets with the same odds or expiry. The buttons on the right show and hide those panels.</p>

<details class="fold" data-sql{{ ' open' if sql_open else '' }}>
  <summary>SQL query <small>read-only</small></summary>
  <div class="in">
    <form method="get" action="/query">
      <textarea name="sql">{{ sql or 'SELECT * FROM kalshi_markets LIMIT 50' }}</textarea>
      <!-- Remembers which table you were on, so the picker survives a query. -->
      <input type="hidden" name="table" value="{{ table_name or '' }}">
      <button type="submit">Run</button>
    </form>
    <p class="help">One SELECT at a time, stopped after 30 seconds; 500 rows unless the query sets its own
      LIMIT. Nothing can be changed from here.</p>
  </div>
</details>

{% if error %}<p class="err">{{ error }}</p>{% endif %}

<div class="cols" id="cols">
{% for p in panels %}
  <div class="side">
    {% if p.dims %}
    <div class="dims">
      {% for d in p.dims %}
        <a href="/table/{{ p.table }}?dim={{ d }}"
           class="{{ 'on' if d == p.dim else '' }}">{{ d.replace('_', ' ') }}</a>
      {% endfor %}
    </div>
    {% endif %}
    <b>{{ p.title }}</b>
    {% if p.tags_ok %}
    <div class="tagfind">
      <input class="tagq" placeholder="subcategory: tennis, NBA, Fed&hellip;" autocomplete="off"
             aria-label="Search subcategories" data-table="{{ p.table }}">
      <div class="taghits"></div>
      {% if p.tag %}<a class="on" href="/table/{{ p.table }}?dim=tag&asset={{ p.tag|urlencode }}">{{ p.tag }}
        <small>subcategory</small></a><a href="{{ p.all_url }}"><small>clear</small></a>{% endif %}
    </div>
    {% endif %}
    <input placeholder="filter..." onkeyup="
      var v = this.value.toUpperCase();
      this.parentNode.querySelectorAll('a').forEach(function (a) {
        a.style.display = a.textContent.toUpperCase().indexOf(v) > -1 ? '' : 'none';
      });">
    <a href="{{ p.all_url }}" class="{{ '' if p.selected else 'on' }}">(all)</a>
    <div class="opts">
    {% for value, label in p.options %}
      <a href="{{ p.url }}{{ value }}" class="{{ 'on' if value == p.selected else '' }}"
         title="{{ label }}">{{ value }}{% if label %} <small>{{ label }}</small>{% endif %}</a>
    {% endfor %}
    </div>
  </div>
{% endfor %}

  <div class="main">
  {% if job %}
    <div class="msg {{ 'err' if job.state == 'error' else '' }}">
      {% if job.state == 'running' %}
        <span class="spin"></span>
        <span id="jobtext">downloading candles&hellip;</span>
        <span class="meta" id="jobclock"></span>
        <script>
        (function () {
          var t0 = Date.now();
          var url = '/job?table={{ table_name }}&ticker={{ selection }}';
          var clock = document.getElementById('jobclock');
          var text = document.getElementById('jobtext');
          var tick = setInterval(function () {
            clock.textContent = ' ' + Math.round((Date.now() - t0) / 1000) + 's';
          }, 1000);
          (function poll() {
            fetch(url).then(function (r) { return r.json(); }).then(function (j) {
              if (j.state === 'running') { setTimeout(poll, 2000); return; }
              clearInterval(tick);
              text.textContent = j.message || 'done';
              location.reload();      // pull in the rows that just landed
            }).catch(function () { setTimeout(poll, 3000); });
          })();
        })();
        </script>
      {% else %}{{ job.message }}{% endif %}
    </div>
  {% elif msg %}<div class="msg">{{ msg }}</div>{% endif %}
  {% if fetchable %}
    <div class="fetch">
      <a class="btn" href="/fetch?table={{ table_name }}&dim={{ dim }}&asset={{ asset_value }}&ticker={{ selection }}">
        download candles for this market</a>
      <span class="meta">from open to close (or now){% if fetch_estimate %}
        &middot; ~{{ fetch_estimate }}{% endif %}</span>
    </div>
  {% endif %}
  {% for l in linked %}{% set other = l.poly if selection == l.kalshi.ticker else l.kalshi %}
    <div class="msg linkbox">
      <b>Same market on {{ 'Polymarket' if other is sameas l.poly else 'Kalshi' }}</b>
      {% if l.relation == 'opposite' %}<span class="lk lk-opp" title="this market's YES is the other's NO">opposite side</span>{% endif %}
      <span class="lk">{{ l.method }}</span>
      {% if l.settles == 'differs' %}<span class="lk lk-warn" title="{{ l.note or '' }}">settles differently</span>
      {% elif l.settles == 'unknown' %}<span class="lk" title="matched on wording: read both rules">check the rules</span>{% endif %}
      <span class="lk lk-{{ l.status }}">{{ 'unreviewed' if l.status == 'auto' else l.status }}</span><br>
      <a href="/table/{{ 'poly' if other is sameas l.poly else 'kalshi' }}_candles?ticker={{ (other.condition_id if other is sameas l.poly else other.ticker)|urlencode }}">{{ other.title }}</a>
      {% if other is sameas l.poly %}&rarr; <b>{{ l.poly.outcome }}</b>{% elif l.kalshi.yes %}&mdash; {{ l.kalshi.yes }}{% endif %}
      <br><small>Kalshi {{ '%.1f'|format(l.kalshi.bid * 100) if l.kalshi.bid is not none else '&ndash;'|safe }} /
        {{ '%.1f'|format(l.kalshi.ask * 100) if l.kalshi.ask is not none else '&ndash;'|safe }}
        &middot; Polymarket {{ '%.1f'|format(l.poly.bid * 100) if l.poly.bid is not none else '&ndash;'|safe }} /
        {{ '%.1f'|format(l.poly.ask * 100) if l.poly.ask is not none else '&ndash;'|safe }} (bid / ask, in this market's YES)
        {% if l.note %}&middot; {{ l.note }}{% endif %}</small><br>
      <a class="btn" href="/visualise?ticker={{ l.kalshi.ticker|urlencode }}&with={{ l.poly.condition_id|urlencode }}{{ '&inv=1' if l.poly.outcome_index == 1 else '' }}">chart both</a>
      <a class="btn" href="/live?ticker={{ l.kalshi.ticker|urlencode }}&with={{ l.poly.condition_id|urlencode }}{{ '&inv=1' if l.poly.outcome_index == 1 else '' }}">live both</a>
      <button class="btn" data-review="confirmed" data-k="{{ l.kalshi.ticker }}" data-c="{{ l.poly.condition_id }}">confirm</button>
      <button class="btn" data-review="rejected" data-k="{{ l.kalshi.ticker }}" data-c="{{ l.poly.condition_id }}">not the same</button>
    </div>
  {% endfor %}
  {% if linked %}<script>
    document.querySelectorAll('[data-review]').forEach(function (b) {
      b.addEventListener('click', function () {
        fetch('/links/review', {method: 'POST', headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({k: b.getAttribute('data-k'), c: b.getAttribute('data-c'), status: b.getAttribute('data-review')})})
          .then(function (r) { if (r.ok) location.reload(); });
      });
    });
  </script>{% endif %}
  {% if detail %}
    <div class="detail">
      <b>{{ detail.title }}</b>{% if detail.yes_sub_title %} &mdash; {{ detail.yes_sub_title }}{% endif %}<br>
      <small>{% if detail.live %}closes {{ detail.close_time }} &middot;
        <b class="okc">open</b>{% if detail.closes_in %} &middot;
        {{ detail.closes_in }} left{% endif %}
      {% else %}closed {{ detail.close_time }} &middot;
        {% if detail.outcome %}settled <b>{{ detail.outcome|upper }}</b>
        {% else %}<b>not settled yet</b>{% endif %}
      {% endif %} &middot;
        volume {{ '{:,.0f}'.format(detail.volume or 0) }}
        {% if detail.bars %}
          &middot; {{ '{:,}'.format(detail.bars) }} candles
          {% if detail.traded is not none %}
            &middot; <b>{{ '{:,}'.format(detail.traded) }} with trades</b>
            ({{ '%.0f'|format(100 * detail.traded / detail.bars) }}%)
          {% endif %}
          {% if detail.first %}<br>data {{ detail.first }} &rarr; {{ detail.last }}{% endif %}
        {% endif %}</small>
    </div>
  {% endif %}
  {% if selection and table_name and table_name.endswith('_candles') and rows %}
    <p><a class="btn" href="/visualise?ticker={{ selection|urlencode }}">chart this market</a></p>
  {% endif %}
  {% if table_name %}
    <form class="search" method="get" action="/table/{{ table_name }}">
      <input type="hidden" name="dim" value="{{ dim }}">
      <input type="hidden" name="asset" value="{{ asset_value }}">
      <input type="hidden" name="ticker" value="{{ ticker_value }}">
      <input name="q" value="{{ q or '' }}" placeholder="search tickers and titles">
      <button type="submit">search</button>
      {% if q %}<a href="/table/{{ table_name }}?dim={{ dim }}&asset={{ asset_value }}&ticker={{ ticker_value }}">clear</a>{% endif %}
      <select name="limit" onchange="this.form.submit()">
        {% for n in [200, 500, 2000, 10000] %}
          <option value="{{ n }}" {{ 'selected' if n == limit else '' }}>{{ '{:,}'.format(n) }} rows</option>
        {% endfor %}
        <option value="all" {{ 'selected' if limit is none else '' }}>show all</option>
      </select>
      <a class="csv" href="/csv/{{ table_name }}?{{ {'dim': dim or '', 'asset': asset_value or '', 'ticker': ticker_value or '', 'q': q or ''}|urlencode }}"
         title="every row that matches, not only the ones shown (up to 200,000), without the raw column">download CSV</a>
    </form>
  {% elif sql_open and rows %}
    <p><a class="csv" href="/query?{{ {'sql': sql, 'format': 'csv'}|urlencode }}">download these rows as CSV</a></p>
  {% endif %}
  {% if rows %}
    <p><span id="rowcount">{{ '{:,}'.format(rows|length) }}</span> rows{% if selection %} &mdash; <b>{{ selection }}</b>{% endif %}{% if q %} matching &ldquo;{{ q }}&rdquo;{% endif %}</p>
    <table id="dtable">
      <tr><th class="idx">#</th>{% for c in cols %}<th>{{ c }}</th>{% endfor %}</tr>
      {% for r in rows %}<tr>
        <td class="idx">{{ loop.index }}</td>
        {% for c in cols %}
          {% if c in ('ticker', 'condition_id') and candle_table %}
            <td><a href="/table/{{ candle_table }}?{% if 'asset' in r and r['asset'] %}asset={{ r['asset'] }}&amp;{% endif %}ticker={{ r[c] }}">{{ r[c] }}</a></td>
          {% else %}
            <td>{{ r[c] }}</td>
          {% endif %}
        {% endfor %}
      </tr>{% endfor %}
    </table>
    {% if table_more %}
      <div class="sentinel" id="tmore">load more</div>
      <script>
      (function () {
        var el = document.getElementById('tmore');
        var tbl = document.getElementById('dtable');
        var counter = document.getElementById('rowcount');
        var offset = {{ rows|length }}, busy = false, done = false;
        var qs = {{ table_qs|tojson }};
        function load() {
          if (busy || done) return;
          busy = true; el.textContent = 'loading\u2026';
          fetch('/table/rows?' + qs + '&offset=' + offset)
            .then(function (r) { return r.json(); })
            .then(function (d) {
              if (!d.count) { done = true; el.textContent = 'end of data'; return; }
              tbl.insertAdjacentHTML('beforeend', d.html);
              offset += d.count;
              counter.textContent = offset.toLocaleString();
              busy = false;
              if (d.count < d.page) { done = true; el.textContent = 'end of data'; }
              else { el.textContent = 'load more'; near(); }
            })
            .catch(function () { busy = false; el.textContent = 'load more (retry)'; });
        }
        function near() {
          var b = el.getBoundingClientRect();
          if (b.top <= (window.innerHeight || 0) + 400) load();
        }
        window.addEventListener('scroll', near, {passive: true});
        window.addEventListener('resize', near, {passive: true});
        el.addEventListener('click', load);
        near();
      })();
      </script>
    {% endif %}
  {% elif rows is not none %}
    <p>no rows</p>
  {% endif %}
  {% if raw_doc %}
    <details class="raw">
      <summary>raw payload ({{ raw_doc|length }} fields)</summary>
      <table>
        {% for k, v in raw_doc.items()|sort %}
          <tr><th>{{ k }}</th><td>{{ v }}</td></tr>
        {% endfor %}
      </table>
    </details>
  {% endif %}
  </div>

{% if matching %}
  <div class="matching">
    <b>title matching</b>
    <div class="anchor help">the same question on either venue, by meaning &middot; drag to weigh what counts</div>
    <div class="mctl" id="mven"><a data-v="all" class="on">both venues</a><a data-v="other">other venue</a><a data-v="same">same venue</a></div>
    <div class="mctl" id="mst"><a data-s="open" class="on">open</a><a data-s="all">open and closed</a></div>
    <div id="wts"></div>
    <div class="wrow wlim"><label for="w-limit">Wording limit</label><input type="range" id="w-limit"
      min="0" max="1" step="0.01" value="0.30"><span id="wv-limit">0.30</span></div>
    <div class="mnote help">Markets worded further apart than this are left out. Moving it fetches the markets
      again: the best 300 inside the limit by the weights above (from the 1,000 closest wordings on each
      venue). The weights then only re-order those 300.</div>
    <div class="mctl"><a id="wdef">defaults</a><a id="wnoname">names off</a></div>
    <div class="meta" id="mcount"></div>
    <div class="mnote" id="mtie" style="display:none">Every market shown scores the same: they differ only
      in what the weights you turned down measure (often just the name, in a &ldquo;who will win&rdquo;
      question). Turn a weight back up to tell them apart. Hover a score to see its parts.</div>
    <div id="mrows"><span class="meta">loading&hellip;</span></div>
    <script>
    (function () {
      // Each weight says how much one kind of difference pushes a market
      // down; the server sends every part, so moving a slider re-ranks here.
      var W = [['wording', 'text', 'Wording', 2, 1.0], ['dates', 'days', 'Date gap', 0.5, 0.10],
               ['strike', 'level', 'Strike gap', 1, 0.50], ['side', 'opposite', 'Above/below', 0.3, 0.05],
               ['name', 'name', 'Name', 1, 0.40]];
      var w = {}, rows = null, ven = 'all', st = 'open', ctrl = null;   // rows: null until the first answer
      var LIM = 0.30, lim = LIM, limit = document.getElementById('w-limit');
      var box = document.getElementById('mrows'), wts = document.getElementById('wts');
      function esc(t) { return (t || '').replace(/[&<>"]/g, function (c) {
        return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]; }); }
      function score(r) {
        return w.wording * r.text + w.dates * Math.min(r.days || 0, 730) / 365 +
               w.strike * Math.min(r.level_cost || 0, 1) + w.side * (r.opposite ? 1 : 0) +
               w.name * (r.name || 0);
      }
      function draw() {
        W.forEach(function (x) { document.getElementById('wv-' + x[0]).textContent = w[x[0]].toFixed(2); });
        if (!rows) return;
        if (!rows.length) { box.innerHTML = '<span class="meta">nothing close enough</span>'; return; }
        var order = rows.slice().sort(function (a, b) { return score(a) - score(b) || (a.ticker < b.ticker ? -1 : 1); });
        var top = order.slice(0, 25), tie = top.length > 1 && top.every(function (r) { return score(r) === score(top[0]); });
        document.getElementById('mtie').style.display = tie ? 'block' : 'none';
        // A weight only scales a difference: where no market listed differs in
        // that respect, its slider has nothing to move, and says so.
        var PART = {wording: function (r) { return r.text; }, dates: function (r) { return Math.min(r.days || 0, 730); },
                    strike: function (r) { return Math.min(r.level_cost || 0, 1); }, side: function (r) { return r.opposite ? 1 : 0; },
                    name: function (r) { return r.name || 0; }};
        W.forEach(function (x) {
          var used = rows.some(function (r) { return PART[x[0]](r) > 0; });
          var row = document.getElementById('w-' + x[0]).parentNode;
          row.style.opacity = used ? 1 : 0.4;
          row.title = used ? '' : 'Nothing to weigh here: none of these markets differs from this one in ' + x[2].toLowerCase();
          document.getElementById('wv-' + x[0]).textContent = used ? w[x[0]].toFixed(2) : 'n/a';
        });
        box.innerHTML = top.map(function (r) {
          var same = r.name === 0;
          var parts = 'wording ' + (w.wording * r.text).toFixed(3) + ' + dates ' +
            (w.dates * Math.min(r.days || 0, 730) / 365).toFixed(3) + ' + strike ' +
            (w.strike * Math.min(r.level_cost || 0, 1)).toFixed(3) + ' + above/below ' +
            (w.side * (r.opposite ? 1 : 0)).toFixed(3) + ' + name ' + (w.name * (r.name || 0)).toFixed(3);
          return '<a class="m" href="' + r.href + '" title="' + esc(r.title) + '"><span class="venue ' +
            (r.venue === 'kalshi' ? 'v-k">K' : 'v-p">P') + '</span>' + esc(r.title.slice(0, 70)) +
            (r.title.length > 70 ? '…' : '') + '</a><span class="meta"><b title="' + parts + ' (lower is closer)">' +
            score(r).toFixed(3) + '</b> ' +
            (r.relation ? r.relation + ' ' : '') +
            (r.entity ? '<span class="chip' + (same ? ' same' : '') + '">' + esc(r.entity.slice(0, 28)) + '</span> ' : '') +
            (r.when ? '&middot; ' + esc(r.when) : '') + '</span>';
        }).join('');
      }
      function setW(v) { W.forEach(function (x) { w[x[0]] = v[x[0]]; document.getElementById('w-' + x[0]).value = w[x[0]]; }); draw(); }
      W.forEach(function (x) {
        var d = document.createElement('div'); d.className = 'wrow';
        d.innerHTML = '<label for="w-' + x[0] + '">' + x[2] + '</label><input type="range" id="w-' + x[0] +
          '" min="0" max="' + x[3] + '" step="0.01"><span id="wv-' + x[0] + '"></span>';
        wts.appendChild(d);
        d.querySelector('input').addEventListener('input', function (e) { w[x[0]] = parseFloat(e.target.value); draw(); });
      });
      var DEF = {}; W.forEach(function (x) { DEF[x[0]] = x[4]; });
      document.getElementById('wdef').onclick = function () {
        setW(DEF);
        if (lim !== LIM) { lim = LIM; limit.value = LIM; showLim(); load(); }
      };
      // The wording limit decides which markets come back, so it fetches
      // again, once the slider is let go.
      function showLim() { document.getElementById('wv-limit').textContent = parseFloat(limit.value).toFixed(2); }
      limit.addEventListener('input', showLim);
      limit.addEventListener('change', function () { lim = parseFloat(limit.value); load(); });
      document.getElementById('wnoname').onclick = function () { setW(Object.assign({}, w, {name: 0})); };
      function pick(id, attr, set) {
        document.getElementById(id).addEventListener('click', function (e) {
          var a = e.target.closest('a'); if (!a) return;
          [].forEach.call(this.children, function (c) { c.classList.toggle('on', c === a); });
          set(a.getAttribute(attr)); load();
        });
      }
      pick('mven', 'data-v', function (v) { ven = v; });
      pick('mst', 'data-s', function (v) { st = v; });
      function load() {
        if (ctrl) ctrl.abort();
        ctrl = new AbortController();
        box.style.opacity = 0.5;
        var ws = W.map(function (x) { return '&w_' + x[1] + '=' + w[x[0]]; }).join('');
        fetch('/matching?table={{ table_name }}&ticker={{ selection|urlencode }}&venue=' + ven + '&status=' + st +
              '&max_cosine=' + lim + ws, {signal: ctrl.signal})
          .then(function (r) { return r.json(); })
          .then(function (d) {
            box.style.opacity = 1;
            if (d.error) { box.innerHTML = '<span class="meta">' + esc(d.error) + '</span>'; rows = []; return; }
            rows = d.rows;
            document.getElementById('mcount').textContent = (rows.length >= d.pool
              ? d.pool + ' fetched, the most kept' : rows.length + ' inside the limit') +
              ' · top ' + Math.min(25, rows.length) + ' shown';
            draw();
          }).catch(function (e) {
            if (e && e.name === 'AbortError') return;           // a newer request replaced it
            box.style.opacity = 1; rows = [];
            box.innerHTML = '<span class="meta">could not load the matches (signed out, or the server is busy):'
              + ' reload the page</span>';
          });
      }
      setW(DEF);
      load();                              // the page does not wait for it
    })();
    </script>
  </div>
{% endif %}
{% if matching %}
  <div class="series" id="series">
    <b id="stitle">series</b>
    <div class="anchor" id="shead">loading&hellip;</div>
    <div class="help mnote">Every market in this market's series (Kalshi) or event (Polymarket):
      the same question at other dates, levels or contenders. Narrow it by expiry and odds around
      this market's own; nothing is fetched again when you change them.</div>
    <div class="fl"><span>Show</span><span id="s-st"><a data-v="open" class="on">open</a><a data-v="all">all</a></span></div>
    <div class="fl"><span>Expiry</span><span id="s-ex"><a data-v="" class="on">any</a><a data-v="1">&plusmn;1d</a><a data-v="7">&plusmn;7d</a><a data-v="30">&plusmn;30d</a><a data-v="after">later</a><a data-v="before">earlier</a></span></div>
    <div class="fl"><span>Odds</span><span id="s-od"><a data-v="" class="on">any</a><a data-v="5">&plusmn;5pt</a><a data-v="10">&plusmn;10pt</a><a data-v="20">&plusmn;20pt</a></span></div>
    <div class="fl"><span>Sort</span><span id="s-so"><a data-v="close" class="on">expiry</a><a data-v="odds">odds</a><a data-v="volume">volume</a></span></div>
    <input class="sq" id="s-q" placeholder="filter by name&hellip;" autocomplete="off">
    <div class="meta" id="scount"></div>
    <div class="scroll" id="srows"></div>
    <script>
    (function () {
      var rows = null, me = null, f = {st: 'open', ex: '', od: '', so: 'close', q: ''};
      var box = document.getElementById('srows');
      function esc(t) { return (t || '').replace(/[&<>"]/g, function (c) {
        return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]; }); }
      function pct(v) { return v == null ? '' : (v * 100 < 1 && v > 0 ? (v * 100).toFixed(2) : Math.round(v * 100)) + '%'; }
      function day(ms) { var d = new Date(ms); return d.toISOString().slice(0, 10) + ' ' + d.toISOString().slice(11, 16); }
      function draw() {
        if (!rows) return;
        var mt = me && me.close, ml = me && me.last;
        var q = f.q.toLowerCase(), DAY = 86400000;
        var list = rows.filter(function (r) {
          if (f.st === 'open' && !r.open) return false;
          if (q && (r.title + ' ' + (r.sub || '') + ' ' + r.id).toLowerCase().indexOf(q) < 0) return false;
          if (f.ex && mt && r.close) {
            if (f.ex === 'after' && r.close <= mt) return false;
            if (f.ex === 'before' && r.close >= mt) return false;
            if (+f.ex && Math.abs(r.close - mt) > +f.ex * DAY) return false;
          }
          if (f.od) { if (ml == null || r.last == null || Math.abs(r.last - ml) * 100 > +f.od) return false; }
          return true;
        });
        list.sort(f.so === 'odds' && ml != null
          ? function (a, b) { return (a.last == null) - (b.last == null) || Math.abs((a.last || 0) - ml) - Math.abs((b.last || 0) - ml); }
          : f.so === 'volume' ? function (a, b) { return (b.volume || 0) - (a.volume || 0); }
          : function (a, b) { return (a.close || 0) - (b.close || 0); });
        document.getElementById('scount').textContent = list.length.toLocaleString() + ' of ' +
          rows.length.toLocaleString() + ' shown' + (me.capped ? ' (the ' + rows.length.toLocaleString() +
          ' nearest in expiry of ' + me.total.toLocaleString() + ')' : '');
        box.innerHTML = list.length ? list.slice(0, 400).map(function (r) {
          var name = r.sub ? r.sub : r.title;
          return '<a class="sr' + (r.id === me.id ? ' me' : '') + '" href="' + r.href + '" title="' + esc(r.title) +
            '"><b>' + pct(r.last) + '</b>' + esc(name.slice(0, 80)) + '<small>' + (r.close ? day(r.close) : '') +
            (r.open ? '' : ' &middot; closed') + ' &middot; vol ' + Math.round(r.volume || 0).toLocaleString() +
            (r.sub && r.event_title ? ' &middot; ' + esc(r.event_title.slice(0, 50)) : '') + '</small></a>';
        }).join('') : '<span class="meta">nothing matches these filters</span>';
      }
      function pick(id, key) {
        document.getElementById(id).addEventListener('click', function (e) {
          var a = e.target.closest('a'); if (!a) return;
          [].forEach.call(this.children, function (c) { c.classList.toggle('on', c === a); });
          f[key] = a.getAttribute('data-v'); draw();
        });
      }
      pick('s-st', 'st'); pick('s-ex', 'ex'); pick('s-od', 'od'); pick('s-so', 'so');
      document.getElementById('s-q').addEventListener('input', function (e) { f.q = e.target.value.trim(); draw(); });
      fetch('/series?table={{ table_name }}&ticker={{ selection|urlencode }}')
        .then(function (r) { return r.json(); })
        .then(function (d) {
          if (d.error) { document.getElementById('shead').textContent = d.error; rows = []; return; }
          me = d; rows = d.rows;
          document.getElementById('stitle').textContent = d.kind;
          document.getElementById('shead').innerHTML = esc(d.label) + '<br>this market: ' +
            (d.close ? day(d.close) : 'no expiry') + (d.last != null ? ' &middot; ' + pct(d.last) : '');
          draw();
        }).catch(function () { document.getElementById('shead').textContent = 'could not load'; });
    })();
    </script>
  </div>
{% endif %}
{% if near %}
  <div class="nearby">
    <b>odds / expiry filter</b>
    <div class="anchor" id="nearhead">
      {% if near.loading %}same expiry or odds{% else %}
      {{ near.kalshi_n }} Kalshi, {{ near.poly_n }} Polymarket
      {% if near.same_category and near.category %}&middot; {{ near.category }}{% endif %}<br>
      {% if 'time' in near.by %}expires {{ near.when }} &plusmn;{{ near.hours }}h{% endif %}
      {% if 'price' in near.by and near.anchor_last is not none %}
        &middot; odds {{ '%.0f'|format(near.anchor_last * 100) }}% &plusmn;{{ near.points }}pt{% endif %}
      {% endif %}
    </div>

    <div class="byrow">
      {% for b, label in [('time', 'same expiry'), ('price', 'same odds'),
                          ('price,time', 'expiry + odds')] %}
        <a class="nctl" data-qs="by={{ b }}&near={{ near.hours }}&pts={{ near.points }}&cat={{ '1' if near.same_category else '0' }}"
           " class="nctl {{ 'on' if b == near.by else '' }}">{{ label }}</a>
      {% endfor %}
    </div>

    <div id="nearrows">
    {% if near.loading %}<span class="meta">loading&hellip;</span>{% else %}
    {% for m in near.rows %}
      <a href="{{ m.href }}"><span class="venue {{ 'v-k' if m.venue == 'Kalshi' else 'v-p' }}">{{ m.venue[0] }}</span>{{ m.title }}{% if m.last is not none %} <b>{{ '%.0f'|format(m.last * 100) }}%</b>{% endif %}</a>
      <span class="meta">{{ m.close }} &middot; vol {{ '{:,.0f}'.format(m.volume or 0) }}</span>
    {% else %}
      <span class="meta">nothing matches on this measure</span>
    {% endfor %}
    {% endif %}
    </div>
    <script>
    (function () {
      var box = document.getElementById('nearrows');
      var head = document.getElementById('nearhead');
      var base = 'table={{ table_name }}&ticker={{ selection|urlencode }}';
      var state = {by: '{{ near.by }}', near: '{{ near.hours }}',
                   pts: '{{ near.points }}',
                   cat: '{{ '1' if near.same_category else '0' }}'};
      function esc(s) { return (s || '').replace(/[&<>"]/g, function (c) {
        return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]; }); }

      function draw(d) {
        head.textContent = d.kalshi_n + ' Kalshi, ' + d.poly_n + ' Polymarket' +
          (d.category ? ' \u00b7 ' + d.category : '');
        if (!d.rows.length) {
          box.innerHTML = '<span class="meta">nothing matches on this measure</span>';
          return;
        }
        box.innerHTML = d.rows.map(function (m) {
          return '<a href="' + m.href + '"><span class="venue ' +
            (m.venue === 'Kalshi' ? 'v-k">K' : 'v-p">P') + '</span>' +
            esc(m.title) + (m.last != null ? ' <b>' + Math.round(m.last * 100) + '%</b>' : '') +
            '</a><span class="meta">' + esc(m.close) +
            ' \u00b7 vol ' + Math.round(m.volume || 0).toLocaleString() + '</span>';
        }).join('');
      }

      function highlight() {
        document.querySelectorAll('a.nctl').forEach(function (o) {
          var q = o.dataset.qs || '';
          var on = q.split('&').every(function (kv) {
            var p = kv.split('='); return !p[0] || state[p[0]] === p[1];
          });
          o.classList.toggle('on', on);
        });
      }
      function load() {
        box.style.opacity = 0.5;
        var qs = base + '&by=' + state.by + '&near=' + state.near +
                 '&pts=' + state.pts + '&cat=' + state.cat;
        fetch('/nearby?' + qs).then(function (r) { return r.json(); })
          .then(function (d) { box.style.opacity = 1; draw(d); })
          .catch(function () { box.style.opacity = 1; });
      }

      document.querySelectorAll('a.nctl').forEach(function (a) {
        a.addEventListener('click', function (e) {
          e.preventDefault();                       // no page reload
          (a.dataset.qs || '').split('&').forEach(function (kv) {
            var p = kv.split('='); if (p[0]) state[p[0]] = p[1];
          });
          highlight();
          load();
        });
      });
      highlight();
      load();                                       // the page does not wait for it
    })();
    </script>

    <div class="widen">
      {% if 'time' in near.by %}
        {% for h in [1, 3, 6, 24] %}
          <a class="nctl" data-qs="by={{ near.by }}&near={{ h }}&pts={{ near.points }}&cat={{ '1' if near.same_category else '0' }}"
             " class="nctl {{ 'on' if near.hours == h else '' }}">&plusmn;{{ h }}h</a>
        {% endfor %}<br>
      {% endif %}
      {% if 'price' in near.by %}
        {% for pt in [2, 5, 10, 20] %}
          <a class="nctl" data-qs="by={{ near.by }}&near={{ near.hours }}&pts={{ pt }}&cat={{ '1' if near.same_category else '0' }}"
             " class="nctl {{ 'on' if near.points == pt else '' }}">&plusmn;{{ pt }}pt</a>
        {% endfor %}<br>
      {% endif %}
      <a class="nctl" data-qs="by={{ near.by }}&near={{ near.hours }}&pts={{ near.points }}&cat=1"
         " class="nctl {{ 'on' if near.same_category else '' }}">this category</a>
      <a class="nctl" data-qs="by={{ near.by }}&near={{ near.hours }}&pts={{ near.points }}&cat=0"
         " class="nctl {{ '' if near.same_category else 'on' }}">all categories</a>
    </div>
  </div>
{% endif %}
</div>

<script>
// Panel visibility, remembered across pages.
function panel(which) {
  var cols = document.getElementById('cols');
  var cls = 'no-' + which;
  cols.classList.toggle(cls);
  localStorage.setItem(cls, cols.classList.contains(cls) ? '1' : '');
  marks();
}
function marks() {
  var cols = document.getElementById('cols');
  var b = document.querySelectorAll('.toggles button');
  if (b[0]) b[0].classList.toggle('off', cols.classList.contains('no-filters'));
  if (b[1]) b[1].classList.toggle('off', cols.classList.contains('no-nearby'));
  if (b[2]) b[2].classList.toggle('off', cols.classList.contains('no-matching'));
  if (b[3]) b[3].classList.toggle('off', cols.classList.contains('no-series'));
}
(function () {
  var cols = document.getElementById('cols');
  if (!cols) return;
  ['no-filters', 'no-nearby', 'no-matching', 'no-series'].forEach(function (c) {
    var was = localStorage.getItem(c);
    // On a phone the filter list would fill the screen above the table:
    // hidden there until asked for (the "filters" button).
    if (was || (was === null && c === 'no-filters' && matchMedia('(max-width: 900px)').matches)) cols.classList.add(c);
  });
  marks();
})();

</script>
</main>
"""


def render(**kwargs):
    base = dict(groups=table_groups(), rows=None, cols=[], sql=None, error=None,
                panels=[], selection=None, table_name=None, candle_table=None,
                detail=None, near=None, matching=None, msg=None, fetchable=False, dim="",

                asset_value="", ticker_value="", job=None, raw_doc=None, q="", limit=200,
                table_more=False, table_qs="", sql_open=False,
                fetch_estimate=None)
    base.update(kwargs)
    return render_template_string(PAGE, **base)


_COUNTS = {"at": 0.0, "rows": None}


# Bookkeeping, not data: the status page shows what they hold.
# The programs' own bookkeeping, not data to browse: what is fetched and what is
# still to do (tracking, scans, observations, Polymarket's feed and the minutes
# waiting for their candle), the search's records and vectors, the daily
# check, and leftovers of retired features.
HIDDEN_TABLES = ("logbook", "schema_applied", "scan_pairs", "scan_findings", "kalshi_observations", "kalshi_scans", "kalshi_tracking",
                 "poly_tracking", "poly_feed", "poly_dirty", "propositions", "templates",
                 "template_vectors", "checks", "kalshi_perp_markets", "kalshi_perp_candles")


def table_list(ttl=60):
    """Table names with row counts, cached for `ttl` seconds.

    The database's own estimates (TimescaleDB's for the candle tables): exact
    counts meant reading every table on every page, which grows with the data.
    """
    if _COUNTS["rows"] is not None and time.monotonic() - _COUNTS["at"] < ttl:
        return _COUNTS["rows"]
    rows = [(r["name"], int(r["n"])) for r in db.query("""
        SELECT c.relname AS name,
               CASE WHEN h.hypertable_name IS NOT NULL
                    THEN approximate_row_count(c.oid::regclass)
                    ELSE GREATEST(c.reltuples, 0)::bigint END AS n
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        LEFT JOIN timescaledb_information.hypertables h
               ON h.hypertable_schema = n.nspname AND h.hypertable_name = c.relname
        WHERE n.nspname = 'public' AND c.relkind = 'r' AND left(c.relname, 4) <> 'api_'
          AND c.relname <> ALL(%s)
        ORDER BY c.relname
    """, (list(HIDDEN_TABLES),))]
    _COUNTS.update(at=time.monotonic(), rows=rows)
    return rows


def table_groups():
    """Tables in reading order, grouped by instrument type."""
    counts = dict(table_list())
    groups = []
    for group in TABLE_GROUPS:
        found = [(name, counts.pop(name)) for name in group if name in counts]
        if found:
            groups.append(found)
    if counts:  # anything unexpected still shows up
        groups.append(sorted(counts.items()))
    return groups


QUERY_SECONDS = 30          # the query box gives up after this


def run(sql):
    """Run one read-only statement."""
    stripped = sql.strip().rstrip(";")
    if not stripped.lower().startswith(("select", "with")):
        raise ValueError("only SELECT queries are allowed")
    if ";" in stripped:
        raise ValueError("one statement at a time")
    if "limit" not in stripped.lower():
        stripped += " LIMIT 500"
    # Read-only for the database too, not only by the look of the text: a
    # WITH can carry a DELETE. And stopped after QUERY_SECONDS.
    with db.cursor() as cur:
        cur.execute("SET TRANSACTION READ ONLY")
        cur.execute(f"SET LOCAL statement_timeout = {QUERY_SECONDS * 1000}")
        cur.execute(stripped)
        return cur.fetchall()


STATS_PAGE = """
<!doctype html>
{{ THEME|safe }}
<title>stats</title>
<style>
 header { display: flex; align-items: baseline; gap: 18px; }
 header h2 { margin: 0 0 6px; } header h2 a { text-decoration: none; color: inherit; }
 header .links a { font-size: 13px; margin-right: 12px; }
 .two { display: grid; grid-template-columns: 1fr 1fr; gap: 18px; margin-top: 18px; }
 .col { border: 1px solid var(--line); border-radius: 6px; padding: 14px 16px; }
 .col.k { border-top: 3px solid var(--accent); } .col.p { border-top: 3px solid #99542a; }
 .col h3 { margin: 0 0 2px; font-size: 16px; }
 .col h3 a { font-size: 12px; font-weight: normal; margin-left: 8px; }
 .col .sub { color: var(--muted); font-size: 12px; margin-bottom: 12px; }
 .big { font-size: 22px; font-weight: 700; }
 dl { display: grid; grid-template-columns: auto 1fr; gap: 3px 12px; margin: 0 0 14px; }
 dt { color: var(--muted); font-size: 13px; }
 dd { margin: 0; text-align: right; font-variant-numeric: tabular-nums; }
 table { border-collapse: collapse; width: 100%; font-size: 13px; }
 th, td { border-bottom: 1px solid var(--line2); padding: 3px 4px; text-align: right; }
 th:first-child, td:first-child { text-align: left; }
 th { color: var(--muted); font-weight: normal; font-size: 12px; }
 .bar { background: var(--accent-line); display: inline-block; height: 8px; border-radius: 2px; }
 .bar.p { background: var(--bad-soft); }
 .note { background: var(--soft); border-left: 3px solid var(--line); padding: 10px 14px;
         font-size: 13px; margin: 20px 0 0; }
 h4 { margin: 16px 0 4px; font-size: 13px; color: var(--muted); }
 @media (max-width: 800px) { .two { grid-template-columns: 1fr; } }
</style>

{{ topbar('coverage') }}
<main class="pm-main narrow">
<div class="pm-head"><h1>Coverage</h1><span class="sub">what is stored on each venue</span></div>

<div class="two">
  <div class="col k">
    <h3>Kalshi <a href="https://kalshi.com" target="_blank" rel="noopener">kalshi.com &rarr;</a></h3>
    <div class="sub">Regulated exchange &middot; binary contracts settling $0 or $1</div>
    <dl>
      <dt>series</dt><dd>{{ '{:,}'.format(k.series) }}</dd>
      <dt>events</dt><dd>{{ '{:,}'.format(k.events) }}</dd>
      <dt>markets</dt><dd class="big">{{ '{:,}'.format(k.markets) }}</dd>
      <dt>candles downloaded</dt><dd>{{ '{:,}'.format(k.candles) }}</dd>
      <dt>markets with candles</dt><dd>{{ '{:,}'.format(k.covered) }}
        ({{ '%.1f'|format(100 * k.covered / k.markets) if k.markets else '0.0' }}%)</dd>
      <dt>if every market were fetched</dt><dd>~{{ '{:,}'.format(k.estimate) }}</dd>
    </dl>
    <h4>markets by sector</h4>
    <table>
      <tr><th>sector</th><th>markets</th><th></th></tr>
      {% for r in k.sectors %}
      <tr><td>{{ r.category or 'uncategorised' }}</td>
          <td>{{ '{:,}'.format(r.n) }}</td>
          <td style="width:38%"><span class="bar" style="width:{{ r.pct }}%"></span></td></tr>
      {% endfor %}
    </table>
  </div>

  <div class="col p">
    <h3>Polymarket <a href="https://polymarket.com" target="_blank" rel="noopener">polymarket.com &rarr;</a></h3>
    <div class="sub">On-chain order book &middot; one token per outcome</div>
    <dl>
      <dt>events</dt><dd>{{ '{:,}'.format(p.events) }}</dd>
      <dt>markets</dt><dd class="big">{{ '{:,}'.format(p.markets) }}</dd>
      <dt>candles downloaded</dt><dd>{{ '{:,}'.format(p.candles) }}</dd>
      <dt>markets with candles</dt><dd>{{ '{:,}'.format(p.covered) }}
        ({{ '%.1f'|format(100 * p.covered / p.markets) if p.markets else '0.0' }}%)</dd>
      <dt>if every market were fetched</dt><dd>~{{ '{:,}'.format(p.estimate) }}</dd>
    </dl>
    <h4>markets by sector</h4>
    <table>
      <tr><th>sector</th><th>markets</th><th></th></tr>
      {% for r in p.sectors %}
      <tr><td>{{ r.category or 'uncategorised' }}</td>
          <td>{{ '{:,}'.format(r.n) }}</td>
          <td style="width:38%"><span class="bar p" style="width:{{ r.pct }}%"></span></td></tr>
      {% endfor %}
    </table>
  </div>
</div>

<details class="fold" id="estimate"><summary>How the estimate works</summary><div class="in">
  Both venues quote at most one candle per minute,
  so the ceiling is how long their markets have been open: every market's
  open-to-close span in minutes, capped at now for markets still running. That is
  {{ '{:,}'.format(k.minutes) }} market-minutes on Kalshi and
  {{ '{:,}'.format(p.minutes) }} on Polymarket. Kalshi is discounted to
  {{ '%.0f'|format(100 * k.fill) }}% of that because it only returns a candle when
  the market traded or was quoted, and most of its catalogue is thin. Polymarket
  forward-fills, so its series are dense and the ceiling is close to the real
  number. These are orders of magnitude, not forecasts.
</div></details>
</main>
"""


TABLE_ROWS = """
{% for r in rows %}<tr>
  <td class="idx">{{ (start or 0) + loop.index }}</td>
  {% for c in cols %}
    {% if c in ('ticker', 'condition_id') and candle_table %}
      <td><a href="/table/{{ candle_table }}?{% if 'asset' in r and r['asset'] %}asset={{ r['asset'] }}&amp;{% endif %}ticker={{ r[c] }}">{{ r[c] }}</a></td>
    {% else %}
      <td>{{ r[c] }}</td>
    {% endif %}
  {% endfor %}
</tr>{% endfor %}
"""

TABLE_PAGE = 300   # rows per lazy-loaded page on the table views

PAGE_ROWS = 300   # rows per lazy-loaded page

MANAGE_ROW = """
{% macro row_html(r, i) -%}
<tr class="{{ '' if r.candles else 'empty' }}">
  <td><input type="checkbox" class="pick" name="id" value="{{ r.venue }}:{{ r.id }}"></td>
  <td class="n idx">{{ i }}</td>
  <td><span class="venue {{ 'v-k' if r.venue == 'kalshi' else 'v-p' }}">{{ 'K' if r.venue == 'kalshi' else 'P' }}</span>
    <a href="/table/{{ 'kalshi_candles' if r.venue == 'kalshi' else 'poly_candles' }}?ticker={{ r.id }}">{{ r.title[:58] }}</a></td>
  <td>{{ r.category or '' }}</td>
  <td><span class="pill {{ 'live' if r.active else 'done' }}">{{ 'active' if r.active else 'expired' }}</span></td>
  <td>{% if r.candles %}<span class="pill got">&check; downloaded</span>
      {% else %}<span class="pill none">no candles</span>{% endif %}</td>
  <td>{{ r.opened or '' }}</td>
  <td>{{ r.closes or '' }}</td>
  <td class="n {{ 'has' if r.candles else 'no' }}">{{ '{:,}'.format(r.candles) if r.candles else '-' }}</td>
  <td>{{ r.first or '' }}</td>
  <td>{{ r.last or '' }}</td>
  <td class="n">{{ '{:,.0f}'.format(r.volume or 0) }}</td>
</tr>
{%- endmacro %}
"""

MANAGE_PAGE = """
{% macro row_html(r, i) -%}
<tr class="{{ '' if r.candles else 'empty' }}">
  <td><input type="checkbox" class="pick" name="id" value="{{ r.venue }}:{{ r.id }}"></td>
  <td class="n idx">{{ i }}</td>
  <td><span class="venue {{ 'v-k' if r.venue == 'kalshi' else 'v-p' }}">{{ 'K' if r.venue == 'kalshi' else 'P' }}</span>
    <a href="/table/{{ 'kalshi_candles' if r.venue == 'kalshi' else 'poly_candles' }}?ticker={{ r.id }}">{{ r.title[:58] }}</a></td>
  <td>{{ r.category or '' }}</td>
  <td><span class="pill {{ 'live' if r.active else 'done' }}">{{ 'active' if r.active else 'expired' }}</span></td>
  <td>{% if r.candles %}<span class="pill got">&check; downloaded</span>
      {% else %}<span class="pill none">no candles</span>{% endif %}</td>
  <td>{{ r.opened or '' }}</td>
  <td>{{ r.closes or '' }}</td>
  <td class="n {{ 'has' if r.candles else 'no' }}">{{ '{:,}'.format(r.candles) if r.candles else '-' }}</td>
  <td>{{ r.first or '' }}</td>
  <td>{{ r.last or '' }}</td>
  <td class="n">{{ '{:,.0f}'.format(r.volume or 0) }}</td>
</tr>
{%- endmacro %}
<!doctype html>
{{ THEME|safe }}
<title>manage</title>
<style>
 header { display: flex; align-items: baseline; gap: 18px; }
 header h2 { margin: 0 0 6px; } header h2 a { text-decoration: none; color: inherit; }
 header .links a { font-size: 13px; margin-right: 12px; }
 .cards { display: flex; flex-wrap: wrap; gap: 12px; margin: 14px 0 18px; }
 .card { border: 1px solid var(--line); border-radius: 6px; padding: 10px 14px; min-width: 150px; }
 .card .n { font-size: 20px; font-weight: 700; }
 .card .l { font-size: 11px; color: var(--muted); text-transform: uppercase; letter-spacing: .03em; }
 .card.k { border-top: 3px solid var(--accent); } .card.p { border-top: 3px solid #99542a; }
 .card.on { border-top: 3px solid #4a7; }
 table { border-collapse: collapse; width: 100%; font-size: 13px; }
 th, td { border-bottom: 1px solid var(--line2); padding: 4px 7px; text-align: left; }
 th { background: var(--soft); position: sticky; top: 48px; font-size: 12px; }
 td.n, th.n { text-align: right; font-variant-numeric: tabular-nums; }
 .controls { display: flex; flex-wrap: wrap; gap: 10px 14px; align-items: flex-end;
             margin-bottom: 14px; padding-bottom: 12px; border-bottom: 1px solid var(--line2); }
 .controls label { display: flex; flex-direction: column; font-size: 11px;
                   text-transform: uppercase; letter-spacing: .03em; color: var(--muted); }
 .controls select, .controls input { margin-top: 3px; padding: 4px 6px; font-size: 13px;
                                     text-transform: none; }
 .controls button { padding: 6px 12px; font-size: 13px; }
 .pill { display: inline-block; padding: 1px 6px; border-radius: 8px; font-size: 11px; }
 .live { background: var(--ok-soft); color: var(--ok); }
 .done { background: var(--line2); color: var(--muted); }
 .has { color: var(--ok); font-weight: 700; }
 .idx { color: var(--faint); font-size: 11px; }
 .pill.got { background: var(--ok-soft); color: var(--ok); font-weight: 700; }
 .pill.none { background: var(--soft); color: var(--faint); }
 tr.empty td { background: var(--soft2); color: var(--muted); }
 tr.empty td a { color: #6a7fa8; }
 .no { color: var(--faint); }
 .refresh { background: var(--accent-soft); border: 1px solid var(--accent-line); border-radius: 6px;
            padding: 12px 14px; margin-top: 22px; }
 .refresh h3 { margin: 0 0 6px; font-size: 14px; color: var(--accent); }
 .refresh button { background: var(--accent); color: #fff; border: 0; padding: 6px 12px;
                   border-radius: 3px; cursor: pointer; font-size: 13px;
                   margin-right: 6px; }
 .refresh button:hover { background: #1d4570; }
 .msg.err { background: var(--bad-soft); border-left-color: var(--bad); }
 .danger { background: var(--bad-soft); border: 1px solid var(--bad-line); border-radius: 6px;
           padding: 12px 14px; margin-top: 22px; }
 .danger h3 { margin: 0 0 6px; font-size: 14px; color: var(--bad); }
 details.fold .refresh, details.fold .danger { margin: 0; border: 0; background: none; padding: 0; }
 details.fold#cleanup > summary { color: var(--bad); }
 @media (max-width: 900px) {
   form.rows { overflow-x: auto; }
   th { position: static; }
   .card { min-width: 0; flex: 1 1 130px; }
 }
 .danger button { background: var(--bad); color: #fff; border: 0; padding: 6px 12px;
                  border-radius: 3px; cursor: pointer; font-size: 13px; }
 .msg { background: var(--ok-soft); border-left: 3px solid #4a4; padding: 6px 10px;
        margin-bottom: 10px; font-size: 13px; }
 .venue { display: inline-block; width: 13px; height: 13px; line-height: 13px;
          text-align: center; border-radius: 2px; font-size: 9px; font-weight: 700;
          color: #fff; margin-right: 5px; }
 .v-k { background: var(--accent); } .v-p { background: #99542a; }
</style>

{{ topbar('manage') }}
<main class="pm-main">
<div class="pm-head"><h1>Manage data</h1><span class="sub">what is downloaded, what is active, what has expired</span></div>

{% if msg %}<div class="msg">{{ msg }}</div>{% endif %}
{% if refresh_job %}
  <div class="msg {{ 'err' if refresh_job.state == 'error' else '' }}" id="rmsg">
    <b>{{ refresh }}</b>: <span id="rtext">{{ refresh_job.message }}</span>
    <span class="meta" id="rclock"></span>
  </div>
  {% if refresh_job.state == 'running' %}
  <script>
  (function () {
    var t0 = Date.now();
    var clock = document.getElementById('rclock'), text = document.getElementById('rtext');
    var tick = setInterval(function () {
      var s = Math.round((Date.now() - t0) / 1000);
      clock.textContent = '  ' + (s < 90 ? s + 's' : (s / 60).toFixed(1) + ' min');
    }, 1000);
    (function poll() {
      fetch('/job?table=refresh&ticker={{ refresh }}')
        .then(function (r) { return r.json(); })
        .then(function (j) {
          if (j.state === 'running') { text.textContent = j.message; setTimeout(poll, 3000); return; }
          clearInterval(tick);
          text.textContent = j.message || 'done';
          if (j.state !== 'error') location.href = '/manage';
        }).catch(function () { setTimeout(poll, 5000); });
    })();
  })();
  </script>
  {% endif %}
{% endif %}

<div class="cards">
  <div class="card k"><div class="n">{{ '{:,}'.format(s.k_markets) }}</div>
    <div class="l">Kalshi markets</div></div>
  <div class="card k"><div class="n">{{ '{:,}'.format(s.k_with) }}</div>
    <div class="l">with candles</div></div>
  <div class="card p"><div class="n">{{ '{:,}'.format(s.p_markets) }}</div>
    <div class="l">Polymarket markets</div></div>
  <div class="card p"><div class="n">{{ '{:,}'.format(s.p_with) }}</div>
    <div class="l">with candles</div></div>
  <div class="card on"><div class="n">{{ '{:,}'.format(s.active) }}</div>
    <div class="l">still active</div></div>
  <div class="card"><div class="n">{{ '{:,}'.format(s.expired) }}</div>
    <div class="l">expired</div></div>
  <div class="card"><div class="n">{{ s.size }}</div>
    <div class="l">database size</div></div>
</div>

<details class="fold" id="refresh"><summary>Fetch newer markets</summary><div class="in"><div class="refresh">
  <form method="post" action="/manage/refresh">
    <button name="which" value="poly" type="submit">Polymarket &mdash; all sectors</button>
    <button name="which" value="kalshi_crypto" type="submit">Kalshi &mdash; crypto only</button>
    <button name="which" value="kalshi_all" type="submit">Kalshi &mdash; every sector</button>
  </form>
  <p class="help">Runs discovery's listing now instead of waiting for its next pass (every 15 minutes).
    New markets are added and existing rows refreshed; nothing is deleted.
    Polymarket takes a few minutes, Kalshi crypto around ten, every sector over an hour.</p>
</div></div></details>
<details class="fold" id="cleanup"><summary>Bulk cleanup <small>deletes data</small></summary><div class="in"><div class="danger">
  <form method="post" action="/manage/purge"
        onsubmit="return confirm('Delete every market that closed before the cutoff, plus its candles?')">
    Delete markets that closed more than
    <select name="days">
      {% for d in [7, 14, 30, 60, 90] %}<option value="{{ d }}">{{ d }}</option>{% endfor %}
    </select> days ago
    <select name="venue">
      <option value="both">on both venues</option>
      <option value="kalshi">on Kalshi only</option>
      <option value="poly">on Polymarket only</option>
    </select>
    <label style="font-size:13px; text-transform:none">
      <input type="checkbox" name="candles_only" value="1"> candles only, keep the market rows
    </label>
    <button type="submit">delete</button>
  </form>
  <p class="help">Candles can be downloaded again on demand. A market deleted here comes back on
    discovery's next pass if its venue still lists it. Discovery already deletes markets closed for
    more than 30 days by itself.</p>
</div></div></details>
<p class="help">Filter the list below, tick markets and use &ldquo;delete selected&rdquo; to remove
  them with their candles. Click a market to open its candles.</p>

<form class="controls" method="get" action="/manage">
  <label>venue
    <select name="venue" onchange="this.form.submit()">
      {% for v in ['both', 'kalshi', 'poly'] %}
        <option value="{{ v }}" {{ 'selected' if v == venue else '' }}>{{ v }}</option>
      {% endfor %}
    </select>
  </label>
  <label>state
    <select name="state" onchange="this.form.submit()">
      {% for v, l in [('all','all'), ('active','still active'), ('expired','expired'),
                      ('withdata','has candles'), ('nodata','no candles')] %}
        <option value="{{ v }}" {{ 'selected' if v == state else '' }}>{{ l }}</option>
      {% endfor %}
    </select>
  </label>
  <label>category
    <select name="category" onchange="this.form.submit()">
      <option value="">all</option>
      {% for c in categories %}
        <option value="{{ c }}" {{ 'selected' if c == category else '' }}>{{ c }}</option>
      {% endfor %}
    </select>
  </label>
  <label>sort
    <select name="sort" onchange="this.form.submit()">
      {% for v, l in [('candles','candle count'), ('volume','volume'),
                      ('close','close time'), ('open','open time')] %}
        <option value="{{ v }}" {{ 'selected' if v == sort else '' }}>{{ l }}</option>
      {% endfor %}
    </select>
  </label>
  <label>rows
    <select name="limit" onchange="this.form.submit()">
      {% for n in [100, 300, 1000, 3000] %}
        <option value="{{ n }}" {{ 'selected' if n == limit else '' }}>{{ '{:,}'.format(n) }}</option>
      {% endfor %}
      <option value="all" {{ 'selected' if limit is none else '' }}>show all</option>
    </select>
  </label>
  <label style="flex:1; min-width:200px">search
    <input name="q" value="{{ q or '' }}" placeholder="ticker or title">
  </label>
  <button type="submit">apply</button>
</form>

<form class="rows" method="post" action="/manage/delete" onsubmit="return confirm('Delete the selected markets and all their candles?')">
  {% set got = rows | selectattr('candles') | list | length %}
  <p>{{ '{:,}'.format(rows|length) }} shown &mdash;
     <b class="okc">{{ '{:,}'.format(got) }} with candles</b>,
     {{ '{:,}'.format(rows|length - got) }} without{% if limit is none %}
     <span class="meta">(everything matching the filters)</span>{% endif %}
     &middot; <a href="#" onclick="document.querySelectorAll('.pick').forEach(c=>c.checked=true);return false">select all</a>
     &middot; <a href="#" onclick="document.querySelectorAll('.pick').forEach(c=>c.checked=false);return false">none</a>
     &middot; <button type="submit">delete selected</button></p>
  <table id="mtable">
    <tr>
      <th></th><th class="n">#</th><th>market</th><th>category</th><th>state</th>
      <th>data</th><th>opened</th><th>closes</th><th class="n">candles</th>
      <th>data from</th><th>data to</th><th class="n">volume</th>
    </tr>
    {% for r in rows %}{{ row_html(r, loop.index) }}{% endfor %}
  </table>
  {% if more %}
    <div class="sentinel" id="more">load more</div>
    <script>
    (function () {
      var el = document.getElementById('more');
      var tbl = document.getElementById('mtable');
      var offset = {{ rows|length }}, busy = false, done = false;
      var qs = {{ feed_qs|tojson }};

      function load() {
        if (busy || done) return;
        busy = true;
        el.textContent = 'loading\u2026';
        fetch('/manage/rows?' + qs + '&offset=' + offset)
          .then(function (r) { return r.json(); })
          .then(function (d) {
            if (!d.html) { done = true; el.textContent = 'end of list'; return; }
            tbl.insertAdjacentHTML('beforeend', d.html);
            offset += d.count;
            busy = false;
            el.textContent = d.count < d.page ? 'end of list' : 'load more';
            if (d.count < d.page) done = true;
            else near();          // keep filling while the sentinel is visible
          })
          .catch(function () { busy = false; el.textContent = 'load more (retry)'; });
      }
      function near() {
        var b = el.getBoundingClientRect();
        if (b.top <= (window.innerHeight || 0) + 400) load();
      }
      window.addEventListener('scroll', near, {passive: true});
      window.addEventListener('resize', near, {passive: true});
      el.addEventListener('click', load);
      near();
    })();
    </script>
  {% endif %}
</form>

</main>
"""


HOME_PAGE = """
<!doctype html>
{{ THEME|safe }}
<title>prediction_markets</title>
<style>
 h1 { margin: 0 0 4px; font-size: 22px; }
 .sub { color: var(--muted); margin-bottom: 22px; font-size: 14px; }
 .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
         gap: 14px; margin-bottom: 30px; }
 .card { border: 1px solid var(--line); border-radius: 6px; padding: 14px 16px;
         text-decoration: none; color: inherit; display: block; }
 .card:hover { border-color: var(--link); background: var(--accent-soft); }
 .card h3 { margin: 0 0 4px; font-size: 15px; }
 .card p { margin: 0 0 8px; font-size: 13px; color: var(--muted); }
 .card p.help { background: none; border: 0; padding: 0; margin: 4px 0 6px; }
 .now { display: grid; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr)); gap: 10px;
        margin-bottom: 22px; }
 .now a { border: 1px solid var(--line); border-left-width: 4px; border-radius: 6px;
          padding: 10px 14px; text-decoration: none; color: inherit; display: block; }
 .now a:hover { background: var(--soft2); }
 .now b { display: block; font-size: 20px; }
 .now span { font-size: 12px; color: var(--muted); }
 .now small { display: block; font-size: 11px; text-transform: uppercase; letter-spacing: .04em;
              color: var(--faint); }
 .now .good { border-left-color: #3a9a5b; } .now .warn { border-left-color: #d9a400; }
 .now .bad { border-left-color: #d9534f; } .now .bad b { color: var(--bad); }
 h2.sec { font-size: 13px; text-transform: uppercase; letter-spacing: .04em; color: var(--muted);
          margin: 0 0 8px; }
 h2.sec a { text-transform: none; letter-spacing: 0; font-weight: normal; margin-left: 8px; }
 .latest { margin-bottom: 24px; }
 .latest a { display: grid; grid-template-columns: 62px 74px 1fr; gap: 10px; padding: 5px 0;
             border-bottom: 1px solid var(--line2); text-decoration: none; color: inherit;
             align-items: baseline; }
 .latest a:hover { background: var(--soft2); }
 .latest .t { color: var(--faint); font-size: 12px; }
 .kind { display: inline-block; font-size: 11px; font-weight: 700; padding: 1px 8px; border-radius: 8px;
         text-align: center; background: var(--soft); color: var(--muted); }
 .kind.design { background: var(--accent-soft); color: var(--accent); }
 .kind.code, .kind.commit { background: var(--ok-soft); color: var(--ok); }
 .kind.ops { background: var(--warn-soft); color: var(--warn); }
 .kind.incident { background: var(--bad-soft); color: var(--bad); }
 .card h3:last-child { margin-bottom: 0; }
 .card .rows { font-size: 12px; color: var(--muted); }
 .card .rows b { color: var(--ink); }
 .k { border-left: 3px solid var(--accent); }
 .p { border-left: 3px solid #99542a; }
 h2 { font-size: 16px; margin: 26px 0 8px; }
 table.cmp { border-collapse: collapse; font-size: 13px; width: 100%; }
 table.cmp th, table.cmp td { border: 1px solid var(--line); padding: 6px 9px;
                              text-align: left; vertical-align: top; }
 table.cmp th { background: var(--soft); }
 .note { background: var(--soft); border-left: 3px solid var(--line); padding: 10px 14px;
         font-size: 13px; margin: 14px 0; }
 code { background: var(--soft); padding: 1px 4px; border-radius: 3px; font-size: 12px; }
 .sub .links a { margin-left: 10px; font-size: 13px; }
</style>

{{ topbar('overview') }}
<main class="pm-main narrow">
<div class="pm-head"><h1>Overview</h1><span class="sub">Kalshi and Polymarket, same database, side by side</span></div>

<h2 class="sec">Right now</h2>
<div class="now">
  {% for t in now %}
  <a class="{{ t.level }}" href="{{ t.href }}"><small>{{ t.label }}</small><b>{{ t.value }}</b><span>{{ t.note }}</span></a>
  {% endfor %}
</div>
<p class="help">Each tile opens the part of the status page behind it. Green is fine, amber is worth
  a look, red needs attention.</p>

{% if latest %}
<h2 class="sec">Latest changes <a href="/log">the whole log &rarr;</a></h2>
<div class="latest">
  {% for e in latest %}
  <a href="/log"><span class="t">{{ e.day }}</span><span class="kind {{ e.kind }}">{{ e.kind }}</span><span>{{ e.title }}</span></a>
  {% endfor %}
</div>
{% endif %}

<h2 class="sec">Browse</h2>
<div class="grid">
  <a class="card k" href="/table/kalshi_markets?dim=category">
    <h3>Kalshi markets</h3>
    <p class="help">Binary yes/no contracts. Browse by category, strike type or status.</p>
    <div class="rows"><b>{{ '{:,}'.format(counts.kalshi_markets) }}</b> markets &middot;
      <b>{{ '{:,}'.format(counts.kalshi_series) }}</b> series &middot;
      <b>{{ '{:,}'.format(counts.kalshi_candles) }}</b> candles</div>
  </a>
  <a class="card p" href="/table/poly_markets?dim=category">
    <h3>Polymarket markets</h3>
    <p class="help">The same idea on-chain. Grouped under events rather than series.</p>
    <div class="rows"><b>{{ '{:,}'.format(counts.poly_markets) }}</b> markets &middot;
      <b>{{ '{:,}'.format(counts.poly_events) }}</b> events &middot;
      <b>{{ '{:,}'.format(counts.poly_candles) }}</b> candles</div>
  </a>
  <a class="card" href="/visualise">
    <h3>Visualise</h3>
    <p class="help">Candlestick chart for any market whose candles are downloaded,
       bucketed to a readable number of bars.</p>
  </a>
  <a class="card" href="/manage">
    <h3>Manage data</h3>
    <p class="help">What is downloaded, what is still active, what has expired &mdash; and
       delete or refresh markets you no longer need.</p>
  </a>
  <a class="card" href="/stats">
    <h3>Coverage stats</h3>
    <p class="help">Both venues side by side: events, markets by sector, candles downloaded,
       and how many there would be in total.</p>
  </a>
  <a class="card" href="/status">
    <h3>Status</h3>
    <p class="help">Everything happening now, in one place: live ingestion, the backfill,
       both venues' budgets, Polymarket's trade feed, the database and the API.</p>
  </a>
  <a class="card" href="/docs">
    <h3>Docs</h3>
    <p class="help">How it all works and why: the architecture, every decision, and the
       API with examples.</p>
  </a>
  <a class="card" href="/table/kalshi_candles?dim=category">
    <h3>Candles</h3>
    <p class="help">Price history per market. Anything not downloaded yet has a
       button to fetch it on demand.</p>
  </a>
</div>

<details class="fold" id="venues"><summary>The two venues</summary><div class="in">
<table class="cmp">
  <tr><th></th><th>Kalshi</th><th>Polymarket</th></tr>
  <tr><td>What it is</td>
      <td>A CFTC-regulated exchange. Contracts settle at $0 or $1.</td>
      <td>An on-chain order book. Each outcome is its own token.</td></tr>
  <tr><td>Identifier</td>
      <td><code>KXBTCD-26AUG1311-T67599.99</code> &mdash; encodes series, date and strike</td>
      <td><code>0xa467b14d…</code> &mdash; a 66-character hash, plus a readable slug</td></tr>
  <tr><td>Grouping</td>
      <td>series &rarr; event &rarr; market</td>
      <td>event &rarr; market &rarr; token</td></tr>
  <tr><td>Price</td>
      <td colspan="2">Both quote 0&ndash;1, and that number is the implied probability.
        43&cent; means the market thinks 43%.</td></tr>
  <tr><td>Candles</td>
      <td>Real OHLCV, with volume and open interest per bar, from Kalshi.</td>
      <td>Real OHLCV made here from every trade (Polymarket has no candle API):
          volume in shares, notional in USDC, and the trade count per bar.</td></tr>
</table>

</div></details>
<details class="fold" id="expiry"><summary>Why the expiry dates never line up</summary><div class="in">
<p>This is the single biggest obstacle to comparing the two, so it is worth
being blunt about it.</p>

<p><b>Kalshi reissues the same question on a schedule.</b> Its crypto ladders
run hourly and every fifteen minutes &mdash; "Bitcoin above $62,000" exists
separately for 18:00, 19:00, 20:00 and so on, each a distinct market that
settles on the hour. A single day of one Bitcoin series is a few hundred
markets.</p>

<p><b>Polymarket lists one market per question.</b> "Will Bitcoin be above
$62,000 on August 15?" is one market that resolves once. There is no hourly
version.</p>

<p>So the same bet exists on both venues at the same price level, but almost
never at the same moment. In this database, matching on strike finds
counterparts; matching on expiry within an hour finds essentially none.</p>

<div class="note">
  Two further wrinkles that widen the gap.
  <b>Polymarket's <code>end_date</code> is the resolution timestamp, not the
  observation date</b> &mdash; "Will Bitcoin reach $73,000 on August 20?" carries an
  <code>end_date</code> of August 21. Title matching reads the date out of the question itself,
  which is what actually lines up with a Kalshi market.
  And <b>the two venues settle at different times of day</b>: Kalshi's hourly
  markets close on the hour, while Polymarket's daily crypto markets resolve at a
  fixed afternoon UTC time.
</div>

<p>Practically: match on <b>strike</b> for crypto, widen the expiry tolerance
rather than expecting exact matches, and fall back to <b>close time</b> for
everything without a strike. Both are on a market's page: title matching, and the
odds / expiry filter.</p>
</div></details>
</main>
"""


# The column each venue's markets are sorted by, newest or largest first. Each
# has an index in that order (schema.sql), so a page of /manage reads a few
# hundred rows of it rather than sorting all four million markets.
MANAGE_SORTS = {"volume": ("m.volume", "p.volume"),
                "close": ("m.close_time", "p.end_date"),
                "open": ("m.open_time", None)}
MANAGE_KALSHI = """
    SELECT 'kalshi' AS venue, m.ticker AS id, m.title, e.category,
           m.close_time > now() AS active,
           to_char(m.open_time, 'YYYY-MM-DD HH24:MI') AS opened,
           to_char(m.close_time, 'YYYY-MM-DD HH24:MI') AS closes,
           m.volume, c.n AS candles, to_char(c.first_ts, 'YYYY-MM-DD HH24:MI') AS first,
           to_char(c.last_ts, 'YYYY-MM-DD HH24:MI') AS last, {key} AS k
    FROM {source}
    JOIN kalshi_events e USING (event_ticker)
    WHERE {where} ORDER BY {order} LIMIT %s"""
MANAGE_POLY = """
    SELECT 'poly' AS venue, p.condition_id AS id, p.question AS title, e.category,
           p.closed IS NOT TRUE AS active, NULL AS opened,
           to_char(p.end_date, 'YYYY-MM-DD HH24:MI') AS closes,
           p.volume, c.n AS candles, to_char(c.first_ts, 'YYYY-MM-DD HH24:MI') AS first,
           to_char(c.last_ts, 'YYYY-MM-DD HH24:MI') AS last, {key} AS k
    FROM {source}
    LEFT JOIN poly_events e USING (event_id)
    WHERE {where} ORDER BY {order} LIMIT %s"""


def _manage_rows(venue, state, category, sort, q, limit, offset=0):
    """One page of markets, with their candle coverage.

    Each venue gives its best offset + limit rows in the page's order, walking
    an index; the page is the merge of the two. Sorted by candles, the markets
    with candles come from the counts views (indexed by count); those without
    are read only when the page gets past the last market with candles."""
    counts_ready()
    like = f"%{q}%" if q else None
    n = offset + limit
    with_parts, without_parts, parts = [], [], []

    def part(into, template, source, key, order, cond, args):
        into.append((template.format(source=source, key=key, order=order,
                                     where=" AND ".join(cond)), args + [n]))

    for v, template, key_col, title, cid, counts, closed in (
            ("kalshi", MANAGE_KALSHI, "m.ticker", "m.title", "m.ticker", "kalshi_candle_counts",
             "m.close_time <= now()"),
            ("poly", MANAGE_POLY, "p.condition_id", "p.question", "p.condition_id",
             "poly_candle_counts", "p.closed IS TRUE")):
        if venue not in ("both", v):
            continue
        markets = "kalshi_markets m" if v == "kalshi" else "poly_markets p"
        idcol = key_col.split(".")[1]
        join = f"c.{idcol} = {key_col}"
        cond, args = ["true"], []
        if category:
            cond.append("e.category = %s"); args.append(category)
        if q:
            cond.append(f"({cid} ILIKE %s OR {title} ILIKE %s)"); args += [like, like]
        if state == "active":
            cond.append(f"NOT ({closed})")
        elif state == "expired":
            cond.append(closed)
        # "Has candles" asked as EXISTS: as a filter on a LEFT JOIN the planner
        # expects almost no rows without candles, and sorts all of them.
        has = f"EXISTS (SELECT 1 FROM {counts} x WHERE x.{idcol} = {key_col})"
        with_counts = f"{counts} c JOIN {markets} ON {join}"
        with_any = f"{markets} LEFT JOIN {counts} c ON {join}"
        no_counts = (f"{markets} CROSS JOIN LATERAL (SELECT NULL::bigint AS n,"
                     " NULL::timestamptz AS first_ts, NULL::timestamptz AS last_ts) c")
        if sort == "candles":
            # (counts_n_idx is (n DESC, id): the order must be exactly that)
            if state != "nodata":
                part(with_parts, template, with_counts, "c.n", f"c.n DESC, c.{idcol}", cond, args)
            if state != "withdata":
                part(without_parts, template, no_counts, "NULL::bigint", key_col,
                     cond + [f"NOT {has}"], args)
            continue
        key = MANAGE_SORTS[sort][0 if v == "kalshi" else 1]
        extra = {"withdata": [has], "nodata": [f"NOT {has}"]}.get(state, [])
        if key:
            part(parts, template, with_any, key, f"{key} DESC NULLS LAST, {key_col}",
                 cond + extra, args)
        else:                       # Polymarket has no open time: its markets by id
            part(parts, template, with_any, "NULL::timestamptz", key_col, cond + extra, args)

    def page(chosen, order, count, skip):
        if not chosen or count <= 0:
            return []
        # A stable tiebreak keeps paging from repeating or skipping rows when
        # the sort column has ties (it usually does -- volume 0, no candles).
        sql = ("SELECT * FROM (" + " UNION ALL ".join(f"({s})" for s, _ in chosen)
               + f") x ORDER BY {order}, id LIMIT %s OFFSET %s")
        return db.query(sql, tuple(a for _, args in chosen for a in args) + (count, skip))

    if sort == "candles":
        rows = page(with_parts, "candles DESC", n, 0)
        if len(rows) < n:           # past the last market with candles
            rows += page(without_parts, "id", n - len(rows), 0)
        rows = rows[offset:n]
    else:
        order = {"volume": "volume DESC NULLS LAST", "close": "k DESC NULLS LAST",
                 "open": "k DESC NULLS LAST"}[sort]
        rows = page(parts, order, limit, offset)

    # Kalshi's short outcome name lives in the stored listing; read it only for
    # the rows shown, not for every market the query sorted.
    ids = [r["id"] for r in rows if r["venue"] == "kalshi"]
    if ids:
        names = {r["ticker"]: r["sub"] for r in db.query(
            "SELECT ticker, raw->>'yes_sub_title' AS sub FROM kalshi_markets"
            " WHERE ticker = ANY(%s)", (ids,))}
        for r in rows:
            if r["venue"] == "kalshi" and names.get(r["id"]):
                r["title"] = names[r["id"]]
    return rows


def _manage_summary():
    return db.query("""
        SELECT (SELECT count(*) FROM kalshi_markets) k_markets,
               (SELECT count(*) FROM kalshi_candle_counts) k_with,
               (SELECT count(*) FROM poly_markets) p_markets,
               (SELECT count(*) FROM poly_candle_counts) p_with,
               (SELECT count(*) FROM kalshi_markets WHERE close_time > now())
             + (SELECT count(*) FROM poly_markets WHERE closed IS NOT TRUE) active,
               (SELECT count(*) FROM kalshi_markets WHERE close_time <= now())
             + (SELECT count(*) FROM poly_markets WHERE closed IS TRUE) expired,
               pg_size_pretty(pg_database_size(current_database())) size""")[0]


@app.route("/manage")
def manage():
    venue = request.args.get("venue", "both")
    state = request.args.get("state", "all")
    category = request.args.get("category") or None
    sort = request.args.get("sort", "candles")
    q = (request.args.get("q") or "").strip()
    raw_limit = request.args.get("limit", "300")
    if raw_limit == "all":
        limit = None          # no cap -- the whole filtered set
    else:
        try:
            limit = min(int(raw_limit), 3000)
        except ValueError:
            limit = 300

    counts_ready()
    s = _cached(("manage summary",), 900, _manage_summary)

    categories = _cached(("manage categories",), 600, lambda: [r["c"] for r in db.query("""
        SELECT DISTINCT category AS c FROM kalshi_events WHERE category IS NOT NULL
        UNION SELECT DISTINCT category FROM poly_events WHERE category IS NOT NULL
        ORDER BY c""")])

    # Render one page; the rest arrives as the sentinel scrolls into view.
    page = PAGE_ROWS if limit is None else min(limit, PAGE_ROWS)
    rows = _manage_rows(venue, state, category, sort, q, page)
    more = len(rows) == page and (limit is None or limit > page)

    feed_qs = urlencode({"venue": venue, "state": state, "category": category or "",
                         "sort": sort, "q": q,
                         "limit": "all" if limit is None else limit})

    return render_template_string(
        MANAGE_PAGE, s=s, categories=categories, rows=rows, more=more,
        feed_qs=feed_qs, total_cap=limit,
        venue=venue, state=state, category=category, sort=sort, q=q, limit=limit,
        msg=request.args.get("msg"), refresh=request.args.get("refresh"),
        refresh_job=(JOBS.get(f"refresh:{request.args.get('refresh')}")
                     if request.args.get("refresh") else None))


@app.route("/manage/rows")
def manage_rows():
    """Next page of manage rows, rendered server-side and appended by the page."""
    venue = request.args.get("venue", "both")
    state = request.args.get("state", "all")
    category = request.args.get("category") or None
    sort = request.args.get("sort", "candles")
    q = (request.args.get("q") or "").strip()
    raw_limit = request.args.get("limit", "all")
    cap = None if raw_limit == "all" else int(raw_limit)
    offset = int(request.args.get("offset", 0))

    page = PAGE_ROWS if cap is None else max(0, min(PAGE_ROWS, cap - offset))
    if page == 0:
        return jsonify({"html": "", "count": 0, "page": PAGE_ROWS})

    rows = _manage_rows(venue, state, category, sort, q, page, offset)
    tmpl = app.jinja_env.from_string(
        MANAGE_ROW + "{% for r in rows %}{{ row_html(r, offset + loop.index) }}{% endfor %}")
    return jsonify({"html": tmpl.render(rows=rows, offset=offset),
                    "count": len(rows), "page": page})


# Refreshing the catalogue runs the same sync the live collector does, which
# takes from a minute to several, so it runs as a background job like the
# candle downloads. Perpetuals are not collected live, so they still go
# through their scraper and the loader.
REFRESH_JOBS = {"kalshi_crypto": "kalshi markets (crypto)",
                "kalshi_all": "kalshi markets",
                "poly": "polymarket markets"}


def _refresh_steps(which):
    import catalogue
    return {"kalshi_crypto": [lambda: catalogue.sync_kalshi(categories=["Crypto"])],
            "kalshi_all": [catalogue.sync_series, catalogue.sync_kalshi],
            "poly": [catalogue.sync_poly]}[which]


def _run_refresh(job_id, which):
    started = time.monotonic()
    try:
        for step in _refresh_steps(which):
            with JOBS_LOCK:
                JOBS[job_id] = {"state": "running",
                                "message": f"refreshing {REFRESH_JOBS[which]}\u2026"}
            step()
        elapsed = time.monotonic() - started
        with JOBS_LOCK:
            JOBS[job_id] = {"state": "done",
                            "message": f"refreshed in {elapsed/60:.1f} min"}
    except Exception as exc:
        with JOBS_LOCK:
            JOBS[job_id] = {"state": "error", "message": f"{type(exc).__name__}: {exc}"}


@app.route("/manage/refresh", methods=["POST"])
def manage_refresh():
    which = request.form.get("which", "poly")
    if which not in REFRESH_JOBS:
        return redirect("/manage?msg=unknown+refresh+target")
    job_id = f"refresh:{which}"
    with JOBS_LOCK:
        running = JOBS.get(job_id, {}).get("state") == "running"
        if not running:
            JOBS[job_id] = {"state": "running", "message": "starting\u2026"}
    if not running:
        threading.Thread(target=_run_refresh, args=(job_id, which), daemon=True).start()
    return redirect(f"/manage?refresh={which}")


@app.route("/manage/delete", methods=["POST"])
def manage_delete():
    """Remove the ticked markets and everything hanging off them."""
    picked = request.form.getlist("id")
    kalshi = [p.split(":", 1)[1] for p in picked if p.startswith("kalshi:")]
    poly = [p.split(":", 1)[1] for p in picked if p.startswith("poly:")]

    removed = 0
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute(store.UNLIMITED_DECOMPRESSION)
            if kalshi:
                cur.execute("DELETE FROM kalshi_candles WHERE ticker = ANY(%s)", (kalshi,))
                cur.execute("DELETE FROM kalshi_markets WHERE ticker = ANY(%s)", (kalshi,))
                removed += cur.rowcount
            if poly:
                cur.execute("DELETE FROM poly_candles WHERE condition_id = ANY(%s)", (poly,))
                cur.execute("DELETE FROM poly_trades WHERE condition_id = ANY(%s)", (poly,))
                cur.execute("DELETE FROM poly_dirty WHERE condition_id = ANY(%s)", (poly,))
                cur.execute("DELETE FROM poly_markets WHERE condition_id = ANY(%s)", (poly,))
                removed += cur.rowcount
    return redirect(f"/manage?msg={quote(f'deleted {removed} markets and their candles')}")


@app.route("/manage/purge", methods=["POST"])
def manage_purge():
    """Drop everything that closed before the cutoff."""
    try:
        days = int(request.form.get("days", 30))
    except ValueError:
        days = 0
    if days < 1:
        # 0 or less would put the cutoff at or after now: every market.
        return redirect("/manage?msg=" + quote("nothing deleted: days must be 1 or more"))
    venue = request.form.get("venue", "both")
    candles_only = request.form.get("candles_only") == "1"
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)

    counts = {"kalshi candles": 0, "kalshi markets": 0,
              "poly candles": 0, "poly markets": 0}
    # Polymarket's end_date is nominal -- markets trade on past it -- so there
    # a market must also be marked closed, as in store.prune.
    old_poly = "(SELECT condition_id FROM poly_markets WHERE closed IS TRUE AND end_date < %s)"
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute(store.UNLIMITED_DECOMPRESSION)
            if venue in ("both", "kalshi"):
                cur.execute("DELETE FROM kalshi_candles WHERE ticker IN"
                            " (SELECT ticker FROM kalshi_markets WHERE close_time < %s)", (cutoff,))
                counts["kalshi candles"] = cur.rowcount
                if not candles_only:
                    cur.execute("DELETE FROM kalshi_markets WHERE close_time < %s", (cutoff,))
                    counts["kalshi markets"] = cur.rowcount
            if venue in ("both", "poly"):
                cur.execute(f"DELETE FROM poly_candles WHERE condition_id IN {old_poly}",
                            (cutoff,))
                counts["poly candles"] = cur.rowcount
                # A market kept without its candles has no last price either
                # (one deleted with them goes from poly_last_price by cascade).
                cur.execute(f"DELETE FROM poly_last_price WHERE condition_id IN {old_poly}",
                            (cutoff,))
                if not candles_only:
                    cur.execute(f"DELETE FROM poly_trades WHERE condition_id IN {old_poly}",
                                (cutoff,))
                    cur.execute("DELETE FROM poly_markets WHERE closed IS TRUE AND end_date < %s",
                                (cutoff,))
                    counts["poly markets"] = cur.rowcount

    summary = ", ".join(f"{v:,} {k}" for k, v in counts.items() if v)
    return redirect(f"/manage?msg={quote('deleted ' + (summary or 'nothing'))}")


STATUS_PAGE = """
<!doctype html>
{{ THEME|safe }}
<title>status</title>
<style>
 header { display: flex; align-items: baseline; gap: 18px; flex-wrap: wrap; }
 header h2 { margin: 0 0 6px; } header h2 a { text-decoration: none; color: inherit; }
 header .links a { font-size: 13px; margin-right: 12px; }
 .bar-nav { font-size: 13px; color: var(--muted); }
 .jump { line-height: 1.9; }
 .bar-nav a, .bar-nav b { margin-right: 10px; }
 .jump { font-size: 13px; margin: 0 0 14px; }
 .jump a { margin-right: 12px; }
 .tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 10px; margin-bottom: 10px; }
 .tile { border: 1px solid var(--line); border-radius: 6px; padding: 10px 14px; border-left-width: 4px; }
 .tile b { display: block; font-size: 22px; font-variant-numeric: tabular-nums; }
 .tile span { color: var(--muted); font-size: 12px; }
 .tile.good { border-left-color: #3a9a5b; } .tile.warn { border-left-color: #d9a400; }
 .tile.bad { border-left-color: #d9534f; } .tile.bad b { color: var(--bad); }
 h3.section { font-size: 17px; margin: 28px 0 0; padding-top: 14px; border-top: 2px solid var(--ink); }
 h3.section small { color: var(--faint); font-weight: normal; font-size: 13px; margin-left: 8px; }
 .vtag { display: inline-block; color: #fff; font-size: 12px; font-weight: 700; padding: 1px 8px;
         border-radius: 4px; margin-right: 6px; vertical-align: 2px; }
 .vtag.k { background: #2a6099; } .vtag.p { background: #99542a; } .vtag.s { background: #666; }
 h4.vhead { margin: 14px 0 6px; font-size: 14px; }
 .tiles.k, .tiles.p { grid-template-columns: repeat(auto-fit, minmax(118px, 1fr)); }
 .tiles.k .tile { background: rgba(42, 96, 153, 0.09); }
 .tiles.p .tile { background: rgba(153, 84, 42, 0.10); }
 .col { border: 1px solid var(--line); border-radius: 6px; padding: 12px 16px; margin-top: 12px; min-width: 0; }
 .col h4 { margin: 0 0 8px; font-size: 14px; }
 .col h4 small { color: var(--faint); font-weight: normal; font-size: 12px; margin-left: 6px; }
 .two { display: grid; grid-template-columns: 1fr 1fr; gap: 12px; }
 svg.chart { display: block; width: 100%; height: auto; }
 .axis { display: flex; justify-content: space-between; font-size: 11px; color: var(--faint); }
 .legend { font-size: 12px; color: var(--muted); margin-top: 6px; }
 .legend i { display: inline-block; width: 10px; height: 10px; border-radius: 2px;
             margin: 0 4px 0 12px; vertical-align: -1px; }
 .legend i:first-child { margin-left: 0; }
 .progress { background: var(--accent-soft); border-radius: 6px; height: 14px; overflow: hidden; }
 .progress div { background: var(--accent); height: 100%; }
 .big { font-size: 26px; font-weight: 700; font-variant-numeric: tabular-nums; }
 .job, .hbar { display: grid; gap: 8px; align-items: center; font-size: 13px; padding: 3px 0; }
 .job { grid-template-columns: minmax(0, 2fr) 3fr auto; border-bottom: 1px solid var(--soft); }
 .hbar { grid-template-columns: minmax(0, 2fr) 3fr 60px; }
 .hbar a, .job a { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
 .hbar .progress, .job .progress { height: 10px; }
 .hbar span { text-align: right; color: var(--muted); font-variant-numeric: tabular-nums; }
 .job .progress div.done { background: #3a9a5b; } .job .progress div.failed { background: #d9534f; }
 .muted { color: var(--faint); } .s2 { color: var(--ok); } .s4 { color: var(--warn); } .s5 { color: #b3261e; font-weight: 600; }
 details { margin-top: 12px; }
 summary { cursor: pointer; font-weight: 600; font-size: 14px; }
 .scroll { overflow-x: auto; }
 table { border-collapse: collapse; width: 100%; font-size: 13px; }
 th, td { border-bottom: 1px solid var(--line2); padding: 3px 6px; text-align: right; white-space: nowrap; }
 th:first-child, td:first-child, td.l, th.l { text-align: left; }
 th { color: var(--muted); font-weight: normal; font-size: 12px; }
 td.wrap { white-space: normal; word-break: break-all; text-align: left; }
 .chk { display: inline-block; min-width: 34px; text-align: center; border-radius: 8px;
        font-size: 11px; padding: 1px 6px; font-weight: 700; }
 .chk-ok { background: var(--ok-soft); color: var(--ok); } .chk-warn { background: var(--warn-soft); color: var(--warn); }
 .chk-fail { background: var(--bad-soft); color: var(--bad); }
 @media (max-width: 800px) { .two { grid-template-columns: 1fr; } }
</style>

{{ topbar('status') }}
<main class="pm-main narrow">
<div class="pm-head"><h1>Status</h1>
<div class="bar-nav">
  window:
  {% for w in windows %}{% if w == window %}<b>{{ w }}</b>{% else %}<a href="?window={{ w }}{% if not refresh %}&refresh=off{% endif %}">{{ w }}</a>{% endif %}{% endfor %}
  &middot;
  {% if refresh %}updating every 30 s &middot; <a href="?window={{ window }}&refresh=off">pause</a>
  {% else %}paused &middot; <a href="?window={{ window }}">resume</a>{% endif %}
  &middot; <span class="muted">as of <span id="asof">{{ now }}</span></span>
</div></div>
<p class="help">The tiles are the state right now, one row per venue and one for the server. Each
  section below opens to its charts and tables and stays as you left it. The page refreshes itself
  every 30 seconds; &ldquo;window&rdquo; sets how far back the charts go.</p>
<div id="live">
<div class="jump"><a href="#" onclick="return pmFoldAll(true)">open all</a><a href="#" onclick="return pmFoldAll(false)">close all</a><span class="muted">|&nbsp;&nbsp;</span><a href="#klive">Kalshi live</a><a href="#backfill">Kalshi backfill</a><a href="#budget">Kalshi budget</a><a href="#poly">Polymarket history</a><a href="#check">daily check</a><a href="#discovery">Kalshi scans</a><a href="#database">database</a><a href="#api">API</a></div>

<h4 class="vhead"><span class="vtag k">Kalshi</span>live candles from Kalshi's candle endpoint</h4>
<div class="tiles k">
  {% set k_partly = c.down and c.live and c.live.behind < 900 %}
  <div class="tile {{ 'warn' if k_partly else 'bad' if c.down else 'good' }}"><b>{{ 'partly down' if k_partly else 'down' if c.down else 'up' }}</b>
    <span>Kalshi API{% if k_partly %} &middot; new connections failing since {{ c.down }}; open ones still read{% elif c.down %} &middot; since {{ c.down }}{% endif %}</span></div>
  <div class="tile {{ 'good' if c.live and c.live.behind < 240 else 'warn' if c.live and c.live.behind < 900 else 'bad' }}">
    <b>{{ (c.live.behind|string + ' s') if c.live else '—' }}</b><span>live candles behind the clock</span></div>
  <div class="tile"><b>{{ '{:,}'.format(c.live.candles) if c.live else '—' }}</b>
    <span>candles in live's last cycle{% if c.live %} &middot; {{ c.live.seconds }} s{% endif %}</span></div>
  <div class="tile"><b>{{ '{:,}'.format(c.hot.n) if c.hot else '—' }}</b><span>hot markets, fetched every minute</span></div>
  <div class="tile {{ 'warn' if c.factor and c.factor < 1 else '' }}"><b>{{ c.used_now }}<span style="font-size:14px;color:var(--faint)"> / {{ c.limit }}</span></b>
    <span>requests last minute{% if c.factor and c.factor < 1 %} &middot; cut to {{ '%.0f'|format(100 * c.factor) }}%{% endif %}</span></div>
  <div class="tile {{ 'good' if bf.left == 0 else '' }}"><b>{{ ('%.1f'|format(bf.pct) + '%') if bf.left is not none else '—' }}</b><span>of markets have their history</span></div>
  <div class="tile"><b>{{ d.candles }}</b><span>candles stored</span></div>
  <div class="tile"><b>{{ d.markets }}</b><span>markets &middot; {{ d.open }} open</span></div>
</div>
<h4 class="vhead"><span class="vtag p">Polymarket</span>every trade from the data API; candles made from them</h4>
<div class="tiles p">
  {% set p_partly = p.down and p.recent and p.behind is not none and p.behind < 600 %}
  <div class="tile {{ 'warn' if p_partly else 'bad' if p.down else 'good' }}"><b>{{ 'partly down' if p_partly else 'down' if p.down else 'up' }}</b>
    <span>Polymarket API &middot; {{ 'through the VPN' if p.route == 'vpn' else 'direct' }}{% if p_partly %} &middot; new connections failing since {{ p.down }}; the open feed still reads{% elif p.down %} &middot; since {{ p.down }}{% endif %}</span></div>
  <div class="tile {{ 'good' if p.behind is not none and p.behind < 600 else 'warn' if p.behind is not none and p.behind < 1800 else 'bad' if p.behind is not none else '' }}">
    <b>{{ (p.behind|string + ' s') if p.behind is not none else '—' }}</b><span>trade feed behind the clock &middot; claimed 30 s behind its newest trade</span></div>
  <div class="tile"><b>{{ '{:,}'.format(p.recent) if p.recent is not none else '—' }}</b><span>trades stored in the last 5 min</span></div>
  <div class="tile {{ 'warn' if p.behind_markets else '' }}"><b>{{ '{:,}'.format(p.behind_markets) if p.behind_markets is not none else '—' }}</b><span>markets to catch up after a gap</span></div>
  <div class="tile {{ 'warn' if p.waiting and p.waiting > 5000 else '' }}"><b>{{ '{:,}'.format(p.waiting) if p.waiting is not none else '—' }}</b><span>minutes waiting for their candle</span></div>
  <div class="tile"><b>{{ p.used }}<span style="font-size:14px;color:var(--faint)"> / {{ p.limit }}</span></b><span>requests last minute</span></div>
  <div class="tile {{ 'good' if p.tracked and p.left == 0 else '' }}"><b>{{ ('%.1f'|format(p.pct) + '%') if p.tracked else '—' }}</b><span>of markets have their history</span></div>
  <div class="tile"><b>{{ p.trades or '—' }}</b><span>trades stored</span></div>
</div>
<h4 class="vhead"><span class="vtag s">Server</span>shared by both venues</h4>
<div class="tiles">
  <div class="tile"><b>{{ d.size }}</b><span>database on disk</span></div>
  <div class="tile"><b>{{ d.connections }}</b><span>database connections in use</span></div>
  {% if not missing %}
  <div class="tile"><b>{{ '{:,}'.format(t.n) }}</b><span>requests to our API &middot; {{ window }}</span></div>
  <div class="tile {{ 'bad' if t.errors else 'good' }}"><b>{{ '{:,}'.format(t.errors) }}</b>
    <span>our API errors &middot; typical {{ ms(t.p50) }}</span></div>
  {% endif %}
</div>

<details class="fold" id="klive"><summary><span class="vtag k">Kalshi</span>Live candles <small class="help">live.py: hot markets every minute, others once they trade</small></summary><div class="in">
<div class="two">
  <div class="col">
    <h4>Candles written per minute</h4>
    {{ m.candles_chart|safe }}
    <div class="axis"><span>{{ first_label }}</span><span>now</span></div>
  </div>
  <div class="col">
    <h4>Seconds behind the clock <small>about 120 s is normal</small></h4>
    {{ m.behind_chart|safe }}
    <div class="axis"><span>{{ first_label }}</span><span>now</span></div>
  </div>
</div>

</div></details>
<details class="fold" id="backfill"><summary><span class="vtag k">Kalshi</span>Backfill <small class="help">backfill.py: every market's history, on leftover budget</small></summary><div class="in">
<div class="col">
  {% if bf.left is not none %}
  <div class="two" style="gap:24px;align-items:center">
    <div>
      <div class="big">{{ '%.1f'|format(bf.pct) }}% <span style="font-size:14px;font-weight:normal;color:var(--muted)">of markets have their history</span></div>
      <div class="progress"><div style="width:{{ bf.pct }}%"></div></div>
      <div class="muted" style="font-size:13px;margin-top:6px">{{ '{:,}'.format(bf.left) }} markets left &middot; {{ bf.pace|safe }}</div>
    </div>
    <div><h4 style="margin:0 0 4px;font-size:13px">Markets still to fetch</h4>{{ bf.chart|safe }}</div>
  </div>
  {% else %}<span class="muted">no count yet: the first appears within ten minutes of the viewer starting</span>{% endif %}
  <h4 style="margin-top:14px">Backfill requests per minute</h4>
  {{ m.backfill_chart|safe }}
  <div class="axis"><span>{{ first_label }}</span><span>now</span></div>
</div>

</div></details>
<details class="fold" id="budget"><summary><span class="vtag k">Kalshi</span>Request budget <small class="help">every program together &middot; dashed line = the limit</small></summary><div class="in">
<div class="col">
  {{ m.budget_chart|safe }}
  <div class="axis"><span>{{ first_label }}</span><span>now</span></div>
  <div class="legend">{% for name, colour in m.legend %}<i style="background:{{ colour }}"></i>{{ name }}{% endfor %}
    {% if m.down %}<i style="background:var(--down)"></i>Kalshi unreachable{% endif %}</div>
</div>

</div></details>
<details class="fold" id="poly"><summary><span class="vtag p">Polymarket</span>History <small class="help">trades.py reads each market's past trades; aggregate.py makes the candles</small></summary><div class="in">
<div class="col">
  {% if p.tracked %}
  <div class="big">{{ '%.1f'|format(p.pct) }}% <span style="font-size:14px;font-weight:normal;color:var(--muted)">of Polymarket markets have their history</span></div>
  <div class="progress"><div style="width:{{ p.pct }}%"></div></div>
  <div class="muted" style="font-size:13px;margin-top:6px">{{ '{:,}'.format(p.left) }} markets left, about one request each &middot;
    {{ p.trades }} trades stored</div>
  {% else %}<span class="muted">no Polymarket markets tracked yet: discovery adds them on its next pass</span>{% endif %}
</div>

</div></details>
<details class="fold" id="check" open><summary><span class="vtag k">Kalshi</span><span class="vtag p">Polymarket</span>Daily check <small class="help">check.py, every day at 09:00 UTC: is yesterday's data right, complete and current?</small></summary><div class="in">
<div class="col scroll">
  {% if checks %}
  <div class="muted" style="font-size:13px;margin-bottom:6px">last run {{ when(checks[0].run_at) }} &middot; pushed to your phone through ntfy</div>
  <table>
    {% for r in checks %}
    <tr><td><span class="chk chk-{{ r.status }}">{{ r.status }}</span></td><td>{{ r.name }}</td>
        <td class="wrap" style="word-break:normal">{{ r.value }}</td></tr>
    {% endfor %}
  </table>
  {% else %}<span class="muted">no run yet: the first is at 09:00 UTC (or run <code>python check.py --now</code>)</span>{% endif %}
</div>

</div></details>
<details class="fold" id="discovery"><summary><span class="vtag k">Kalshi</span>Discovery scans <small class="help">discover.py lists every Kalshi market; activity.py scores each scan</small></summary><div class="in">
<div class="col scroll">
  <table>
    <tr><th>scan</th><th>started</th><th>listing took</th><th>scored</th></tr>
    {% for s in scans %}
    <tr><td>{{ s.scan_id }}</td><td>{{ when(s.started_at) }}</td>
        <td>{{ s.took or 'still running' }}</td><td>{{ when(s.scored_at) if s.scored_at else '—' }}</td></tr>
    {% else %}<tr><td colspan="4" class="muted">no scans yet</td></tr>{% endfor %}
  </table>
</div>

</div></details>
<details class="fold" id="database"><summary><span class="vtag s">Server</span>Database <small class="help">PostgreSQL with TimescaleDB</small></summary><div class="in">
<div class="two">
  <div class="col">
    <h4><span class="vtag k">Kalshi</span>Candles stored <small>every 10 minutes</small></h4>
    {{ m.stored_chart|safe }}
    <div class="axis"><span>{{ first_label }}</span><span>now</span></div>
  </div>
  <div class="col">
    <h4>Space by table</h4>
    {% for r in d.tables %}
    <div class="hbar"><span style="text-align:left;color:var(--ink)">{{ r.name }}</span>
      <div class="progress"><div style="width:{{ r.pct }}%"></div></div><span>{{ r.size }}</span></div>
    {% endfor %}
  </div>
</div>

</div></details>
<details class="fold" id="api"><summary><span class="vtag s">Server</span>API <small class="help">who calls it, and how fast it answers</small></summary><div class="in">
{% if missing %}
<div class="col muted">No API requests recorded yet.</div>
{% else %}
<div class="col">
  <h4>Requests <small>per {{ bucket_label }}, by caller &middot; red mark = errors</small></h4>
  {{ calls.chart|safe }}
  <div class="axis"><span>{{ first_label }}</span><span>now</span></div>
  <div class="legend">{% for name, colour in calls.legend %}<i style="background:{{ colour }}"></i>{{ name }}{% endfor %}</div>
</div>
<div class="col">
  <h4>Response time <small>typical and slowest 5%, per {{ bucket_label }}</small></h4>
  {{ speed_chart|safe }}
  <div class="axis"><span>{{ first_label }}</span><span>now</span></div>
  <div class="legend"><i style="background:var(--accent)"></i>typical<i style="background:#e07b39"></i>slowest 5%</div>
</div>
<div class="two">
  <div class="col">
    <h4>Most asked-for markets</h4>
    {% for r in tickers %}
    <div class="hbar"><a href="/table/kalshi_candles?ticker={{ r.t|urlencode }}" title="{{ r.t }}">{{ r.t }}</a>
      <div class="progress"><div style="width:{{ r.pct }}%"></div></div><span>{{ '{:,}'.format(r.n) }}</span></div>
    {% else %}<span class="muted">none in this window</span>{% endfor %}
  </div>
  <div class="col">
    <h4>Backfill jobs <small>pushed through the API, latest first</small></h4>
    {% for j in jobs %}
    <div class="job">
      <a href="/table/kalshi_candles?ticker={{ j.ticker|urlencode }}" title="{{ j.error or j.ticker }}">{{ j.ticker }}</a>
      <div class="progress"><div class="{{ j.status }}" style="width:{{ j.pct }}%"></div></div>
      <span class="{{ 's5' if j.status == 'failed' else 's2' if j.status == 'done' else '' }}">{{ j.status }}
        &middot; {{ '{:,}'.format(j.candles) }} candles</span>
    </div>
    {% else %}<span class="muted">none yet</span>{% endfor %}
  </div>
</div>

<details>
  <summary>Details: callers, endpoints, latest requests, errors</summary>
  <div class="col">
    <h4>Who is calling</h4>
    <div class="scroll"><table>
      <tr><th>key</th><th class="l">machine / client</th><th class="l">ip</th><th>requests</th><th>errors</th><th>last</th></tr>
      {% for r in callers %}
      <tr><td>{{ r.name }}</td><td class="l">{{ r.user_agent or '' }}</td><td class="l">{{ r.client_ip or '' }}</td>
          <td>{{ '{:,}'.format(r.n) }}</td><td>{{ r.e }}</td><td>{{ when(r.last) }}</td></tr>
      {% else %}<tr><td colspan="6" class="muted">no requests in this window</td></tr>{% endfor %}
    </table></div>
  </div>
  <div class="col">
    <h4>Endpoints</h4>
    <div class="scroll"><table>
      <tr><th>endpoint</th><th>requests</th><th>errors</th><th>typical</th><th>slowest 5%</th><th>rows</th><th>sent</th></tr>
      {% for r in endpoints %}
      <tr><td>{{ r.method }} {{ r.ep }}</td><td>{{ '{:,}'.format(r.n) }}</td><td>{{ r.e }}</td>
          <td>{{ ms(r.p50) }}</td><td>{{ ms(r.p95) }}</td><td>{{ '{:,}'.format(r.rows_sent) }}</td><td>{{ size(r.bytes) }}</td></tr>
      {% else %}<tr><td colspan="7" class="muted">none in this window</td></tr>{% endfor %}
    </table></div>
  </div>
  <div class="col">
    <h4>Latest requests <small>the last 50, whatever the window</small></h4>
    <div class="scroll"><table>
      <tr><th>time</th><th class="l">key</th><th class="l">request</th><th>status</th><th>ms</th><th>rows</th><th>sent</th><th class="l">client</th></tr>
      {% for r in recent %}
      <tr><td>{{ when(r.at) }}</td><td class="l">{{ r.name or '—' }}</td>
          <td class="wrap">{{ r.method }} {{ r.path }}{% if r.query %}<span class="muted">?{{ r.query }}</span>{% endif %}</td>
          <td class="s{{ r.status // 100 }}">{{ r.status }}{% if r.error %} {{ r.error }}{% endif %}</td>
          <td>{{ '%.0f'|format(r.ms) }}</td><td>{{ '{:,}'.format(r.row_count) if r.row_count is not none else '' }}</td>
          <td>{{ size(r.bytes) if r.bytes else '' }}</td><td class="l muted">{{ r.user_agent or '' }}</td></tr>
      {% else %}<tr><td colspan="8" class="muted">nothing yet</td></tr>{% endfor %}
    </table></div>
  </div>
  <div class="col">
    <h4>Recent errors <small>in this window</small></h4>
    <div class="scroll"><table>
      <tr><th>time</th><th class="l">request</th><th>status</th></tr>
      {% for r in errors %}
      <tr><td>{{ when(r.at) }}</td><td class="wrap">{{ r.method }} {{ r.path }}{% if r.query %}<span class="muted">?{{ r.query }}</span>{% endif %}</td>
          <td class="s{{ r.status // 100 }}">{{ r.status }} {{ r.error or '' }}</td></tr>
      {% else %}<tr><td colspan="3" class="muted">no errors</td></tr>{% endfor %}
    </table></div>
  </div>
</details>
{% endif %}
</div></details>
</div>
{% if refresh %}
<script>
// Every 30 s, the page's numbers are fetched again and swapped in place:
// no reload, no jump in the scroll, open details stay open; nothing while
// the tab is hidden.
(function () {
  setInterval(function () {
    if (document.hidden) return;
    fetch(location.href).then(function (r) { return r.text(); }).then(function (html) {
      var next = new DOMParser().parseFromString(html, 'text/html').getElementById('live');
      var cur = document.getElementById('live');
      if (!next || !cur) return;
      var open = Array.prototype.map.call(cur.querySelectorAll('details[open]'),
                                          function (d) { return d.id; });
      open.forEach(function (id) { var d = id && next.querySelector('#' + id); if (d) d.open = true; });
      cur.replaceWith(next);
      pmFolds();                      // sections closed by hand stay closed
      var clock = document.getElementById('asof');
      if (clock) clock.textContent = new Date().toTimeString().slice(0, 8);
    }).catch(function () {});
  }, 30000);
})();
</script>
{% endif %}
</main>
"""

# window: (length in seconds, seconds per bar, what a bar is called)
USAGE_WINDOWS = {"1h": (3600, 60, "1 min"), "24h": (86400, 600, "10 min"),
                 "7d": (7 * 86400, 3600, "1 hour"), "30d": (30 * 86400, 6 * 3600, "6 hours")}
USAGE_TZ = ZoneInfo(os.environ.get("PGTIMEZONE", "Asia/Kolkata"))
PROGRAM_COLOURS = [("discover", "#9aa3ad"), ("hot", "#e07b39"), ("warm", "#d9a400"),
                   ("api", "#8e6bbf"), ("backfill", "var(--accent)")]
CALLER_COLOURS = ["#2a6099", "#e07b39", "#3a9a5b", "#8e6bbf", "#c9a227", "#9aa3ad"]
CHART_W, CHART_H = 1000, 150


def _ms(value):
    if value is None:
        return "—"
    return f"{value:.0f} ms" if value < 1000 else f"{value / 1000:.1f} s"


def _size(n):
    n = float(n or 0)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024


def _count(n):
    """1,234 / 1.2M / 3.4B."""
    if n is None:
        return "—"
    for div, suffix in ((1e9, "B"), (1e6, "M")):
        if n >= div:
            return f"{n / div:.1f}{suffix}"
    return f"{n:,.0f}"


def _when(dt):
    if dt is None:
        return ""
    local = dt.astimezone(USAGE_TZ)
    recent = datetime.now(USAGE_TZ) - local < timedelta(hours=20)
    return local.strftime("%H:%M:%S" if recent else "%d %b %H:%M")


def _query(params):
    return "&".join(f"{k}={v}" for k, v in (params or {}).items())


def _nice(top):
    """A round number at or above `top`, for an axis."""
    if top <= 0:
        return 1
    step = 10 ** int(math.floor(math.log10(top)))
    for m in (1, 2, 2.5, 5, 10):
        if m * step >= top:
            return m * step
    return 10 * step


def _bars_svg(buckets, colours, limit=None, shade=None, marks=None, height=CHART_H):
    """Stacked bars. buckets: [{name: value}] oldest first; colours: [(name,
    colour)] bottom first; limit: [value] per bucket, drawn dashed; shade:
    [bool] per bucket, tinted red behind; marks: [bool] per bucket, a red
    tick on top. Returns the <svg> as a string."""
    n = len(buckets) or 1
    top = _nice(max([sum(b.values()) for b in buckets] + [max(limit or [0])] + [0]) * 1.05)
    w = CHART_W / n
    out = [f'<svg class="chart" viewBox="0 0 {CHART_W} {height + 14}" role="img">']
    for frac in (0.5, 1):
        y = height - height * frac
        out.append(f'<line x1="0" x2="{CHART_W}" y1="{y:.1f}" y2="{y:.1f}" stroke="var(--line2)"/>'
                   f'<text x="2" y="{y + 11:.1f}" font-size="11" fill="var(--faint)">{_count(top * frac)}</text>')
    for i, b in enumerate(buckets):
        x = i * w
        if shade and shade[i]:
            out.append(f'<rect x="{x:.2f}" y="0" width="{w:.2f}" height="{height}" fill="var(--down)"/>')
        y = height
        for name, colour in colours:
            v = b.get(name, 0)
            if v <= 0:
                continue
            h = height * v / top
            y -= h
            out.append(f'<rect x="{x:.2f}" y="{y:.2f}" width="{max(w - 0.6, 0.4):.2f}" height="{h:.2f}"'
                       f' fill="{colour}"><title>{name}: {v:,.1f}</title></rect>')
        if marks and marks[i]:
            out.append(f'<rect x="{x:.2f}" y="{y - 4:.2f}" width="{max(w - 0.6, 1.5):.2f}" height="3"'
                       f' fill="#d9534f"/>')
    if limit:
        pts = " ".join(f"{i * w:.1f},{height - height * v / top:.1f} {(i + 1) * w:.1f},"
                       f"{height - height * v / top:.1f}" for i, v in enumerate(limit))
        out.append(f'<polyline points="{pts}" fill="none" stroke="#b3261e" stroke-width="1.5"'
                   f' stroke-dasharray="6 4"/>')
    out.append(f'<line x1="0" x2="{CHART_W}" y1="{height}" y2="{height}" stroke="var(--line)"/></svg>')
    return "".join(out)


def _lines_svg(series, height=CHART_H, unit=""):
    """Lines. series: [(colour, [value or None] oldest first)]; gaps break the line."""
    values = [v for _, vals in series for v in vals if v is not None]
    top = _nice(max(values + [0]) * 1.05)
    n = max([len(vals) for _, vals in series] + [1])
    step = CHART_W / max(n - 1, 1)
    out = [f'<svg class="chart" viewBox="0 0 {CHART_W} {height + 14}" role="img">']
    for frac in (0.5, 1):
        y = height - height * frac
        out.append(f'<line x1="0" x2="{CHART_W}" y1="{y:.1f}" y2="{y:.1f}" stroke="var(--line2)"/>'
                   f'<text x="2" y="{y + 11:.1f}" font-size="11" fill="var(--faint)">{_count(top * frac)}{unit}</text>')
    for colour, vals in series:
        run = []
        for i, v in enumerate(vals + [None]):
            if v is None:
                if len(run) == 1:
                    out.append(f'<circle cx="{run[0][0]:.1f}" cy="{run[0][1]:.1f}" r="2" fill="{colour}"/>')
                elif run:
                    pts = " ".join(f"{x:.1f},{y:.1f}" for x, y in run)
                    out.append(f'<polyline points="{pts}" fill="none" stroke="{colour}" stroke-width="1.8"/>')
                run = []
            else:
                run.append((i * step, height - height * v / top))
    out.append(f'<line x1="0" x2="{CHART_W}" y1="{height}" y2="{height}" stroke="var(--line)"/></svg>')
    return "".join(out)


def _caller(name, agent):
    """'laptop · BHAGE-PC' from a key name and a User-Agent."""
    agent = agent or ""
    m = re.match(r"pmapi/[\d.]+ \((.+)\)", agent)
    who = m.group(1) if m else (agent.split("/")[0] or "unknown client")
    return f"{name or 'no valid key'} · {who}"


def _collection():
    """What live, the hot list and the budget say right now, from Redis."""
    out = {"limit": settings.KALSHI_REQUESTS_PER_MIN, "down": None, "live": None, "hot": None,
           "factor": None, "used_now": "—"}
    try:
        r = ratelimit.client()
        host = settings.KALSHI_API_URL.split("/")[2]
        down = r.get(f"{settings.REDIS_PREFIX}down:{host}")
        if down:
            out["down"] = _when(datetime.fromtimestamp(float(down), timezone.utc))
        live = r.get(ratelimit.KEY + "live")
        if live:
            live = json.loads(live)
            out["live"] = {"behind": round(time.time() - live["minute"]),
                           "candles": live["hot"]["candles"] + live["warm"]["candles"],
                           "seconds": live["seconds"]}
        hot = r.get(ratelimit.KEY + "hot")
        if hot:
            hot = json.loads(hot)
            out["hot"] = {"n": len(hot["tickers"]), "cap": hot["cap"]}
        out["factor"] = ratelimit.factor()
        out["used_now"] = sum(ratelimit.used(s, 1) or 0 for s in ratelimit.SHARE)
    except Exception:
        pass
    return out


def _poly():
    """Polymarket's side, from Redis and the bookkeeping tables."""
    out = {"down": None, "route": None, "behind": None, "recent": None, "behind_markets": None,
           "waiting": None, "used": "—", "limit": settings.POLY_REQUESTS_PER_MIN, "tracked": 0}
    try:
        r = ratelimit.client()
        down = r.get(f"{settings.REDIS_PREFIX}down:data-api.polymarket.com")
        out["down"] = _when(datetime.fromtimestamp(float(down), timezone.utc)) if down else None
        out["route"] = ((r.get(f"{settings.REDIS_PREFIX}route:data-api.polymarket.com") or "vpn")
                        if settings.VPN_PROXY else "direct")
        out["used"] = sum(ratelimit.used(s, 1, "poly") or 0 for s in ratelimit.SHARE)
    except Exception:
        pass
    try:
        now = db.query("""
            SELECT EXTRACT(EPOCH FROM now() - (SELECT covered_to FROM poly_feed)) AS behind,
                   (SELECT count(*) FROM poly_trades WHERE ts > now() - interval '5 minutes') AS recent,
                   (SELECT count(*) FROM poly_dirty) AS waiting""")[0]
        out.update(behind=None if now["behind"] is None else round(now["behind"]),
                   recent=now["recent"], waiting=now["waiting"])

        def counts():
            c = db.query(f"""
                SELECT count(*) AS tracked,
                       count(*) FILTER (WHERE {poly.HISTORY_DONE}) AS done,
                       count(*) FILTER (WHERE {poly.HISTORY_DONE} AND {poly.BEHIND}) AS behind
                FROM poly_tracking t""")[0]
            c["trades"] = _count(db.query("SELECT approximate_row_count('poly_trades') AS n")[0]["n"])
            return c
        c = _cached(("poly counts",), 120, counts)
        out.update(tracked=c["tracked"], left=c["tracked"] - c["done"],
                   behind_markets=c["behind"], trades=c["trades"],
                   pct=100 * c["done"] / c["tracked"] if c["tracked"] else 0)
    except Exception:
        pass
    return out


def _checks():
    """The newest daily check, failures first (none before the first run)."""
    try:
        return db.query("SELECT run_at, name, status, value FROM checks"
                        " WHERE run_at = (SELECT max(run_at) FROM checks)"
                        " ORDER BY CASE status WHEN 'fail' THEN 0 WHEN 'warn' THEN 1 ELSE 2 END, name")
    except Exception:
        return []


def _database():
    """Sizes and counts, from the database's own bookkeeping: instant."""
    def compute():
        sizes = db.query("""
            SELECT 'kalshi_candles' AS name, hypertable_size('kalshi_candles') AS b
            UNION ALL
            SELECT relname, pg_total_relation_size(c.oid) FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public' AND c.relname IN ('kalshi_markets', 'kalshi_tracking',
                  'kalshi_events', 'api_requests', 'kalshi_candle_counts',
                  'poly_markets', 'poly_tracking', 'poly_events', 'poly_candle_counts',
                  'propositions', 'templates')
            UNION ALL
            SELECT 'poly_trades', hypertable_size('poly_trades')
            UNION ALL
            SELECT 'poly_candles', hypertable_size('poly_candles')""")
        sizes.sort(key=lambda r: -(r["b"] or 0))
        top = max([r["b"] or 0 for r in sizes] or [1]) or 1
        markets = db.query("SELECT GREATEST(reltuples, 0)::bigint AS n FROM pg_class"
                           " WHERE oid = 'kalshi_markets'::regclass")[0]["n"]
        open_now = db.query("SELECT count(*) AS n FROM kalshi_markets WHERE close_time > now()")[0]["n"]
        return {"size": _size(db.query("SELECT pg_database_size(current_database()) AS n")[0]["n"]),
                "candles": _count(db.query("SELECT approximate_row_count('kalshi_candles') AS n")[0]["n"]),
                "markets": _count(markets), "open": _count(open_now),
                "tables": [{"name": r["name"].replace("_", " "), "size": _size(r["b"]),
                            "pct": round(100 * (r["b"] or 0) / top)} for r in sizes]}
    d = dict(_cached(("database",), 120, compute))
    d["connections"] = db.query("SELECT count(*) AS n FROM pg_stat_activity"
                                " WHERE datname = current_database()")[0]["n"]
    return d


def _monitor_charts(starts, step):
    """Live, backfill, budget and storage charts, from monitor.py's minute files."""
    lines = monitor.read(starts[0])
    by_bucket = {}
    for line in lines:
        by_bucket.setdefault(line["t"] // step * step, []).append(line)
    budget, limit, down, behind, candles, backfill = [], [], [], [], [], []
    for s in starts:
        got = by_bucket.get(s, [])
        minutes = max(len(got), 1)
        totals = {}
        for line in got:
            for k, v in line.get("used", {}).items():
                totals[k] = totals.get(k, 0) + v
        budget.append({k: v / minutes for k, v in totals.items()})
        backfill.append({"backfill": totals.get("backfill", 0) / minutes})
        limit.append(max([line.get("limit", 0) * line.get("factor", 1) for line in got] or
                         [settings.KALSHI_REQUESTS_PER_MIN]))
        down.append(any(line.get("up") is False for line in got))
        lags = [line["behind"] for line in got if "behind" in line]
        behind.append(sum(lags) / len(lags) if lags else None)
        made = [line["lc"] for line in got if "lc" in line]
        candles.append({"live": sum(made) / len(made)} if made else {})

    counts = [(line["t"], line["left"]) for line in lines if "left" in line]
    stored = [(line["t"], line["cs"]) for line in lines if "cs" in line]
    bf = {"left": None}
    if counts:
        left = counts[-1][1]
        total = max(db.query("SELECT reltuples::bigint AS n FROM pg_class"
                             " WHERE oid = 'kalshi_tracking'::regclass")[0]["n"] or 0, left)
        recent = [c for c in counts if c[0] >= counts[-1][0] - 6 * 3600]
        rate = ((recent[0][1] - recent[-1][1]) / ((recent[-1][0] - recent[0][0]) / 3600)
                if len(recent) > 1 and recent[-1][0] > recent[0][0] else 0)
        if left == 0:
            pace = "complete"
        elif rate > 0:
            hours = left / rate
            pace = (f"{rate:,.0f} markets an hour over the last {(recent[-1][0] - recent[0][0]) / 3600:.0f} h"
                    f" &middot; about {hours:.0f} h to go" if hours < 72 else
                    f"{rate:,.0f} markets an hour &middot; about {hours / 24:.1f} days to go")
        else:
            pace = "not moving in the last 6 h" if len(recent) > 1 else "measuring the pace"
        bf = {"left": left, "pct": max(0.0, min(100.0, 100 * (1 - left / total))) if total else 0,
              "pace": pace, "chart": _lines_svg([("var(--accent)", [c[1] for c in counts])], height=90)}
    return {"budget_chart": _bars_svg(budget, PROGRAM_COLOURS, limit=limit, shade=down),
            "legend": PROGRAM_COLOURS, "down": any(down),
            "behind_chart": _lines_svg([("var(--accent)", behind)], unit=" s"),
            "candles_chart": _bars_svg(candles, [("live", "#e07b39")]),
            "backfill_chart": _bars_svg(backfill, [("backfill", "var(--accent)")], height=100),
            "stored_chart": _lines_svg([("var(--accent)", [c[1] for c in stored] or [None])])}, bf


@app.route("/api-usage")
def api_usage():
    """The old address of the status page."""
    return redirect("/status" + (f"?{request.query_string.decode()}" if request.query_string else ""))


@app.route("/status")
def status_page():
    window = request.args.get("window", "24h")
    if window not in USAGE_WINDOWS:
        window = "24h"
    # Every open tab asks again each 30 seconds: they share one answer.
    page = _cached(("status", window), 20, lambda: _status_numbers(window), stale=True)
    return render_template_string(STATUS_PAGE, **page,
                                  refresh=request.args.get("refresh") != "off")


def _status_numbers(window):
    """Everything the status page shows for one window."""
    length, step, bucket_label = USAGE_WINDOWS[window]
    end = int(time.time() // step * step)
    starts = list(range(end - (length // step - 1) * step, end + step, step))
    # While the history is shorter than the window, the charts start where it
    # does instead of leaving most of their width empty (at least 12 bars).
    first = [line["t"] for line in monitor.read(starts[0])[:1]]
    api_table = db.query("SELECT to_regclass('api_requests') IS NOT NULL AS ok")[0]["ok"]
    if api_table:
        at = db.query("SELECT EXTRACT(EPOCH FROM min(at)) AS t FROM api_requests"
                      " WHERE at >= to_timestamp(%s)", (starts[0],))[0]["t"]
        first += [float(at)] if at is not None else []
    if first:
        starts = starts[-max(12, len([s for s in starts if s + step > min(first)])):]
    charts, bf = _monitor_charts(starts, step)
    scans = db.query("SELECT scan_id, started_at, finished_at, scored_at FROM kalshi_scans"
                     " ORDER BY scan_id DESC LIMIT 6")
    for s in scans:
        s["took"] = (f"{(s['finished_at'] - s['started_at']).total_seconds() / 60:.0f} min"
                     if s["finished_at"] else None)
    page = dict(windows=list(USAGE_WINDOWS), window=window,
                bucket_label=bucket_label, now=datetime.now(USAGE_TZ).strftime("%H:%M:%S"),
                ms=_ms, size=_size, when=_when, c=_collection(), d=_database(), p=_poly(),
                missing=False,
                m=charts, bf=bf, scans=scans, checks=_checks(),
                first_label=_when(datetime.fromtimestamp(starts[0], timezone.utc)))
    if not api_table:
        return dict(page, missing=True)

    since = {"length": length, "step": step}
    where = "r.at >= now() - make_interval(secs => %(length)s)"
    t = db.query(f"""
        SELECT count(*) AS n, count(*) FILTER (WHERE status >= 400) AS errors,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY ms) AS p50,
               percentile_cont(0.95) WITHIN GROUP (ORDER BY ms) AS p95,
               COALESCE(sum(bytes), 0) AS bytes, COALESCE(sum(row_count), 0) AS rows_sent
        FROM api_requests r WHERE {where}""", since)[0]
    per = db.query(f"""
        SELECT floor(EXTRACT(EPOCH FROM r.at) / %(step)s) * %(step)s AS b, k.name, r.user_agent,
               count(*) AS n, count(*) FILTER (WHERE r.status >= 400) AS e
        FROM api_requests r LEFT JOIN api_keys k USING (key_id)
        WHERE {where} GROUP BY 1, 2, 3""", since)
    totals = {}
    for r in per:
        who = _caller(r["name"], r["user_agent"])
        totals[who] = totals.get(who, 0) + r["n"]
    named = sorted(totals, key=totals.get, reverse=True)[:5]
    legend = list(zip(named, CALLER_COLOURS))
    if len(totals) > 5:
        legend.append(("others", CALLER_COLOURS[5]))
    buckets = {s: {} for s in starts}
    errors = {s: 0 for s in starts}
    for r in per:
        s = int(r["b"])
        if s not in buckets:
            continue
        who = _caller(r["name"], r["user_agent"])
        who = who if who in named else "others"
        buckets[s][who] = buckets[s].get(who, 0) + r["n"]
        errors[s] += r["e"]
    calls = {"chart": _bars_svg([buckets[s] for s in starts], legend,
                                marks=[errors[s] > 0 for s in starts]), "legend": legend}
    speed = {int(r["b"]): r for r in db.query(f"""
        SELECT floor(EXTRACT(EPOCH FROM r.at) / %(step)s) * %(step)s AS b,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY ms) AS p50,
               percentile_cont(0.95) WITHIN GROUP (ORDER BY ms) AS p95
        FROM api_requests r WHERE {where} GROUP BY 1""", since)}
    speed_chart = _lines_svg([("var(--accent)", [speed[s]["p50"] if s in speed else None for s in starts]),
                              ("#e07b39", [speed[s]["p95"] if s in speed else None for s in starts])],
                             unit=" ms")
    tickers = db.query(f"""
        SELECT tk AS t, count(*) AS n FROM api_requests r, unnest(r.tickers) AS tk
        WHERE {where} GROUP BY tk ORDER BY n DESC LIMIT 12""", since)
    most = max([r["n"] for r in tickers] or [1])
    tickers = [dict(r, pct=round(100 * r["n"] / most)) for r in tickers]
    jobs = [dict(j, pct=100 if j["status"] == "done" else
                 round(100 * j["requests_done"] / j["requests_total"]) if j["requests_total"] else 0)
            for j in db.query("SELECT * FROM api_jobs ORDER BY job_id DESC LIMIT 12")]
    callers = db.query(f"""
        SELECT COALESCE(k.name, '(no valid key)') AS name, r.user_agent, r.client_ip,
               count(*) AS n, count(*) FILTER (WHERE r.status >= 400) AS e, max(r.at) AS last
        FROM api_requests r LEFT JOIN api_keys k USING (key_id)
        WHERE {where} GROUP BY 1, 2, 3 ORDER BY n DESC LIMIT 20""", since)
    endpoints = db.query(f"""
        SELECT r.method, COALESCE(r.endpoint, r.path) AS ep, count(*) AS n,
               count(*) FILTER (WHERE r.status >= 400) AS e,
               percentile_cont(0.5) WITHIN GROUP (ORDER BY r.ms) AS p50,
               percentile_cont(0.95) WITHIN GROUP (ORDER BY r.ms) AS p95,
               COALESCE(sum(r.row_count), 0) AS rows_sent, COALESCE(sum(r.bytes), 0) AS bytes
        FROM api_requests r WHERE {where} GROUP BY 1, 2 ORDER BY n DESC LIMIT 25""", since)
    recent = db.query("""
        SELECT r.*, k.name FROM api_requests r LEFT JOIN api_keys k USING (key_id)
        ORDER BY r.at DESC LIMIT 50""")
    errs = db.query(f"""
        SELECT r.* FROM api_requests r WHERE {where} AND r.status >= 400
        ORDER BY r.at DESC LIMIT 20""", since)
    for r in recent + errs:
        r["query"] = _query(r["params"])
    return dict(page, t=t, calls=calls, speed_chart=speed_chart, tickers=tickers,
                jobs=jobs, callers=callers, endpoints=endpoints, recent=recent, errors=errs)


_cache = {}
_cache_lock = threading.Lock()


_working = {}               # key -> Event, while a thread works the value out
# Worked out by keep_fresh() in the background, never inside a page request
# once there is a value to show.
KEPT = (("stats",), ("manage summary",), ("plottable",))


def _cached(key, ttl, compute, stale=False):
    """compute(), remembered for `ttl` seconds.

    Only one thread works a value out at a time: a request that arrives while
    another is already at it gets the last value straight away (or, when
    there is none yet, waits for that one). So ten open tabs cost one query,
    not ten, and a slow number is never counted twice at once.

    With `stale`, a value past its time is still returned at once and worked
    out again in the background: the page never waits, the next view is new."""
    now = time.monotonic()
    with _cache_lock:
        hit = _cache.get(key)
        if hit and (now - hit[0] < ttl or key in KEPT):
            return hit[1]
        busy = _working.get(key)
        if busy is None:
            _working[key] = mine = threading.Event()
    if busy is not None:
        if hit:
            return hit[1]
        busy.wait(180)
        with _cache_lock:
            hit = _cache.get(key)
        return hit[1] if hit else compute()
    if stale and hit:
        threading.Thread(target=_work_out, args=(key, compute, mine), daemon=True).start()
        return hit[1]
    return _work_out(key, compute, mine)


def _work_out(key, compute, mine):
    try:
        value = compute()
        with _cache_lock:
            _cache[key] = (time.monotonic(), value)
        return value
    finally:
        with _cache_lock:
            _working.pop(key, None)
        mine.set()


def keep_status(stop):
    """The status page's numbers take seconds to work out: done here every
    two minutes, so the page opens at once with numbers at most that old and
    brings itself up to date behind the first view."""
    while not stop.is_set():
        try:
            _cached(("status", "24h"), 100, lambda: _status_numbers("24h"))
        except Exception as exc:
            print(f"status refresh failed: {type(exc).__name__}: {exc}", flush=True)
        stop.wait(120)


CACHE_FILE = paths.state("viewer_cache.pkl")


def _load_kept():
    """The slow numbers as the last run of the viewer left them, so the first
    pages after a start show those instead of counting for a minute or more."""
    try:
        with open(CACHE_FILE, "rb") as f:
            saved = pickle.load(f)
    except Exception:
        return
    with _cache_lock:
        for key in KEPT:
            if key in saved and key not in _cache:
                _cache[key] = (time.monotonic(), saved[key])


def _save_kept():
    with _cache_lock:
        saved = {key: _cache[key][1] for key in KEPT if key in _cache}
    try:
        tmp = CACHE_FILE.with_suffix(".tmp")
        with open(tmp, "wb") as f:
            pickle.dump(saved, f)
        os.replace(tmp, CACHE_FILE)
    except Exception as exc:
        print(f"could not keep the slow numbers: {type(exc).__name__}: {exc}", flush=True)


def keep_fresh(stop):
    """The slow numbers, worked out every 10 minutes in the background so no
    page waits for them: each market's candle count, the stats page, the
    manage page's totals and the visualise picker. Kept in a file too, for
    the next start."""
    _load_kept()
    numbers = ((("stats",), _stats_data), (("manage summary",), _manage_summary),
               (("plottable",), _plottable))
    while not stop.is_set():
        try:
            counts_ready()
            # Anything with no value at all first (the first start ever), so
            # pages have something to show; then the long count of candles
            # per market, and everything again from that.
            for round_ in ("missing", "all"):
                for key, compute in numbers:
                    if round_ == "missing" and key in _cache:
                        continue
                    value = compute()
                    with _cache_lock:
                        _cache[key] = (time.monotonic(), value)
                if round_ == "missing":
                    with connection() as conn:
                        with conn.cursor() as cur:
                            refresh_counts(cur)
            _save_kept()
        except Exception as exc:
            print(f"background refresh failed: {type(exc).__name__}: {exc}", flush=True)
        stop.wait(600)


LOG_PAGE = """
<!doctype html>
{{ THEME|safe }}
<title>log</title>
<style>
 .counts { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 14px; }
 .counts a { padding: 4px 11px; border-radius: 14px; font-size: 13px; text-decoration: none;
             color: var(--ink); background: var(--soft); }
 .counts a b { margin-left: 5px; color: var(--muted); font-weight: 600; }
 .counts a.on { background: var(--link); color: #fff; } .counts a.on b { color: #fff; }
 form.add { display: grid; grid-template-columns: 130px 1fr 150px; gap: 8px; }
 form.add input, form.add select, form.add textarea { padding: 6px 8px; font-size: 13px; width: 100%;
                                                      font-family: inherit; }
 form.add textarea { grid-column: 1 / -1; height: 110px; }
 form.add button { grid-column: 1 / -1; justify-self: start; padding: 6px 16px; font-size: 13px; }
 h2.day { font-size: 13px; color: var(--muted); font-weight: 600; margin: 22px 0 6px;
          padding-bottom: 4px; border-bottom: 1px solid var(--line2); }
 .entry { display: grid; grid-template-columns: 52px 76px 1fr auto; gap: 10px; padding: 7px 0;
          align-items: baseline; border-bottom: 1px solid var(--line2); }
 .entry .t { color: var(--faint); font-size: 12px; font-variant-numeric: tabular-nums; }
 .entry .title { font-weight: 600; }
 .entry .who { color: var(--faint); font-size: 12px; font-weight: normal; margin-left: 6px; }
 .entry .body { white-space: pre-wrap; color: var(--muted); font-size: 13px; margin-top: 3px; }
 .entry details summary { cursor: pointer; color: var(--faint); font-size: 12px; margin-top: 2px; }
 .entry code { font-size: 12px; color: var(--faint); }
 .kind { display: inline-block; font-size: 11px; font-weight: 700; padding: 1px 8px; border-radius: 8px;
         text-align: center; background: var(--soft); color: var(--muted); }
 .kind.design { background: var(--accent-soft); color: var(--accent); }
 .kind.code, .kind.commit { background: var(--ok-soft); color: var(--ok); }
 .kind.ops { background: var(--warn-soft); color: var(--warn); }
 .kind.incident { background: var(--bad-soft); color: var(--bad); }
 .entry form { margin: 0; }
 .entry form button { border: 0; background: none; color: var(--faint); cursor: pointer; font-size: 14px; }
 .entry form button:hover { color: var(--bad); }
 .msg { background: var(--ok-soft); border-left: 3px solid #4a4; padding: 6px 10px; margin-bottom: 10px;
        font-size: 13px; }
 @media (max-width: 700px) {
   form.add { grid-template-columns: 1fr; }
   .entry { grid-template-columns: 44px 1fr auto; }
   .entry .kind { grid-column: 2; justify-self: start; }
   .entry .what { grid-column: 2; }
 }
</style>
{{ topbar('log') }}
<main class="pm-main narrow">
<div class="pm-head"><h1>Log</h1>
  <span class="sub">what changed on the server and why &middot; {{ total }} entries{% if since %} since {{ since }}{% endif %}</span></div>
<p class="help">Written entries are added here (or by <code>python logbook.py add</code> on the server):
  design changes, operations, incidents and notes. Every change to the code is also listed
  automatically from the repository's history, marked &ldquo;commit&rdquo;. Pick a kind to see only that.</p>
{% if msg %}<div class="msg">{{ msg }}</div>{% endif %}
<div class="counts">
  <a href="/log" class="{{ '' if kind else 'on' }}">everything<b>{{ total }}</b></a>
  {% for k, n in counts %}<a href="/log?kind={{ k }}" class="{{ 'on' if k == kind else '' }}">{{ k }}<b>{{ n }}</b></a>{% endfor %}
</div>
<details class="fold" id="share"><summary>Share progress with someone who has no login</summary><div class="in">
  <p style="margin:0 0 8px">This link opens a read-only page with the headline numbers and the whole log, and
    nothing else: <a id="sharelink" href="{{ share }}">{{ share }}</a></p>
  <form method="post" action="/log/share" onsubmit="return confirm('Make a new link? The old one stops working.')">
    <button type="button" onclick="navigator.clipboard.writeText(document.getElementById('sharelink').href); this.textContent='copied'">copy the link</button>
    <button type="submit">make a new link</button>
  </form>
  <p class="help">Anyone who has the link can read that page without a password, so send it only to
    people who should see it. Making a new link ends the old one.</p>
  <script>var a = document.getElementById('sharelink'); a.textContent = a.href;</script>
</div></details>
<details class="fold" id="add"><summary>Add an entry</summary><div class="in">
  <form class="add" method="post" action="/log/add">
    <select name="kind">{% for k in kinds %}<option value="{{ k }}">{{ k }}</option>{% endfor %}</select>
    <input name="title" placeholder="what changed, in one line" required maxlength="200">
    <input name="author" placeholder="who" value="{{ author }}" maxlength="60">
    <textarea name="body" placeholder="why, and anything worth remembering (optional)"></textarea>
    <button type="submit">add to the log</button>
  </form>
</div></details>
{% for day, rows in days %}
  <h2 class="day">{{ day }}</h2>
  {% for e in rows %}
  <div class="entry">
    <span class="t">{{ e.time }}</span>
    <span class="kind {{ e.kind }}">{{ e.kind }}</span>
    <div class="what">
      <span class="title">{{ e.title }}</span>{% if e.author %}<span class="who">{{ e.author }}</span>{% endif %}
      {% if e.hash %}<code>{{ e.hash }}</code>{% endif %}
      {% if e.body and e.kind == 'commit' %}<details><summary>details</summary><div class="body">{{ e.body }}</div></details>
      {% elif e.body %}<div class="body">{{ e.body }}</div>{% endif %}
    </div>
    {% if e.entry_id %}<form method="post" action="/log/delete" onsubmit="return confirm('Remove this entry from the log?')">
      <input type="hidden" name="id" value="{{ e.entry_id }}"><button type="submit" title="remove">&times;</button></form>
    {% else %}<span></span>{% endif %}
  </div>
  {% endfor %}
{% else %}
  <p class="sub" style="color:var(--muted)">Nothing here yet.</p>
{% endfor %}
</main>
"""


def _log_rows(kind=None):
    """Written entries and commits together, newest first."""
    rows = [dict(e, hash=None) for e in logbook.entries()]
    rows += [{"entry_id": None, "at": c["at"], "kind": "commit", "title": c["title"],
              "body": c["body"], "author": c["author"], "hash": c["hash"]} for c in logbook.commits()]
    return sorted((e for e in rows if not kind or e["kind"] == kind),
                  key=lambda e: e["at"], reverse=True)


def _log_days(rows):
    """[(day, [rows with their time])] for rows newest first."""
    days = []
    for e in rows:
        local = e["at"].astimezone(USAGE_TZ)
        day = f"{local:%A %d %B %Y}"
        if not days or days[-1][0] != day:
            days.append((day, []))
        days[-1][1].append(dict(e, time=f"{local:%H:%M}"))
    return days


def _log_counts(rows):
    counts = {}
    for e in rows:
        counts[e["kind"]] = counts.get(e["kind"], 0) + 1
    return [(k, counts[k]) for k in logbook.KINDS + ("commit",) if k in counts]


@app.route("/log")
def log_page():
    """The logbook: written entries and the repository's commits, newest first."""
    kind = request.args.get("kind") or None
    everything = _log_rows()
    since = min((e["at"] for e in everything), default=None)
    return render_template_string(
        LOG_PAGE, days=_log_days([e for e in everything if not kind or e["kind"] == kind]),
        kind=kind, kinds=logbook.KINDS, total=len(everything), counts=_log_counts(everything),
        msg=request.args.get("msg"), share="/progress/" + share_token(),
        since=f"{since.astimezone(USAGE_TZ):%d %b %Y}" if since else None,
        author=request.authorization.username if request.authorization else "")


@app.route("/log/share", methods=["POST"])
def log_share_new():
    share_token(new=True)
    return redirect("/log?msg=" + quote("new share link made; the old one no longer works"))


PROGRESS_PAGE = """
<!doctype html>
{{ THEME|safe }}
<title>prediction_markets: progress</title>
<style>
 .tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 10px;
          margin-bottom: 22px; }
 .tile { border: 1px solid var(--line); border-radius: 6px; padding: 10px 14px; }
 .tile b { display: block; font-size: 22px; font-variant-numeric: tabular-nums; }
 .tile span { color: var(--muted); font-size: 12px; }
 h2.sec { font-size: 13px; text-transform: uppercase; letter-spacing: .04em; color: var(--muted);
          margin: 22px 0 8px; }
 h2.day { font-size: 13px; color: var(--muted); font-weight: 600; margin: 20px 0 6px;
          padding-bottom: 4px; border-bottom: 1px solid var(--line2); }
 .entry { display: grid; grid-template-columns: 52px 76px 1fr; gap: 10px; padding: 7px 0;
          align-items: baseline; border-bottom: 1px solid var(--line2); }
 .entry .t { color: var(--faint); font-size: 12px; }
 .entry .title { font-weight: 600; }
 .entry .who { color: var(--faint); font-size: 12px; font-weight: normal; margin-left: 6px; }
 .entry .body { white-space: pre-wrap; color: var(--muted); font-size: 13px; margin-top: 3px; }
 .entry details summary { cursor: pointer; color: var(--faint); font-size: 12px; margin-top: 2px; }
 .kind { display: inline-block; font-size: 11px; font-weight: 700; padding: 1px 8px; border-radius: 8px;
         text-align: center; background: var(--soft); color: var(--muted); }
 .kind.design { background: var(--accent-soft); color: var(--accent); }
 .kind.code, .kind.commit { background: var(--ok-soft); color: var(--ok); }
 .kind.ops { background: var(--warn-soft); color: var(--warn); }
 .kind.incident { background: var(--bad-soft); color: var(--bad); }
 .weeks { display: grid; grid-template-columns: 110px 1fr 70px; gap: 4px 10px; font-size: 13px;
          align-items: center; }
 .weeks .bar { background: var(--accent-soft); border-radius: 4px; height: 12px; overflow: hidden; }
 .weeks .bar i { display: block; height: 100%; background: var(--accent); }
 .weeks span:last-child { text-align: right; color: var(--muted); }
 @media (max-width: 700px) { .entry { grid-template-columns: 44px 1fr; } .entry .kind { justify-self: start; }
                             .entry .what { grid-column: 2; } }
</style>
<div class="pm-top"><span class="pm-brand">prediction_markets</span><span class="pm-nav"></span>
  <span class="pm-tools"><button type="button" onclick="pmTheme()" title="light or dark">&#9680;</button></span></div>
<main class="pm-main narrow">
<div class="pm-head"><h1>Progress</h1>
  <span class="sub">Kalshi and Polymarket market data, collected around the clock &middot; as of {{ now }}</span></div>
<div class="tiles">
  {% for label, value in numbers %}<div class="tile"><b>{{ value }}</b><span>{{ label }}</span></div>{% endfor %}
</div>
<h2 class="sec">Work per week</h2>
<div class="weeks">
  {% for w in weeks %}<span>{{ w.label }}</span><div class="bar"><i style="width:{{ w.pct }}%"></i></div><span>{{ w.n }} changes</span>{% endfor %}
</div>
<h2 class="sec">What was done</h2>
{% for day, rows in days %}
  <h2 class="day">{{ day }}</h2>
  {% for e in rows %}
  <div class="entry">
    <span class="t">{{ e.time }}</span>
    <span class="kind {{ e.kind }}">{{ 'code' if e.kind == 'commit' else e.kind }}</span>
    <div class="what"><span class="title">{{ e.title }}</span>{% if e.author and e.kind != 'commit' %}<span class="who">{{ e.author }}</span>{% endif %}
      {% if e.body and e.kind == 'commit' %}<details><summary>details</summary><div class="body">{{ e.body }}</div></details>
      {% elif e.body %}<div class="body">{{ e.body }}</div>{% endif %}
    </div>
  </div>
  {% endfor %}
{% endfor %}
</main>
"""


@app.route("/progress/<token>")
def progress(token):
    """The log for someone without the login: read-only, no way on to the rest
    of the viewer. Reached only with the secret in the address (share_token)."""
    if not hmac.compare_digest(token, share_token()):
        return Response("Not found.", 404)
    rows = _log_rows()
    counts = dict(table_list())
    numbers = [("Kalshi markets", _count(counts.get("kalshi_markets", 0))),
               ("Kalshi candles", _count(counts.get("kalshi_candles", 0))),
               ("Polymarket markets", _count(counts.get("poly_markets", 0))),
               ("Polymarket trades", _count(counts.get("poly_trades", 0))),
               ("changes logged", f"{len(rows):,}")]
    weeks = {}
    for e in rows:
        local = e["at"].astimezone(USAGE_TZ)
        monday = (local - timedelta(days=local.weekday())).date()
        weeks[monday] = weeks.get(monday, 0) + 1
    top = max(weeks.values(), default=1)
    return render_template_string(
        PROGRESS_PAGE, days=_log_days(rows), numbers=numbers,
        now=f"{datetime.now(USAGE_TZ):%d %b %Y, %H:%M}",
        weeks=[{"label": f"week of {d:%d %b}", "n": n, "pct": round(100 * n / top)}
               for d, n in sorted(weeks.items(), reverse=True)])


@app.route("/log/add", methods=["POST"])
def log_add():
    title = (request.form.get("title") or "").strip()
    if not title:
        return redirect("/log?msg=" + quote("an entry needs a title"))
    logbook.add(request.form.get("kind", "note"), title, request.form.get("body"),
                request.form.get("author"))
    return redirect("/log?msg=" + quote("added"))


@app.route("/log/delete", methods=["POST"])
def log_delete():
    try:
        logbook.delete(int(request.form.get("id", "")))
    except ValueError:
        pass
    return redirect("/log?msg=" + quote("removed"))


SCAN_PAGE = """<!doctype html>
{{ THEME|safe }}
<title>scanner</title>
<style>
 .strip { display: flex; flex-wrap: wrap; gap: 8px 18px; font-size: 13px; color: var(--muted); margin: 0 0 12px; }
 .strip b { color: var(--ink); }
 .warnbox { background: var(--warn-soft); color: var(--warn); border-radius: 6px; padding: 8px 12px; margin: 8px 0; font-size: 13px; }
 table.sc { border-collapse: collapse; width: 100%; font-size: 12.5px; }
 table.sc th { text-align: left; font-weight: 600; color: var(--muted); border-bottom: 1px solid var(--line); padding: 5px 6px; white-space: nowrap; }
 table.sc td { border-bottom: 1px solid var(--line2); padding: 6px; vertical-align: top; }
 table.sc td.n { text-align: right; white-space: nowrap; font-variant-numeric: tabular-nums; }
 .kind { display: inline-block; font-size: 10.5px; padding: 1px 6px; border-radius: 8px; background: var(--soft); color: var(--muted); white-space: nowrap; }
 .k-cross { background: var(--accent-soft); color: var(--accent); }
 .k-set_sell, .k-set_buy { background: var(--ok-soft); color: var(--ok); }
 .k-ladder { background: var(--warn-soft); color: var(--warn); }
 .legs div { margin: 1px 0; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; max-width: 560px; }
 .legs .side { font-weight: 700; }
 .legs a { text-decoration: none; }
 .pos { color: var(--ok); font-weight: 700; }
 .neg { color: var(--faint); }
 .note { font-size: 11px; color: var(--warn); }
 .venue { display: inline-block; width: 14px; height: 14px; line-height: 14px; text-align: center; border-radius: 2px;
          font-size: 9px; font-weight: 700; color: #fff; margin-right: 4px; vertical-align: 1px; }
 .v-k { background: var(--accent); } .v-p { background: #99542a; }
 .wrapt { overflow-x: auto; }
 .formulas h4 { margin: 10px 0 4px; font-size: 13px; }
 .formulas table { border-collapse: collapse; font-size: 12.5px; margin-bottom: 4px; }
 .formulas td, .formulas th { padding: 4px 10px 4px 0; vertical-align: top; text-align: left; border-bottom: 1px solid var(--line2); }
 .formulas th { color: var(--muted); font-weight: 600; }
 .formulas code { background: var(--soft); padding: 1px 5px; border-radius: 3px; white-space: nowrap; }
</style>
{{ topbar('scanner') }}
<main class="pm-main">
<div class="pm-head"><h1>Scanner</h1><span class="sub">prices that cannot all be right &mdash; read-only, nothing is traded</span></div>
<div class="strip">
  {% if state.round_at %}<span>prices checked <b>{{ state.round_ago }}</b> ago</span>{% else %}<span>the scanner has not run yet</span>{% endif %}
  <span><b>{{ '{:,}'.format(state.pairs or 0) }}</b> markets matched across the venues{% if state.pairs_ago %}, searched {{ state.pairs_ago }} ago{% endif %}</span>
  <span><b>{{ '{:,}'.format(state.sets_checked or 0) }}</b> outcome sets and <b>{{ '{:,}'.format(state.ladders_checked or 0) }}</b> ladders checked</span>
  <span>every 5 minutes</span>
</div>
{% for p in state.problems or [] %}<div class="warnbox">{{ p }}: the findings below are from the last check that could read it.</div>{% endfor %}
{% if not installed %}<div class="warnbox">The scanner is not running as a service yet. On the server:
  <code>sudo bash deploy/install-services.sh --force</code></div>{% endif %}
<details class="fold" id="formulas">
  <summary>Formulas <small>how every number on this page is worked out</small></summary>
  <div class="in formulas">
    <h4>Prices and fees</h4>
    <table>
      <tr><td>Cost of YES</td><td><code>ask</code> &mdash; the best offer to sell YES</td></tr>
      <tr><td>Cost of NO</td><td><code>1 &minus; bid</code> &mdash; buying NO is selling YES at the best bid</td></tr>
      <tr><td>Middle price</td><td><code>(bid + ask) / 2</code></td></tr>
      <tr><td>Kalshi fee</td><td><code>0.07 &times; p &times; (1 &minus; p)</code> per contract, p = price paid (estimate; Kalshi rounds up per order)</td></tr>
      <tr><td>Polymarket fee</td><td><code>r &times; (p &times; (1 &minus; p))<sup>e</sup></code>, r and e from the market's own fee schedule; 0 where fees are off (estimate)</td></tr>
    </table>
    <h4>Each kind of finding</h4>
    <table>
      <tr><th>kind</th><th>buy</th><th>cost</th><th>pays at least</th><th>edge = pays &minus; cost</th></tr>
      <tr><td><span class="kind k-cross">same question</span></td><td>YES on one venue, NO on the other</td>
          <td><code>ask<sub>K</sub> + (1 &minus; bid<sub>P</sub>)</code> or <code>(1 &minus; bid<sub>K</sub>) + ask<sub>P</sub></code></td><td>1</td>
          <td><code>bid<sub>P</sub> &minus; ask<sub>K</sub></code> or <code>bid<sub>K</sub> &minus; ask<sub>P</sub></code></td></tr>
      <tr><td><span class="kind k-cross">same question</span> <span class="kind">opposite</span></td><td>YES on both, or NO on both</td>
          <td><code>ask<sub>K</sub> + ask<sub>P</sub></code> or <code>(1 &minus; bid<sub>K</sub>) + (1 &minus; bid<sub>P</sub>)</code></td><td>1</td>
          <td><code>1 &minus; ask<sub>K</sub> &minus; ask<sub>P</sub></code> or <code>bid<sub>K</sub> + bid<sub>P</sub> &minus; 1</code></td></tr>
      <tr><td><span class="kind k-set_sell">adds to over 100%</span></td><td>NO on each of the n outcomes with a bid (only one can win)</td>
          <td><code>&Sigma;(1 &minus; bid<sub>i</sub>) = n &minus; &Sigma;bid<sub>i</sub></code></td><td><code>n &minus; 1</code></td>
          <td><code>&Sigma;bid<sub>i</sub> &minus; 1</code></td></tr>
      <tr><td><span class="kind k-set_buy">adds to under 100%</span></td><td>YES on every outcome</td>
          <td><code>&Sigma;ask<sub>i</sub></code></td><td>1 <i>only if one must happen</i></td><td><code>1 &minus; &Sigma;ask<sub>i</sub></code></td></tr>
      <tr><td><span class="kind k-ladder">ladder</span></td><td>A implies B (A less likely): YES on B, NO on A</td>
          <td><code>ask<sub>B</sub> + (1 &minus; bid<sub>A</sub>)</code></td><td>1</td><td><code>bid<sub>A</sub> &minus; ask<sub>B</sub></code></td></tr>
    </table>
    <h4>Then</h4>
    <table>
      <tr><td>After fees</td><td><code>edge &minus; &Sigma; fee of each purchase</code></td></tr>
      <tr><td>Per year</td><td><code>(after fees / cost) &times; 365 / days until it pays out</code> &mdash; the money is tied up until the
        last market settles, so compare this with what it would earn elsewhere (a 9&cent; edge paid in two years is under 5% a year)</td></tr>
      <tr><td>Size</td><td>the fewest contracts on offer at those prices among the purchases (Kalshi says; Polymarket's listing does not, so its purchases are left out)</td></tr>
      <tr><td>Gap between the venues</td><td><code>|mid<sub>K</sub> &minus; mid<sub>P</sub>|</code>, or <code>|mid<sub>K</sub> &minus; (1 &minus; mid<sub>P</sub>)|</code> for opposite questions; not locked in</td></tr>
    </table>
    <p class="neg">K = Kalshi, P = Polymarket. All per contract, at the best prices when last checked.</p>
  </div>
</details>
<div class="help">
  <p><b>What this finds.</b> Sets of trades that pay a known amount whatever happens, bought for less:</p>
  <p><span class="kind k-cross">same question</span> the same question on both venues, YES on one and NO on the
    other (or YES on both, for opposite questions). Pays $1.<br>
  <span class="kind k-set_sell">adds to over 100%</span> outcomes where only one can win, whose YES bids add to more than
    100%: buy NO on every one. Pays at least one less than the number bought.<br>
  <span class="kind k-set_buy">adds to under 100%</span> the YES asks add to less than 100%: buy YES on every one.
    Pays $1 <i>only if one of them must happen</i> &mdash; check the list is complete.<br>
  <span class="kind k-ladder">ladder</span> the same question at two levels or deadlines where one implies the other
    (&ldquo;above 70k&rdquo; implies &ldquo;above 65k&rdquo;; &ldquo;by March&rdquo; implies &ldquo;by June&rdquo;) priced
    the wrong way round: YES on the likelier, NO on the other. Pays at least $1.</p>
  <p><b>Numbers</b> are per contract, at the best price on offer when checked. <b>Size</b> is how many contracts are
    on offer at that price, where the venue says (Kalshi does; Polymarket's listing does not). <b>After fees</b>
    takes off an estimate of each venue's taker fee. Prices move in seconds; venues can settle the
    &ldquo;same&rdquo; question differently, so read both rules before trusting a cross-venue pair.</p>
</div>

<details class="fold" id="live" open>
  <summary>Profitable after fees <small>{{ live|length }}</small></summary>
  <div class="in">{% if live %}{{ table(live) }}{% else %}<span class="neg">nothing right now</span>{% endif %}</div>
</details>
<details class="fold" id="gross">
  <summary>Profitable only before fees <small>{{ gross|length }}</small></summary>
  <div class="in">{% if gross %}{{ table(gross) }}{% else %}<span class="neg">nothing right now</span>{% endif %}</div>
</details>
<details class="fold" id="lists">
  <summary>Adds to under 100% <small>{{ lists|length }} &middot; only real if the list of outcomes is complete, which it usually is not</small></summary>
  <div class="in"><p class="neg" style="margin-top:0">Buying YES on every outcome listed pays $1 only if one of them must
    happen. Venues often list only some candidates or bidders (&ldquo;which company buys Pinterest&rdquo;), and then
    nothing pays if another wins. Check the rules say one of these will happen before reading anything into these.</p>
    {% if lists %}{{ table(lists) }}{% else %}<span class="neg">nothing right now</span>{% endif %}</div>
</details>
<details class="fold" id="gaps">
  <summary>Biggest gaps between the venues <small>same question, middle prices apart; not locked in</small></summary>
  <div class="in wrapt">{% if state.gaps %}
    <table class="sc"><tr><th>Kalshi</th><th class="n">bid / ask</th><th>Polymarket</th><th class="n">bid / ask</th><th class="n">gap</th></tr>
    {% for g in state.gaps %}<tr>
      <td><a href="/table/kalshi_candles?ticker={{ g.kalshi|urlencode }}">{{ g.k_title[:70] }}</a></td>
      <td class="n">{{ c(g.k_bid) }} / {{ c(g.k_ask) }}</td>
      <td><a href="/table/poly_candles?ticker={{ g.poly|urlencode }}">{{ g.p_title[:70] }}</a>{% if g.relation == 'complement' %} <span class="kind">opposite</span>{% endif %}</td>
      <td class="n">{{ c(g.p_bid) }} / {{ c(g.p_ask) }}</td>
      <td class="n"><b>{{ '%.1f'|format(g.gap * 100) }}pt</b></td></tr>{% endfor %}
    </table>{% else %}<span class="neg">none yet</span>{% endif %}</div>
</details>
<details class="fold" id="ended">
  <summary>Gone in the last 24 hours <small>{{ ended|length }} &middot; how long each lasted</small></summary>
  <div class="in wrapt">{% if ended %}
    <table class="sc"><tr><th>kind</th><th>market</th><th class="n">best after fees</th><th class="n">lasted</th><th class="n">gone</th></tr>
    {% for f in ended %}<tr><td><span class="kind k-{{ f.kind }}">{{ KINDS[f.kind] }}</span></td><td>{{ (f.title or '')[:90] }}</td>
      <td class="n">{{ cents(f.best_edge_net) }}</td><td class="n">{{ f.lasted }}</td><td class="n">{{ f.gone }} ago</td></tr>{% endfor %}
    </table>{% else %}<span class="neg">nothing</span>{% endif %}</div>
</details>
</main>
"""
SCAN_TABLE = """<div class="wrapt"><table class="sc">
<tr><th>kind</th><th>what to buy</th><th class="n">cost</th><th class="n">pays</th><th class="n">edge</th>
<th class="n">after fees</th><th class="n" title="after fees, per year on the money tied up until it pays out">per year</th><th class="n">size</th><th class="n">pays out</th><th class="n">seen for</th></tr>
{% for f in rows %}<tr>
  <td><span class="kind k-{{ f.kind }}">{{ KINDS[f.kind] }}</span>{% if f.relation == 'complement' %}<br><span class="kind">opposite</span>{% endif %}</td>
  <td class="legs">{% for x in f.legs %}<div><span class="venue {{ 'v-k' if x.venue == 'kalshi' else 'v-p' }}">{{ 'K' if x.venue == 'kalshi' else 'P' }}</span><span class="side">{{ x.side|upper }}</span>
      @ {{ c(x.price) }} &middot; <a href="/table/{{ 'kalshi' if x.venue == 'kalshi' else 'poly' }}_candles?ticker={{ x.id|urlencode }}" title="{{ x.title }}">{{ (x.title or x.id)[:80] }}</a></div>{% endfor %}
      {% if f.note %}<div class="note">{{ f.note }}</div>{% endif %}</td>
  <td class="n">${{ '%.3f'|format(f.cost) }}</td><td class="n">${{ '%g'|format(f.payout) }}</td>
  <td class="n">{{ cents(f.edge) }}</td><td class="n {{ 'pos' if f.edge_net > 0 else 'neg' }}">{{ cents(f.edge_net) }}</td>
  <td class="n">{{ '%.1f%%'|format(f.yearly * 100) if f.yearly is not none else '&ndash;'|safe }}</td>
  <td class="n">{{ '{:,.0f}'.format(f.size) if f.size is not none else '&ndash;'|safe }}</td>
  <td class="n">{{ f.pays_out }}</td><td class="n">{{ f.seen }}</td></tr>{% endfor %}
</table></div>"""
SCAN_KINDS = {"cross": "same question", "set_sell": "adds to over 100%",
              "set_buy": "adds to under 100%", "ladder": "ladder"}


def _scan_state():
    try:
        return json.loads(paths.state("scan.json").read_text())
    except (OSError, ValueError):
        return {}


@app.route("/scan")
def scan_page():
    state = _scan_state()
    now = datetime.now(timezone.utc)

    def ago(iso):
        try:
            return _human_delta(now - datetime.fromisoformat(iso))
        except (TypeError, ValueError):
            return None
    state["round_ago"], state["pairs_ago"] = ago(state.get("round_at")), ago(state.get("pairs_at"))
    try:
        rows = db.query("SELECT * FROM scan_findings WHERE ended_at IS NULL"
                        " ORDER BY yearly DESC NULLS LAST, edge_net DESC LIMIT 500")
        ended = db.query("SELECT * FROM scan_findings WHERE ended_at > now() - interval '1 day'"
                         " ORDER BY ended_at DESC LIMIT 200")
    except Exception:
        rows, ended = [], []
    for f in rows:
        for k in ("cost", "payout", "edge", "edge_net", "size", "best_edge_net", "yearly"):
            f[k] = float(f[k]) if f[k] is not None else None
        f["seen"] = _human_delta(now - f["first_seen"])
        f["pays_out"] = f["closes_at"].strftime("%d %b %Y") if f["closes_at"] else "–"
    for f in ended:
        f["best_edge_net"] = float(f["best_edge_net"]) if f["best_edge_net"] is not None else None
        f["lasted"] = _human_delta(f["ended_at"] - f["first_seen"])
        f["gone"] = _human_delta(now - f["ended_at"])

    def c(v):
        return "–" if v is None else f"{v * 100:.1f}¢"

    def cents(v):
        return "–" if v is None else f"{v * 100:+.2f}¢"

    def table(found):
        return Markup(app.jinja_env.from_string(SCAN_TABLE).render(rows=found, c=c, cents=cents,
                                                                    KINDS=SCAN_KINDS))
    import check as daily
    return render_template_string(
        SCAN_PAGE, state=state, live=[f for f in rows if f["edge_net"] > 0 and f["kind"] != "set_buy"],
        gross=[f for f in rows if f["edge_net"] <= 0 and f["kind"] != "set_buy"],
        lists=[f for f in rows if f["kind"] == "set_buy"], ended=ended, table=table, c=c, cents=cents,
        KINDS=SCAN_KINDS, installed=daily.installed("scan"))


DOCS_PAGE = """
<!doctype html>
{{ THEME|safe }}
<title>docs</title>
<style> iframe { display: block; border: 0; width: 100%; height: calc(100vh - 48px); } </style>
{{ topbar('docs') }}
<iframe src="/docs/raw" title="how it all works"></iframe>
"""


@app.route("/docs")
def docs():
    """The architecture and API document under the same bar as every page."""
    return render_template_string(DOCS_PAGE)


@app.route("/docs/raw")
def docs_raw():
    """The document itself (docs/architecture.html), as it is."""
    return Response((paths.ROOT / "docs" / "architecture.html").read_text(encoding="utf-8"),
                    mimetype="text/html")


@app.route("/stats")
def stats():
    return render_template_string(STATS_PAGE, **_cached(("stats",), 900, _stats_data))


def _stats_data():
    def sectors(source):
        rows = db.query(f"SELECT e.category, count(*) n FROM {source}"
                        " GROUP BY 1 ORDER BY n DESC LIMIT 12")
        top = max([r["n"] for r in rows] or [1])
        return [dict(category=r["category"], n=r["n"],
                     pct=round(100 * r["n"] / top)) for r in rows]

    k = db.query("SELECT count(*) markets, count(DISTINCT e.series_ticker) series,"
                 " count(DISTINCT m.event_ticker) events"
                 " FROM kalshi_markets m JOIN kalshi_events e USING (event_ticker)")[0]
    # From the per-market counts (refreshed just before this runs): counting
    # every candle again took most of a minute.
    kc = db.query("SELECT COALESCE(sum(n), 0)::bigint candles, count(*) covered"
                  " FROM kalshi_candle_counts")[0]
    km = db.query("SELECT COALESCE(sum(GREATEST(0, EXTRACT(EPOCH FROM"
                  " (LEAST(close_time, now()) - open_time)) / 60)), 0)::bigint AS m"
                  " FROM kalshi_markets WHERE open_time IS NOT NULL"
                  " AND close_time IS NOT NULL")[0]["m"]

    p = db.query("SELECT count(*) markets, count(DISTINCT event_id) events"
                 " FROM poly_markets")[0]
    pc = db.query("SELECT COALESCE(sum(n), 0)::bigint candles, count(*) covered"
                  " FROM poly_candle_counts")[0]
    pm = db.query("SELECT COALESCE(sum(GREATEST(0, EXTRACT(EPOCH FROM"
                  " (LEAST(end_date, now()) - COALESCE((raw->>'startDate')::timestamptz,"
                  "  end_date - interval '30 days'))) / 60)), 0)::bigint AS m"
                  " FROM poly_markets WHERE end_date IS NOT NULL")[0]["m"]

    # Kalshi only returns a candle when the market traded or was quoted, so its
    # ceiling is discounted by roughly what the downloaded sample fills in.
    fill = 0.15
    return dict(
        k=dict(k, **kc, minutes=km, fill=fill, estimate=int(km * fill),
               sectors=sectors("kalshi_markets m JOIN kalshi_events e USING (event_ticker)")),
        p=dict(p, **pc, minutes=pm, estimate=pm,
               sectors=sectors("poly_markets m LEFT JOIN poly_events e USING (event_id)")))


@app.route("/")
def index():
    counts = dict(table_list())
    for name in ("kalshi_markets", "kalshi_series", "kalshi_events", "kalshi_candles", "poly_markets",
                 "poly_events", "poly_candles"):
        counts.setdefault(name, 0)
    now, latest = _cached(("home",), 20, _home)
    return render_template_string(HOME_PAGE, counts=counts, now=now, latest=latest)


def _home():
    """The overview's tiles (each venue, the daily check, the database) and
    the newest lines of the log. Only quick reads: Redis and one-row queries."""
    c = _collection()
    live = c["live"]
    k_partly = c["down"] and live and live["behind"] < 900
    tiles = [{"label": "Kalshi", "href": "/status#klive",
              "value": "partly down" if k_partly else "down" if c["down"] else "collecting" if live else "no reading",
              "note": f"live candles {live['behind']:,} s behind" if live else "live.py has not reported",
              "level": ("warn" if k_partly else "bad" if c["down"] or not live
                        else "good" if live["behind"] < 240 else "warn" if live["behind"] < 900 else "bad")}]
    behind = p_down = None
    try:
        feed = db.query("SELECT EXTRACT(EPOCH FROM now() - covered_to) AS s FROM poly_feed")
        behind = round(float(feed[0]["s"])) if feed else None
        p_down = ratelimit.client().get(f"{settings.REDIS_PREFIX}down:data-api.polymarket.com")
    except Exception:
        pass
    p_partly = p_down and behind is not None and behind < 600
    tiles.append({"label": "Polymarket", "href": "/status#poly",
                  "value": ("partly down" if p_partly else "down" if p_down
                            else "collecting" if behind is not None else "no reading"),
                  "note": f"trade feed {behind:,} s behind" if behind is not None else "trades.py has not reported",
                  "level": ("warn" if p_partly else "bad" if p_down or behind is None
                            else "good" if behind < 600 else "warn" if behind < 1800 else "bad")})
    checks = _checks()
    if checks:
        fails = sum(1 for r in checks if r["status"] == "fail")
        warns = sum(1 for r in checks if r["status"] == "warn")
        tiles.append({"label": "Daily check", "href": "/status#check",
                      "value": (f"{fails} failed" if fails else f"{warns} to look at" if warns
                                else f"all {len(checks)} ok"),
                      "note": f"last run {_when(checks[0]['run_at'])}",
                      "level": "bad" if fails else "warn" if warns else "good"})
    try:
        size = db.query("SELECT pg_size_pretty(pg_database_size(current_database())) AS s")[0]["s"]
        tiles.append({"label": "Database", "href": "/status#database", "value": size,
                      "note": "on disk", "level": ""})
    except Exception:
        pass
    try:
        rows = _log_rows()[:6]
    except Exception:
        rows = []
    latest = [{"day": f"{e['at'].astimezone(USAGE_TZ):%d %b}", "kind": e["kind"], "title": e["title"]}
              for e in rows]
    return tiles, latest


# Columns you can slice a table by. First entry is the default.
DIMENSIONS = {
    "kalshi_markets": ["category", "strike_type", "status", "result", "series_ticker"],
    "poly_markets": ["category", "strike_type", "closed", "event_slug"],
    "kalshi_candles": ["category", "strike_type", "status"],
    "poly_candles": ["category", "strike_type"],
    "kalshi_series": ["category", "frequency"],
    "kalshi_events": ["category", "series_ticker"],
    "poly_events": ["category"],
}


# Finer labels than the category: Kalshi's series tags ('Tennis'), Polymarket's
# event tags ('tennis'). Searched on the category panel, matched without case.
TAG_TABLES = {"kalshi_markets", "kalshi_candles", "kalshi_events", "kalshi_series",
              "poly_markets", "poly_candles", "poly_events"}


def tag_filter(name):
    """A query for the keys of table `name` carrying the tag given as its one parameter."""
    has = "EXISTS (SELECT 1 FROM unnest({}.tags) t WHERE lower(t) = lower(%s))"
    if name in ("kalshi_markets", "kalshi_candles"):
        return ("SELECT m.ticker FROM kalshi_markets m JOIN kalshi_events e USING (event_ticker)"
                " JOIN kalshi_series s USING (series_ticker) WHERE " + has.format("s"))
    if name == "kalshi_events":
        return ("SELECT e.event_ticker FROM kalshi_events e JOIN kalshi_series s USING (series_ticker)"
                " WHERE " + has.format("s"))
    if name == "kalshi_series":
        return "SELECT s.series_ticker FROM kalshi_series s WHERE " + has.format("s")
    if name in ("poly_markets", "poly_candles"):
        return ("SELECT m.condition_id FROM poly_markets m JOIN poly_events e USING (event_id)"
                " WHERE " + has.format("e"))
    return "SELECT e.event_id FROM poly_events e WHERE " + has.format("e")


def _tag_counts(venue):
    """[(tag, markets carrying it)] for one venue, one spelling per tag."""
    if venue == "kalshi":
        sql = """SELECT max(t) AS tag, count(*) AS n FROM kalshi_markets m
                 JOIN kalshi_events e USING (event_ticker) JOIN kalshi_series s USING (series_ticker),
                 unnest(s.tags) t GROUP BY lower(t)"""
    else:
        sql = """SELECT max(t) AS tag, count(*) AS n FROM poly_markets m
                 JOIN poly_events e USING (event_id), unnest(e.tags) t GROUP BY lower(t)"""
    return [(r["tag"], r["n"]) for r in db.query(sql)]


@app.route("/tags")
def tags_search():
    """Subcategories matching ?q= for the venue of ?table=, as JSON, busiest first
    (those starting with the words before those only containing them)."""
    name = request.args.get("table", "")
    if name not in TAG_TABLES:
        return jsonify([])
    venue = "poly" if name.startswith("poly") else "kalshi"
    q = (request.args.get("q") or "").strip().lower()
    rows = _cached(("tags", venue), 600, lambda: _tag_counts(venue), stale=True)
    hits = [r for r in rows if q in r[0].lower()] if q else list(rows)
    hits.sort(key=lambda r: (not r[0].lower().startswith(q), -r[1]))
    return jsonify([{"tag": t, "n": n} for t, n in hits[:30]])


def build_panels(name, value, ticker, dim="", limit=200):
    """Left panel: pick a dimension, then a value, then a single market."""
    dims = DIMENSIONS.get(name, [])
    if not dims:
        return []
    tag = value if dim == "tag" and name in TAG_TABLES else None
    if tag:
        dim, value = "category", None
    dim = dim if dim in dims else dims[0]

    # Candle tables hold only ids and numbers, so they slice on their
    # market's (or its event's) columns; counts are of markets.
    source, col, _ = dim_source(name, dim)
    base = f"/table/{name}?dim={dim}"

    rows = _cached(("panel", source, col), 300, lambda: db.query(
        f"SELECT {col}::text AS v, count(*) n FROM {source}"
        f" WHERE {col} IS NOT NULL GROUP BY 1 ORDER BY 2 DESC LIMIT 300"))
    panels = [dict(title=dim.replace("_", " "), dims=dims, dim=dim, table=name,
                   options=[(r["v"], f"{r['n']:,}") for r in rows],
                   selected=value, url=f"{base}&asset=", all_url=base,
                   tags_ok=dim == "category" and name in TAG_TABLES, tag=tag)]
    if not value or name in ("kalshi_series", "poly_events"):
        return panels

    # Second level: the markets carrying that value, busiest first.
    return panels


# Markets the title-matching panel re-ranks in the browser: the nearest by the
# default weights, enough that other weights still find their own nearest.
MATCH_POOL = 300
MATCH_FIELDS = ("ticker", "venue", "title", "entity", "relation", "when",
                "text", "days", "opposite", "name")


@app.route("/nearby")
def nearby_feed():
    """Nearby-market list for the current settings.

    Exists so changing a tolerance does not reload the page -- on a market with
    100k candles that meant re-running the whole candle query to redraw a side
    panel.
    """
    name = request.args.get("table", "kalshi_candles")
    ident = request.args.get("ticker", "")
    try:
        data = closing_near(name, ident,
                            hours=float(request.args.get("near", 1)),
                            same_category=request.args.get("cat", "1") != "0",
                            by=request.args.get("by", "time"),
                            points=float(request.args.get("pts", 5)))
    except ValueError:
        data = None
    if not data:
        return jsonify({"rows": [], "kalshi_n": 0, "poly_n": 0})
    return jsonify({
        "rows": data["rows"], "kalshi_n": data["kalshi_n"], "poly_n": data["poly_n"],
        "by": data["by"], "hours": data["hours"],
        "points": data["points"], "when": data["when"],
        "category": data["category"] if data["same_category"] else None,
        "anchor_last": data["anchor_last"],
    })


SERIES_ROWS = 1500         # markets sent to the series panel: the nearest in expiry


@app.route("/series")
def series_feed():
    """The other markets in this market's Kalshi series, or its Polymarket
    event, with each one's price and expiry: the panel filters them itself."""
    name = request.args.get("table", "kalshi_candles")
    ident = request.args.get("ticker", "")

    def ms(t):
        return int(t.timestamp() * 1000) if t else None
    if name in POLY:
        a = db.query("""SELECT p.condition_id AS id, p.event_id, e.title AS label,
                               COALESCE((p.stated_date::timestamp AT TIME ZONE 'Asia/Kolkata'), p.end_date) AS close,
                               (SELECT lp.close FROM poly_last_price lp WHERE lp.condition_id = p.condition_id) AS last
                        FROM poly_markets p LEFT JOIN poly_events e USING (event_id)
                        WHERE p.condition_id = %s""", (ident,))
        if not a or not a[0]["event_id"]:
            return jsonify({"error": "this market has no event", "rows": []})
        a = a[0]
        total = db.query("SELECT count(*) AS n FROM poly_markets WHERE event_id = %s", (a["event_id"],))[0]["n"]
        rows = db.query(f"""
            SELECT p.condition_id AS id, p.question AS title, p.raw->>'groupItemTitle' AS sub,
                   NULL AS event_title, COALESCE((p.stated_date::timestamp AT TIME ZONE 'Asia/Kolkata'), p.end_date) AS close,
                   p.volume, NOT COALESCE(p.closed, false) AS open,
                   COALESCE((SELECT lp.close FROM poly_last_price lp WHERE lp.condition_id = p.condition_id), NULLIF(p.raw->>'lastTradePrice', '')::numeric) AS last
            FROM poly_markets p WHERE p.event_id = %s
            ORDER BY abs(EXTRACT(EPOCH FROM COALESCE((p.stated_date::timestamp AT TIME ZONE 'Asia/Kolkata'), p.end_date) - %s)) NULLS LAST
            LIMIT {SERIES_ROWS}""", (a["event_id"], a["close"]))
        kind, label, page = "event", a["label"] or a["event_id"], "/table/poly_candles?ticker="
    else:
        a = db.query(f"""SELECT m.ticker AS id, e.series_ticker, COALESCE(s.title, e.series_ticker) AS label,
                                m.close_time AS close, {LAST_PRICE} AS last
                         FROM kalshi_markets m JOIN kalshi_events e USING (event_ticker)
                         LEFT JOIN kalshi_series s USING (series_ticker)
                         LEFT JOIN kalshi_tracking t USING (ticker) {NEWEST_CANDLE}
                         WHERE m.ticker = %s""", (ident,))
        if not a:
            return jsonify({"error": "no such market", "rows": []})
        a = a[0]
        total = db.query("SELECT count(*) AS n FROM kalshi_markets m JOIN kalshi_events e USING (event_ticker)"
                         " WHERE e.series_ticker = %s", (a["series_ticker"],))[0]["n"]
        rows = db.query(f"""
            SELECT x.id, x.title, x.sub, x.event_title, x.close, x.volume, x.open,
                   {LAST_PRICE.replace("m.raw->>'last_price_dollars'", "x.listed")} AS last
            FROM (SELECT m.ticker AS id, m.title, m.raw->>'yes_sub_title' AS sub, e.title AS event_title,
                         m.close_time AS close, m.volume, m.close_time > now() AS open,
                         m.raw->>'last_price_dollars' AS listed
                  FROM kalshi_markets m JOIN kalshi_events e USING (event_ticker)
                  WHERE e.series_ticker = %s
                  ORDER BY abs(EXTRACT(EPOCH FROM m.close_time - %s)) NULLS LAST
                  LIMIT {SERIES_ROWS}) x
            LEFT JOIN kalshi_tracking t ON t.ticker = x.id
            LEFT JOIN LATERAL (SELECT c.ts, c.close FROM kalshi_candles c
                               WHERE c.ticker = x.id ORDER BY c.ts DESC LIMIT 1) lc ON true""",
                        (a["series_ticker"], a["close"]))
        kind, label, page = "series", f"{a['label']} ({a['series_ticker']})", "/table/kalshi_candles?ticker="
    out = []
    for r in rows:
        sub = (r["sub"] or "").strip()
        if sub.lower() in ("yes", "no") or sub.lower() in (r["title"] or "").lower():
            sub = ""
        out.append({"id": r["id"], "title": r["title"] or r["id"], "sub": sub,
                    "event_title": r["event_title"], "close": ms(r["close"]),
                    "volume": float(r["volume"] or 0), "open": bool(r["open"]),
                    "last": float(r["last"]) if r["last"] is not None else None,
                    "href": page + quote(r["id"])})
    return jsonify({"kind": kind, "label": label, "id": a["id"], "close": ms(a["close"]),
                    "last": float(a["last"]) if a["last"] is not None else None,
                    "rows": out, "total": total, "capped": total > len(out)})


@app.route("/matching")
def matching_feed():
    """The title-matching panel's markets: the API's similar search (vectors,
    then the fields), with every part of the distance, so the panel re-ranks
    them itself as its weight sliders move."""
    from api import similar as S
    from api.common import ApiError
    name = request.args.get("table", "kalshi_candles")
    ident = request.args.get("ticker", "")
    home = "poly" if name in POLY else "kalshi"
    venue = {"all": "all", "same": home,
             "other": "kalshi" if home == "poly" else "poly"}.get(request.args.get("venue"), "all")
    status = request.args.get("status") if request.args.get("status") in ("open", "all") else "open"

    def number(key, default, top):
        try:
            v = float(request.args.get(key, default))
        except ValueError:
            return default
        return min(max(v, 0.0), top) if math.isfinite(v) else default
    # The pool is the best MATCH_POOL by the panel's weights at the time,
    # inside its wording limit; the weights then re-rank it in the browser.
    max_cosine = number("max_cosine", 0.3, 2.0)
    weights = {k: number("w_" + k, v, 10.0) for k, v in S.WEIGHTS.items()}
    try:
        with db.cursor() as cur:
            rows, me = S.similar(cur, ident, MATCH_POOL, venue, status, max_cosine, weights=weights)
    except ApiError as exc:
        return jsonify({"rows": [], "error": exc.message})
    # Only what the panel shows or weighs.
    return jsonify({"rows": [{
        **{k: r[k] for k in MATCH_FIELDS}, "level_cost": S._level_cost(me, r["level"]),
        "href": ("/table/poly_candles?ticker=" if r["venue"] == "poly"
                 else "/table/kalshi_candles?ticker=") + r["ticker"]} for r in rows],
        "pool": MATCH_POOL})


# A market's price is its last trade, worked out when asked: the newest
# candle if it is at least as new as the listing discovery last read, else the
# last price in that listing (Kalshi's own, up to one scan old). `lc` is the
# newest candle, `t` the market's tracking row.
LAST_PRICE = """CASE WHEN lc.ts IS NOT NULL AND (t.volume_measured_at IS NULL
                         OR lc.ts >= t.volume_measured_at - interval '1 minute')
                    THEN lc.close
                    ELSE COALESCE(NULLIF(m.raw->>'last_price_dollars', '')::numeric, lc.close)
               END"""
NEWEST_CANDLE = """LEFT JOIN LATERAL (SELECT c.ts, c.close FROM kalshi_candles c
                                    WHERE c.ticker = m.ticker
                                    ORDER BY c.ts DESC LIMIT 1) lc ON true"""


def closing_near(name, ident, hours=1, same_category=True, by="time",
                 points=5.0, limit=40):
    """Markets near this one, by whichever measure you pick.

    by = time    resolve within `hours` of each other
         price   currently trade within `points` percentage points -- among
                 markets still open, since a closed market's price is final
    Combine with ",", e.g. "price,time". Restricted to the anchor's category
    by default -- a coincidence in an unrelated sector is not a comparison.
    """
    if name in POLY:
        anchor = db.query(
            "SELECT COALESCE((p.stated_date::timestamp AT TIME ZONE 'Asia/Kolkata'), p.end_date) AS t,"
            " p.question AS title, e.category,"
            " (SELECT lp.close FROM poly_last_price lp WHERE lp.condition_id = p.condition_id) AS last"
            " FROM poly_markets p LEFT JOIN poly_events e USING (event_id)"
            " WHERE p.condition_id = %s", (ident,))
    else:
        anchor = db.query(f"""
            SELECT m.close_time AS t, m.title, e.category, {LAST_PRICE} AS last
            FROM kalshi_markets m JOIN kalshi_events e USING (event_ticker)
            LEFT JOIN kalshi_tracking t USING (ticker)
            {NEWEST_CANDLE}
            WHERE m.ticker = %s""", (ident,))
    if not anchor:
        return None

    a = anchor[0]
    # "+" in a query string decodes to a space, so the separator is a comma;
    # accept either so old links keep working. Strike is no longer offered.
    wants = {w for w in by.replace("+", ",").replace(" ", ",").split(",")
             if w in ("time", "price")} or {"time"}
    by = ",".join(sorted(wants, key=lambda w: w != "price"))
    category = a["category"] if same_category else None

    # Narrow in SQL where a cheap index exists; the rest is filtered below.
    where_k, args_k = ["true"], []
    where_p, args_p = ["true"], []
    if category:
        where_k.append("e.category = %s")
        where_p.append("e.category = %s")
        args_k.append(category)
        args_p.append(category)
    if "time" in wants and a["t"]:
        span = timedelta(hours=hours)
        where_k.append("m.close_time BETWEEN %s AND %s")
        # Same expression as poly_markets_close_idx. stated_date is a DATE and
        # DATE -> timestamptz depends on the session zone, which Postgres will
        # not index; naming the zone (the one db.py sets) makes it indexable.
        where_p.append("COALESCE((p.stated_date::timestamp AT TIME ZONE 'Asia/Kolkata'), p.end_date) BETWEEN %s AND %s")
        args_k += [a["t"] - span, a["t"] + span]
        args_p += [a["t"] - span, a["t"] + span]
    if "price" in wants:
        if a["last"] is None:
            return dict(_near_result(a, same_category, by, hours, points), rows=[])
        # The listing's price narrows the field, with room for it to be one
        # scan behind; the exact test is below, on the newer price where
        # there is one. A market with no listing price goes on to that test.
        where_k += ["m.close_time > now()",
                    "(NULLIF(m.raw->>'last_price_dollars', '') IS NULL"
                    " OR abs((m.raw->>'last_price_dollars')::numeric - %s) <= %s)"]
        args_k += [a["last"], (points + 10) / 100]
        where_p.append("NOT COALESCE(p.closed, false)")

    pool = 600
    kalshi = db.query(f"""
        SELECT x.id, x.title, x.category, x.close, x.volume, 'Kalshi' AS venue,
               {LAST_PRICE.replace("m.raw->>'last_price_dollars'", "x.listed")} AS last
        FROM (SELECT m.ticker AS id, COALESCE(m.raw->>'yes_sub_title', m.title) AS title,
                     e.category, m.close_time AS close, m.volume,
                     m.raw->>'last_price_dollars' AS listed
              FROM kalshi_markets m JOIN kalshi_events e USING (event_ticker)
              WHERE {' AND '.join(where_k)}
              ORDER BY m.volume DESC NULLS LAST LIMIT {pool}) x
        LEFT JOIN kalshi_tracking t ON t.ticker = x.id
        LEFT JOIN LATERAL (SELECT c.ts, c.close FROM kalshi_candles c
                           WHERE c.ticker = x.id ORDER BY c.ts DESC LIMIT 1) lc ON true""",
        tuple(args_k))

    poly = db.query(f"""
        SELECT p.condition_id AS id, p.question AS title, e.category,
               COALESCE((p.stated_date::timestamp AT TIME ZONE 'Asia/Kolkata'), p.end_date) AS close,
               p.volume, 'Polymarket' AS venue,
               (SELECT lp.close FROM poly_last_price lp WHERE lp.condition_id = p.condition_id) AS last
        FROM poly_markets p LEFT JOIN poly_events e USING (event_id)
        WHERE {' AND '.join(where_p)}
        ORDER BY p.volume DESC NULLS LAST LIMIT {pool}""", tuple(args_p))

    rows = []
    for r in list(kalshi) + list(poly):
        if r["id"] == ident:
            continue
        gap = abs((r["close"] - a["t"]).total_seconds()) if (r["close"] and a["t"]) else None
        if "price" in wants:
            if r["last"] is None:
                continue
            if abs(float(r["last"]) - float(a["last"])) * 100 > points:
                continue
        href = ("/table/poly_candles?ticker=" if r["venue"] == "Polymarket"
                else "/table/kalshi_candles?ticker=") + r["id"]
        rows.append(dict(r, close=str(r["close"])[:16], href=href, gap=gap or 0,
                         last=float(r["last"]) if r["last"] is not None else None))

    # Sort by whichever measure was asked for.
    if "price" in wants:
        rows.sort(key=lambda r: (abs(r["last"] - float(a["last"])), -(float(r["volume"] or 0))))
    else:
        rows.sort(key=lambda r: (r["gap"], -(float(r["volume"] or 0))))
    return dict(_near_result(a, same_category, by, hours, points), rows=rows[:limit],
                kalshi_n=sum(1 for r in rows if r["venue"] == "Kalshi"),
                poly_n=sum(1 for r in rows if r["venue"] == "Polymarket"))


def _near_result(a, same_category, by, hours, points):
    return {"anchor": a["title"], "category": a["category"],
            "same_category": same_category, "by": by, "hours": hours, "points": points,
            "anchor_last": float(a["last"]) if a["last"] is not None else None,
            "when": str(a["t"])[:16], "rows": [], "kalshi_n": 0, "poly_n": 0}


def fetch_candles(name, ident):
    """Download one market's history now and store it: Kalshi's candles, or
    Polymarket's trades (aggregate.py makes their candles). Returns (how many
    were new, a problem or None).

    Runs from the market's own start to its close, or now if it is still open.
    """
    now = int(datetime.now(timezone.utc).timestamp())

    if name in POLY:
        # Its whole trade list, as backfill and the API read it; aggregate.py
        # makes the candles from the trades.
        if not db.query("SELECT 1 FROM poly_tracking WHERE condition_id = %s", (ident,)):
            return 0, "market not tracked yet: discovery adds it on its next pass"
        # From where its stored trades end (its whole history the first time).
        got = poly.fetch_market(ident)
        if got is None:
            return 0, "Polymarket did not answer; try again"
        if got:
            # Make its candles now rather than wait for aggregate.py's next round.
            try:
                aggregate.drain(threading.Event())
            except Exception:
                pass
        return got, None if got else "no new trades: everything listed is already stored"

    # The same trades-only fetch live.py and backfill.py use, which also moves
    # the market's bookkeeping forward.
    found = db.query("SELECT open_time, close_time FROM kalshi_markets"
                     " WHERE ticker = %s", (ident,))
    if not found:
        return 0, "market not found"
    row = found[0]
    lo = int(row["open_time"].timestamp()) if row["open_time"] else now - 30 * 86400
    lo = max(lo, now - settings.BACKFILL_DAYS * 86400)
    hi = (min(int(row["close_time"].timestamp()) + 120, now)
          if row["close_time"] else now)
    hi = candle_fetch.minute(hi - settings.SETTLE_SECONDS)
    # Only what is missing: if the stored stretch already starts at the
    # beginning, carry on from where it ends (a couple of minutes back).
    have = db.query("SELECT EXTRACT(EPOCH FROM candles_fetched_from) AS f,"
                    " EXTRACT(EPOCH FROM candles_fetched_to) AS t FROM kalshi_tracking"
                    " WHERE ticker = %s", (ident,))
    if have and have[0]["f"] is not None and float(have[0]["f"]) <= lo + 60 < float(have[0]["t"]):
        lo = max(lo, candle_fetch.minute(int(float(have[0]["t"]))) - 120)
    if hi <= lo:
        return 0, "market has no elapsed time yet"
    total = 0
    for planned in candle_fetch.plan([(ident, candle_fetch.minute(lo), hi)]):
        n = candle_fetch.run(planned)
        if n is None:
            return total, "Kalshi did not answer; try again"
        total += n
    return total, None if total else "no trades in this market's history"


# Downloads run on a worker thread so the request returns immediately; the
# page polls this registry instead of holding the connection open.
JOBS = {}
JOBS_LOCK = threading.Lock()


def _run_fetch(job_id, name, ident):
    started = time.monotonic()
    try:
        count, problem = fetch_candles(name, ident)
        elapsed = time.monotonic() - started
        state = (("error", problem) if problem else
                 ("done", f"downloaded {count:,} {'trades' if name in POLY else 'candles'}"
                          f" in {elapsed:.0f}s"))
    except Exception as exc:
        state = ("error", f"{type(exc).__name__}: {exc}")
    with JOBS_LOCK:
        JOBS[job_id] = {"state": state[0], "message": state[1], "at": time.time()}


def start_fetch(name, ident):
    """Start downloading this market unless that is already happening."""
    job_id = f"{name}:{ident}"
    with JOBS_LOCK:
        if JOBS.get(job_id, {}).get("state") == "running":
            return
        JOBS[job_id] = {"state": "running", "message": "downloading...", "at": time.time()}
    threading.Thread(target=_run_fetch, args=(job_id, name, ident), daemon=True).start()


REFRESH_SECONDS = 120         # an open market is downloaded again at most this often


def market_venue(ident):
    """("kalshi_candles" | "poly_candles", still open?) for a market, or (None, None)."""
    r = db.query("""SELECT 'kalshi_candles' AS t, (close_time IS NULL OR close_time > now()) AS open
                    FROM kalshi_markets WHERE ticker = %s
                    UNION ALL
                    SELECT 'poly_candles', NOT COALESCE(closed, false) AND (end_date IS NULL OR end_date > now())
                    FROM poly_markets WHERE condition_id = %s LIMIT 1""", (ident, ident))
    return (r[0]["t"], bool(r[0]["open"])) if r else (None, None)


def auto_fetch(ident, have):
    """Candles on demand: when a chart or market page opens a market, download
    what it is missing -- everything if nothing is stored, else (if it is
    still open) what is new since. Returns the job's state for this market:
    "running", "done" (just finished) or None."""
    if settings.ALWAYS_COLLECT or not ident:
        return None
    name, is_open = market_venue(ident)
    if not name:
        return None
    job_id = f"{name}:{ident}"
    with JOBS_LOCK:
        job = dict(JOBS.get(job_id) or {})
    if job.get("state") == "running":
        return "running"
    recent = time.time() - job.get("at", 0) < REFRESH_SECONDS
    if not recent and (not have or is_open):
        start_fetch(name, ident)
        return "running"
    return job.get("state") if recent else None


@app.route("/job")
def job_state():
    """Progress for one download, polled by the page."""
    key = f"{request.args.get('table','')}:{request.args.get('ticker','')}"
    with JOBS_LOCK:
        job = JOBS.get(key)
    return jsonify(job or {"state": "idle", "message": ""})


@app.route("/fetch")
def fetch():
    name = request.args.get("table", "kalshi_candles")
    ident = request.args.get("ticker", "")
    job_id = f"{name}:{ident}"

    start_fetch(name, ident)

    return redirect(f"/table/{name}?dim={request.args.get('dim', '')}"
                    f"&asset={request.args.get('asset', '')}&ticker={ident}&job=1")


def _human_delta(delta):
    """Rough "94 days" / "6 hours" -- enough to see at a glance that it is open."""
    seconds = int(delta.total_seconds())
    if seconds < 3600:
        return f"{max(seconds // 60, 1)} min"
    if seconds < 86400:
        return f"{seconds // 3600} hours"
    return f"{seconds // 86400} days"


def _table_query(name, asset, ticker, dim, q):
    """WHERE clause and params for a table view, shared by the page and feed."""
    key = key_col(name)
    where, params = "", ()

    if ticker:
        where, params = f" WHERE {key} = %s", (ticker,)
    elif asset and dim == "tag" and name in TAG_TABLES:
        where, params = f" WHERE {key} IN ({tag_filter(name)})", (asset,)
    elif asset and dim in DIMENSIONS.get(name, []):
        # Through the market and its event, which is where most dimensions live.
        source, col, src_key = dim_source(name, dim)
        where = f" WHERE {key} IN (SELECT {src_key} FROM {source} WHERE {col}::text = %s)"
        params = (asset,)

    if q:
        text_cols = ({"kalshi_markets": ["ticker", "title"],
                      "poly_markets": ["condition_id", "question", "slug"],
                      "kalshi_series": ["series_ticker", "title"],
                      "kalshi_events": ["event_ticker", "title", "sub_title"],
                      "poly_events": ["event_id", "title", "slug"]}
                     .get(name, [key]))
        clause = " OR ".join(f"{c}::text ILIKE %s" for c in text_cols)
        where += (" AND " if where else " WHERE ") + f"({clause})"
        params = tuple(params) + tuple(f"%{q}%" for _ in text_cols)

    # Candles are a time series, newest first -- the recent end is what anyone
    # opening a market wants to see. Everything else orders by its primary key.
    order = " ORDER BY ts DESC" if name.endswith("_candles") else f" ORDER BY {key}"
    return where, params, order


def _table_rows(name, asset, ticker, dim, q, limit, offset=0):
    where, params, order = _table_query(name, asset, ticker, dim, q)
    return db.query(f'SELECT * FROM "{name}"{where}{order}'
                    f" LIMIT {int(limit)} OFFSET {int(offset)}", params or None)


@app.route("/table/rows")
def table_rows():
    """Next page of a table view, rendered as <tr> and appended by the page."""
    name = request.args.get("table", "kalshi_markets")
    if name not in [t for t, _ in table_list()]:
        return jsonify({"html": "", "count": 0})
    offset = int(request.args.get("offset", 0))
    cap = request.args.get("limit", "all")
    page = TABLE_PAGE if cap == "all" else max(0, min(TABLE_PAGE, int(cap) - offset))
    if page == 0:
        return jsonify({"html": "", "count": 0, "page": TABLE_PAGE})

    rows = _table_rows(name, request.args.get("asset"), request.args.get("ticker"),
                       request.args.get("dim", ""), (request.args.get("q") or "").strip(),
                       page, offset)
    cols = [c for c in (rows[0].keys() if rows else []) if c != "raw"]
    candle_table = {"kalshi_markets": "kalshi_candles", "poly_markets": "poly_candles"}.get(name)
    tmpl = app.jinja_env.from_string(TABLE_ROWS)
    return jsonify({"html": tmpl.render(rows=rows, cols=cols, candle_table=candle_table,
                                        start=offset),
                    "count": len(rows), "page": page})


CSV_ROWS = 200_000          # the most one download holds


def _csv_lines(cols, batches):
    """CSV text, a batch of rows at a time. Starts with a byte-order mark so
    Excel reads titles with accents correctly."""
    def cell(v):
        if v is None:
            return ""
        if isinstance(v, datetime):
            return v.isoformat()
        if isinstance(v, (dict, list)):
            return json.dumps(v, default=str)
        return v
    first = True
    for rows in batches:
        out = io.StringIO()
        w = csv.writer(out)
        if first:
            out.write("\ufeff")
            w.writerow(cols)
            first = False
        for r in rows:
            w.writerow([cell(v) for v in r])
        yield out.getvalue()
    if first:
        yield "\ufeff" + ",".join(cols) + "\r\n"


def _csv_response(lines, name):
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    name = re.sub(r"[^A-Za-z0-9_.-]+", "_", name).strip("_")[:80] or "rows"
    return Response(lines, mimetype="text/csv; charset=utf-8",
                    headers={"Content-Disposition": f'attachment; filename="{name}-{stamp}.csv"',
                             "Cache-Control": "no-store"})


@app.route("/csv/<name>")
def table_csv(name):
    """A table view as a CSV file: the same filters as the page, every
    matching row (to CSV_ROWS), read from the database as it is sent."""
    if name not in [t for t, _ in table_list()]:
        return Response("no such table", 404)
    dims = DIMENSIONS.get(name, [])
    dim = request.args.get("dim") or (dims[0] if dims else "")
    asset, ticker = request.args.get("asset") or None, request.args.get("ticker") or None
    q = (request.args.get("q") or "").strip()
    where, params, order = _table_query(name, asset, ticker, dim, q)
    cols = [c for c in _columns(name) if c != "raw"]
    sql = (f'SELECT {", ".join(chr(34) + c + chr(34) for c in cols)} FROM "{name}"'
           f"{where}{order} LIMIT {CSV_ROWS}")

    def batches():
        with connection() as conn:
            try:
                with conn.cursor() as setup:
                    setup.execute("SET LOCAL statement_timeout = 300000")
                with conn.cursor(name="pm_csv") as cur:
                    cur.execute(sql, params or None)
                    while True:
                        rows = cur.fetchmany(5000)
                        if not rows:
                            break
                        yield rows
            except GeneratorExit:       # the download was abandoned part-way
                conn.rollback()
                raise
    return _csv_response(_csv_lines(cols, batches()),
                         "-".join(x for x in (name, ticker or asset, q) if x))


@app.route("/table/<name>")
def table(name):
    if name not in [t for t, _ in table_list()]:
        return render(error=f"no such table: {name}")

    dims = DIMENSIONS.get(name, [])
    dim = request.args.get("dim") or (dims[0] if dims else "")
    # "tag" is a subcategory picked on the category panel's search, not a tab of its own.
    if not (dim == "tag" and name in TAG_TABLES):
        dim = dim if dim in dims else (dims[0] if dims else "")
    asset = request.args.get("asset")
    ticker = request.args.get("ticker")

    q = (request.args.get("q") or "").strip()
    raw_limit = request.args.get("limit", "")
    if raw_limit == "all":
        cap = None
    else:
        try:
            cap = min(int(raw_limit) if raw_limit else
                      (500 if (asset or ticker) else 200), 10000)
        except ValueError:
            cap = 200
    limit = TABLE_PAGE if cap is None else min(cap, TABLE_PAGE)

    rows = _table_rows(name, asset, ticker, dim, q, limit)
    table_more = len(rows) == limit and (cap is None or cap > limit)
    table_qs = urlencode({"table": name, "asset": asset or "", "ticker": ticker or "",
                          "dim": dim or "", "q": q,
                          "limit": "all" if cap is None else cap})

    # Clicking a ticker in a market table jumps to that market's candles.
    candle_table = {"kalshi_markets": "kalshi_candles", "poly_markets": "poly_candles"}.get(name)

    # A candle table shows only ids and numbers, so say what the market is.
    detail = None
    if ticker and name == "kalshi_candles":
        found = db.query("SELECT title, result, close_time, volume,"
                         " raw -> 'yes_sub_title' AS yes_sub_title"
                         " FROM kalshi_markets WHERE ticker = %s", (ticker,))
        detail = found[0] if found else None
    elif ticker and name == "poly_candles":
        found = db.query("SELECT question AS title, end_date AS close_time, volume,"
                         " slug AS yes_sub_title, NULL AS result, closed AS is_closed"
                         " FROM poly_markets WHERE condition_id = %s", (ticker,))
        detail = found[0] if found else None

    # Volume alone hides how the trading was spread: 780 contracts could be one
    # minute or seven. Count the candles, and how many of them actually traded.
    if detail:
        if name == "poly_candles":
            spread = db.query("SELECT count(*) AS bars, NULL::bigint AS traded,"
                              " min(ts) AS first, max(ts) AS last"
                              " FROM poly_candles WHERE condition_id = %s", (ticker,))
        else:
            spread = db.query("SELECT count(*) AS bars,"
                              " count(*) FILTER (WHERE volume > 0) AS traded,"
                              " min(ts) AS first, max(ts) AS last"
                              " FROM kalshi_candles WHERE ticker = %s", (ticker,))
        detail = dict(detail, **spread[0])

        # "closed" and "settled" are different things, and an empty result means
        # the market has not settled -- not that it settled to an outcome called
        # OPEN, which is what the page used to claim.
        close = detail.get("close_time")
        detail["live"] = bool(close and close > datetime.now(close.tzinfo))
        detail["outcome"] = (detail.get("result") or "").strip() or None
        if name == "poly_candles":
            detail["live"] = detail["live"] and not detail.get("is_closed")
        detail["closes_in"] = _human_delta(close - datetime.now(close.tzinfo))             if detail["live"] else None

    # Title matching and the odds / expiry filter fill themselves in from
    # /matching and /nearby once the page is up, so the page never waits.
    near = matching = None
    if ticker and name in ("kalshi_markets", "poly_markets", "kalshi_candles", "poly_candles"):
        matching = True
        near = {"by": "time", "hours": 1, "points": 5, "same_category": True,
                "loading": True, "rows": []}

    # Offer a download when a single market is open and has nothing stored.
    fetchable = bool(ticker) and name.endswith("_candles") and not rows
    fetch_estimate = None
    if fetchable:
        # One request covers ~4000 candles, and a candle is a minute, so the
        # cost follows how long the market has been open.
        span = db.query(
            "SELECT EXTRACT(EPOCH FROM (LEAST(close_time, now()) - open_time))/60 AS mins"
            " FROM kalshi_markets WHERE ticker = %s" if name not in POLY else
            "SELECT EXTRACT(EPOCH FROM (LEAST(end_date, now())"
            " - COALESCE((raw->>'startDate')::timestamptz, end_date - interval '30 days')))/60"
            " AS mins FROM poly_markets WHERE condition_id = %s", (ticker,))
        mins = float(span[0]["mins"]) if span and span[0]["mins"] else 0
        if mins > 0:
            seconds = max(1, round(mins / 4000 * 0.8))
            fetch_estimate = (f"{seconds}s" if seconds < 90
                              else f"{seconds/60:.0f} min")
            fetch_estimate += f", {mins/1440:.0f} days of history" if mins > 2880 else ""
    job = None
    # Opening a market's candles downloads what it is missing (candles on demand).
    auto = (auto_fetch(ticker, bool(rows))
            if ticker and name in ("kalshi_candles", "poly_candles") else None)
    if ticker and (request.args.get("job") or auto):
        with JOBS_LOCK:
            job = dict(JOBS.get(f"{name}:{ticker}") or {}) or None
        if job and job["state"] == "done" and rows:
            job = None          # its rows are on the page; the record stays, so no re-download at once
        if job and job["state"] == "running":
            fetchable = False

    # raw is the full API payload -- tens of fields per row. It is worth
    # keeping (36 of its keys exist nowhere else) but rendering 500 copies of
    # it makes a 2 MB page, so it is shown only for a single market.
    cols = list(rows[0].keys()) if rows else []
    raw_doc = None
    if "raw" in cols and ticker:
        raw_doc = rows[0].get("raw")
    if "raw" in cols:
        cols.remove("raw")

    return render(rows=rows, cols=cols, raw_doc=raw_doc,
                  panels=build_panels(name, asset, ticker, dim),
                  selection=ticker or asset, table_name=name,
                  candle_table=candle_table, detail=detail, near=near,
                  matching=matching,
                  msg=request.args.get("msg"), fetchable=fetchable, job=job,
                  linked=(linkview.linked(ticker) if ticker and name in LINKABLE else []),
                  fetch_estimate=fetch_estimate,
                  q=q, limit=cap, table_more=table_more, table_qs=table_qs,
                  dim=dim, asset_value=asset or "", ticker_value=ticker or "",
                  sql=f'SELECT * FROM "{name}" LIMIT 200')


VISUALISE_PAGE = """
<!doctype html>
{{ THEME|safe }}
<title>Charts</title>
<style>
 :root { --ln-a: var(--accent); --ln-b: #c4621a; }
 @media (prefers-color-scheme: dark) { :root:not([data-theme="light"]) { --ln-b: #f0a35e; } }
 :root[data-theme="dark"] { --ln-b: #f0a35e; }
 .ch-find { position: relative; display: inline-block; }
 .ch-find input { width: min(440px, 80vw); padding: 5px 8px; font-size: 13px; }
 .sugg { display: none; position: absolute; top: 100%; left: 0; z-index: 20; width: min(600px, 92vw);
         max-height: 60vh; overflow-y: auto; background: var(--bg); border: 1px solid var(--line);
         border-radius: 6px; box-shadow: 0 4px 14px rgba(0,0,0,.18); margin-top: 3px; }
 .sugg a { display: block; padding: 6px 10px; text-decoration: none; color: var(--ink); font-size: 13px;
           border-bottom: 1px solid var(--line2); }
 .sugg a:hover, .sugg a.on { background: var(--soft); }
 .sugg small { display: block; color: var(--faint); font-size: 11px; margin-left: 20px; }
 .sugg .none { display: block; padding: 8px 10px; color: var(--faint); font-size: 13px; }
 .venue { display: inline-block; width: 15px; height: 15px; line-height: 15px; flex: none;
          text-align: center; border-radius: 3px; font-size: 10px; color: #fff; margin-right: 5px; }
 .v-k { background: var(--accent); } .v-p { background: #99542a; } .v-x { background: var(--muted); }
 .tabs { display: flex; gap: 2px; align-items: flex-end; margin-top: 14px; border-bottom: 1px solid var(--line);
         overflow-x: auto; scrollbar-width: thin; }
 .tab { display: inline-flex; align-items: center; gap: 2px; max-width: 300px; padding: 6px 6px 6px 10px;
        border: 1px solid var(--line); border-bottom: 0; border-radius: 6px 6px 0 0; background: var(--soft2);
        color: var(--muted); font: inherit; font-size: 13px; cursor: pointer; white-space: nowrap; flex: none; }
 .tab .t { overflow: hidden; text-overflow: ellipsis; }
 .tab.on { background: var(--bg); color: var(--ink); position: relative; top: 1px; }
 .tab .x { border: 0; background: none; color: var(--faint); cursor: pointer; padding: 0 4px;
           font-size: 15px; line-height: 1; }
 .tab .x:hover { color: var(--bad); }
 .tab.add { color: var(--link); padding-right: 10px; }
 .panel { border: 1px solid var(--line); border-top: 0; padding: 10px; background: var(--bg); min-width: 0; }
 .tools { display: flex; flex-wrap: wrap; gap: 8px 16px; align-items: center; font-size: 13px; margin-bottom: 8px; }
 .tools select, .tools button, .tools input { padding: 4px 7px; font-size: 13px; }
 .tools .head { color: var(--muted); flex: 1 1 100%; }
 .lines { display: flex; flex-wrap: wrap; gap: 6px 18px; }
 .lines label { display: inline-flex; align-items: center; gap: 6px; cursor: pointer; }
 .sw { display: inline-block; width: 18px; height: 3px; border-radius: 2px; }
 .wrap { position: relative; }
 canvas { display: block; width: 100%; height: 480px; }
 #tip { position: absolute; pointer-events: none; display: none; background: var(--bg);
        border: 1px solid var(--line); border-radius: 4px; padding: 6px 9px; font-size: 12px;
        box-shadow: 0 1px 4px rgba(0,0,0,.15); white-space: nowrap; z-index: 2; }
 #tip b { display: block; margin-bottom: 3px; }
 #tip span { color: var(--muted); }
 .bar { font-size: 12px; color: var(--muted); margin-top: 8px; }
 .bar b { color: var(--ink); }
 .err { color: var(--bad); }
 .empty { padding: 14px 4px 4px; color: var(--muted); font-size: 13px; }
 .top20 { margin-top: 22px; font-size: 13px; }
 .top20 table { border-collapse: collapse; font-size: 13px; }
 .top20 th, .top20 td { border: 1px solid var(--line); padding: 4px 9px; text-align: left; }
 .top20 th { background: var(--soft); }
 .top20 td.n { text-align: right; font-variant-numeric: tabular-nums; }
 @media (max-width: 700px) { canvas { height: 360px; } }
</style>

{{ topbar('charts') }}
<main class="pm-main">
<div class="pm-head"><h1>Charts</h1><span class="sub">one market per tab; merge two tabs to compare them</span></div>
<p class="help">Type words from a market's title, a Kalshi ticker or a Polymarket condition id and pick a match:
  it opens in a new tab. On a market's tab, <b>Merge with</b> another open tab draws both as lines on one chart, on
  one time axis; tick <b>1 &minus; p</b> on a line to turn it round (a Polymarket match is often priced as the other
  player). Merged tabs use the stored candles. Tabs are kept in this browser.</p>

<span class="ch-find">
  <input id="find" placeholder="title, ticker or condition id" autocomplete="off" aria-label="Find a market">
  <span class="sugg" id="sugg"></span>
</span>

<nav class="tabs" id="tabs" aria-label="Open charts"></nav>
<section class="panel" id="panel"></section>

<div class="top20">
  <b>Markets with the most candles stored</b>
  <table>
    <tr><th>market</th><th>candles</th><th>from</th><th>to</th></tr>
    {% for a in top %}
      <tr><td><a href="/visualise?ticker={{ a.id|urlencode }}" data-open="{{ a.id }}" data-venue="{{ a.venue }}"
              data-title="{{ a.title or a.id }}"><span class="venue {{ 'v-p' if a.venue == 'poly' else 'v-k' }}">{{
              'P' if a.venue == 'poly' else 'K' }}</span>{{ (a.title or a.id)[:90] }}</a></td>
          <td class="n">{{ '{:,}'.format(a.n) }}</td><td>{{ a.first }}</td><td>{{ a.last }}</td></tr>
    {% else %}
      <tr><td colspan="4">nothing downloaded yet &mdash; use <a href="/manage">manage</a> to fetch a market</td></tr>
    {% endfor %}
  </table>
</div>
</main>

<script>
var BOOT = {{ boot|tojson }};
(function () {
  var KEY = 'pm-chart-tabs-v1';
  var STEPS = BOOT.steps;                    // [value, label], finest first after "auto"
  var S = load();
  var memo = {}, current = null;
  var tabsEl = document.getElementById('tabs'), panel = document.getElementById('panel');

  function load() {
    try { var s = JSON.parse(localStorage.getItem(KEY)); if (s && Array.isArray(s.tabs)) return s; } catch (e) {}
    return {tabs: [], active: null, n: 0};
  }
  function save() { try { localStorage.setItem(KEY, JSON.stringify(S)); } catch (e) {} }
  function esc(t) { return String(t == null ? '' : t).replace(/[&<>"]/g, function (c) {
    return {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c]; }); }
  function byId(id) { for (var i = 0; i < S.tabs.length; i++) if (S.tabs[i].id === id) return S.tabs[i]; return null; }
  function badge(v) { return '<span class="venue ' + (v === 'poly' ? 'v-p">P' : v === 'x' ? 'v-x">&#8644;' : 'v-k">K') + '</span>'; }
  function short(t, n) { t = t || ''; return t.length > n ? t.slice(0, n - 1) + '\\u2026' : t; }
  function C(name) { return getComputedStyle(document.documentElement).getPropertyValue(name).trim(); }

  // ---- tabs -------------------------------------------------------------
  function openMarket(m) {
    for (var i = 0; i < S.tabs.length; i++) {
      if (S.tabs[i].type === 'm' && S.tabs[i].ticker === m.id) { activate(S.tabs[i].id); return; }
    }
    var title = m.title || m.id, sub = m.sub || '';
    if (sub && title.toLowerCase().indexOf(sub.toLowerCase()) >= 0) sub = '';   // "Carlos Alcaraz wins" says it already
    var t = {id: 't' + (++S.n), type: 'm', ticker: m.id, venue: m.venue, title: title, sub: sub, interval: 'auto'};
    S.tabs.push(t); activate(t.id);
  }
  function merge(aId, bId) {
    var a = byId(aId), b = byId(bId);
    if (!a || !b) return;
    var item = function (t) { return {ticker: t.ticker, venue: t.venue, title: t.title, sub: t.sub, invert: false}; };
    var t = {id: 't' + (++S.n), type: 'x', items: [item(a), item(b)], interval: 'auto', start: null, end: null};
    S.tabs.push(t); activate(t.id);
  }
  function closeTab(id) {
    var i = S.tabs.findIndex(function (t) { return t.id === id; });
    if (i < 0) return;
    S.tabs.splice(i, 1);
    if (S.active === id) S.active = S.tabs.length ? S.tabs[Math.max(0, i - 1)].id : null;
    save(); render();
  }
  function activate(id) { S.active = id; save(); render(); }
  function label(t) {
    if (t.type === 'm') return badge(t.venue) + '<span class="t">' + esc(short(t.sub ? t.title + ' \\u2014 ' + t.sub : t.title, 46)) + '</span>';
    return badge('x') + '<span class="t">' + esc(short(t.items[0].title, 20)) + ' &amp; ' + esc(short(t.items[1].title, 20)) + '</span>';
  }

  function render() {
    tabsEl.innerHTML = S.tabs.map(function (t) {
      return '<span class="tab' + (t.id === S.active ? ' on' : '') + '" data-id="' + t.id + '" role="tab" tabindex="0"' +
        ' title="' + esc(t.type === 'm' ? t.title + (t.sub ? ' \\u2014 ' + t.sub : '') + ' (' + t.ticker + ')' :
                     t.items[0].title + ' & ' + t.items[1].title) + '">' + label(t) +
        '<button class="x" data-close="' + t.id + '" aria-label="Close tab">&times;</button></span>';
    }).join('') + '<span class="tab add" id="addtab" role="button" tabindex="0">+ open a market</span>';
    var t = byId(S.active);
    if (!t) {
      panel.innerHTML = '<div class="empty">No chart open. Find a market above, or open one from the list below.</div>';
      current = null; return;
    }
    if (t.type === 'm') renderMarket(t); else renderMerged(t);
  }

  tabsEl.addEventListener('click', function (e) {
    var x = e.target.closest('[data-close]');
    if (x) { e.stopPropagation(); closeTab(x.getAttribute('data-close')); return; }
    if (e.target.closest('#addtab')) { document.getElementById('find').focus(); return; }
    var tab = e.target.closest('[data-id]');
    if (tab) activate(tab.getAttribute('data-id'));
  });
  tabsEl.addEventListener('keydown', function (e) {
    if (e.key !== 'Enter' && e.key !== ' ') return;
    var tab = e.target.closest('[data-id]');
    if (tab) { e.preventDefault(); activate(tab.getAttribute('data-id')); }
    else if (e.target.closest('#addtab')) { e.preventDefault(); document.getElementById('find').focus(); }
  });

  // ---- data -------------------------------------------------------------
  // Candles are downloaded when a market is first opened: while that runs the
  // server says "pending" and this asks again; a market whose newest stretch
  // is still downloading is drawn now and redrawn once the rest is in.
  function fetchBars(ticker, interval) {
    return fetch('/visualise/data?ticker=' + encodeURIComponent(ticker) + '&interval=' +
        encodeURIComponent(interval)).then(function (r) { return r.json(); });
  }
  function candles(ticker, interval) {
    var k = ticker + '|' + interval;
    if (memo[k]) return memo[k];
    memo[k] = (function attempt(tries) {
      return fetchBars(ticker, interval).then(function (d) {
        if (d.error) throw new Error(d.error);
        if (d.pending) {
          var st = document.getElementById('status');
          if (st) st.textContent = d.message + ' (' + Math.round(tries * 1.5) + 's)';
          if (tries > 400) throw new Error('the download is taking too long; try again later');
          return new Promise(function (ok) { setTimeout(ok, 1500); }).then(function () { return attempt(tries + 1); });
        }
        if (d.updating) setTimeout(function again() {
          fetchBars(ticker, interval).then(function (n) {
            if (n.updating || n.pending) { setTimeout(again, 4000); return; }
            if (n.error) return;
            memo[k] = Promise.resolve(n);
            render();
          }).catch(function () {});
        }, 4000);
        return d;
      });
    })(1).catch(function (e) { delete memo[k]; throw e; });
    return memo[k];
  }
  function rank(v) { for (var i = 0; i < STEPS.length; i++) if (STEPS[i][0] === v) return i; return -1; }
  function labelOf(v) { for (var i = 0; i < STEPS.length; i++) if (STEPS[i][0] === v) return STEPS[i][1]; return v; }

  // ---- formatting ---------------------------------------------------------
  function P(v) { var p = v * 100; return p.toFixed(p < 1 ? 2 : 1) + '%'; }
  function fmt(n) { return n >= 1e6 ? (n / 1e6).toFixed(1) + 'M' : n >= 1e3 ? (n / 1e3).toFixed(1) + 'k' : String(Math.round(n)); }
  function pad(n) { return (n < 10 ? '0' : '') + n; }
  function day(d) { return d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate()); }
  function clock(d, sec) { return pad(d.getHours()) + ':' + pad(d.getMinutes()) + (sec ? ':' + pad(d.getSeconds()) : ''); }
  function stamp(ms, short, sec) { var d = new Date(ms); return short ? day(d) : day(d) + ' ' + clock(d, sec); }


  // ---- one market: candles --------------------------------------------------
  function renderMarket(t) {
    var others = S.tabs.filter(function (o) { return o.type === 'm' && o.id !== t.id; });
    panel.innerHTML =
      '<div class="tools"><span class="head">' + badge(t.venue) + esc(t.title) + (t.sub ? ' &mdash; ' + esc(t.sub) : '') +
      ' &middot; <a href="/table/' + (t.venue === 'poly' ? 'poly' : 'kalshi') + '_candles?ticker=' + encodeURIComponent(t.ticker) +
      '">market page</a><span id="partner"></span></span>' +
      '<label>Bars <select id="iv">' + STEPS.map(function (s) {
        return '<option value="' + s[0] + '"' + (s[0] === t.interval ? ' selected' : '') + '>' + s[1] + '</option>'; }).join('') +
      '</select></label>' +
      '<label>Merge with <select id="mergewith"' + (others.length ? '' : ' disabled') + '><option value="">' +
      (others.length ? 'another tab\\u2026' : 'open another market first') + '</option>' +
      others.map(function (o) { return '<option value="' + o.id + '">' + esc(short(o.sub ? o.title + ' \\u2014 ' + o.sub : o.title, 70)) +
        ' (' + (o.venue === 'poly' ? 'Polymarket' : 'Kalshi') + ')</option>'; }).join('') + '</select></label></div>' +
      '<div class="wrap"><canvas id="cv"></canvas><div id="tip"></div></div><div class="bar" id="status">loading&hellip;</div>';
    document.getElementById('iv').addEventListener('change', function (e) { t.interval = e.target.value; save(); render(); });
    document.getElementById('mergewith').addEventListener('change', function (e) { if (e.target.value) merge(t.id, e.target.value); });
    // The same market on the other venue, if one is linked: one click charts both.
    fetch('/links/of?id=' + encodeURIComponent(t.ticker)).then(function (r) { return r.json(); }).then(function (ls) {
      var box = document.getElementById('partner');
      if (!box || byId(S.active) !== t || !ls.length) return;
      box.innerHTML = ls.slice(0, 3).map(function (l) {
        var mine = t.venue === 'poly' ? l.poly.condition_id : l.kalshi.ticker;
        var href = '/visualise?ticker=' + encodeURIComponent(l.kalshi.ticker) + '&with=' + encodeURIComponent(l.poly.condition_id) +
          (l.poly.outcome_index === 1 ? '&inv=1' : '');
        return ' &middot; <a href="' + href + '" title="' + esc(t.venue === 'poly' ? l.kalshi.title : l.poly.title) + '">chart with ' +
          (t.venue === 'poly' ? 'Kalshi' : 'Polymarket') + (l.relation === 'opposite' ? ' (opposite side)' : '') + '</a>';
      }).join('');
    }).catch(function () {});
    var status = document.getElementById('status');
    candles(t.ticker, t.interval).then(function (d) {
      if (byId(S.active) !== t) return;
      if (!d.bars.length) { status.textContent = 'no candles stored for this market'; return; }
      current = candleChart(document.getElementById('cv'), document.getElementById('tip'), d.bars);
      status.innerHTML = '<b>' + d.bars.length.toLocaleString() + '</b> bars at <b>' + d.interval_label + '</b> from <b>' +
        d.source.toLocaleString() + '</b> stored candles &middot; <b>' + d.traded.toLocaleString() + '</b> bars had a trade &middot; ' +
        stamp(d.bars[0][0]) + ' &rarr; ' + stamp(d.bars[d.bars.length - 1][0]) +
        (d.updating ? ' &middot; downloading the newest trades&hellip;' : '');
    }).catch(function (e) { status.innerHTML = '<span class="err">' + esc(e.message || 'failed to load') + '</span>'; });
  }

  function candleChart(cv, tip, bars) {
    var ctx = cv.getContext('2d'), geom = null, PADL = 54, PADR = 14, PADT = 12, PADB = 26, VOL = 70;
    var lo = Math.min.apply(null, bars.map(function (b) { return b[3]; }));
    var hi = Math.max.apply(null, bars.map(function (b) { return b[2]; }));
    var padv = (hi - lo) * 0.08 || 0.01;
    lo = Math.max(0, lo - padv); hi = Math.min(1, hi + padv);
    if (hi - lo < 0.02) { var c = (hi + lo) / 2; lo = Math.max(0, c - 0.01); hi = Math.min(1, lo + 0.02); lo = Math.max(0, hi - 0.02); }
    var vmax = Math.max.apply(null, bars.map(function (b) { return b[5]; }));
    function layout() {
      var dpr = window.devicePixelRatio || 1, w = cv.clientWidth, h = cv.clientHeight;
      cv.width = w * dpr; cv.height = h * dpr; ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      var priceH = h - PADT - PADB - VOL - 10;
      geom = {w: w, h: h, top: PADT, priceH: priceH, volTop: PADT + priceH + 10, left: PADL, plotW: w - PADL - PADR};
    }
    function y(v) { return geom.top + (hi - v) / (hi - lo || 1) * geom.priceH; }
    function x(i) { return geom.left + (i + 0.5) * (geom.plotW / bars.length); }
    function draw() {
      layout(); ctx.clearRect(0, 0, geom.w, geom.h);
      var bw = geom.plotW / bars.length, body = Math.max(1, Math.min(bw * 0.7, 14));
      ctx.strokeStyle = C('--line2'); ctx.fillStyle = C('--faint'); ctx.font = '11px system-ui'; ctx.textAlign = 'right';
      for (var g = 0; g <= 4; g++) {
        var v = lo + (hi - lo) * g / 4, py = Math.round(y(v)) + 0.5;
        ctx.beginPath(); ctx.moveTo(geom.left, py); ctx.lineTo(geom.left + geom.plotW, py); ctx.stroke();
        ctx.fillText(P(v), geom.left - 6, py + 3);
      }
      for (var i = 0; i < bars.length; i++) {
        var b = bars[i], cx = x(i), up = b[4] > b[1], flat = b[4] === b[1];
        ctx.strokeStyle = ctx.fillStyle = flat ? C('--faint') : (up ? '#1a9c5b' : '#cc3d3d');
        ctx.beginPath(); ctx.moveTo(Math.round(cx) + 0.5, y(b[2])); ctx.lineTo(Math.round(cx) + 0.5, y(b[3])); ctx.stroke();
        var top = y(Math.max(b[1], b[4])), bot = y(Math.min(b[1], b[4]));
        ctx.fillRect(cx - body / 2, top, body, Math.max(1, bot - top));
      }
      if (vmax > 0) {
        ctx.fillStyle = C('--accent-line');
        for (var j = 0; j < bars.length; j++) {
          var vh = bars[j][5] / vmax * VOL;
          if (vh > 0) ctx.fillRect(x(j) - body / 2, geom.volTop + VOL - vh, body, vh);
        }
        ctx.fillStyle = C('--faint'); ctx.textAlign = 'right'; ctx.fillText(fmt(vmax), geom.left - 6, geom.volTop + 10);
      }
      ctx.fillStyle = C('--faint'); ctx.textAlign = 'center';
      var step = Math.max(1, Math.floor(bars.length / 5));
      for (var k = 0; k < bars.length; k += step) ctx.fillText(stamp(bars[k][0], true), x(k), geom.h - 8);
    }
    cv.addEventListener('mousemove', function (e) {
      var r = cv.getBoundingClientRect(), i = Math.floor((e.clientX - r.left - geom.left) / (geom.plotW / bars.length));
      if (i < 0 || i >= bars.length) { tip.style.display = 'none'; draw(); return; }
      var b = bars[i]; draw();
      ctx.strokeStyle = C('--line'); ctx.setLineDash([3, 3]); ctx.beginPath();
      ctx.moveTo(Math.round(x(i)) + 0.5, geom.top); ctx.lineTo(Math.round(x(i)) + 0.5, geom.top + geom.priceH); ctx.stroke(); ctx.setLineDash([]);
      tip.innerHTML = '<b>' + stamp(b[0]) + '</b>O <span>' + P(b[1]) + '</span>  H <span>' + P(b[2]) + '</span><br>L <span>' +
        P(b[3]) + '</span>  C <span>' + P(b[4]) + '</span><br>vol <span>' + fmt(b[5]) + '</span>';
      place(tip, e, r, geom.w);
    });
    cv.addEventListener('mouseleave', function () { tip.style.display = 'none'; draw(); });
    draw();
    return {draw: draw};
  }

  function place(tip, e, r, w) {
    tip.style.display = 'block';
    var tx = e.clientX - r.left + 14;
    if (tx + tip.offsetWidth > w) tx = e.clientX - r.left - tip.offsetWidth - 14;
    tip.style.left = tx + 'px'; tip.style.top = Math.max(0, e.clientY - r.top - 10) + 'px';
  }

  // ---- two markets: lines ---------------------------------------------------
  function renderMerged(t) {
    if (t.interval === '5s') t.interval = 'auto';     // tabs saved before 5-second bars were taken out
    panel.innerHTML =
      '<div class="tools"><div class="lines">' + t.items.map(function (it, i) {
        return '<label title="' + esc(it.ticker) + '"><span class="sw" style="background:var(' + (i ? '--ln-b' : '--ln-a') + ')"></span>' +
          badge(it.venue) + esc(short(it.sub ? it.title + ' \\u2014 ' + it.sub : it.title, 60)) +
          ' <input type="checkbox" data-inv="' + i + '"' + (it.invert ? ' checked' : '') +
          ' aria-label="Turn this line round: 1 minus the price"> 1 &minus; p</label>'; }).join('') +
      '</div></div><div class="tools"><label>Bars <select id="iv">' +
      STEPS.map(function (s) {
        return '<option value="' + s[0] + '"' + (s[0] === t.interval ? ' selected' : '') + '>' + s[1] + '</option>'; }).join('') +
      '</select></label></div>' +
      '<div class="wrap"><canvas id="cv"></canvas><div id="tip"></div></div><div class="bar" id="status">loading&hellip;</div>';
    document.getElementById('iv').addEventListener('change', function (e) { t.interval = e.target.value; save(); render(); });
    panel.querySelectorAll('[data-inv]').forEach(function (box) {
      box.addEventListener('change', function () { t.items[+box.getAttribute('data-inv')].invert = box.checked; save();
        if (current && current.series) current.redraw(t); });
    });
    var status = document.getElementById('status');
    drawMinutes(t, status);
  }

  function drawMinutes(t, status) {
    // One bar size for both: the coarser of the two that "auto" picks, or the one chosen.
    var pick = t.interval === 'auto'
      ? Promise.all(t.items.map(function (it) { return candles(it.ticker, 'auto'); })).then(function (ds) {
          return rank(ds[0].interval) >= rank(ds[1].interval) ? ds[0].interval : ds[1].interval; })
      : Promise.resolve(t.interval);
    pick.then(function (iv) {
      return Promise.all(t.items.map(function (it) { return candles(it.ticker, iv); })).then(function (ds) {
        if (byId(S.active) !== t) return;
        current = lineChart(document.getElementById('cv'), document.getElementById('tip'), t,
                            ds.map(function (d) { return d.bars.map(function (b) { return [b[0], b[4]]; }); }));
        status.innerHTML = '<b>' + labelOf(iv) + '</b> closes &middot; ' + ds.map(function (d, i) {
          return esc(short(t.items[i].title, 30)) + ' ' + d.bars.length.toLocaleString() + ' bars'; }).join(' &middot; ') +
          ' &middot; hover for both values at one moment';
      });
    }).catch(function (e) { status.innerHTML = '<span class="err">' + esc(e.message || 'failed to load') + '</span>'; });
  }

  function lineChart(cv, tip, t, raw) {
    var ctx = cv.getContext('2d'), geom = null, series = [], x0, x1, lo, hi;
    var COL = ['--ln-a', '--ln-b'];
    function build() {
      series = raw.map(function (pts, i) {
        var inv = t.items[i].invert;
        return pts.map(function (p) { return [p[0], inv ? 1 - p[1] : p[1]]; });
      });
      x0 = Math.min(series[0][0][0], series[1][0][0]);
      x1 = Math.max(series[0][series[0].length - 1][0], series[1][series[1].length - 1][0]);
      lo = 1; hi = 0;
      series.forEach(function (s) { s.forEach(function (p) { if (p[1] < lo) lo = p[1]; if (p[1] > hi) hi = p[1]; }); });
      var padv = (hi - lo) * 0.08 || 0.01;
      lo = Math.max(0, lo - padv); hi = Math.min(1, hi + padv);
      if (hi - lo < 0.02) { var c = (hi + lo) / 2; lo = Math.max(0, c - 0.01); hi = Math.min(1, lo + 0.02); lo = Math.max(0, hi - 0.02); }
    }
    function layout() {
      var dpr = window.devicePixelRatio || 1, w = cv.clientWidth, h = cv.clientHeight;
      cv.width = w * dpr; cv.height = h * dpr; ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      geom = {w: w, h: h, top: 12, plotH: h - 12 - 30, left: 54, plotW: w - 54 - 14};
    }
    function X(ms) { return geom.left + (ms - x0) / ((x1 - x0) || 1) * geom.plotW; }
    function Y(v) { return geom.top + (hi - v) / (hi - lo || 1) * geom.plotH; }
    function at(s, ms) {                         // the last point at or before ms
      var a = 0, b = s.length - 1;
      if (ms < s[0][0]) return null;
      while (a < b) { var m = (a + b + 1) >> 1; if (s[m][0] <= ms) a = m; else b = m - 1; }
      return s[a];
    }
    function draw(cross) {
      layout(); ctx.clearRect(0, 0, geom.w, geom.h);
      ctx.strokeStyle = C('--line2'); ctx.fillStyle = C('--faint'); ctx.font = '11px system-ui'; ctx.textAlign = 'right';
      for (var g = 0; g <= 4; g++) {
        var v = lo + (hi - lo) * g / 4, py = Math.round(Y(v)) + 0.5;
        ctx.beginPath(); ctx.moveTo(geom.left, py); ctx.lineTo(geom.left + geom.plotW, py); ctx.stroke();
        ctx.fillText(P(v), geom.left - 6, py + 3);
      }
      ctx.textAlign = 'center';
      var span = x1 - x0;
      for (var k = 0; k <= 5; k++) {
        var ms = x0 + span * k / 5, d = new Date(ms);
        ctx.fillText(span <= 36 * 3600e3 ? clock(d) : day(d), X(ms), geom.h - 10);
      }
      series.forEach(function (s, i) {
        ctx.strokeStyle = C(COL[i]); ctx.lineWidth = 1.4; ctx.beginPath();
        for (var j = 0; j < s.length; j++) {          // steps: a price holds until the next one
          var px = X(s[j][0]), py = Y(s[j][1]);
          if (j === 0) ctx.moveTo(px, py); else { ctx.lineTo(px, Y(s[j - 1][1])); ctx.lineTo(px, py); }
        }
        ctx.stroke(); ctx.lineWidth = 1;
      });
      if (cross != null) {
        ctx.strokeStyle = C('--line'); ctx.setLineDash([3, 3]); ctx.beginPath();
        ctx.moveTo(Math.round(X(cross)) + 0.5, geom.top); ctx.lineTo(Math.round(X(cross)) + 0.5, geom.top + geom.plotH);
        ctx.stroke(); ctx.setLineDash([]);
      }
    }
    cv.addEventListener('mousemove', function (e) {
      var r = cv.getBoundingClientRect(), px = e.clientX - r.left;
      if (px < geom.left || px > geom.left + geom.plotW) { tip.style.display = 'none'; draw(); return; }
      var ms = x0 + (px - geom.left) / geom.plotW * (x1 - x0);
      draw(ms);
      tip.innerHTML = '<b>' + stamp(ms) + '</b>' + series.map(function (s, i) {
        var p = at(s, ms);
        return '<span class="sw" style="background:var(' + COL[i] + ')"></span> ' + esc(short(t.items[i].title, 34)) +
          (t.items[i].invert ? ' (1 &minus; p)' : '') + ' <span>' + (p ? P(p[1]) : '&ndash;') + '</span>'; }).join('<br>');
      place(tip, e, r, geom.w);
    });
    cv.addEventListener('mouseleave', function () { tip.style.display = 'none'; draw(); });
    build(); draw();
    return {series: true, draw: function () { draw(); }, redraw: function (tt) { t = tt; build(); draw(); }};
  }

  window.addEventListener('resize', function () { if (current) current.draw(); });
  window.addEventListener('themechange', function () { if (current) current.draw(); });

  // ---- finding markets --------------------------------------------------------
  var box = document.getElementById('find'), list = document.getElementById('sugg'), timer = null, ctrl = null, rows = [], at = -1;
  var enterWaiting = false, asked = '';
  function hide() { list.style.display = 'none'; at = -1; }
  function mark(i) {
    var a = list.querySelectorAll('a'); if (!a.length) return;
    at = (i + a.length) % a.length;
    a.forEach(function (el, k) { el.classList.toggle('on', k === at); });
  }
  function choose(m) {
    hide(); box.value = '';
    if (m.n) openMarket(m); else location.href = m.page;
  }
  function ask() {
    var q = box.value.trim();
    if (q.length < 2) { hide(); return; }
    if (ctrl) ctrl.abort();
    ctrl = new AbortController();
    asked = q;
    fetch('/visualise/search?q=' + encodeURIComponent(q), {signal: ctrl.signal})
      .then(function (r) { return r.json(); })
      .then(function (found) {
        rows = found; at = -1; asked = '';
        if (enterWaiting) {
          enterWaiting = false;
          var first = rows.filter(function (r) { return r.n; })[0];
          if (first) { choose(first); return; }
        }
        list.setAttribute('data-q', q);
        list.innerHTML = !rows.length ? '<span class="none">nothing matches</span>' : rows.map(function (m, i) {
          return '<a href="' + (m.n ? '/visualise?ticker=' + encodeURIComponent(m.id) : m.page) + '" data-i="' + i + '">' +
            badge(m.venue) + esc(m.title) + (m.sub ? ' &mdash; ' + esc(m.sub) : '') + '<small>' + esc(m.id.slice(0, 46)) +
            ' &middot; ' + (m.n ? m.n.toLocaleString() + ' candles: opens in a new tab' : 'no candles yet: opens its page') + '</small></a>';
        }).join('');
        list.style.display = 'block';
      }).catch(function (e) { if (!e || e.name !== 'AbortError') { asked = ''; enterWaiting = false; } });
  }
  box.addEventListener('input', function () { clearTimeout(timer); timer = setTimeout(ask, 250); });
  box.addEventListener('focus', function () { if (rows.length && box.value.trim().length >= 2) list.style.display = 'block'; });
  box.addEventListener('keydown', function (e) {
    if (e.key === 'ArrowDown') { e.preventDefault(); mark(at + 1); }
    else if (e.key === 'ArrowUp') { e.preventDefault(); mark(at - 1); }
    else if (e.key === 'Enter') {
      e.preventDefault();
      // Still typing-to-answer: the matches shown are for older words, or none yet.
      if (asked || box.value.trim() !== (list.getAttribute('data-q') || '')) {
        enterWaiting = true; if (!asked) { clearTimeout(timer); ask(); } return;
      }
      var m = at >= 0 ? rows[at] : rows.filter(function (r) { return r.n; })[0];
      if (m) choose(m);
    } else if (e.key === 'Escape') hide();
  });
  list.addEventListener('click', function (e) {
    var a = e.target.closest('a[data-i]'); if (!a) return;
    e.preventDefault(); choose(rows[+a.getAttribute('data-i')]);
  });
  document.addEventListener('click', function (e) { if (!e.target.closest('.ch-find')) hide(); });
  document.querySelector('.top20').addEventListener('click', function (e) {
    var a = e.target.closest('a[data-open]'); if (!a) return;
    e.preventDefault();
    openMarket({id: a.getAttribute('data-open'), venue: a.getAttribute('data-venue'), title: a.getAttribute('data-title')});
    window.scrollTo({top: 0, behavior: 'smooth'});
  });

  // ---- start ----------------------------------------------------------------
  // A link to /visualise?ticker=... opens that market as a tab; words go to the search box.
  if (BOOT.open) {
    openMarket(BOOT.open);
    if (BOOT.with) {                    // ?with=: both markets, merged into one tab
      var first = S.active;
      openMarket(BOOT.with);
      merge(first, S.active);
      var mt = byId(S.active);
      if (mt && BOOT.inv) { mt.items[1].invert = true; save(); render(); }
    }
  }
  else if (BOOT.q) { box.value = BOOT.q; ask(); render(); }
  else render();
  if (BOOT.open || BOOT.q) history.replaceState(null, '', '/visualise');
})();
</script>
"""


LIVE_PAGE = """
<!doctype html>
{{ THEME|safe }}
<title>Live</title>
<style>
 :root { --ln-a: var(--accent); --ln-b: #c4621a; }
 @media (prefers-color-scheme: dark) { :root:not([data-theme="light"]) { --ln-b: #f0a35e; } }
 :root[data-theme="dark"] { --ln-b: #f0a35e; }
 .lv-find { position: relative; display: inline-block; }
 .lv-find input { width: min(440px, 80vw); padding: 5px 8px; font-size: 13px; }
 .sugg { display: none; position: absolute; top: 100%; left: 0; z-index: 20; width: min(600px, 92vw);
         max-height: 60vh; overflow-y: auto; background: var(--bg); border: 1px solid var(--line);
         border-radius: 6px; box-shadow: 0 4px 14px rgba(0,0,0,.18); margin-top: 3px; }
 .sugg a { display: block; padding: 6px 10px; text-decoration: none; color: var(--ink); font-size: 13px;
           border-bottom: 1px solid var(--line2); }
 .sugg a:hover { background: var(--soft); }
 .sugg small { display: block; color: var(--faint); font-size: 11px; margin-left: 20px; }
 .venue { display: inline-block; width: 15px; height: 15px; line-height: 15px; text-align: center;
          border-radius: 3px; font-size: 10px; color: #fff; margin-right: 5px; }
 .v-k { background: var(--accent); } .v-p { background: #99542a; }
 .sw { display: inline-block; width: 16px; height: 3px; border-radius: 2px; vertical-align: middle; margin-right: 6px; }
 .lv-head { margin: 14px 0 4px; font-size: 15px; display: flex; flex-wrap: wrap; align-items: center; gap: 4px 10px; }
 .lv-head small { color: var(--faint); }
 .lv-head .rm { font-size: 12px; }
 .lv-stats { display: flex; flex-wrap: wrap; gap: 4px 22px; font-size: 13px; color: var(--muted); margin: 6px 0 8px; }
 .lv-stats div { display: flex; flex-wrap: wrap; gap: 4px 18px; flex: 1 1 100%; }
 .lv-stats b { color: var(--ink); font-variant-numeric: tabular-nums; }
 .tools { display: flex; flex-wrap: wrap; gap: 8px 16px; align-items: center; font-size: 13px; margin-bottom: 8px; }
 .tools label { display: inline-flex; align-items: center; gap: 5px; cursor: pointer; }
 .seg { display: inline-flex; border: 1px solid var(--line); border-radius: 5px; overflow: hidden; }
 .seg button { border: 0; background: var(--bg); color: var(--muted); padding: 4px 10px; font-size: 13px; cursor: pointer; }
 .seg button.on { background: var(--accent-soft); color: var(--ink); }
 .lv-grid { display: grid; grid-template-columns: minmax(0, 1fr) 300px; gap: 14px; align-items: start; }
 .wrap { position: relative; border: 1px solid var(--line); border-radius: 6px; padding: 6px; }
 canvas { display: block; width: 100%; height: 440px; }
 canvas.two { height: 560px; }
 #tip { position: absolute; pointer-events: none; display: none; background: var(--bg);
        border: 1px solid var(--line); border-radius: 4px; padding: 6px 9px; font-size: 12px;
        box-shadow: 0 1px 4px rgba(0,0,0,.15); white-space: nowrap; z-index: 2; }
 #tip span { color: var(--muted); }
 .side-col { display: flex; flex-direction: column; gap: 10px; min-width: 0; }
 .book { border: 1px solid var(--line); border-radius: 6px; font-size: 12px; font-variant-numeric: tabular-nums; }
 .book h4 { margin: 0; padding: 5px 8px; font-size: 12px; font-weight: 500; background: var(--soft);
             border-bottom: 1px solid var(--line2); display: flex; justify-content: space-between; gap: 6px; }
 .book h4 span { color: var(--muted); font-weight: 400; }
 .book .lv { position: relative; display: flex; justify-content: space-between; padding: 1px 8px; }
 .book .lv i { position: absolute; top: 0; bottom: 0; right: 0; opacity: .22; }
 .book .lv span { position: relative; }
 .book .ask i { background: #cc3d3d; } .book .ask .px { color: #cc3d3d; }
 .book .bid i { background: #1a9c5b; } .book .bid .px { color: #1a9c5b; }
 .book .spread { text-align: center; color: var(--muted); padding: 3px 8px; border-top: 1px solid var(--line2);
                  border-bottom: 1px solid var(--line2); }
 .book .none { padding: 8px; color: var(--faint); }
 .tape { border: 1px solid var(--line); border-radius: 6px; max-height: 452px; overflow-y: auto; font-size: 12px; }
 .tape table { width: 100%; border-collapse: collapse; font-variant-numeric: tabular-nums; }
 .tape th { position: sticky; top: 0; background: var(--soft); text-align: right; padding: 4px 8px; font-weight: 500; }
 .tape td { text-align: right; padding: 2px 8px; border-top: 1px solid var(--line2); }
 .tape th:first-child, .tape td:first-child { text-align: left; }
 .tape .buy { color: var(--ok); } .tape .sell { color: var(--bad); }
 .tape tr.new td { background: var(--accent-soft); }
 .bar { font-size: 12px; color: var(--muted); margin-top: 8px; }
 .err { color: var(--bad); }
 .live-dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; background: var(--faint); margin-right: 6px; vertical-align: middle; }
 .live-dot.on { background: var(--ok); }
 @media (max-width: 900px) { .lv-grid { grid-template-columns: 1fr; } .tape { max-height: 300px; } canvas { height: 340px; } }
</style>

{{ topbar('live') }}
<main class="pm-main">
<div class="pm-head"><h1>Live</h1><span class="sub">trades as they happen; kept two hours in memory, never stored</span></div>
<p class="help">Pick a market: its trades stream in every 2 seconds, drawn as 1- or 5-second bars, with each trade
  on the right. <b>Compare with</b> a second market draws both as lines on one time axis; tick <b>1 &minus; p</b> to
  turn a line round (a Polymarket match is often priced as the other player). Kalshi's trades are read from its trade
  list (at most {{ kalshi_most }} Kalshi markets at once, as each costs requests); Polymarket's come over its live feed.
  A market is followed while this page is open and for two minutes after; its trades are kept for two hours and then
  dropped. Prices are the YES side (Polymarket: the market's first outcome). The <b>order book</b> on the right is
  the YES side's bids and asks now (Kalshi's read every 2 seconds, Polymarket's pushed as it changes); the chart's
  dashed lines are the best bid (green) and best ask (red) over time.</p>

<span class="lv-find">
  <input id="find" placeholder="title, ticker or condition id" autocomplete="off" aria-label="Find a market">
  <span class="sugg" id="sugg"></span>
</span>

{% if ms %}
{% for m in ms %}
<div class="lv-head">{% if ms|length > 1 %}<span class="sw" style="background:var({{ '--ln-b' if loop.index0 else '--ln-a' }})"></span>{% endif %}<span
  class="venue {{ 'v-p' if m.venue == 'poly' else 'v-k' }}">{{ 'P' if m.venue == 'poly' else 'K' }}</span>{{ m.title }}{% if m.sub %} &mdash; {{ m.sub }}{% endif %}
  <small>{{ m.id }}</small>
  <a href="/table/{{ 'poly' if m.venue == 'poly' else 'kalshi' }}_candles?ticker={{ m.id|urlencode }}">market page</a>
  {% if ms|length > 1 %}<a class="rm" href="/live?ticker={{ ms[1 - loop.index0].id|urlencode }}">remove</a>{% endif %}</div>
{% endfor %}
<div class="lv-stats" id="stats"></div>
<div class="tools">
  <span>Bars <span class="seg" id="step"><button data-v="1">1 s</button><button data-v="5" class="on">5 s</button></span></span>
  <span>Last <span class="seg" id="win"><button data-v="300">5 min</button><button data-v="900" class="on">15 min</button><button data-v="3600">60 min</button></span></span>
  {% if ms|length > 1 %}
    {% for m in ms %}<label><input type="checkbox" class="inv" data-i="{{ loop.index0 }}"
      aria-label="Turn {{ m.title }} round: 1 minus the price"><span class="sw" style="background:var({{ '--ln-b' if loop.index0 else '--ln-a' }})"></span>1 &minus; p</label>{% endfor %}
  {% else %}
  {% for l in partner %}<a class="btn" href="/live?ticker={{ l.kalshi.ticker|urlencode }}&with={{ l.poly.condition_id|urlencode }}{{ '&inv=1' if l.poly.outcome_index == 1 else '' }}"
    title="{{ l.poly.title if ms[0].venue == 'kalshi' else l.kalshi.title }}">with the same market on {{ 'Polymarket' if ms[0].venue == 'kalshi' else 'Kalshi' }}</a>{% endfor %}
  <span class="lv-find">Compare with <input id="find2" placeholder="a second market" autocomplete="off"
    aria-label="Compare with a second market" style="width:min(300px,60vw)"><span class="sugg" id="sugg2"></span></span>
  {% endif %}
</div>
<div class="lv-grid">
  <div class="wrap"><canvas id="cv"></canvas><div id="tip"></div></div>
  <div class="side-col">
    <div id="books"></div>
    <div class="tape"><table><thead><tr><th>time</th><th>side</th><th>price</th><th>size</th></tr></thead><tbody id="tape"></tbody></table></div>
  </div>
</div>
<div class="bar" id="note"></div>
{% else %}
<p class="help" style="margin-top:14px">No market picked yet.</p>
{% endif %}
</main>

<script>
(function () {
  function esc(t) { return String(t == null ? '' : t).replace(/[&<>"]/g, function (c) {
    return {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c]; }); }
  var MS = {{ ms|tojson }}, INV = {{ 'true' if inv else 'false' }};

  // ---- finding a market: any market, candles or not ----
  function finder(box, list, href) {
    if (!box) return;
    var timer = null, ctrl = null;
    function ask() {
      var q = box.value.trim();
      if (q.length < 2) { list.style.display = 'none'; return; }
      if (ctrl) ctrl.abort();
      ctrl = new AbortController();
      fetch('/visualise/search?q=' + encodeURIComponent(q), {signal: ctrl.signal}).then(function (r) { return r.json(); })
        .then(function (rows) {
          list.innerHTML = !rows.length ? '<span style="display:block;padding:8px 10px;color:var(--faint)">nothing matches</span>' :
            rows.map(function (m) {
              return '<a href="' + href(m.id) + '"><span class="venue ' + (m.venue === 'poly' ? 'v-p">P' : 'v-k">K') +
                '</span>' + esc(m.title) + (m.sub ? ' &mdash; ' + esc(m.sub) : '') + '<small>' + esc(m.id.slice(0, 46)) + '</small></a>'; }).join('');
          list.style.display = 'block';
        }).catch(function () {});
    }
    box.addEventListener('input', function () { clearTimeout(timer); timer = setTimeout(ask, 250); });
    box.addEventListener('keydown', function (e) {
      if (e.key === 'Enter') { var a = list.querySelector('a'); if (a) location.href = a.href; }
      if (e.key === 'Escape') list.style.display = 'none';
    });
    document.addEventListener('click', function (e) { if (!box.parentNode.contains(e.target)) list.style.display = 'none'; });
  }
  finder(document.getElementById('find'), document.getElementById('sugg'),
         function (id) { return '/live?ticker=' + encodeURIComponent(id); });
  if (MS) finder(document.getElementById('find2'), document.getElementById('sugg2'),
         function (id) { return '/live?ticker=' + encodeURIComponent(MS[0].id) + '&with=' + encodeURIComponent(id); });
  if (!MS) return;

  // ---- the feeds: one per market ----
  var COL = ['--ln-a', '--ln-b'], two = MS.length > 1;
  if (two) document.getElementById('cv').classList.add('two');
  MS.forEach(function (m) { m.trades = []; m.last = 0; m.since = null; m.error = ''; m.inv = false; m.ok = true; m.msg = '';
                            m.book = null; m.quotes = []; m.qlast = 0; });
  var step = 5, win = 900, cv = document.getElementById('cv'), ctx = cv.getContext('2d');
  var tip = document.getElementById('tip'), geom = null, seen = false;
  function C(n) { return getComputedStyle(document.documentElement).getPropertyValue(n).trim(); }
  function pad(n) { return (n < 10 ? '0' : '') + n; }
  function clock(ms) { var d = new Date(ms); return pad(d.getHours()) + ':' + pad(d.getMinutes()) + ':' + pad(d.getSeconds()); }
  function P(v) { var p = v * 100; return p.toFixed(p < 1 ? 2 : 1) + '%'; }
  function fmt(n) { return n >= 1e6 ? (n / 1e6).toFixed(1) + 'M' : n >= 1e3 ? (n / 1e3).toFixed(1) + 'k' : n.toFixed(n < 10 ? 2 : 0); }
  function price(m, p) { return m.inv ? 1 - p : p; }

  function poll() {
    Promise.all(MS.map(function (m) {
      return fetch('/live/feed?ticker=' + encodeURIComponent(m.id) + '&since=' + m.last + '&qsince=' + m.qlast)
        .then(function (r) { return r.json(); })
        .then(function (d) {
          m.ok = d.ok; m.msg = d.message || ''; m.error = d.error || ''; m.since = d.watching_since;
          if (d.ok) m.book = d.book || null;
          if (d.ok && d.quotes && d.quotes.length) {
            m.quotes = m.quotes.concat(d.quotes);
            m.qlast = d.quotes[d.quotes.length - 1].t;
            var qcut = Date.now() / 1000 - 3600;
            if (m.quotes[0].t < qcut) {
              var keep = m.quotes.filter(function (q) { return q.t >= qcut; }), before = m.quotes.filter(function (q) { return q.t < qcut; });
              m.quotes = (before.length ? [before[before.length - 1]] : []).concat(keep);
            }
          }
          if (!d.ok || !d.trades.length) return [];
          m.trades = m.trades.concat(d.trades);
          m.last = d.trades[d.trades.length - 1].t;
          var cut = Date.now() / 1000 - 3600;
          if (m.trades[0].t < cut) m.trades = m.trades.filter(function (t) { return t.t >= cut; });
          return d.trades.map(function (t) { return {m: m, t: t}; });
        }).catch(function () { m.ok = false; m.msg = 'the viewer did not answer; trying again'; return []; });
    })).then(function (fresh) {
      var all = [].concat.apply([], fresh).sort(function (a, b) { return a.t.t - b.t.t; });
      if (all.length) tape(all);
      books(); stats(); draw();
      if (!seen) { seen = true; note(); }
    });
  }
  function note() {
    var kinds = MS.map(function (m) { return m.venue; });
    document.getElementById('note').textContent =
      (kinds.indexOf('kalshi') >= 0 ? 'Kalshi: its trade list and order book read every 2 seconds; trades start 15 minutes back. ' : '') +
      (kinds.indexOf('poly') >= 0 ? 'Polymarket: trades and the order book pushed over its live feed; the 15 minutes before the market ' +
        'was opened here come from its trade history, which runs about 7 minutes behind, so that stretch fills in over the first minutes.' : '');
  }
  function stats() {
    var now = Date.now() / 1000;
    document.getElementById('stats').innerHTML = MS.map(function (m, i) {
      var minute = m.trades.filter(function (t) { return t.t > now - 60; }), lt = m.trades[m.trades.length - 1];
      var vol = minute.reduce(function (a, t) { return a + t.s; }, 0);
      var state = !m.ok ? '<span class="err">' + esc(m.msg) + '</span>' : m.error ? '<span class="err">' + esc(m.error) + '</span>' :
        (m.since ? 'following since ' + clock(m.since * 1000) : 'connecting\\u2026');
      return '<div>' + (two ? '<span><span class="sw" style="background:var(' + COL[i] + ')"></span></span>' : '') +
        '<span><span class="live-dot' + (m.ok && !m.error && m.since ? ' on' : '') + '"></span>' + state + '</span>' +
        '<span>last <b>' + (lt ? P(price(m, lt.p)) : '&ndash;') + '</b>' + (lt ? ' at ' + clock(lt.t * 1000) : '') + '</span>' +
        (function () {
          var q = quote(m);
          return '<span>bid <b style="color:#1a9c5b">' + (q.b != null ? P(q.b) : '&ndash;') + '</b> ask <b style="color:#cc3d3d">' +
            (q.a != null ? P(q.a) : '&ndash;') + '</b>' + (q.b != null && q.a != null ? ' spread <b>' + ((q.a - q.b) * 100).toFixed(1) + '</b>' : '') + '</span>';
        })() +
        '<span>last minute <b>' + minute.length + '</b> trades, <b>' + fmt(vol) + '</b> ' + (m.venue === 'poly' ? 'shares' : 'contracts') + '</span>' +
        '<span>held here <b>' + m.trades.length.toLocaleString() + '</b></span></div>';
    }).join('');
  }
  // Best bid and ask now, in the market's drawn terms (1 - p turns the book round).
  function quote(m) {
    var b = m.book ? m.book.bid : null, a = m.book ? m.book.ask : null;
    return m.inv ? {b: a == null ? null : 1 - a, a: b == null ? null : 1 - b} : {b: b, a: a};
  }
  function books() {
    document.getElementById('books').innerHTML = MS.map(function (m, i) {
      var bk = m.book, head = '<h4><span>' + (two ? '<span class="sw" style="background:var(' + COL[i] + ')"></span>' : '') +
        'order book' + (m.inv ? ' (1 &minus; p)' : '') + '</span><span>' + (bk ? 'as of ' + clock(bk.t * 1000) : '') + '</span></h4>';
      if (!bk) return '<div class="book">' + head + '<div class="none">' + (m.ok ? 'waiting for the book\u2026' : '&ndash;') + '</div></div>';
      var n = two ? 6 : 10;
      var bids = bk.bids.slice(0, n), asks = bk.asks.slice(0, n);
      if (m.inv) {                                  // a YES bid at p is a NO ask at 1 - p
        var nb = asks.map(function (x) { return [1 - x[0], x[1]]; }), na = bids.map(function (x) { return [1 - x[0], x[1]]; });
        bids = nb; asks = na;
      }
      var most = Math.max.apply(null, bids.concat(asks).map(function (x) { return x[1]; }).concat([1]));
      function row(x, cls) {
        return '<div class="lv ' + cls + '"><i style="width:' + (x[1] / most * 100).toFixed(1) + '%"></i><span class="px">' + P(x[0]) +
          '</span><span>' + fmt(x[1]) + '</span></div>';
      }
      var q = quote(m);
      return '<div class="book">' + head +
        asks.slice().reverse().map(function (x) { return row(x, 'ask'); }).join('') +
        '<div class="spread">' + (q.b != null && q.a != null ? 'spread ' + ((q.a - q.b) * 100).toFixed(1) + ' &middot; mid ' + P((q.a + q.b) / 2)
                                  : 'one side empty') + '</div>' +
        bids.map(function (x) { return row(x, 'bid'); }).join('') + '</div>';
    }).join('');
  }
  function tape(fresh) {
    var body = document.getElementById('tape');
    body.querySelectorAll('tr.new').forEach(function (r) { r.className = ''; });
    body.insertAdjacentHTML('afterbegin', fresh.slice(-80).reverse().map(function (x) {
      var t = x.t, side = (t.side || '').toLowerCase(), cls = side === 'buy' || side === 'yes' ? 'buy' : side === 'sell' || side === 'no' ? 'sell' : '';
      var i = MS.indexOf(x.m);
      return '<tr class="new"><td>' + (two ? '<span class="sw" style="background:var(' + COL[i] + ')"></span>' : '') + clock(t.t * 1000) +
        '</td><td class="' + cls + '">' + esc(side) + '</td><td>' + P(price(x.m, t.p)) + '</td><td>' + fmt(t.s) + '</td></tr>'; }).join(''));
    while (body.rows.length > 300) body.deleteRow(body.rows.length - 1);
  }

  // ---- bars of `step` seconds over the last `win` seconds ----
  function barsOf(m, from) {
    var by = {};
    m.trades.forEach(function (t) {
      if (t.t < from) return;
      var k = Math.floor(t.t / step) * step, p = price(m, t.p), b = by[k];
      if (!b) by[k] = [k, p, p, p, p, t.s, 1];
      else { b[2] = Math.max(b[2], p); b[3] = Math.min(b[3], p); b[4] = p; b[5] += t.s; b[6] += 1; }
    });
    return Object.keys(by).map(function (k) { return by[k]; }).sort(function (a, b) { return a[0] - b[0]; });
  }
  var cur = null;
  function draw(cross) {
    var now = Date.now() / 1000, from = Math.floor((now - win) / step) * step, to = Math.ceil(now / step) * step;
    var sets = MS.map(function (m) { return barsOf(m, from); }), lo = 1, hi = 0;
    sets.forEach(function (bs) { bs.forEach(function (b) { lo = Math.min(lo, b[3]); hi = Math.max(hi, b[2]); }); });
    var qs = two ? [] : quoteSteps(MS[0], from);
    qs.forEach(function (q) { [q.b, q.a].forEach(function (v) { if (v != null) { lo = Math.min(lo, v); hi = Math.max(hi, v); } }); });
    var dpr = window.devicePixelRatio || 1, w = cv.clientWidth, h = cv.clientHeight;
    cv.width = w * dpr; cv.height = h * dpr; ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    var volH = two ? 0 : 50;
    var SUMH = two ? 110 : 0;                       // the sum panel under the two lines
    geom = {w: w, h: h, left: 54, top: 10, plotW: w - 64, priceH: h - 36 - (two ? SUMH + 14 : 60), volTop: h - 26 - 54, from: from, to: to};
    cur = {sets: sets};
    ctx.clearRect(0, 0, w, h);
    ctx.font = '11px system-ui'; ctx.fillStyle = C('--faint'); ctx.strokeStyle = C('--line2'); ctx.textAlign = 'right';
    if (hi < lo) { ctx.textAlign = 'center'; ctx.fillText('waiting for trades\\u2026', w / 2, h / 2); return; }
    var pd = Math.max((hi - lo) * 0.1, 0.005); lo = Math.max(0, lo - pd); hi = Math.min(1, hi + pd);
    function X(sec) { return geom.left + (sec - from) / (to - from) * geom.plotW; }
    function Y(v) { return geom.top + (hi - v) / (hi - lo || 1) * geom.priceH; }
    for (var g = 0; g <= 4; g++) {
      var v = lo + (hi - lo) * g / 4, py = Math.round(Y(v)) + 0.5;
      ctx.beginPath(); ctx.moveTo(geom.left, py); ctx.lineTo(geom.left + geom.plotW, py); ctx.stroke();
      ctx.fillText(P(v), geom.left - 6, py + 3);
    }
    if (!two) {                                     // one market: best bid and ask, candles and volume
      [['b', '#1a9c5b'], ['a', '#cc3d3d']].forEach(function (side) {
        var pts = qs.filter(function (q) { return q[side[0]] != null; });
        if (!pts.length) return;
        ctx.strokeStyle = side[1]; ctx.globalAlpha = 0.75; ctx.setLineDash([4, 3]); ctx.beginPath();
        pts.forEach(function (q, j) {
          var x = X(Math.max(q.t, from));
          if (j === 0) ctx.moveTo(x, Y(q[side[0]]));
          else { ctx.lineTo(x, Y(pts[j - 1][side[0]])); ctx.lineTo(x, Y(q[side[0]])); }
        });
        ctx.lineTo(X(Math.min(to, now)), Y(pts[pts.length - 1][side[0]]));
        ctx.stroke(); ctx.setLineDash([]); ctx.globalAlpha = 1;
      });
      var bars = sets[0], bw = Math.max(1, geom.plotW * step / (to - from) * 0.7);
      var vmax = Math.max.apply(null, bars.map(function (b) { return b[5]; }));
      bars.forEach(function (b) {
        var cx = X(b[0] + step / 2), up = b[4] > b[1], flat = b[4] === b[1];
        ctx.strokeStyle = ctx.fillStyle = flat ? C('--faint') : (up ? '#1a9c5b' : '#cc3d3d');
        ctx.beginPath(); ctx.moveTo(Math.round(cx) + 0.5, Y(b[2])); ctx.lineTo(Math.round(cx) + 0.5, Y(b[3])); ctx.stroke();
        var top = Y(Math.max(b[1], b[4])), bot = Y(Math.min(b[1], b[4]));
        ctx.fillRect(cx - bw / 2, top, bw, Math.max(1, bot - top));
        ctx.fillStyle = C('--accent-line');
        var vh = b[5] / vmax * volH; ctx.fillRect(cx - bw / 2, geom.volTop + volH - vh, bw, vh);
      });
    } else {                                        // two markets: each bar's close, held until the next
      sets.forEach(function (bs, i) {
        if (!bs.length) return;
        ctx.strokeStyle = C(COL[i]); ctx.lineWidth = 1.5; ctx.beginPath();
        bs.forEach(function (b, j) {
          if (j === 0) ctx.moveTo(X(b[0]), Y(b[4]));
          else { ctx.lineTo(X(b[0]), Y(bs[j - 1][4])); ctx.lineTo(X(b[0]), Y(b[4])); }
        });
        ctx.lineTo(X(bs[bs.length - 1][0] + step), Y(bs[bs.length - 1][4]));
        ctx.stroke(); ctx.lineWidth = 1;
      });
      // The sum: both lines' latest closes added at every bar either has, as a percentage.
      var keys = {}, sums = [];
      sets.forEach(function (bs) { bs.forEach(function (b) { keys[b[0]] = 1; }); });
      Object.keys(keys).map(Number).sort(function (a, b) { return a - b; }).forEach(function (k) {
        var a = lastAt(sets[0], k), b = lastAt(sets[1], k);
        if (a && b) sums.push([k, (a[4] + b[4]) * 100]);
      });
      cur.sums = sums;
      var sTop = geom.top + geom.priceH + 14, sMax = Math.max(110, Math.ceil(Math.max.apply(null, sums.map(function (x) { return x[1]; }).concat([0])) + 1));
      function SY(v) { return sTop + (sMax - Math.max(90, Math.min(sMax, v))) / (sMax - 90) * SUMH; }
      ctx.strokeStyle = C('--line2'); ctx.fillStyle = C('--faint'); ctx.textAlign = 'right';
      [90, 100, sMax].forEach(function (v) {
        var py = Math.round(SY(v)) + 0.5;
        ctx.setLineDash(v === 100 ? [3, 3] : []); ctx.strokeStyle = v === 100 ? C('--muted') : C('--line2');
        ctx.beginPath(); ctx.moveTo(geom.left, py); ctx.lineTo(geom.left + geom.plotW, py); ctx.stroke();
        ctx.fillText(String(v), geom.left - 6, py + 3);
      });
      ctx.setLineDash([]);
      ctx.textAlign = 'left'; ctx.fillText('sum', geom.left + 4, sTop + 11);
      if (sums.length) {
        ctx.strokeStyle = C('--ink'); ctx.beginPath();
        sums.forEach(function (x, j) {
          if (j === 0) ctx.moveTo(X(x[0]), SY(x[1]));
          else { ctx.lineTo(X(x[0]), SY(sums[j - 1][1])); ctx.lineTo(X(x[0]), SY(x[1])); }
        });
        ctx.lineTo(X(Math.min(to, sums[sums.length - 1][0] + step)), SY(sums[sums.length - 1][1]));
        ctx.stroke();
      }
    }
    ctx.fillStyle = C('--faint'); ctx.textAlign = 'center';
    for (var k = 0; k <= 5; k++) { var s = from + (to - from) * k / 5; ctx.fillText(clock(s * 1000), X(s), h - 8); }
    if (cross != null) {
      ctx.strokeStyle = C('--line'); ctx.setLineDash([3, 3]); ctx.beginPath();
      ctx.moveTo(Math.round(X(cross)) + 0.5, geom.top); ctx.lineTo(Math.round(X(cross)) + 0.5, geom.top + geom.priceH);
      ctx.stroke(); ctx.setLineDash([]);
    }
  }
  // The best-price changes since `from`, led by the one in force at `from`.
  function quoteSteps(m, from) {
    var out = [], before = null;
    m.quotes.forEach(function (q) {
      var v = m.inv ? {t: q.t, b: q.a == null ? null : 1 - q.a, a: q.b == null ? null : 1 - q.b} : q;
      if (q.t < from) before = v; else out.push(v);
    });
    return before ? [before].concat(out) : out;
  }
  function lastAt(bs, sec) { var b = null; for (var i = 0; i < bs.length && bs[i][0] <= sec; i++) b = bs[i]; return b; }
  cv.addEventListener('mousemove', function (e) {
    if (!geom || !cur) return;
    var r = cv.getBoundingClientRect(), sec = geom.from + (e.clientX - r.left - geom.left) / geom.plotW * (geom.to - geom.from);
    if (sec < geom.from || sec > geom.to) { tip.style.display = 'none'; draw(); return; }
    var k = Math.floor(sec / step) * step;
    if (!two) {
      var b = null; cur.sets[0].forEach(function (x) { if (x[0] === k) b = x; });
      if (!b) { tip.style.display = 'none'; draw(); return; }
      draw(b[0] + step / 2);
      tip.innerHTML = '<b>' + clock(b[0] * 1000) + '</b> (' + step + ' s)<br>O <span>' + P(b[1]) + '</span> H <span>' + P(b[2]) +
        '</span><br>L <span>' + P(b[3]) + '</span> C <span>' + P(b[4]) + '</span><br>' + b[6] + ' trades, <span>' + fmt(b[5]) + '</span>';
    } else {
      draw(sec);
      tip.innerHTML = '<b>' + clock(k * 1000) + '</b>' + MS.map(function (m, i) {
        var b = lastAt(cur.sets[i], k);
        return '<br><span class="sw" style="background:var(' + COL[i] + ')"></span>' + esc(m.title.slice(0, 34)) +
          (m.inv ? ' (1 &minus; p)' : '') + ' <span>' + (b ? P(b[4]) : '&ndash;') + '</span>'; }).join('') +
        (function () { var a = lastAt(cur.sets[0], k), b = lastAt(cur.sets[1], k);
          return a && b ? '<br>sum <span>' + ((a[4] + b[4]) * 100).toFixed(1) + '</span>' : ''; })();
    }
    tip.style.display = 'block';
    var tx = e.clientX - r.left + 14; if (tx + tip.offsetWidth > geom.w) tx = e.clientX - r.left - tip.offsetWidth - 14;
    tip.style.left = tx + 'px'; tip.style.top = Math.max(0, e.clientY - r.top - 10) + 'px';
  });
  cv.addEventListener('mouseleave', function () { tip.style.display = 'none'; draw(); });
  function seg(id, set) {
    document.getElementById(id).addEventListener('click', function (e) {
      var b = e.target.closest('button'); if (!b) return;
      this.querySelectorAll('button').forEach(function (x) { x.classList.toggle('on', x === b); });
      set(+b.getAttribute('data-v')); draw();
    });
  }
  seg('step', function (v) { step = v; });
  seg('win', function (v) { win = v; });
  if (INV && MS.length > 1) {                 // ?inv=1: the second market is the opposite side
    MS[1].inv = true;
    var ib = document.querySelector('.inv[data-i="1"]'); if (ib) ib.checked = true;
  }
  document.querySelectorAll('.inv').forEach(function (box) {
    box.addEventListener('change', function () { MS[+box.getAttribute('data-i')].inv = box.checked; books(); stats(); draw(); });
  });
  window.addEventListener('resize', function () { draw(); });
  window.addEventListener('themechange', function () { draw(); });
  poll();
  setInterval(function () { if (!document.hidden) poll(); }, 2000);
  setInterval(function () { if (!document.hidden) draw(); }, 1000);     // the axis moves on between trades
})();
</script>
"""


@app.route("/live")
def live_page():
    """Trades as they happen for one market, or two drawn together (?with=),
    from livetrades (nothing stored)."""
    import livetrades
    ms = []
    for ident in [(request.args.get("ticker") or "").strip(), (request.args.get("with") or "").strip()]:
        if not ident or any(m["id"] == ident for m in ms):
            continue
        found = db.query("""
            SELECT m.ticker AS id, 'kalshi' AS venue, m.title, COALESCE(m.raw->>'yes_sub_title', '') AS sub
            FROM kalshi_markets m WHERE m.ticker = %s
            UNION ALL
            SELECT condition_id, 'poly', question, '' FROM poly_markets WHERE condition_id = %s""", (ident, ident))
        if found:
            m = dict(found[0])
            if m["sub"].lower() in ("yes", "no") or m["sub"].lower() in (m["title"] or "").lower():
                m["sub"] = ""
            ms.append(m)
    partner = linkview.linked(ms[0]["id"])[:1] if len(ms) == 1 else []
    return render_template_string(LIVE_PAGE, ms=ms or None, kalshi_most=livetrades.KALSHI_MOST,
                                  inv=request.args.get("inv") == "1", partner=partner)


LINKABLE = ("kalshi_candles", "poly_candles", "kalshi_markets", "poly_markets")


@app.route("/links/of")
def links_of():
    """The same market on the other venue, as JSON, for the chart page."""
    ident = (request.args.get("id") or "").strip()
    return jsonify(linkview.linked(ident) if ident else [])


@app.route("/links/review", methods=["POST"])
def links_review():
    body = request.get_json(silent=True) or {}
    try:
        linkview.review(body.get("k", ""), body.get("c", ""), body.get("status", ""))
    except ValueError:
        return jsonify({"ok": False}), 400
    return jsonify({"ok": True})


@app.route("/pairs")
def pairs_page():
    """Every market listed on both venues: both prices, the gap, a review."""
    a = request.args
    status = a.get("status", "open")
    statuses = {"open": None, "unreviewed": ["auto"], "confirmed": ["confirmed"],
                "rejected": ["rejected"], "all": ["auto", "confirmed", "rejected"]}.get(status)
    method = a.get("method") or ""
    settles = a.get("settles") or ""
    sort = a.get("sort") if a.get("sort") in ("gap", "edge", "closes", "volume") else "gap"
    q = (a.get("q") or "").strip()
    try:
        page = max(0, int(a.get("page") or 0))
    except ValueError:
        page = 0
    rows, total = linkview.pairs(status=statuses, method=[method] if method else None,
                                 settles=[settles] if settles else None, q=q or None,
                                 sort=sort, limit=PAIRS_PAGE, offset=page * PAIRS_PAGE)
    counts = {}
    for r in linkview.counts():
        counts[r["method"]] = counts.get(r["method"], 0) + (r["n"] if r["status"] != "rejected" else 0)
    args = {"status": status, "method": method, "settles": settles, "sort": sort, "q": q}
    return render_template_string(PAIRS_PAGE_HTML, rows=rows, total=total, counts=counts, args=args,
                                  page=page, per=PAIRS_PAGE, qs=lambda **kw: urlencode({**args, **kw}))


@app.route("/live/feed")
def live_feed():
    """Trades newer than ?since= (unix seconds) for ?ticker=; asking keeps the market followed."""
    import livetrades
    ident = (request.args.get("ticker") or "").strip()
    venue = "poly" if ident.startswith("0x") else "kalshi"
    try:
        since = max(float(request.args.get("since") or 0), time.time() - 3600)
    except ValueError:
        since = time.time() - 3600
    ok, message = livetrades.watch(venue, ident)
    if not ok:
        return jsonify({"ok": False, "message": message, "trades": []})
    try:
        qsince = max(float(request.args.get("qsince") or 0), time.time() - 3600)
    except ValueError:
        qsince = time.time() - 3600
    st = livetrades.status(venue, ident)
    return jsonify({"ok": True, "trades": livetrades.trades_since(venue, ident, since)[-5000:],
                    "book": livetrades.book(venue, ident),
                    "quotes": livetrades.quotes_since(venue, ident, qsince)[-5000:],
                    "watching_since": st["watching_since"], "error": st["error"]})


PAIRS_PAGE = 200
PAIRS_PAGE_HTML = """<!doctype html>
{{ THEME|safe }}
<title>Pairs</title>
<style>
 .filters { display: flex; flex-wrap: wrap; gap: 8px 14px; align-items: center; font-size: 13px; margin: 8px 0 12px; }
 .filters input[name=q] { width: min(320px, 70vw); padding: 4px 8px; }
 .chips a { display: inline-block; padding: 2px 9px; border-radius: 10px; background: var(--soft); color: var(--muted);
            text-decoration: none; margin-right: 3px; font-size: 12px; }
 .chips a.on { background: var(--accent-soft); color: var(--ink); }
 table.pr { border-collapse: collapse; width: 100%; font-size: 12.5px; }
 table.pr th { text-align: left; font-weight: 600; color: var(--muted); border-bottom: 1px solid var(--line);
               padding: 5px 6px; white-space: nowrap; position: sticky; top: 0; background: var(--bg); }
 table.pr td { border-bottom: 1px solid var(--line2); padding: 5px 6px; vertical-align: top; }
 table.pr td.n { text-align: right; white-space: nowrap; font-variant-numeric: tabular-nums; }
 .side { max-width: 380px; }
 .side a { text-decoration: none; color: var(--ink); }
 .side small { color: var(--muted); }
 .venue { display: inline-block; width: 14px; height: 14px; line-height: 14px; text-align: center; border-radius: 2px;
          font-size: 9px; font-weight: 700; color: #fff; margin-right: 4px; vertical-align: 1px; }
 .v-k { background: var(--accent); } .v-p { background: #99542a; }
 .pos { color: var(--ok); font-weight: 700; } .neg { color: var(--faint); }
 .acts a, .acts button { font-size: 11.5px; margin: 0 3px 2px 0; padding: 1px 6px; }
 .wrapt { overflow-x: auto; }
 tr.rejected td { opacity: .45; }
</style>
{{ topbar('pairs') }}
<main class="pm-main">
<div class="pm-head"><h1>Pairs</h1><span class="sub">the same market on Kalshi and Polymarket, with both prices</span></div>
<p class="help">Each row is one Kalshi market and the Polymarket outcome that pays exactly when its YES pays
  (<b>opposite side</b>: Polymarket's No). Prices are each venue's best bid / ask as last listed (about a minute old),
  in the Kalshi market's YES terms; <b>gap</b> is how far apart the middles are, <b>edge</b> what buying the cheaper side
  on each venue leaves of a dollar before fees. <b>Settles differently</b>: the same question settled from different
  sources (hover for how). Matched by <b>sports</b> (league, date, teams, line), <b>crypto</b> (coin, strike, moment),
  <b>fed</b> (meeting, move) or <b>general</b> (wording: read both rules). Confirm or reject a pair: the scanner and the
  API keep your answer.</p>
<form class="filters" method="get">
  <input name="q" value="{{ args.q }}" placeholder="search either title or a ticker">
  <input type="hidden" name="status" value="{{ args.status }}"><input type="hidden" name="method" value="{{ args.method }}">
  <input type="hidden" name="settles" value="{{ args.settles }}"><input type="hidden" name="sort" value="{{ args.sort }}">
  <span class="chips">{% for m, label in [('', 'all'), ('sports', 'sports'), ('crypto', 'crypto'), ('fed', 'fed'), ('general', 'general')] %}<a
    class="{{ 'on' if args.method == m else '' }}" href="?{{ qs(method=m, page=0) }}">{{ label }}{% if m %} {{ '{:,}'.format(counts.get(m, 0)) }}{% endif %}</a>{% endfor %}</span>
  <span class="chips">{% for st in ['open', 'unreviewed', 'confirmed', 'rejected'] %}<a class="{{ 'on' if args.status == st else '' }}"
    href="?{{ qs(status=st, page=0) }}">{{ 'all' if st == 'open' else st }}</a>{% endfor %}</span>
  <span class="chips">{% for se, label in [('', 'any settlement'), ('same', 'settles the same'), ('differs', 'settles differently')] %}<a
    class="{{ 'on' if args.settles == se else '' }}" href="?{{ qs(settles=se, page=0) }}">{{ label }}</a>{% endfor %}</span>
  <span class="chips">sort {% for so in ['gap', 'edge', 'closes', 'volume'] %}<a class="{{ 'on' if args.sort == so else '' }}"
    href="?{{ qs(sort=so, page=0) }}">{{ so }}</a>{% endfor %}</span>
</form>
<p class="help" style="margin:0 0 6px">{{ '{:,}'.format(total) }} pairs{% if total > per %}, {{ page * per + 1 }}&ndash;{{ [total, (page + 1) * per]|min }} shown{% endif %}</p>
<div class="wrapt"><table class="pr">
<tr><th>Kalshi</th><th>Polymarket</th><th></th><th class="n">Kalshi bid / ask</th><th class="n">Poly bid / ask</th>
  <th class="n">gap</th><th class="n">edge</th><th>closes</th><th></th></tr>
{% for l in rows %}
<tr class="{{ l.status }}">
  <td class="side"><span class="venue v-k">K</span><a href="/table/kalshi_candles?ticker={{ l.kalshi.ticker|urlencode }}">{{ l.kalshi.title }}</a>
    {% if l.kalshi.yes and l.kalshi.yes|lower not in l.kalshi.title|lower %}<br><small>{{ l.kalshi.yes }}</small>{% endif %}</td>
  <td class="side"><span class="venue v-p">P</span><a href="/table/poly_candles?ticker={{ l.poly.condition_id|urlencode }}">{{ l.poly.title }}</a>
    <br><small>&rarr; {{ l.poly.outcome }}</small></td>
  <td>{% if l.relation == 'opposite' %}<span class="lk lk-opp">opposite side</span>{% endif %}<span class="lk">{{ l.method }}</span>
    {% if l.settles == 'differs' %}<span class="lk lk-warn" title="{{ l.note or '' }}">settles differently</span>
    {% elif l.settles == 'unknown' %}<span class="lk" title="matched on wording: read both rules">check rules</span>{% endif %}
    {% if l.status != 'auto' %}<span class="lk lk-{{ l.status }}">{{ l.status }}</span>{% endif %}</td>
  <td class="n">{{ '%.1f'|format(l.kalshi.bid * 100) if l.kalshi.bid is not none else '&ndash;'|safe }} / {{ '%.1f'|format(l.kalshi.ask * 100) if l.kalshi.ask is not none else '&ndash;'|safe }}</td>
  <td class="n">{{ '%.1f'|format(l.poly.bid * 100) if l.poly.bid is not none else '&ndash;'|safe }} / {{ '%.1f'|format(l.poly.ask * 100) if l.poly.ask is not none else '&ndash;'|safe }}</td>
  <td class="n">{{ '%.1f'|format(l.gap * 100) if l.gap is not none else '' }}</td>
  <td class="n {{ 'pos' if l.edge is not none and l.edge > 0 else 'neg' }}">{{ '%+.1f'|format(l.edge * 100) if l.edge is not none else '' }}</td>
  <td style="white-space:nowrap">{{ l.kalshi.close_time.strftime('%b %d %H:%M') if l.kalshi.close_time else '' }}</td>
  <td class="acts" style="white-space:nowrap">
    <a class="btn" href="/visualise?ticker={{ l.kalshi.ticker|urlencode }}&with={{ l.poly.condition_id|urlencode }}{{ '&inv=1' if l.poly.outcome_index == 1 else '' }}">chart</a>
    <a class="btn" href="/live?ticker={{ l.kalshi.ticker|urlencode }}&with={{ l.poly.condition_id|urlencode }}{{ '&inv=1' if l.poly.outcome_index == 1 else '' }}">live</a>
    {% if l.status != 'confirmed' %}<button class="btn" data-review="confirmed" data-k="{{ l.kalshi.ticker }}" data-c="{{ l.poly.condition_id }}" title="the same market">&#10003;</button>{% endif %}
    {% if l.status != 'rejected' %}<button class="btn" data-review="rejected" data-k="{{ l.kalshi.ticker }}" data-c="{{ l.poly.condition_id }}" title="not the same market">&#10007;</button>{% endif %}
    {% if l.status != 'auto' %}<button class="btn" data-review="auto" data-k="{{ l.kalshi.ticker }}" data-c="{{ l.poly.condition_id }}" title="undo the review">undo</button>{% endif %}
  </td>
</tr>
{% endfor %}
</table></div>
{% if total > (page + 1) * per or page > 0 %}<p>{% if page > 0 %}<a href="?{{ qs(page=page - 1) }}">&larr; previous</a> {% endif %}
  {% if total > (page + 1) * per %}<a href="?{{ qs(page=page + 1) }}">next &rarr;</a>{% endif %}</p>{% endif %}
</main>
<script>
document.querySelectorAll('[data-review]').forEach(function (b) {
  b.addEventListener('click', function () {
    fetch('/links/review', {method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({k: b.getAttribute('data-k'), c: b.getAttribute('data-c'), status: b.getAttribute('data-review')})})
      .then(function (r) { if (r.ok) location.reload(); });
  });
});
</script>
"""


# Bucket widths offered on the chart. "auto" picks one so the whole life of the
# market lands in a readable number of bars instead of 97k one-minute ticks.
INTERVALS = [("auto", "auto"), ("1 minute", "1 min"), ("5 minutes", "5 min"),
             ("15 minutes", "15 min"), ("1 hour", "1 hour"), ("4 hours", "4 hours"),
             ("1 day", "1 day")]
STEP_MINUTES = {"1 minute": 1, "5 minutes": 5, "15 minutes": 15,
                "1 hour": 60, "4 hours": 240, "1 day": 1440}
TARGET_BARS = 400


def candle_source(ident):
    """Which candle table holds this id, if any."""
    if db.query("SELECT 1 FROM kalshi_candles WHERE ticker = %s LIMIT 1", (ident,)):
        return "kalshi_candles", "ticker", "kalshi"
    if db.query("SELECT 1 FROM poly_candles WHERE condition_id = %s LIMIT 1", (ident,)):
        return "poly_candles", "condition_id", "poly"
    return None, None, None


COUNT_VIEWS = ("kalshi_candle_counts", "poly_candle_counts")


def refresh_counts(cur):
    """Both candle-count views brought up to date (filled the first time)."""
    for view in COUNT_VIEWS:
        cur.execute("SELECT ispopulated FROM pg_matviews WHERE matviewname = %s", (view,))
        populated = cur.fetchone()
        if populated is not None:
            cur.execute("REFRESH MATERIALIZED VIEW"
                        + (" CONCURRENTLY" if populated[0] else "") + f" {view}")


def counts_ready():
    """Fill the candle-count views if the viewer's background refresh has not
    yet (only right after it starts)."""
    if _cache.get(("counts ready",)):
        return
    for view in COUNT_VIEWS:
        ready = db.query("SELECT ispopulated FROM pg_matviews WHERE matviewname = %s", (view,))
        if ready and not ready[0]["ispopulated"]:
            db.execute(f"REFRESH MATERIALIZED VIEW {view}")
    _cache[("counts ready",)] = True


def _plottable():
    counts_ready()
    return db.query("""
        (SELECT c.ticker AS id, 'kalshi' AS venue, c.n,
                c.first_ts::date::text AS first, c.last_ts::date::text AS last, m.title
         FROM kalshi_candle_counts c LEFT JOIN kalshi_markets m ON m.ticker = c.ticker
         ORDER BY c.n DESC LIMIT 2000)
        UNION ALL
        (SELECT c.condition_id, 'poly', c.n, c.first_ts::date::text, c.last_ts::date::text,
                p.question
         FROM poly_candle_counts c LEFT JOIN poly_markets p ON p.condition_id = c.condition_id
         ORDER BY c.n DESC LIMIT 2000)
        ORDER BY n DESC
        LIMIT 2000""")      # the busiest; any other ticker can be typed in


def plottable():
    """The markets with the most candles, for the picker and the list."""
    return _cached(("plottable",), 900, _plottable)


def find_markets(q, limit=12):
    """Markets on either venue whose title has `q`, or whose ticker or
    condition id starts with it: the ones with candles first, then the
    busiest. Each: id, venue, title, sub (Kalshi's yes side), n (candles
    stored) and page (its market page)."""
    q = q.strip()
    if len(q) < 2:
        return []
    safe = q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    poly_where = ("m.condition_id LIKE %(start)s" if q.lower().startswith("0x")
                  else "m.question ILIKE %(has)s")
    try:
        with db.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = 8000")
            cur.execute(f"""
                SELECT x.id, x.venue, x.title, x.sub, COALESCE(k.n, p.n, 0) AS n FROM (
                    (SELECT m.ticker AS id, 'kalshi' AS venue, m.title,
                            COALESCE(m.raw->>'yes_sub_title', '') AS sub, m.volume
                     FROM kalshi_markets m
                     WHERE m.title ILIKE %(has)s OR m.ticker ILIKE %(start)s
                     ORDER BY m.volume DESC NULLS LAST, m.ticker LIMIT %(pool)s)
                    UNION ALL
                    (SELECT m.condition_id, 'poly', m.question, '', m.volume
                     FROM poly_markets m WHERE {poly_where}
                     ORDER BY m.volume DESC NULLS LAST, m.condition_id LIMIT %(pool)s)) x
                LEFT JOIN kalshi_candle_counts k ON x.venue = 'kalshi' AND k.ticker = x.id
                LEFT JOIN poly_candle_counts p ON x.venue = 'poly' AND p.condition_id = x.id
                ORDER BY (COALESCE(k.n, p.n, 0) > 0) DESC, x.volume DESC NULLS LAST, x.id
                LIMIT %(n)s""", {"has": f"%{safe}%", "start": f"{safe.lower() if q.lower().startswith('0x') else safe}%",
                                 "pool": limit * 3, "n": limit})
            rows = cur.fetchall()
    except Exception:
        return []
    return [{"id": r["id"], "venue": r["venue"], "title": r["title"] or r["id"],
             "sub": r["sub"] if r["sub"] and r["sub"].lower() not in ("yes", "no") else "",
             "n": int(r["n"]),
             "page": f"/table/{'poly' if r['venue'] == 'poly' else 'kalshi'}_candles?ticker={quote(r['id'])}"}
            for r in rows]


@app.route("/visualise/search")
def visualise_search():
    """Suggestions for the chart page's box, as JSON."""
    return jsonify(find_markets(request.args.get("q") or ""))


@app.route("/visualise")
def visualise():
    """Charts, one market per tab. ?ticker= opens that market as a tab (old
    links keep working); words that are not a market go to the search box."""
    typed = (request.args.get("ticker") or "").strip()
    boot = {"steps": INTERVALS, "open": None, "q": None, "with": None,
            "inv": request.args.get("inv") == "1"}
    partner = (request.args.get("with") or "").strip()
    if partner:
        found = db.query("""
            SELECT m.ticker AS id, 'kalshi' AS venue, m.title, COALESCE(m.raw->>'yes_sub_title', '') AS sub
            FROM kalshi_markets m WHERE m.ticker = %s
            UNION ALL
            SELECT condition_id, 'poly', question, '' FROM poly_markets WHERE condition_id = %s""",
                         (partner, partner))
        if found:
            boot["with"] = dict(found[0])
            if boot["with"]["sub"].lower() in ("yes", "no"):
                boot["with"]["sub"] = ""
    if typed:
        found = db.query("""
            SELECT m.ticker AS id, 'kalshi' AS venue, m.title, COALESCE(m.raw->>'yes_sub_title', '') AS sub
            FROM kalshi_markets m WHERE m.ticker = %s
            UNION ALL
            SELECT condition_id, 'poly', question, '' FROM poly_markets WHERE condition_id = %s""",
                         (typed, typed))
        if found:
            m = dict(found[0])
            if m["sub"].lower() in ("yes", "no"):
                m["sub"] = ""
            boot["open"] = m
        else:
            boot["q"] = typed
    return render_template_string(VISUALISE_PAGE, boot=boot, top=plottable()[:20])


@app.route("/visualise/data")
def visualise_data():
    """OHLC buckets for the chart.

    Aggregated in the database rather than in the browser: a two-year market is
    ~100k one-minute rows, which is both a slow response and an unreadable chart.
    """
    ident = (request.args.get("ticker") or "").strip()
    table, key, _ = candle_source(ident)
    job = auto_fetch(ident, bool(table))
    if not table:
        if job == "running" or (job == "done" and ident.startswith("0x")):
            # Polymarket's candles are made from its trades a few seconds after.
            return jsonify({"pending": True, "bars": [],
                            "message": "downloading this market’s history…"})
        with JOBS_LOCK:
            j = JOBS.get(f"{market_venue(ident)[0]}:{ident}") or {}
        return jsonify({"error": j.get("message") if j.get("state") == "error"
                        else "no trades in this market’s history", "bars": []})

    interval = request.args.get("interval", "auto")
    span = db.query(f"SELECT count(*) n, min(ts) f, max(ts) l FROM {table}"
                    f" WHERE {key} = %s", (ident,))[0]
    if interval not in STEP_MINUTES:
        minutes = max((span["l"] - span["f"]).total_seconds() / 60, 1)
        interval = next((step for step in STEP_MINUTES
                         if minutes / STEP_MINUTES[step] <= TARGET_BARS), "1 day")

    rows = db.query(f"""
        SELECT date_bin(%s::interval, ts, TIMESTAMPTZ '2001-01-01') AS bucket,
               (array_agg(open ORDER BY ts))[1] AS open,
               max(high) AS high, min(low) AS low,
               (array_agg(close ORDER BY ts DESC))[1] AS close,
               coalesce(sum(volume), 0) AS volume
        FROM {table} WHERE {key} = %s
        GROUP BY bucket ORDER BY bucket""", (interval, ident))

    bars = [[int(r["bucket"].timestamp() * 1000), float(r["open"]), float(r["high"]),
             float(r["low"]), float(r["close"]), float(r["volume"])] for r in rows]
    return jsonify({"bars": bars, "interval": interval, "updating": job == "running",
                    "interval_label": dict(INTERVALS).get(interval, interval),
                    "source": span["n"],
                    "traded": sum(1 for b in bars if b[5] > 0)})


STALE_SECONDS = 15 * 60       # data this far behind puts a line under the top bar


def _behind(s):
    s = int(s)
    if s < 3600:
        return f"{max(s // 60, 1)} min"
    if s < 86400:
        return f"{s // 3600} h {s % 3600 // 60} min"
    return f"{s // 86400} d {s % 86400 // 3600} h"


def _freshness():
    """How far behind Kalshi's live candles and the Polymarket feed are, in seconds."""
    kalshi = None
    try:
        live = ratelimit.client().get(ratelimit.KEY + "live")
        if live:
            kalshi = time.time() - json.loads(live)["minute"]
    except Exception:
        pass
    if kalshi is None:
        r = db.query("SELECT EXTRACT(EPOCH FROM now() - max(ts)) AS s FROM kalshi_candles"
                     " WHERE ts > now() - interval '7 days'")
        kalshi = float(r[0]["s"]) if r and r[0]["s"] is not None else 7 * 86400
    r = db.query("SELECT EXTRACT(EPOCH FROM now() - covered_to) AS s FROM poly_feed")
    poly = float(r[0]["s"]) if r and r[0]["s"] is not None else None
    late = [f"{name} {_behind(v)}" for name, v in (("Kalshi", kalshi), ("Polymarket", poly))
            if v is not None and v > STALE_SECONDS]
    return {"kalshi_s": round(kalshi), "poly_s": None if poly is None else round(poly),
            "stale": bool(late), "text": "Data is behind: " + ", ".join(late) + "." if late else ""}


@app.route("/freshness")
def freshness():
    """Is collection current? For the line every page shows when it is not.
    With candles on demand there is nothing to be behind."""
    if not settings.ALWAYS_COLLECT:
        return jsonify({"stale": False})
    try:
        return jsonify(_cached(("freshness",), 60, _freshness))
    except Exception:
        return jsonify({"stale": False})


@app.route("/query")
def query():
    sql = request.args.get("sql", "")
    # Keep the pickers on screen for whichever table the query came from.
    name = request.args.get("table") or None
    panels = (build_panels(name, request.args.get("asset"), None,
                           request.args.get("dim", "")) if name else [])

    try:
        rows = run(sql)
        if request.args.get("format") == "csv":
            cols = list(rows[0].keys()) if rows else []
            return _csv_response(_csv_lines(cols, [[list(r.values()) for r in rows]]), "query")
        return render(rows=rows, cols=list(rows[0].keys()) if rows else [], sql=sql,
                      panels=panels, table_name=name, sql_open=True)
    except Exception as exc:
        return render(sql=sql, error=str(exc), panels=panels, table_name=name, sql_open=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--host", default="127.0.0.1",
                        help="use 0.0.0.0 to allow other machines on your LAN")
    args = parser.parse_args()
    # Downloads started from the page share the Kalshi budget below live's hot
    # markets and above backfill.
    ratelimit.DEFAULT = "warm"
    # The minute-by-minute record behind /api-usage's charts (monitor.py).
    threading.Thread(target=monitor.run, args=(threading.Event(),), daemon=True,
                     name="monitor").start()
    threading.Thread(target=keep_fresh, args=(threading.Event(),), daemon=True,
                     name="refresh").start()
    threading.Thread(target=keep_status, args=(threading.Event(),), daemon=True,
                     name="status").start()

    print(f"http://127.0.0.1:{args.port}")
    try:
        from waitress import serve
    except ImportError:
        # Flask's own server: fine on a laptop, not meant for a public address.
        app.run(host=args.host, port=args.port, threaded=True)
    else:
        serve(app, host=args.host, port=args.port, threads=16, channel_timeout=300,
              ident="prediction_markets")
