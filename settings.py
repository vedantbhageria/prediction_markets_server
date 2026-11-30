"""Every tunable, read from the environment / .env."""

import os

from db import load_env

load_env()


def _num(name, default, cast=int):
    raw = os.environ.get(name, "").strip()
    return cast(raw) if raw else default


def _list(name):
    return [part.strip() for part in os.environ.get(name, "").split(",") if part.strip()]


# --- venues -----------------------------------------------------------------
VENUES = _list("LIVE_VENUES") or ["kalshi", "poly"]
KALSHI_API_URL = (os.environ.get("KALSHI_API_URL", "").strip()
                  or "https://external-api.kalshi.com/trade-api/v2")
REDIS_URL = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
REDIS_PREFIX = os.environ.get("REDIS_PREFIX", "pm:")   # tests use their own
# While a venue cannot be reached, every request to it waits and one check
# tries to connect this often; the moment it works they all carry on.
NET_PROBE_SECONDS = _num("NET_PROBE_SECONDS", 30, float)
# ...and before that, a dropped connection is tried again at once this many
# times (the network here resets many new connections to the venues).
QUICK_RETRIES = _num("QUICK_RETRIES", 8)
# A proxy (Cloudflare WARP in proxy mode: socks5h://127.0.0.1:40000) that
# requests to these hosts go through by preference. If it cannot connect they
# go direct, and try it again after VPN_RETRY_SECONDS; if the direct line
# fails they try it. Empty = always direct. Kalshi is not on the list by
# default: it answers 403 to WARP's addresses.
VPN_PROXY = os.environ.get("VPN_PROXY", "").strip()
VPN_HOSTS = _list("VPN_HOSTS") or ["gamma-api.polymarket.com", "data-api.polymarket.com"]
VPN_RETRY_SECONDS = _num("VPN_RETRY_SECONDS", 300, float)

# --- markets store ----------------------------------------------------------
# The catalogue holds markets that are still running or closed within this
# many days. Older ones are deleted on every prune.
MARKET_RETENTION_DAYS = _num("MARKET_RETENTION_DAYS", 60)

MARKET_SYNC_MINUTES = _num("MARKET_SYNC_MINUTES", 15, float)
# With candles on demand, each venue's open list is read again this many
# seconds after the last read started (or at once, if a read takes longer).
OPEN_SYNC_SECONDS = _num("OPEN_SYNC_SECONDS", 60, float)
MARKET_CATEGORIES = _list("MARKET_CATEGORIES")       # Kalshi only; empty = all

# --- request budget ---------------------------------------------------------
# Every Kalshi request from every program (discover, the scanner, downloads) comes out
# of this one budget, shared through Redis. Kalshi publishes 20/s for signed-in
# Basic accounts and nothing for anonymous ones, so the default stays far below.
KALSHI_REQUESTS_PER_MIN = _num("KALSHI_REQUESTS_PER_MIN", 240)
# ...and never more than this in any one second, whatever the budget: Kalshi
# counts per second (20/s for signed-in Basic accounts).
KALSHI_MAX_PER_SECOND = _num("KALSHI_MAX_PER_SECOND", 15, float)

# --- candles on demand --------------------------------------------------------
# Nothing is collected all the time: a chart, a market page or an API request
# downloads its candles from the venue there and then (ondemand.py), and what
# it got is kept in Redis for a while, never in the database.
# A minute is complete once it ended this long ago (Kalshi).
SETTLE_SECONDS = _num("LIVE_SETTLE_SECONDS", 60)
# One download gives up after this long.
ONDEMAND_DEADLINE_SECONDS = _num("ONDEMAND_DEADLINE_SECONDS", 120)
# A Polymarket market's trades are read back to the window's start, but no
# more than this many in one go; past it the answer covers the newest part.
ONDEMAND_POLY_MAX_TRADES = _num("ONDEMAND_POLY_MAX_TRADES", 500_000)

# --- Polymarket ----------------------------------------------------------------
# Its own budget, shared the same way as Kalshi's: every Polymarket request
# from every program. Polymarket publishes far higher limits; this stays well
# inside them, and a 429 halves it as on Kalshi.
POLY_REQUESTS_PER_MIN = _num("POLY_REQUESTS_PER_MIN", 300)
POLY_MAX_PER_SECOND = _num("POLY_MAX_PER_SECOND", 8, float)
# A market's own trade list is trusted up to this long before it was asked:
# longer than the stalest copy of the venue seen (about six and a half
# minutes). A market that has not traded lately says nothing about the age of
# the copy that answered.
POLY_LIST_LAG = _num("POLY_LIST_LAG_SECONDS", 900)
# Where Polymarket is (the tests point these at a simulated one).
POLY_GAMMA_URL = os.environ.get("POLY_GAMMA_URL", "").strip() or "https://gamma-api.polymarket.com"
POLY_DATA_URL = os.environ.get("POLY_DATA_URL", "").strip() or "https://data-api.polymarket.com"

# --- Stake (stake.py): a third set of odds, read-only -------------------------
# Where its odds come from: "oddspapi" (oddspapi.py) or "file"; empty = off.
STAKE_SOURCE = os.environ.get("STAKE_SOURCE", "").strip()
STAKE_FILE = os.environ.get("STAKE_FILE", "").strip() or "data/stake.json"
# Never more often than this; OddsPapi's monthly allowance makes it far rarer.
STAKE_POLL_SECONDS = _num("STAKE_POLL_SECONDS", 300, float)
STAKE_LEAGUES = [x.lower() for x in _list("STAKE_LEAGUES")]     # empty = all of oddspapi.LEAGUES
ODDSPAPI_KEY = os.environ.get("ODDSPAPI_KEY", "").strip()
# The proxy its requests go through (names are looked up there too); without
# one it does not connect at all.
ODDSPAPI_PROXY = (os.environ.get("ODDSPAPI_PROXY", "").strip() or VPN_PROXY
                  or os.environ.get("POLY_WS_PROXY", "").strip())
ODDSPAPI_URL = os.environ.get("ODDSPAPI_URL", "").strip() or "https://api.oddspapi.io"
