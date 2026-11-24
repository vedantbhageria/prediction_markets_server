"""API settings, read from the environment / the project's .env.

The database and Redis settings are the ones every other program uses, so the
API always reads what discovery and matching write.
"""

import os

import settings  # noqa: F401  (loads .env before the reads below)


def _num(name, default):
    raw = os.environ.get(name, "").strip()
    return int(raw) if raw else default


API_HOST = os.environ.get("API_HOST", "127.0.0.1")
API_PORT = _num("API_PORT", 8000)

# Requests per key per minute, unless the key has its own limit.
RATE_PER_MIN = _num("API_RATE_PER_MIN", 600)
# Requests with a missing or wrong key, from everyone together, per minute.
BAD_KEYS_PER_MIN = _num("API_BAD_KEYS_PER_MIN", 300)

MAX_ROWS = 10_000               # rows per page, any endpoint
DEFAULT_ROWS = 100              # ...when `limit` is not given (candles: MAX_ROWS)
STATEMENT_TIMEOUT = _num("API_STATEMENT_TIMEOUT_SECONDS", 30)
# Per API process. The API runs as several processes (uvicorn --workers,
# API_WORKERS in the service file), each with its own pool.
DB_POOL = _num("API_DB_POOL", 8)
