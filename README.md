# prediction_markets

Kalshi and Polymarket market data in PostgreSQL on a 24/7 Ubuntu server: every
market open now or closed in the last 30 days, with one-minute trade candles
(and, for Polymarket, every trade), a browser viewer and an HTTP API for Python.

- The whole design on one page: [`docs/architecture.html`](docs/architecture.html)
  (second tab: the API).
- The stress test of 1 Nov 2026 and what it fixed:
  [`docs/stress-test-2026-11-01.html`](docs/stress-test-2026-11-01.html).

## The ten programs

| Program | What it does | Runs |
|---|---|---|
| `discover.py` | lists every open market on both venues, imports closed ones, deletes expired ones | always, a pass every 15 min |
| `activity.py` | scores each Kalshi scan, publishes the hot list | always |
| `live.py` | Kalshi one-minute candles: hot markets every minute, others as they trade | always |
| `trades.py` | every Polymarket trade: the feed every 15 s, gaps caught up market by market | always |
| `aggregate.py` | Polymarket one-minute candles, made from the stored trades | always |
| `backfill.py` | fills history on both venues (`--venue all`); `--report`, `--verify`, `--refetch` | always (`--forever`): a pass every 15 min once done |
| `match.py` | one record per market and a vector per question template, for `/similar` | always, every 10 min |
| `check.py` | the daily data check: re-reads samples, looks for gaps and impossible values, pushes the result through ntfy | always, once a day at 09:00 UTC |
| `api/` | the HTTP API, 4 processes | always |
| `viewer.py` | the browser viewer, `/status` charts | always |
| `scan.py` | the scanner: price gaps between the venues and prices that do not add up (`/scan`); reports only, never trades | always, every 5 min |

They run as systemd services, so they start on boot and restart if they crash:

```bash
sudo bash deploy/install-services.sh        # once: moves them from tmux to services
systemctl status prediction-markets-live    # any of the ten
tail -f ~/logs/live.log                     # each writes ~/logs/<program>.log
sudo systemctl restart prediction-markets-api
```

To deploy from the laptop, commit and then run one command. It pushes to the
server, restarts only the programs whose files changed (worked out from their
imports), applies the database layout if that changed, and can write the entry
in the viewer's log:

```bash
.\deploy "Title for the log" "What changed and why"   # PowerShell; both optional
bash deploy.sh "Title for the log" "What changed and why"   # Git Bash
bash deploy.sh --dry-run        # push, then only say what would restart
```

The database layout (`schema.sql`, `timescale.sql`, `vector.sql`) is applied
once per change, by whichever runs first: the deploy or a starting program.
A program starting on an unchanged layout does not touch it.

**Don't restart them while the network refuses new connections** (Kalshi
unreachable in the logs): each keeps working on the connections it already has,
and a restart closes them until the network comes back. The install script
checks for this and refuses unless given `--force`.

## Collection

**Candles on demand** (the default; `ALWAYS_COLLECT=1` brings back the
collectors below). Nothing downloads candles or trades in the background. A
market is downloaded when something asks for it: opening it on the Charts page
(also in a merged tab) or its market page, or a candle request to the API
(`/v1/markets/{ticker}/candles`, `/v1/candles`, and so `pmapi`). The first time,
its whole history inside `BACKFILL_DAYS` (60); after that, for a market still
open, only what is new (at most every 2 minutes from the viewer, 30 s from the
API). Polymarket's candles are made from its trades straight after. The
catalogue keeps every open market, and closed ones for `MARKET_RETENTION_DAYS`
(60): each venue's open list is read again `OPEN_SYNC_SECONDS` (60) after the
last read began, each on its own thread (Kalshi's takes ~75 s, Polymarket's a
few minutes), closed markets every 15 minutes, expired ones pruned hourly.
A dropped connection is retried three times at once before the host is
treated as down (which pauses requests to it for the next 30 s check).

**The same market on both venues** (`links.py`, run by the scanner every 5
minutes, into `market_links`). Each link is a Kalshi market and the
Polymarket outcome that pays exactly when its YES pays (`poly_index`; for a
Yes/No market, 1 is "the opposite side"). Matchers, strongest first:
**sports** (league, date and teams from Polymarket's slug and Kalshi's event
ticker -- codes where the venues share them, names otherwise; winner with the
draw, spreads and totals at the same line), **crypto** (BTC/ETH/SOL/XRP
"above" strikes at the same moment and level), **fed** (meeting and move), and
**general** (nearest wordings by embedding, relate.py's rules, then a
word-for-word check of what is asked). Each says how it settles: `same`,
`differs` (crypto: CF Benchmarks against Binance; "above 65" against "at
least 65") with a note, or `unknown` (general: read both rules). A pair whose
tight books disagree by more than 25 cents (outside a game in play) is marked
"check the pair" and left out of the scanner until a person confirms it.
Reviews (`confirmed` / `rejected`) are kept for good; a pair no matcher finds
for a day is dropped unless reviewed. Shown on the viewer's **Pairs** page
(both venues' bid/ask, gap, edge; confirm / reject; chart or live both), on
every market page, and in the API: `GET /v1/links`, `GET
/v1/markets/{ticker}/linked`, `linked` in `GET /v1/markets/{ticker}`;
`pmapi.links()`, `pmapi.linked()`.

**discover.py** (with `ALWAYS_COLLECT=1`) lists every open market every `MARKET_SYNC_MINUTES` (15),
imports markets that closed since the last pass, and deletes markets that
closed more than `MARKET_RETENTION_DAYS` (30) ago, candles included. Each pass
is also a scan: every market's volume, and when it was read, goes to
`kalshi_observations`. Progress is saved in `data/state/discovery.json`, so a
pass cut short resumes from its last page.

**activity.py** scores each finished scan inside PostgreSQL: a smoothed
contracts-per-minute rate with a one-hour half-life, seeded for new markets
with total volume / time open. A market whose volume did not move had no
trades, so its candles are marked complete without a request. The busiest
markets, as many as the budget can fetch every minute, go on the hot list in
Redis.

**live.py** fetches the hot markets every minute, then every market that traded
since its last fetch. Only minutes with a trade are stored.

**backfill.py** fills history back to each market's open (or `BACKFILL_DAYS`):

```bash
python backfill.py --report            # coverage, no downloads
python backfill.py --verify            # candle volumes vs market volumes
python backfill.py --verify --repair   # re-download what does not match
python backfill.py --ticker T --refetch --from 2026-10-20 --to 2026-10-21
```

Every Kalshi request from every program comes out of one budget,
`KALSHI_REQUESTS_PER_MIN` (240), shared through Redis (`ratelimit.py`): no
60-second window above it, no second above `KALSHI_MAX_PER_SECOND` (15), hot
markets first, backfill on what is left, and a 429 halves it for everyone.
While Kalshi cannot be reached every request waits, checking every 30 s, and
carries on from where it was.

## Polymarket

Polymarket has no candle endpoint, so the candles are made here from its
trades, which it publishes one by one with their size and the taker's wallet.

**trades.py** reads the feed of every trade on Polymarket every
`POLY_FEED_SECONDS` (15) -- about 900 trades a minute, a few requests -- and
stores them in `poly_trades`, from Polymarket's data API v2 (v1 was retired on
2 Nov 2026). One read goes back at most `POLY_FEED_MOST` trades (100,000, about
1.5 hours); after a longer gap it starts again, and markets that traded in the
gap (discovery saw their volume rise) are read one by one.

**aggregate.py** turns stored trades into one-minute candles in `poly_candles`:
the price of the market's first outcome (a trade in the other at p counts as
1 - p), volume in shares, notional in USDC. `--rebuild --from ...` makes any
stretch again. In the same statement it keeps `poly_last_price`, each market's
newest candle, so pages that show a market's price never search the candles
for it; it fills the table itself (about 30 s) when it starts and finds it empty.

**backfill.py --venue poly** reads each market's trade list once, back to its
start: one request for all but the busiest, which are stored
`POLY_MARKET_BATCH` (50,000) trades at a time as they are read -- so every
market's history is its real trades, however many there are.

```bash
python backfill.py --venue poly --report
python backfill.py --venue poly --verify     # re-read sample markets, compare trade by trade
python aggregate.py --rebuild --from 2026-11-01
```

Polymarket answers from copies that run 2-6 minutes behind, so its candles
arrive about five minutes late (Kalshi's, one to two). It has its own request
budget (`POLY_REQUESTS_PER_MIN`, 300), and goes through Cloudflare WARP when
`VPN_PROXY` is set (`socks5h://127.0.0.1:40000`), falling back to the direct
line if WARP is down. Kalshi stays direct: it refuses WARP's addresses.

## The API

```bash
.venv/bin/uvicorn api.main:app --host 127.0.0.1 --port 8000 --workers 4
```

Public at `https://theonealpha.tail947e08.ts.net:8443` through Tailscale Funnel;
every request needs a key in `X-API-Key`. Interactive docs at `/docs`, a summary
in the API tab of `docs/architecture.html`.

```bash
python -m api.keys create laptop                # prints the key once
python -m api.keys create notebook --read-only  # cannot push backfills
python -m api.keys list
python -m api.keys revoke laptop
```

From Python, copy `pmapi.py` next to your notebook:

```python
from pmapi import Client
pm = Client("https://theonealpha.tail947e08.ts.net:8443", key="pm_...")

pm.markets(q="bitcoin", status="open")           # DataFrame
pm.candles("KXBTCD-...", "5m", start="2026-10-25")  # indexed by ts, forward-filled
pm.closes(["A", "B"], "1h")                      # one close column per market
pm.bars("KXATPMATCH-...", 5, start="2026-11-06T19:00Z", end="2026-11-06T22:00Z")
                                                 # 5-second bars, made from trades now
pm.wait(pm.backfill("KXBTCD-..."))               # download it again, now
```

Candles come at `1m 5m 15m 1h 4h 1d`, forward-filled by default (only where
every trade is known to be stored) or `fill=raw`, as JSON, CSV or Parquet.

Both venues through the same calls: a Polymarket market is its condition id
(`0x...`) wherever a ticker goes, and lists of markets take `venue=poly` or
`venue=all`. Polymarket's trades themselves are at
`/v1/markets/{condition_id}/trades` (`pm.trades(...)`).

Bars shorter than a minute -- 1, 5, 10, 15 or 30 seconds -- come from
`/v1/markets/{ticker}/bars` (`pm.bars(...)`), made from the market's trades for
the request and never stored: a Kalshi market's trades are downloaded from
Kalshi (one request per 1,000, from the shared budget at the API's priority),
a Polymarket market's read from `poly_trades`. Up to 24 hours and 20,000 bars a
request. `examples/venue_compare.ipynb` uses them to chart one match on both
venues.
Pushed backfills run inside the API, batched so queued jobs share requests,
and survive restarts: a running job with no heartbeat for `API_JOB_LEASE_SECONDS`
is taken over by another process.

## The viewer

`viewer.py --host 100.106.150.105 --port 8080`, behind `VIEWER_USER` /
`VIEWER_PASSWORD_HASH`, public at `https://theonealpha.tail947e08.ts.net`.

- tables, filters, candle charts, manage, stats -- as before
- on a market's page: **related wording** (title similarity, with a slider) and
  **nearby markets** (same expiry, same odds, or both)
- **`/scan`**: the scanner's findings, each with its working and the fee rule
  used (Polymarket's per-market rate; Kalshi's 0.07 x p x (1 - p) times the
  series' `fee_multiplier`)
- pages are sent gzipped when the browser accepts it (8-12x smaller)
- **`/live`**: one market's trades as they happen, as 1- or 5-second bars and a
  trade tape, or two markets as lines on one axis (`?with=`). Nothing is stored:
  `livetrades.py` follows a market while a page asks for it, keeps its trades two
  hours in Redis (`pm:live:*`) and drops them. Kalshi's come from its trade list
  every 2 s (at most 2 markets, from the shared budget); Polymarket's from its
  market WebSocket, which the networks here cut, so it goes through Cloudflare
  WARP's local proxy (`POLY_WS_PROXY`, `warp-cli` in proxy mode on port 40000,
  MASQUE tunnel). Polymarket's REST trade list runs ~7 minutes behind; the 15
  minutes before a Polymarket market is opened are read from it (not stored),
  again every ~20 s until it reaches the opening. Each market also has its
  **order book** (YES side): Kalshi's order book endpoint every 2 s,
  Polymarket's book and price_change events from the WebSocket; changes of the
  best bid and ask are kept beside the trades (`pm:live:q:*`) and drawn as
  dashed lines on the chart.
- **`/status`**: one page for everything happening now -- live ingestion,
  backfill progress, the Kalshi budget, discovery, the database and the API. Its history is one JSON line
  a minute in `data/state/monitor/`, kept 30 days.

## Tests

Run on the server, from the project folder. Each builds its own schema and Redis
prefix, never touches the real data, and drops its schema again when it passes.

```bash
.venv/bin/python tests/activity_test.py    # scoring rules, case by case      (seconds)
.venv/bin/python tests/ratelimit_test.py   # the shared budget, 3 processes   (3.5 min)
.venv/bin/python tests/panels_test.py      # related wording, nearby markets  (30 s)
.venv/bin/python tests/monitor_test.py     # the usage charts' minute files   (10 s)
.venv/bin/python tests/api_test.py         # every endpoint, keys, jobs       (2 min)
.venv/bin/python tests/live_test.py        # the collectors end to end, with faults (35 min)
.venv/bin/python tests/stress_test.py      # everything under load           (25 min)
.venv/bin/python tests/poly_test.py        # Polymarket end to end, with faults (40 min)
```

`tests/mock_kalshi.py` and `tests/mock_poly.py` are the simulated venues they run
against: trades known in advance, so every stored trade and candle can be checked.

## Files

```
discover.py    the pass schedule and its saved progress
activity.py    scores, the cold-market rule, the hot list
live.py        the one-minute loop (Kalshi)
trades.py      the Polymarket trade feed and gap catch-up
aggregate.py   Polymarket candles from trades
backfill.py    history, --report, --verify, --refetch
fetch.py       batch candle requests: plan, fetch, store, book-keep (Kalshi)
poly.py        Polymarket trades: read, store, book-keep
ratelimit.py   the shared request budget
catalogue.py   one venue listing -> series / events / markets rows
venues.py      the Kalshi and Polymarket calls
store.py       schema setup, upserts, pruning, candle writes
monitor.py     the minute-by-minute record behind /status
viewer.py      the browser viewer
api/           the HTTP API; pmapi.py is its Python client
settings.py    every tunable, read from .env (see .env.example)
schema.sql     tables; timescale.sql adds hypertables and compression
deploy/        systemd services and install-services.sh
tests/         the tests above and the simulated Kalshi
docs/          the architecture page and the stress-test report
```

`.env` needs `PGPASSWORD`; copy `.env.example`, which lists every setting.

The programs create the tables themselves and **delete markets that closed more
than `MARKET_RETENTION_DAYS` ago, candles included**. Do not point them at a
database holding history you want to keep without `--no-prune` or
`MARKET_RETENTION_DAYS=0`.

## Two things worth knowing

**Kalshi's catalogue is mostly combination markets.** `KXMVE*` tickers are
auto-generated multi-leg parlays; discovery leaves them out.

**Polymarket's own price history is not OHLC.** Its `/prices-history` returns
the order-book midpoint once a minute, not trades. The candles here are made
from trades instead and are genuine OHLCV, every one.
