# prediction_markets

A catalogue of Kalshi and Polymarket on a 24/7 Ubuntu server: every market open
now or closed in the last 60 days, read again about every minute, and the
markets that are the same on both venues, paired. Candles and trades are not
stored: they are downloaded from the venue when a chart, a market page or the
API asks for them. A browser viewer and an HTTP API for Python.

- The whole design on one page: [`docs/architecture.html`](docs/architecture.html)
  (second tab: the API).

## The six programs

| Program | What it does | Runs |
|---|---|---|
| `discover.py` | the catalogue: every open market on both venues about every minute, closed ones every 15 min, expired ones pruned hourly | always |
| `match.py` | one record per market and a vector per question template, for `/similar` and the pairing | always, every 10 min |
| `scan.py` | the pairs (`links.py`), and the scanner: price gaps between the venues and prices that do not add up (`/scan`); reports only, never trades | always, every 5 min |
| `check.py` | the daily check and the watchdog; failures pushed through ntfy | always, once a day at 09:00 UTC |
| `api/` | the HTTP API, 4 processes | always |
| `viewer.py` | the browser viewer | always |

Until 25 Nov 2026 five more programs collected every candle and trade all the
time (`activity.py`, `live.py`, `trades.py`, `aggregate.py`, `backfill.py`);
they are gone, and their tables are exported to `~/archive/stored_history` by
`deploy/export_stored_history.py` and then dropped by
`deploy/drop_stored_history.py`.

They run as systemd services, so they start on boot and restart if they crash:

```bash
sudo bash deploy/install-services.sh --force   # installs the six, removes retired ones
systemctl status prediction-markets-discover   # any of them
tail -f ~/logs/discover.log                    # each writes ~/logs/<program>.log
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

The database layout (`schema.sql`, `vector.sql`) is applied once per change,
by whichever runs first: the deploy or a starting program. A program starting
on an unchanged layout does not touch it. It never drops a table.

**Don't restart them while the network refuses new connections** (the venues
unreachable in the logs): each keeps working on the connections it already
has, and a restart closes them until the network comes back. The install
script checks for this and refuses unless given `--force`.

## The catalogue

**discover.py** reads each venue's open markets again `OPEN_SYNC_SECONDS` (60)
after the last read began, each venue on its own thread (Kalshi's read takes
~75 s, Polymarket's a few minutes); markets that closed every
`MARKET_SYNC_MINUTES` (15); Kalshi's series list once a day; and deletes
markets closed more than `MARKET_RETENTION_DAYS` (60) ago, hourly. A market's
row keeps the venue's own payload (`raw`): rules, close time, last price,
24-hour volume. It is rewritten only when its status, volume or close time
changes, so its last price is as of its last trade. When each venue was last
read in full goes to Redis (`catalogue:read_at`): the status page, the
watchdog and the API's `latest` say it. Progress is saved in
`data/state/discovery.json`, so a read cut short resumes from its last page.

Every Kalshi request from every program comes out of one budget,
`KALSHI_REQUESTS_PER_MIN` (240), shared through Redis (`ratelimit.py`): no
60-second window above it, no second above `KALSHI_MAX_PER_SECOND` (15);
discovery and the viewer's downloads first, the API next, the scanner on what
is left; a 429 halves it for everyone. Polymarket has its own
(`POLY_REQUESTS_PER_MIN`, 300). While a venue cannot be reached every request
waits, checking every 30 s, and carries on from where it was; a dropped
connection is retried three times at once first.

## The same market on both venues

`links.py`, run by the scanner every 5 minutes, into `market_links`. Each link
is a Kalshi market and the Polymarket outcome that pays exactly when its YES
pays (`poly_index`; for a Yes/No market, 1 is "the opposite side"). Matchers,
strongest first: **sports** (league, date and teams from Polymarket's slug and
Kalshi's event ticker -- codes where the venues share them, names otherwise;
winner with the draw, spreads and totals at the same line), **crypto**
(BTC/ETH/SOL/XRP "above" strikes at the same moment and level), **fed** (meeting
and move), and **general** (nearest wordings by embedding, relate.py's rules,
then a word-for-word check of what is asked). Each says how it settles: `same`,
`differs` (crypto: CF Benchmarks against Binance; "above 65" against "at least
65") with a note, or `unknown` (general: read both rules). A pair whose tight
books disagree by more than 25 cents (outside a game in play) is marked "check
the pair" and left out of the scanner until a person confirms it. Reviews
(`confirmed` / `rejected`) are kept for good; a pair no matcher finds for a day
is dropped unless reviewed. Shown on the viewer's **Pairs** page (both venues'
bid/ask, gap, edge; confirm / reject; chart or live both), on every market
page, on the **Overview** by matcher, and in the API: `GET /v1/links`,
`GET /v1/markets/{ticker}/linked`, `linked` in `GET /v1/markets/{ticker}`;
`pmapi.links()`, `pmapi.linked()`.

## Candles on demand

`ondemand.py`. Nothing downloads candles or trades in the background. A chart,
a market page or an API request asks for a market's window, and what the
window is missing is downloaded there and then:

- **Kalshi**: its candlestick endpoint (`/series/{s}/markets/{t}/candlesticks`),
  at the coarsest period it offers that divides the interval asked for -- 1
  day, 1 hour or 1 minute -- so a year-long market charts by the day without
  reading every minute of it.
- **Polymarket** has no candle endpoint: the market's trade list (data API v2,
  newest first, 1,000 a page) is read back to the window's start and made into
  one-minute candles: the price of the market's first outcome (a trade in the
  other at p counts as 1 - p), volume in shares. Its list runs a few minutes
  behind (`POLY_LIST_LAG_SECONDS`, 900, is the margin kept). A read stops after
  `ONDEMAND_POLY_MAX_TRADES` (500,000); past that the answer covers the newest
  part and says so (`partial`).

What was downloaded is kept in Redis (`pm:od:*`, compressed): an open market's
for 6 hours, reused as is for a minute and then topped up with only what is
new; a closed one's for a week. Two pages asking for the same market download
once. A download gives up after `ONDEMAND_DEADLINE_SECONDS` (120). The viewer
downloads a market's last 60 days at a minute (its whole life at an hour or a
day) in the background, and the page fills in when it is done.

## The API

```bash
.venv/bin/uvicorn api.main:app --host 127.0.0.1 --port 8000 --workers 4
```

Public at `https://theonealpha.tail947e08.ts.net:8443` through Tailscale Funnel;
every request needs a key in `X-API-Key`. Interactive docs at `/docs`, a summary
in the API tab of `docs/architecture.html`.

```bash
python -m api.keys create laptop                # prints the key once
python -m api.keys create notebook --read-only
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
pm.latest(["A", "B"])                            # last traded price, from the catalogue
pm.links(status="confirmed")                     # the pairs
```

Candles come at `1m 5m 15m 1h 4h 1d`, forward-filled by default (only inside
what was downloaded, after the first trade) or `fill=raw`, as JSON, CSV or
Parquet; `coverage` says what was downloaded. The first request for a long
window of a busy market takes a few seconds; asking again is answered from the
cache.

Both venues through the same calls: a Polymarket market is its condition id
(`0x...`) wherever a ticker goes, and lists of markets take `venue=poly` or
`venue=all`. Polymarket's trades themselves are at
`/v1/markets/{condition_id}/trades` (`pm.trades(...)`), downloaded for the
request. Bars shorter than a minute -- 1, 5, 10, 15 or 30 seconds -- come from
`/v1/markets/{ticker}/bars` (`pm.bars(...)`), made from the market's trades for
the request: up to 24 hours and 20,000 bars a request.

## The viewer

`viewer.py --host 100.106.150.105 --port 8080`, behind `VIEWER_USER` /
`VIEWER_PASSWORD_HASH`, public at `https://theonealpha.tail947e08.ts.net`.

- the catalogue's tables, with filters; a market's page (its old address,
  `/table/kalshi_candles?ticker=...`, still works): what it is, the same market
  on the other venue, related wording, nearby markets, its series, and its
  one-minute candles, downloaded as the page opens
- **Charts**: any market, its candles downloaded as its tab opens; two merged
  on one axis
- **Overview**: both venues' catalogue, by sector, and the pairs by matcher; **Pairs**
- **`/scan`**: the scanner's findings, each with its working and the fee rule
  used (Polymarket's per-market rate; Kalshi's 0.07 x p x (1 - p) times the
  series' `fee_multiplier`)
- **`/live`**: one market's trades as they happen, as 1- or 5-second bars and a
  trade tape, or two markets as lines on one axis (`?with=`). Nothing is stored:
  `livetrades.py` follows a market while a page asks for it, keeps its trades two
  hours in Redis (`pm:live:*`) and drops them. Kalshi's come from its trade list
  every 2 s (at most 2 markets, from the shared budget); Polymarket's from its
  market WebSocket, through Cloudflare WARP's local proxy when `POLY_WS_PROXY`
  is set. A market is followed from when it is opened; nothing earlier is fetched, only
  what a dropped connection missed. All Polymarket markets (up to 50) share one
  connection, on which they come and go without reconnecting. Each market also has its **order book** (YES side); changes
  of the best bid and ask are drawn as dashed lines on the chart.
- **`/status`**: when each venue was last read, the pairs and the scanner, the
  downloads in the cache, both venues' budgets, the database and the API. Its
  history is one JSON line a minute in `data/state/monitor/`, kept 30 days.
- pages are sent gzipped when the browser accepts it (8-12x smaller)
- **search** (`marketsearch.py`): every box finds open markets by title, ticker or topic
  ("tennis"), from a small SQLite index in `data/state/search.db` made anew every 10 minutes;
  the picker (`web/site.js`) lists every match. Table boxes open a topic's whole list
- **in play / result / paused** on Live and Pairs, from the catalogue (`linkview.phases`); nothing before a game
- **tabs** on Live: each view opened, one market or several, kept in the browser; those not shown
  are still followed (`/live/keep`, every 10 seconds)
- **several markets at once** (up to 4) on Live and Charts, with their **sum** in a graph of its
  own centred on 1 (click it to enlarge it), and how often it is further from 1 than a limit: of last trades, or on Live of the middles of the best bids and asks
- **charts** can be drawn with TradingView Lightweight Charts (`web/lightweight-charts.js`
  5.2.1, Apache 2.0, unchanged; `web/tv.js` is the adapter): the default on Charts, with
  EMA, VWAP, Bollinger and RSI, and a switch on Live. Loaded only when shown
- slow pages are kept for seconds to minutes (`KEEP_PAGES` in `viewer.py`), shown at once and
  remade behind; a reload or any change makes a new one. Unchanged pages are answered 304.
  The live feed, a market's own page and downloads are never kept

## Tests

Run on the server, from the project folder (`bash run_tests.sh` runs them
all, about 6 minutes). Each builds its own schema and Redis prefix, never
touches the real data, and drops its schema again when it passes.

```bash
.venv/bin/python tests/ondemand_test.py    # downloads and the cache, both venues (1 min)
.venv/bin/python tests/api_test.py         # every endpoint and key             (3 min)
.venv/bin/python tests/ratelimit_test.py   # the shared budget, 3 processes     (2 min)
.venv/bin/python tests/panels_test.py      # nearby markets, market pages       (30 s)
.venv/bin/python tests/monitor_test.py     # the status charts' minute files    (10 s)
```

`tests/mock_kalshi.py` and `tests/mock_poly.py` are the simulated venues they run
against: trades known in advance, so every candle can be checked.

## Files

```
discover.py    the catalogue's schedule and its saved progress
catalogue.py   one venue listing -> series / events / markets rows
ondemand.py    candles downloaded when asked, kept a while in Redis
links.py       the same market on both venues
scan.py        the scanner
match.py       the search's records and vectors
livetrades.py  the Live page's trades and order books
ratelimit.py   the shared request budget
venues.py      the Kalshi and Polymarket calls
store.py       schema setup, upserts, pruning
monitor.py     the minute-by-minute record behind /status
viewer.py      the browser viewer
api/           the HTTP API; pmapi.py is its Python client
settings.py    every tunable, read from .env (see .env.example)
schema.sql     tables; vector.sql the search's vectors
deploy/        systemd services, install-services.sh, the export and drop of the old tables
tests/         the tests above and the simulated venues
docs/          the architecture page
```

`.env` needs `PGPASSWORD`; copy `.env.example`, which lists every setting.

The programs create the tables themselves and **delete markets that closed more
than `MARKET_RETENTION_DAYS` ago**. Do not point them at a database holding
markets you want to keep without `--no-prune` or `MARKET_RETENTION_DAYS=0`.

## Two things worth knowing

**Kalshi's catalogue is mostly combination markets.** `KXMVE*` tickers are
auto-generated multi-leg parlays; discovery leaves them out.

**Polymarket's own price history is not OHLC.** Its `/prices-history` returns
the order-book midpoint once a minute, not trades. The candles here are made
from trades instead and are genuine OHLCV.
