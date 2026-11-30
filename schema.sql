-- Kalshi and Polymarket market data. Safe to re-run.
--
-- Every fact lives in one table and the chains are enforced:
--
--   Kalshi:      kalshi_series -> kalshi_events -> kalshi_markets
--   Polymarket:                   poly_events   -> poly_markets
--
-- A market's category, series and event details are read from its event, not
-- copied onto every market. Prices are NUMERIC, not float: the venues quote
-- exact decimal values and float would make equality comparisons unreliable.
--
-- Only the catalogue, the pairs (market_links) and the search's records are
-- stored. Candles and trades are downloaded from the venue when asked for
-- (ondemand.py) and kept in Redis for a while, never here.


-- ---------------------------------------------------------------------------
-- Kalshi
-- ---------------------------------------------------------------------------

-- A question template: rules, data source, timing. `frequency` says whether it
-- repeats (fifteen_min, hourly, daily, ...) or is asked once (one_off, custom).
CREATE TABLE IF NOT EXISTS kalshi_series (
    series_ticker TEXT PRIMARY KEY,
    category      TEXT,
    title         TEXT,
    frequency     TEXT
);
-- How Kalshi charges on the series' markets: fee_type is quadratic (takers
-- pay 0.07 x C x p x (1-p)) or quadratic_with_maker_fees (makers pay too),
-- scaled by fee_multiplier -- 0.5 on some, 0 (no fee) on others.
ALTER TABLE kalshi_series ADD COLUMN IF NOT EXISTS fee_type TEXT;
ALTER TABLE kalshi_series ADD COLUMN IF NOT EXISTS fee_multiplier DOUBLE PRECISION;
-- Kalshi's finer labels for the series ('Tennis', 'Basketball', 'Fed'), below
-- its category; the viewer's category panel searches them.
ALTER TABLE kalshi_series ADD COLUMN IF NOT EXISTS tags TEXT[];

-- One instance of a series, e.g. "Bitcoin price on Oct 26 at 5pm". Dates stay
-- on the markets: a fifth of events hold markets that close at different times.
CREATE TABLE IF NOT EXISTS kalshi_events (
    event_ticker       TEXT PRIMARY KEY,
    series_ticker      TEXT NOT NULL REFERENCES kalshi_series (series_ticker),
    title              TEXT,
    sub_title          TEXT,
    category           TEXT,
    -- True when exactly one market in the event can resolve yes, so their
    -- prices should add up to about 100%.
    mutually_exclusive BOOLEAN,
    strike_period      TEXT,
    raw                JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS kalshi_events_series_idx ON kalshi_events (series_ticker);
CREATE INDEX IF NOT EXISTS kalshi_events_category_idx ON kalshi_events (category);

-- One yes/no contract. Everything but `strike` is Kalshi's own value; `raw`
-- is the payload exactly as Kalshi sent it.
CREATE TABLE IF NOT EXISTS kalshi_markets (
    ticker        TEXT PRIMARY KEY,
    event_ticker  TEXT NOT NULL REFERENCES kalshi_events (event_ticker) ON DELETE CASCADE,
    title         TEXT,
    status        TEXT,
    result        TEXT,
    open_time     TIMESTAMPTZ,
    close_time    TIMESTAMPTZ,
    -- How yes relates to the strikes: greater, greater_or_equal, less,
    -- less_or_equal, between, structured, custom -- or empty.
    strike_type   TEXT,
    floor_strike  NUMERIC(20, 6),
    cap_strike    NUMERIC(20, 6),
    -- The one level the question turns on: floor_strike, else cap_strike.
    -- Lets "same strike" be compared with Polymarket.
    strike        NUMERIC(20, 6),
    volume        NUMERIC(20, 4),
    open_interest NUMERIC(20, 4),
    raw           JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS kalshi_markets_event_idx ON kalshi_markets (event_ticker);
CREATE INDEX IF NOT EXISTS kalshi_markets_close_idx ON kalshi_markets (close_time);
CREATE INDEX IF NOT EXISTS kalshi_markets_strike_type_idx ON kalshi_markets (strike_type);

-- Kalshi's perpetual futures were dropped on 3 Nov 2026 (never collected
-- here); their empty tables go. A table that somehow holds rows is kept.
-- (Dynamic SQL: a table named in the block itself is looked up even where the
-- branch never runs, and a fresh database has neither.)
DO $$
DECLARE
    has_rows boolean;
BEGIN
    IF to_regclass('kalshi_perp_candles') IS NOT NULL THEN
        EXECUTE 'SELECT EXISTS (SELECT 1 FROM kalshi_perp_candles)' INTO has_rows;
        IF NOT has_rows THEN
            EXECUTE 'DROP TABLE kalshi_perp_candles';
        END IF;
    END IF;
    IF to_regclass('kalshi_perp_markets') IS NOT NULL AND to_regclass('kalshi_perp_candles') IS NULL THEN
        EXECUTE 'SELECT EXISTS (SELECT 1 FROM kalshi_perp_markets)' INTO has_rows;
        IF NOT has_rows THEN
            EXECUTE 'DROP TABLE kalshi_perp_markets';
        END IF;
    END IF;
END $$;


-- ---------------------------------------------------------------------------
-- Polymarket. No series level: markets are grouped under events only.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS poly_events (
    event_id     TEXT PRIMARY KEY,
    slug         TEXT,
    title        TEXT,
    category     TEXT,          -- mapped from the tags to Kalshi's category names
    tags         TEXT[],
    market_count INTEGER
);

CREATE INDEX IF NOT EXISTS poly_events_category_idx ON poly_events (category);

CREATE TABLE IF NOT EXISTS poly_markets (
    condition_id  TEXT PRIMARY KEY,
    event_id      TEXT REFERENCES poly_events (event_id) ON DELETE CASCADE,
    slug          TEXT,
    question      TEXT,
    -- The Yes-side token; its price is the probability.
    yes_token_id  TEXT,
    end_date      TIMESTAMPTZ,
    closed        BOOLEAN,
    -- Same vocabulary as Kalshi's strike_type, worked out from the wording of
    -- the question, so best-effort. strike is the first dollar amount in it.
    strike_type   TEXT,
    strike        NUMERIC(20, 6),
    -- The date the question names, often a day before end_date: "Will Bitcoin
    -- reach $73,000 on August 20?" resolves on the 21st.
    stated_date   DATE,
    volume        NUMERIC(20, 4),
    liquidity     NUMERIC(20, 4),
    raw           JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS poly_markets_event_idx ON poly_markets (event_id);
CREATE INDEX IF NOT EXISTS poly_markets_end_idx ON poly_markets (end_date);
-- When a question resolves: the date it names, else end_date. The viewer's
-- nearby panel filters on this; the zone is spelled out because DATE ->
-- timestamptz otherwise depends on the session and cannot be indexed. It must
-- match the viewer's expression exactly to be used.
CREATE INDEX IF NOT EXISTS poly_markets_close_idx
    ON poly_markets ((COALESCE((stated_date::timestamp AT TIME ZONE 'Asia/Kolkata'), end_date)));

-- ---------------------------------------------------------------------------
-- Text search (q= in the API, the viewer's search boxes): ILIKE through trigrams.
-- ---------------------------------------------------------------------------

CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE INDEX IF NOT EXISTS kalshi_markets_title_trgm_idx
    ON kalshi_markets USING gin (title gin_trgm_ops);
-- The API's q= also matches a ticker prefix; without this that half reads
-- the whole table.
CREATE INDEX IF NOT EXISTS kalshi_markets_ticker_trgm_idx
    ON kalshi_markets USING gin (ticker gin_trgm_ops);

-- Market lists sort by one of these, largest or latest first, a page at a
-- time: each index is in exactly that order, so a page reads a few hundred
-- rows instead of sorting four million.
CREATE INDEX IF NOT EXISTS kalshi_markets_volume_sort_idx
    ON kalshi_markets (volume DESC NULLS LAST, ticker);
CREATE INDEX IF NOT EXISTS kalshi_markets_close_sort_idx
    ON kalshi_markets (close_time DESC NULLS LAST, ticker);
CREATE INDEX IF NOT EXISTS kalshi_markets_open_sort_idx
    ON kalshi_markets (open_time DESC NULLS LAST, ticker);
CREATE INDEX IF NOT EXISTS poly_markets_volume_sort_idx
    ON poly_markets (volume DESC NULLS LAST, condition_id);
CREATE INDEX IF NOT EXISTS poly_markets_end_sort_idx
    ON poly_markets (end_date DESC NULLS LAST, condition_id);

-- The viewer's old related-wording panel matched titles by trigram; title
-- matching (vectors) replaced it on 4 Nov 2026 and nothing reads these now.
DROP TABLE IF EXISTS kalshi_titles;
DROP INDEX IF EXISTS kalshi_markets_title_hash_idx;
DROP INDEX IF EXISTS poly_markets_question_gist_idx;
-- q= in the API and the viewer's search use this one (ILIKE through trigrams).
CREATE INDEX IF NOT EXISTS poly_markets_question_trgm_idx
    ON poly_markets USING gin (question gin_trgm_ops);
-- Indexes on columns nothing has ever filled.
DROP INDEX IF EXISTS poly_markets_strike_type_idx;
DROP INDEX IF EXISTS poly_markets_stated_idx;


-- ---------------------------------------------------------------------------
-- Similar markets, within and across venues (match.py, api/similar.py). Every
-- market as one record (propositions.py explains each field); `sources` says,
-- field by field, whether the venue sent it ("native") or it was read from
-- the wording ("regex"). Each record's template has one vector in `templates`
-- (vector.sql, applied once pgvector is enabled).
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS propositions (
    venue        TEXT NOT NULL,
    market_id    TEXT NOT NULL,
    group_id     TEXT,
    kind         TEXT,
    subject      TEXT,
    entity       TEXT,
    comparator   TEXT,
    low          DOUBLE PRECISION,
    high         DOUBLE PRECISION,
    unit         TEXT,
    when_at      TEXT,          -- a date, a month (2026-07), a quarter (2026-Q3) or a year
    when_kind    TEXT,          -- by, on, within, after
    placeholder  BOOLEAN NOT NULL DEFAULT false,
    template     TEXT,
    topic        TEXT[],
    sources      JSONB,
    made_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (venue, market_id)
);

CREATE INDEX IF NOT EXISTS propositions_template_idx ON propositions (template);
CREATE INDEX IF NOT EXISTS propositions_group_idx ON propositions (venue, group_id);

-- Template embeddings kept as plain arrays until pgvector is enabled; then
-- vector.sql moves them into `templates` and drops this (so it is only made
-- while `templates` does not exist).
DO $$
BEGIN
    IF to_regclass('templates') IS NULL THEN
        CREATE TABLE IF NOT EXISTS template_vectors (
            template  TEXT PRIMARY KEY,
            model     TEXT NOT NULL,
            vec       REAL[] NOT NULL
        );
    END IF;
END $$;


-- ---------------------------------------------------------------------------
-- The HTTP API (api/). Keys are stored only as a SHA-256 of the key itself:
-- they are long random strings, so a plain hash is enough to make a stolen
-- table useless. `scope` is 'read' (data only) or 'full' (may also ask for
-- backfills); rate_per_min overrides the default request limit.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS api_keys (
    key_id       BIGSERIAL PRIMARY KEY,
    name         TEXT NOT NULL UNIQUE,
    key_hash     TEXT NOT NULL UNIQUE,
    key_prefix   TEXT NOT NULL,         -- the first characters, to tell keys apart
    scope        TEXT NOT NULL DEFAULT 'full' CHECK (scope IN ('read', 'full')),
    rate_per_min INTEGER,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_used_at TIMESTAMPTZ,
    revoked_at   TIMESTAMPTZ
);

-- Every API request, for the viewer's /api-usage page. The API writes them in
-- batches a few seconds after the fact; store.prune drops them after 30 days.
CREATE TABLE IF NOT EXISTS api_requests (
    at          TIMESTAMPTZ NOT NULL,
    key_id      BIGINT,                 -- NULL: no key, or a wrong one
    method      TEXT NOT NULL,
    path        TEXT NOT NULL,          -- as asked: /v1/markets/KX.../candles
    endpoint    TEXT,                   -- the route: /v1/markets/{ticker}/candles
    params      JSONB,                  -- the query string
    tickers     TEXT[],                 -- the markets it was about
    status      SMALLINT NOT NULL,
    error       TEXT,                   -- the error code of a refusal
    ms          REAL NOT NULL,
    row_count   INTEGER,
    bytes       BIGINT,
    client_ip   TEXT,
    user_agent  TEXT
);

CREATE INDEX IF NOT EXISTS api_requests_at_idx ON api_requests (at);



-- ---------------------------------------------------------------------------
-- Upgrades for databases made by an earlier version of this file.
-- ---------------------------------------------------------------------------

-- The daily data check (check.py): one row per check per run.
CREATE TABLE IF NOT EXISTS checks (
    run_at  TIMESTAMPTZ NOT NULL,
    name    TEXT NOT NULL,
    status  TEXT NOT NULL,          -- ok, warn, fail
    value   TEXT,                   -- one line, for people
    detail  JSONB,
    PRIMARY KEY (run_at, name)
);

-- The logbook behind the viewer's /log page (logbook.py): what changed on the
-- server and why, written by hand. kind: design, code, ops, incident, note.
CREATE TABLE IF NOT EXISTS logbook (
    entry_id  BIGSERIAL PRIMARY KEY,
    at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    kind      TEXT NOT NULL DEFAULT 'note',
    title     TEXT NOT NULL,
    body      TEXT,
    author    TEXT
);


-- ---------------------------------------------------------------------------
-- The scanner (scan.py): markets asking the same question on both venues,
-- and every price gap or set of prices that did not add up, from when it was
-- first seen until it went (ended_at). Read-only: nothing is traded.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS scan_pairs (
    kalshi_ticker  TEXT NOT NULL,
    condition_id   TEXT NOT NULL,
    relation       TEXT NOT NULL,       -- identical, complement, same_outcome
    why            TEXT,
    text_distance  REAL,
    found_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (kalshi_ticker, condition_id)
);

-- The same market on both venues (links.py): which Polymarket outcome pays
-- exactly when the Kalshi market's YES pays. status is a person's review
-- (auto, confirmed, rejected), which the matchers never change.
CREATE TABLE IF NOT EXISTS market_links (
    kalshi_ticker  TEXT NOT NULL,
    condition_id   TEXT NOT NULL,
    poly_index     SMALLINT NOT NULL,   -- 0: Polymarket's first outcome, 1: its second
    method         TEXT NOT NULL,       -- sports, crypto, fed, events, general
    confidence     REAL NOT NULL,
    settles        TEXT NOT NULL,       -- same, differs, unknown
    why            TEXT,
    note           TEXT,
    status         TEXT NOT NULL DEFAULT 'auto',
    reviewed_at    TIMESTAMPTZ,
    first_seen     TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (kalshi_ticker, condition_id)
);
CREATE INDEX IF NOT EXISTS market_links_poly_idx ON market_links (condition_id);

CREATE TABLE IF NOT EXISTS scan_findings (
    finding_id     BIGSERIAL PRIMARY KEY,
    kind           TEXT NOT NULL,       -- cross, set_sell, set_buy, ladder
    key            TEXT NOT NULL,
    title          TEXT,
    relation       TEXT,
    legs           JSONB NOT NULL,      -- what to buy: venue, id, side, price, fee, size
    cost           NUMERIC(12, 4),
    payout         NUMERIC(12, 4),
    edge           NUMERIC(12, 4),      -- payout - cost, per contract
    edge_net       NUMERIC(12, 4),      -- after estimated fees
    best_edge_net  NUMERIC(12, 4),
    size           NUMERIC(20, 4),
    closes_at      TIMESTAMPTZ,
    note           TEXT,
    first_seen     TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen      TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at       TIMESTAMPTZ
);

-- edge_net / cost per year until the last market closes: what the money
-- tied up earns, to hold against simply keeping it in the bank.
ALTER TABLE scan_findings ADD COLUMN IF NOT EXISTS yearly NUMERIC(12, 4);

CREATE UNIQUE INDEX IF NOT EXISTS scan_findings_open_idx ON scan_findings (key) WHERE ended_at IS NULL;
CREATE INDEX IF NOT EXISTS scan_findings_ended_idx ON scan_findings (ended_at);


-- ---------------------------------------------------------------------------
-- Stake's sportsbook odds (stake.py), read-only; empty unless STAKE_SOURCE is set
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS stake_events (
    event_id   TEXT PRIMARY KEY,
    sport      TEXT NOT NULL,
    league     TEXT NOT NULL,
    home       TEXT NOT NULL,
    away       TEXT NOT NULL,
    starts_at  TIMESTAMPTZ NOT NULL,
    first_seen TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- What is offered now: every read replaces it.
CREATE TABLE IF NOT EXISTS stake_outcomes (
    event_id   TEXT NOT NULL REFERENCES stake_events ON DELETE CASCADE,
    market     TEXT NOT NULL,           -- winner, spread, total
    line       DOUBLE PRECISION NOT NULL DEFAULT 0,   -- spread: the home team's handicap
    side       TEXT NOT NULL,           -- home, away, draw, over, under
    odds       NUMERIC(12, 4) NOT NULL, -- decimal, stake included
    suspended  BOOLEAN NOT NULL DEFAULT false,
    read_at    TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (event_id, market, line, side)
);

-- The Kalshi market, and the side of it, that asks the same (stakelinks.py).
CREATE TABLE IF NOT EXISTS stake_links (
    event_id       TEXT NOT NULL REFERENCES stake_events ON DELETE CASCADE,
    market         TEXT NOT NULL,
    line           DOUBLE PRECISION NOT NULL,
    side           TEXT NOT NULL,
    kalshi_ticker  TEXT NOT NULL,
    kalshi_side    TEXT NOT NULL,       -- yes, no
    why            TEXT,
    status         TEXT NOT NULL DEFAULT 'auto',
    reviewed_at    TIMESTAMPTZ,
    first_seen     TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, market, line, side)
);
CREATE INDEX IF NOT EXISTS stake_links_kalshi_idx ON stake_links (kalshi_ticker);
