-- TimescaleDB layer on top of schema.sql. Applied by store.ensure_schema()
-- only when the timescaledb extension is installed; safe to re-run.
--
-- The candle tables become hypertables (one chunk per day) and chunks older
-- than two days are compressed. Candles are not deleted by age: they go when
-- their market leaves the store (store.prune).
--
-- Every candle is stamped with the START of the minute it covers, on both
-- venues, so a bucket is just time_bucket(width, ts).

SELECT create_hypertable('kalshi_candles', by_range('ts', INTERVAL '1 day'),
                         if_not_exists => TRUE, migrate_data => TRUE);
SELECT create_hypertable('poly_candles', by_range('ts', INTERVAL '1 day'),
                         if_not_exists => TRUE, migrate_data => TRUE);
SELECT create_hypertable('poly_trades', by_range('ts', INTERVAL '1 day'),
                         if_not_exists => TRUE, migrate_data => TRUE);

-- Compression: rows grouped per market, newest first, which is how they are read.
DO $$
DECLARE t record;
BEGIN
    FOR t IN SELECT * FROM (VALUES ('kalshi_candles', 'ticker'),
                                   ('poly_candles', 'condition_id'),
                                   ('poly_trades', 'condition_id')) v(tbl, seg)
    LOOP
        IF NOT EXISTS (SELECT 1 FROM timescaledb_information.hypertables
                       WHERE hypertable_schema = current_schema()
                         AND hypertable_name = t.tbl AND compression_enabled) THEN
            EXECUTE format('ALTER TABLE %I SET (timescaledb.compress,'
                           ' timescaledb.compress_segmentby = %L,'
                           ' timescaledb.compress_orderby = %L)', t.tbl, t.seg, 'ts DESC');
        END IF;
        PERFORM add_compression_policy(t.tbl, INTERVAL '2 days', if_not_exists => TRUE);
    END LOOP;
END $$;


-- ---------------------------------------------------------------------------
-- The 5m / 15m / 1h rollups (continuous aggregates) and the candles_* views
-- over them went on 13 Nov 2026: nothing read them. The API and the viewer
-- make every interval from the one-minute candles when asked, so an answer
-- always matches what is stored. Dropped here for databases that have them.
-- ---------------------------------------------------------------------------

DROP VIEW IF EXISTS candles_1m, candles_5m, candles_15m, candles_1h;
DROP MATERIALIZED VIEW IF EXISTS kalshi_candles_1h CASCADE;
DROP MATERIALIZED VIEW IF EXISTS kalshi_candles_15m CASCADE;
DROP MATERIALIZED VIEW IF EXISTS kalshi_candles_5m CASCADE;
DROP MATERIALIZED VIEW IF EXISTS poly_candles_1h CASCADE;
DROP MATERIALIZED VIEW IF EXISTS poly_candles_15m CASCADE;
DROP MATERIALIZED VIEW IF EXISTS poly_candles_5m CASCADE;
