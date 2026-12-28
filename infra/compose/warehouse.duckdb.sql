-- The compose DuckDB warehouse (/warehouse/support_insights.duckdb, catalog `support_insights`).
-- etl-craft is the file's only writer, so the Gamma webhook lands each object signal as a JSON file
-- in /warehouse/gamma-events and lnd.gamma_object_events is a view over them.
CREATE SCHEMA IF NOT EXISTS lnd;
CREATE SCHEMA IF NOT EXISTS prs;
CREATE SCHEMA IF NOT EXISTS cdc;
CREATE SCHEMA IF NOT EXISTS pre_ods;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS dm;
CREATE SCHEMA IF NOT EXISTS dwh;
CREATE SCHEMA IF NOT EXISTS ds;
CREATE SCHEMA IF NOT EXISTS info;
CREATE SCHEMA IF NOT EXISTS vw;
CREATE SCHEMA IF NOT EXISTS aud_mirror;
CREATE OR REPLACE VIEW lnd.gamma_object_events AS
SELECT event_key, object_key, etag, size, event_time
FROM read_json(
    '/warehouse/gamma-events/*.json',
    format = 'newline_delimited',
    columns = {
        event_key: 'VARCHAR', object_key: 'VARCHAR', etag: 'VARCHAR', size: 'BIGINT',
        event_time: 'TIMESTAMPTZ'
    }
);
