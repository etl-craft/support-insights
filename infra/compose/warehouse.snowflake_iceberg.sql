-- The schemas etl-craft writes in the Snowflake database support_insights, and the table the Gamma
-- webhook inserts its object signals into, on Snowflake-managed Iceberg storage like the project's.
CREATE SCHEMA lnd;
CREATE SCHEMA prs;
CREATE SCHEMA cdc;
CREATE SCHEMA pre_ods;
CREATE SCHEMA ods;
CREATE SCHEMA dm;
CREATE SCHEMA dwh;
CREATE SCHEMA ds;
CREATE SCHEMA info;
CREATE SCHEMA vw;
CREATE SCHEMA aud_mirror;
CREATE ICEBERG TABLE lnd.gamma_object_events (
    event_key STRING, object_key STRING, etag STRING, size BIGINT, event_time TIMESTAMP_LTZ(6)
) EXTERNAL_VOLUME = 'SNOWFLAKE_MANAGED' ICEBERG_VERSION = 2 CATALOG = 'SNOWFLAKE';
