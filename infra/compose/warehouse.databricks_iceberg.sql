-- The schemas etl-craft writes in the Unity Catalog catalog support_insights, and the table the
-- Gamma webhook inserts its object signals into: Delta with UniForm, like the project's own.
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
CREATE TABLE lnd.gamma_object_events (
    event_key STRING, object_key STRING, etag STRING, size BIGINT, event_time TIMESTAMP
) TBLPROPERTIES (
    'delta.enableIcebergCompatV2' = 'true', 'delta.universalFormat.enabledFormats' = 'iceberg'
);
