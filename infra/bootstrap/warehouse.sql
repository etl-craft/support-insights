CREATE SCHEMA IF NOT EXISTS support_insights.lnd WITH (location = 's3://warehouse/lnd/');
CREATE SCHEMA IF NOT EXISTS support_insights.prs WITH (location = 's3://warehouse/prs/');
CREATE SCHEMA IF NOT EXISTS support_insights.cdc WITH (location = 's3://warehouse/cdc/');
CREATE SCHEMA IF NOT EXISTS support_insights.pre_ods WITH (location = 's3://warehouse/pre_ods/');
CREATE SCHEMA IF NOT EXISTS support_insights.ods WITH (location = 's3://warehouse/ods/');
CREATE SCHEMA IF NOT EXISTS support_insights.dm WITH (location = 's3://warehouse/dm/');
CREATE SCHEMA IF NOT EXISTS support_insights.dwh WITH (location = 's3://warehouse/dwh/');
CREATE SCHEMA IF NOT EXISTS support_insights.ds WITH (location = 's3://warehouse/ds/');
CREATE SCHEMA IF NOT EXISTS support_insights.info WITH (location = 's3://warehouse/info/');
CREATE SCHEMA IF NOT EXISTS support_insights.vw WITH (location = 's3://warehouse/vw/');
CREATE SCHEMA IF NOT EXISTS support_insights.aud_mirror
    WITH (location = 's3://warehouse/aud_mirror/');
CREATE TABLE IF NOT EXISTS support_insights.lnd.gamma_object_events (
    event_key varchar, object_key varchar, etag varchar, size bigint, event_time timestamp(6)
    with time zone
);
