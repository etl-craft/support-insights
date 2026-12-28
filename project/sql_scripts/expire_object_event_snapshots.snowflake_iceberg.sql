-- Snowflake compacts its managed Iceberg tables and removes their old files itself.
ALTER ICEBERG TABLE lnd.gamma_object_events SET DATA_RETENTION_TIME_IN_DAYS = 0;
