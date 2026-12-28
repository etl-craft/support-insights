-- Snowflake compacts its managed Iceberg tables and removes their old files itself.
ALTER ICEBERG TABLE dm.customer_support_fact SET DATA_RETENTION_TIME_IN_DAYS = 1;
