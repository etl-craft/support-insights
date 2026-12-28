-- Snowflake compacts its managed Iceberg tables and removes their old files itself.
ALTER ICEBERG TABLE pre_ods.customer_support_stage SET DATA_RETENTION_TIME_IN_DAYS = 1;
