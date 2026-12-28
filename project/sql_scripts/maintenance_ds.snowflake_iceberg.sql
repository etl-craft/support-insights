-- Snowflake compacts its managed Iceberg tables and removes their old files itself.
ALTER ICEBERG TABLE ds.agents SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE ds.customer_types SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE ds.support_areas SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE ds.sources SET DATA_RETENTION_TIME_IN_DAYS = 1;
