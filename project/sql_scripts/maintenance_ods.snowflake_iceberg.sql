-- Snowflake compacts its managed Iceberg tables and removes their old files itself.
ALTER ICEBERG TABLE ods.interactions SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE ods.agents SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE ods.support_areas SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE ods.customer_types SET DATA_RETENTION_TIME_IN_DAYS = 1;
