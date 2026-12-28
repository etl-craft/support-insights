-- Snowflake compacts its managed Iceberg tables and removes their old files itself.
ALTER ICEBERG TABLE info.data_dictionary SET DATA_RETENTION_TIME_IN_DAYS = 1;
