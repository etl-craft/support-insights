-- Snowflake compacts its managed Iceberg tables and removes their old files itself.
ALTER ICEBERG TABLE dwh.ds_agents SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE dwh.ds_customer_types SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE dwh.ds_support_areas SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE dwh.ds_sources SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE dwh.info_data_dictionary SET DATA_RETENTION_TIME_IN_DAYS = 1;
