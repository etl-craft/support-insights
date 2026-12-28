-- Snowflake compacts its managed Iceberg tables and removes their old files itself.
ALTER ICEBERG TABLE cdc.client_alpha_cs_data SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE cdc.client_beta_cs_data SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE cdc.client_gamma_cs_data SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE cdc.steward_cs_data SET DATA_RETENTION_TIME_IN_DAYS = 1;
