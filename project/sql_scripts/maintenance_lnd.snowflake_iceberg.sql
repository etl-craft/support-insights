-- Snowflake compacts its managed Iceberg tables and removes their old files itself.
ALTER ICEBERG TABLE lnd.client_alpha_cs_data SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE lnd.client_beta_cs_data SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE lnd.client_gamma_cs_data SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE lnd.steward_ds_agents SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE lnd.steward_ds_customer_types SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE lnd.steward_ds_support_areas SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE lnd.steward_cs_data SET DATA_RETENTION_TIME_IN_DAYS = 1;
ALTER ICEBERG TABLE lnd.gamma_object_events SET DATA_RETENTION_TIME_IN_DAYS = 0;
ALTER ICEBERG TABLE lnd.transactions SET DATA_RETENTION_TIME_IN_DAYS = 1;
