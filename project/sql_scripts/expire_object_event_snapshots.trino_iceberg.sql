SET SESSION support_insights.expire_snapshots_min_retention = '1h';
ALTER TABLE lnd.gamma_object_events EXECUTE expire_snapshots(retention_threshold => '1h');
