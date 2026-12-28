
ALTER TABLE aud_mirror.aud_business_rules_results
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_business_rules_results
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_business_rules_results
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_business_rules_run_log
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_business_rules_run_log
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_business_rules_run_log
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_pipelines_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_pipelines_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_pipelines_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_tasks_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_tasks_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_tasks_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_event_keys
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_event_keys
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_event_keys
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_pipelines_run_log
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_pipelines_run_log
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_pipelines_run_log
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_project_bundles
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_project_bundles
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_project_bundles
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_task_attempts
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_task_attempts
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_task_attempts
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_task_offset_tracker
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_task_offset_tracker
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_task_offset_tracker
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_task_run_log
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_task_run_log
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_task_run_log
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_uploads
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_uploads
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_uploads
    EXECUTE remove_orphan_files(retention_threshold => '7d');
