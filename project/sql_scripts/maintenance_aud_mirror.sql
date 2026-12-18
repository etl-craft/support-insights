ALTER TABLE aud_mirror.aud_actions
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_actions
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_actions
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_agent_commands
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_agent_commands
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_agent_commands
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_agent_request_receipts
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_agent_request_receipts
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_agent_request_receipts
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_agents
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_agents
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_agents
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_alert_deliveries
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_alert_deliveries
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_alert_deliveries
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_alert_event_deliveries
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_alert_event_deliveries
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_alert_event_deliveries
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_announcements
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_announcements
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_announcements
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_attempt_acknowledgements
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_attempt_acknowledgements
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_attempt_acknowledgements
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_attempt_log_chunks
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_attempt_log_chunks
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_attempt_log_chunks
    EXECUTE remove_orphan_files(retention_threshold => '7d');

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

ALTER TABLE aud_mirror.aud_cfg_access_bindings_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_access_bindings_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_access_bindings_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_accounts_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_accounts_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_accounts_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_alert_channels_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_alert_channels_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_alert_channels_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_business_rules_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_business_rules_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_business_rules_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_calendar_holidays_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_calendar_holidays_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_calendar_holidays_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_calendars_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_calendars_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_calendars_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_columns_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_columns_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_columns_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_group_members_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_group_members_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_group_members_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_groups_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_groups_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_groups_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_pipeline_dependency_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_pipeline_dependency_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_pipeline_dependency_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_pipelines_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_pipelines_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_pipelines_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_pools_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_pools_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_pools_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_projects_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_projects_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_projects_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_role_actions_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_role_actions_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_role_actions_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_roles_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_roles_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_roles_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_tables_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_tables_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_tables_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_task_dependency_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_task_dependency_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_task_dependency_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_task_parameters_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_task_parameters_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_task_parameters_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_cfg_tasks_history
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_cfg_tasks_history
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_cfg_tasks_history
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_column_lineage
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_column_lineage
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_column_lineage
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_connection_reservations
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_connection_reservations
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_connection_reservations
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_control_requests
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_control_requests
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_control_requests
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_controllers
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_controllers
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_controllers
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_dependency_consumption
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_dependency_consumption
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_dependency_consumption
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_docs_publication
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_docs_publication
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_docs_publication
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_engine_identity
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_engine_identity
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_engine_identity
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_erasure_subjects
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_erasure_subjects
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_erasure_subjects
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_event_file_decisions
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_event_file_decisions
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_event_file_decisions
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_event_files
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_event_files
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_event_files
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_event_keys
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_event_keys
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_event_keys
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_gate_decisions
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_gate_decisions
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_gate_decisions
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_gate_waits
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_gate_waits
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_gate_waits
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_held_positions
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_held_positions
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_held_positions
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_lineage_version_edges
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_lineage_version_edges
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_lineage_version_edges
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_lineage_versions
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_lineage_versions
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_lineage_versions
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_pipeline_pauses
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_pipeline_pauses
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_pipeline_pauses
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_pipeline_reparses
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_pipeline_reparses
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_pipeline_reparses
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

ALTER TABLE aud_mirror.aud_protection_events
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_protection_events
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_protection_events
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_resource_locks
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_resource_locks
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_resource_locks
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_retention_archives
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_retention_archives
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_retention_archives
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_retention_files
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_retention_files
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_retention_files
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_retention_ticks
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_retention_ticks
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_retention_ticks
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_run_interventions
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_run_interventions
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_run_interventions
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_run_parameter_overrides
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_run_parameter_overrides
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_run_parameter_overrides
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_schedule_cursors
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_schedule_cursors
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_schedule_cursors
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_seed_loads
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_seed_loads
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_seed_loads
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_target_hash_version
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_target_hash_version
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_target_hash_version
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_target_view_statement
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_target_view_statement
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_target_view_statement
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_task_attempts
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_task_attempts
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_task_attempts
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_task_documentation
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_task_documentation
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_task_documentation
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_task_events
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_task_events
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_task_events
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_task_items
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_task_items
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_task_items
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

ALTER TABLE aud_mirror.aud_team_tables
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_team_tables
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_team_tables
    EXECUTE remove_orphan_files(retention_threshold => '7d');

ALTER TABLE aud_mirror.aud_uploads
    EXECUTE optimize(file_size_threshold => '128MB');
ALTER TABLE aud_mirror.aud_uploads
    EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE aud_mirror.aud_uploads
    EXECUTE remove_orphan_files(retention_threshold => '7d');
