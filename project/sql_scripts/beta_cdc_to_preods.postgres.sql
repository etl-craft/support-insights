SELECT
    src.source_id AS source_id,
    c.source_system_identifier AS source_system_identifier,
    a.agent_id AS agent_id,
    CASE WHEN c.date_of_interaction ~ '^[0-9]{14}$'
        AND pg_input_is_valid(
            SUBSTRING(c.date_of_interaction, 1, 4) || '-'
                || SUBSTRING(c.date_of_interaction, 5, 2) || '-'
                || SUBSTRING(c.date_of_interaction, 7, 2)
                || ' ' || SUBSTRING(c.date_of_interaction, 9, 2) || ':'
                || SUBSTRING(c.date_of_interaction, 11, 2) || ':'
                || SUBSTRING(c.date_of_interaction, 13, 2),
            'timestamp without time zone'
        )
        THEN CAST(
            SUBSTRING(c.date_of_interaction, 1, 4) || '-'
                || SUBSTRING(c.date_of_interaction, 5, 2) || '-'
                || SUBSTRING(c.date_of_interaction, 7, 2)
                || ' ' || SUBSTRING(c.date_of_interaction, 9, 2) || ':'
                || SUBSTRING(c.date_of_interaction, 11, 2) || ':'
                || SUBSTRING(c.date_of_interaction, 13, 2)
            AS TIMESTAMP
        )
    END AS interaction_date,
    s.support_area_id AS support_area_id,
    CASE c.status_of_interaction
        WHEN 'INTERACTION COMPLETED' THEN 'COMPLETED'
        WHEN 'CUSTOMER DROPPED' THEN 'DROPPED'
        ELSE c.status_of_interaction
    END AS interaction_status,
    c.type_of_interaction AS interaction_type,
    t.customer_type_id AS customer_type_id,
    CASE
        WHEN TRIM(c.contact_duration) = '' THEN NULL
        WHEN c.contact_duration ~ '^-?[0-9]+:[0-5][0-9]:[0-5][0-9]$'
            AND pg_input_is_valid(SPLIT_PART(c.contact_duration, ':', 1), 'bigint')
        THEN COALESCE(
            CASE WHEN (
                CAST(SPLIT_PART(c.contact_duration, ':', 1) AS DECIMAL(38, 0)) * 3600
                + CAST(SPLIT_PART(c.contact_duration, ':', 2) AS BIGINT) * 60
                + CAST(SPLIT_PART(c.contact_duration, ':', 3) AS BIGINT)
            ) BETWEEN -9223372036854775808 AND 9223372036854775807
            THEN CAST(CAST(
                CAST(SPLIT_PART(c.contact_duration, ':', 1) AS DECIMAL(38, 0)) * 3600
                + CAST(SPLIT_PART(c.contact_duration, ':', 2) AS BIGINT) * 60
                + CAST(SPLIT_PART(c.contact_duration, ':', 3) AS BIGINT)
            AS BIGINT) AS VARCHAR(20)) END,
            c.contact_duration
        )
        ELSE c.contact_duration
    END AS handle_time,
    CASE
        WHEN TRIM(c.after_contact_work_time) = '' THEN NULL
        WHEN c.after_contact_work_time ~ '^-?[0-9]+:[0-5][0-9]:[0-5][0-9]$'
            AND pg_input_is_valid(SPLIT_PART(c.after_contact_work_time, ':', 1), 'bigint')
        THEN COALESCE(
            CASE WHEN (
                CAST(SPLIT_PART(c.after_contact_work_time, ':', 1) AS DECIMAL(38, 0)) * 3600
                + CAST(SPLIT_PART(c.after_contact_work_time, ':', 2) AS BIGINT) * 60
                + CAST(SPLIT_PART(c.after_contact_work_time, ':', 3) AS BIGINT)
            ) BETWEEN -9223372036854775808 AND 9223372036854775807
            THEN CAST(CAST(
                CAST(SPLIT_PART(c.after_contact_work_time, ':', 1) AS DECIMAL(38, 0)) * 3600
                + CAST(SPLIT_PART(c.after_contact_work_time, ':', 2) AS BIGINT) * 60
                + CAST(SPLIT_PART(c.after_contact_work_time, ':', 3) AS BIGINT)
            AS BIGINT) AS VARCHAR(20)) END,
            c.after_contact_work_time
        )
        ELSE c.after_contact_work_time
    END AS work_time,
    CASE c.first_contact_solve
        WHEN 'TRUE' THEN TRUE
        WHEN 'FALSE' THEN FALSE
    END AS first_contact_resolution,
    c.incident_status AS query_status,
    c.type_of_resolution AS solution_type,
    c.support_rating AS customer_rating,
    'BETA' AS load_source,
    c.row_id AS source_record_id,
    c.pipeline_run_id AS source_pipeline_run_id,
    c.task_run_id AS source_task_run_id,
    CAST(NULL AS BIGINT) AS upload_id,
    CAST(NULL AS BOOLEAN) AS locked
FROM cdc.client_beta_cs_data AS c
LEFT JOIN ds.sources AS src
    ON src.source_name = 'CLIENT_BETA' AND src.is_active
LEFT JOIN ds.agents AS a
    ON a.pseudo_code = c.agent_code
    AND a.source_id = src.source_id
    AND a.is_active
LEFT JOIN ds.support_areas AS s
    ON s.support_area_name = c.contact_regarding
    AND s.source_id = src.source_id
    AND s.is_active
LEFT JOIN ds.customer_types AS t
    ON t.customer_type_name = c.customer_type
    AND t.source_id = src.source_id
    AND t.is_active
