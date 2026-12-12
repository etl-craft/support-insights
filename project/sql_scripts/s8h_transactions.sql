SELECT customer_id, amount_cents
FROM (
    VALUES
        (CAST('s8h-erase-anonymize' AS VARCHAR), CAST(700 AS BIGINT)),
        (CAST('s8h-erase-drop' AS VARCHAR), CAST(900 AS BIGINT)),
        (CAST('s8h-erase-control' AS VARCHAR), CAST(1100 AS BIGINT))
) AS generated(customer_id, amount_cents)
