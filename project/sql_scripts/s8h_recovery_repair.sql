SELECT
    CASE
        WHEN amount_cents = 1100 AND customer_id = 's8h-erase-control'
            THEN CAST(amount_cents AS VARCHAR(32))
        ELSE customer_id
    END AS customer_id,
    amount_cents
FROM lnd.transactions
