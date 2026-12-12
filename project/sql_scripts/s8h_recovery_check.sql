SELECT CAST(customer_id AS BIGINT)
FROM warehouse.lnd.transactions
WHERE amount_cents = 1100;
