SELECT CAST(customer_id AS BIGINT)
FROM lnd.transactions
WHERE amount_cents = 1100;
