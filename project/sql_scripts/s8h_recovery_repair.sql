UPDATE lnd.transactions
SET customer_id = CAST(amount_cents AS VARCHAR(32))
WHERE amount_cents = 1100 AND customer_id = 's8h-erase-control';
