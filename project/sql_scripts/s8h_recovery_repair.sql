UPDATE warehouse.lnd.transactions
SET customer_id = CAST(amount_cents AS VARCHAR)
WHERE amount_cents = 1100 AND customer_id = 's8h-erase-control';
