-- The trades table, with the table name as a placeholder.
CREATE TABLE {{TABLE}} (ts TIMESTAMP, symbol SYMBOL, trade_id LONG, price LONG, qty LONG, is_buyer_maker BOOLEAN)
TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, symbol, trade_id);
