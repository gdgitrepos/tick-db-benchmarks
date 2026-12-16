-- As sql/10_create_table.sql, with the symbol column's capacity declared for a universe of several thousand symbols
-- (QuestDB's default is 256). Used when QDB_CREATE_SQL names this file.
CREATE TABLE {{TABLE}} (ts TIMESTAMP, symbol SYMBOL CAPACITY 8192, trade_id LONG, price LONG, qty LONG, is_buyer_maker BOOLEAN)
TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, symbol, trade_id);
