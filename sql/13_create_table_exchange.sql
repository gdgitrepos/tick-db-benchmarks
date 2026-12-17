-- The trades table for the version-3 data: an exchange letter per trade, and the symbol capacity declared for a
-- universe of several thousand symbols (QuestDB's default is 256).
CREATE TABLE {{TABLE}} (ts TIMESTAMP, symbol SYMBOL CAPACITY 8192, trade_id LONG, price LONG, qty LONG, exchange SYMBOL)
TIMESTAMP(ts) PARTITION BY DAY WAL DEDUP UPSERT KEYS(ts, symbol, trade_id);
