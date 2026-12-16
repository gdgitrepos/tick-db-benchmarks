"""The two large queries on the many-symbol data, timed through the last row in the client and checked.

Run inside tickbench-client:1:
  scripts/client.sh big_queries2.py --ref /results/.../reference.json --only ohlc --runs 1 --label cold --out /results/.../queries.jsonl

ohlc       One-minute OHLC for every symbol over every trade. The database builds every bar and returns, per symbol
           and day, the bar count and checksums of the four prices, so the bars are timed and not their transfer.
ohlc_full  The same bars returned in full to the client (for sizes where that is practical); checked the same way.
asof       Every trade of every other symbol matched to the latest trade of the most active symbol at or before it;
           returns per-day counts and checksums of the matched rows. "verified" means the right timestamp was matched
           for every row; "tie_exact" also requires the highest trade ID where several trades share that timestamp.
Clock: query submitted -> last row in client memory (QuestDB Python client 6.1.0, QWP/WebSocket, Arrow batches).
The check runs after the clock stops; a failed check marks the observation invalid.
"""

import argparse
import json
import time

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

BARS = "SELECT ts AS minute, symbol, first(price) AS open, max(price) AS high, min(price) AS low, last(price) AS close " \
       "FROM {t} SAMPLE BY 1m ALIGN TO CALENDAR"


def queries(table, ref):
    return {
        "ohlc": "SELECT symbol, timestamp_floor('d', minute) AS day, count() AS bars, sum(open / 1000000) AS open, "
                "sum(high / 1000000) AS high, sum(low / 1000000) AS low, sum(close / 1000000) AS close, "
                "sum((close / 1000000) * ((cast(minute AS LONG) / 60000000) % 1440)) AS weighted "
                f"FROM ({BARS.format(t=table)})",
        "ohlc_full": BARS.format(t=table),
        "asof": f"SELECT timestamp_floor('d', a.ts) AS day, count() AS n, count(b.trade_id) AS matched, "
                f"sum(cast(a.ts AS LONG) - cast(b.ts AS LONG)) AS sum_lag_us, "
                f"sum(b.trade_id) AS sum_trade_id, sum(b.price / 1000000) AS sum_price_ticks "
                f"FROM (SELECT ts FROM {table} WHERE symbol <> '{ref['right']}') a "
                f"ASOF JOIN (SELECT ts, trade_id, price FROM {table} WHERE symbol = '{ref['right']}') b ORDER BY day",
    }


def ints(col):
    col = col.combine_chunks()
    return pc.cast(col, pa.int64()).to_numpy() if pa.types.is_timestamp(col.type) else col.to_numpy()


def check(qid, table, ref):
    if qid == "asof":
        got = [dict(zip(("day", "rows", "matched", "sum_lag_us", "sum_trade_id", "sum_price_ticks"), row)) for row in zip(
            [d.strftime("%Y-%m-%d") for d in table["day"].to_pylist()], *(table[c].to_pylist() for c in (
                "n", "matched", "sum_lag_us", "sum_trade_id", "sum_price_ticks")))]
        loose = ("day", "rows", "matched", "sum_lag_us")          # independent of which tied trade is taken
        ok = [{k: g[k] for k in loose} for g in got] == [{k: w[k] for k in loose} for w in ref["asof"]]
        info = {"days": len(got), "joined_rows": sum(g["rows"] for g in got), "tie_exact": got == ref["asof"]}
        if not info["tie_exact"]:
            info["got"] = got                                      # keep the answer for diagnosis
        return ok, info
    want = {(s, d): v for d, per in ref["ohlc"].items() for s, v in per.items()}
    if qid == "ohlc":
        days = [d.strftime("%Y-%m-%d") for d in table["day"].to_pylist()]
        cols = [table[c].to_pylist() for c in ("bars", "open", "high", "low", "close", "weighted")]
        got = {(s, d): list(v) for s, d, *v in zip(table["symbol"].to_pylist(), days, *cols)}
        return got == want, {"groups": len(got), "bars": sum(v[0] for v in got.values())}
    # ohlc_full: reduce the returned bars to the same per-symbol, per-day sums.
    minute = ints(table["minute"])
    sym = table["symbol"].combine_chunks().dictionary_encode()
    names, code = sym.dictionary.to_pylist(), sym.indices.to_numpy().astype(np.int64)
    day = minute // 86_400_000_000
    group = code * 100_000 + day
    order = np.argsort(group, kind="stable")
    g = group[order]
    first = np.flatnonzero(np.r_[True, g[1:] != g[:-1]])
    px = {c: ints(table[c])[order] // 1_000_000 for c in ("open", "high", "low", "close")}
    mod = (minute[order] // 60_000_000) % 1440
    sums = np.column_stack([np.add.reduceat(np.ones(len(g), dtype=np.int64), first)] +
                           [np.add.reduceat(px[c], first) for c in ("open", "high", "low", "close")] +
                           [np.add.reduceat(px["close"] * mod, first)])
    got = {(names[int(k // 100_000)], str(np.datetime64(int(k % 100_000), "D"))): [int(v) for v in row]
           for k, row in zip(g[first], sums)}
    return got == want, {"groups": len(got), "bars": table.num_rows}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--host", default="questdb")
    p.add_argument("--table", default="trades")
    p.add_argument("--ref", required=True)
    p.add_argument("--only", nargs="*", default=["ohlc", "asof"])
    p.add_argument("--runs", type=int, default=1)
    p.add_argument("--label", default="warm")
    p.add_argument("--tag", default="")
    p.add_argument("--out", required=True)
    a = p.parse_args()
    import questdb

    ref = json.load(open(a.ref))
    qs = queries(a.table, ref)
    db = questdb.connect(f"ws::addr={a.host}:9000;")
    with open(a.out, "a", encoding="utf-8") as out:
        for run in range(a.runs):
            for qid in (a.only if run % 2 == 0 else list(reversed(a.only))):
                t0 = time.perf_counter()
                t_first, batches, error = None, [], None
                try:
                    with db.reader() as r:
                        for b in r.query(qs[qid]).iter_arrow():
                            if t_first is None and b.num_rows:
                                t_first = time.perf_counter() - t0
                            batches.append(b)
                except Exception as e:                           # a failed or timed-out query is a result; record it
                    error = str(e)[:500]
                t_last = time.perf_counter() - t0
                rec = {"table": a.table, "tag": a.tag, "query": qid, "label": a.label, "run": run,
                       "t_first_s": None if t_first is None else round(t_first, 4), "t_last_s": round(t_last, 4)}
                if error:
                    rec.update(verified=False, error=error)
                else:
                    table = pa.Table.from_batches(batches)
                    ok, info = check(qid, table, ref)
                    rec.update(rows=table.num_rows, verified=ok, **info)
                out.write(json.dumps(rec) + "\n")
                out.flush()
                print(json.dumps(rec), flush=True)
    db.close()


if __name__ == "__main__":
    main()
