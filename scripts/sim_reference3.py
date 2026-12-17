"""Reference answers for the two large queries on the many-symbol data, computed from the daily CSVs only.

Run inside tickbench-client:1:
  scripts/client_nodb.sh sim_reference3.py --set NAME --basket-day YYYY-MM-DD --out /results/.../reference.json
Reads the days listed in /import/NAME/manifest.json one at a time, in a stream, so memory stays at one day.

4a  One-minute bars for every symbol. Per symbol and day: the number of bars, the sums of open, high, low and close
    (in 0.01 ticks), a sum of close weighted by the bar's minute of the day, so a bar in the wrong minute shows, and
    the sums of volume (shares) and of the trade count. Open/close are the first/last trade in (ts, trade_id) order.
    The basket query (50 symbols, one day) is checked against the same sums for those symbols and that day.
4b  As-of join: every trade of every other symbol matched to the latest trade of the most active symbol at or before
    it. Per day: rows, matched rows and the sum of the gaps in microseconds between each trade and its match; these do
    not depend on which trade is taken when several share the matched timestamp. Also the sum of matched trade IDs and
    of matched prices in ticks under the strict rule "highest trade ID on a tie".
    The basket join (the 50 basket symbols against the most active symbol, one day) has the same five numbers per
    basket symbol.
"""

import argparse
import json
import sys
import time

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pcsv

PRICE_UNIT = 1_000_000
MINUTE = 60_000_000
FIELDS = ("bars", "open", "high", "low", "close", "weighted", "volume", "trades")
LOT = 100_000_000
BASKET = [f"S{i:04d}" for i in range(50, 7401, 150)]         # 50 symbols spread evenly from busy to quiet


def read_day(path, codes):
    """Stream one day's CSV into compact arrays: ts (us), symbol code, trade_id, price in ticks, shares."""
    reader = pcsv.open_csv(path, read_options=pcsv.ReadOptions(block_size=64 << 20), convert_options=pcsv.ConvertOptions(
        include_columns=["ts", "symbol", "trade_id", "price", "qty"], column_types={
            "ts": pa.timestamp("us", tz="UTC"), "symbol": pa.string(), "trade_id": pa.int64(), "price": pa.int64(),
            "qty": pa.int64()}))
    ts, code, tid, px, qty = [], [], [], [], []
    for b in reader:
        d = b.column("symbol").dictionary_encode()
        local = np.array([codes.setdefault(s, len(codes)) for s in d.dictionary.to_pylist()], dtype=np.int16)
        code.append(local[d.indices.to_numpy()])
        ts.append(pc.cast(b.column("ts"), pa.int64()).to_numpy())
        tid.append(b.column("trade_id").to_numpy())
        p = b.column("price").to_numpy()
        assert not (p % PRICE_UNIT).any(), "price not on the tick"
        px.append((p // PRICE_UNIT).astype(np.int32))
        q = b.column("qty").to_numpy()
        assert not (q % LOT).any(), "quantity not in whole shares"
        qty.append((q // LOT).astype(np.int32))
    return np.concatenate(ts), np.concatenate(code), np.concatenate(tid), np.concatenate(px), np.concatenate(qty)


def ohlc_sums(ts, code, px, qty):
    """Per symbol code present: [bars, sum open, sum high, sum low, sum close, sum close * minute of day, shares, trades]."""
    order = np.argsort(code, kind="stable")                    # by symbol; file order (ts, trade_id) kept within it
    c, minute, p = code[order], ts[order] // MINUTE, px[order].astype(np.int64)
    first = np.flatnonzero(np.r_[True, (c[1:] != c[:-1]) | (minute[1:] != minute[:-1])])
    last = np.r_[first[1:] - 1, len(c) - 1]
    bar_code, bar_min = c[first], minute[first] % 1440
    cols = [np.ones(len(first), dtype=np.int64), p[first], np.maximum.reduceat(p, first), np.minimum.reduceat(p, first),
            p[last], p[last] * bar_min, np.add.reduceat(qty[order].astype(np.int64), first), last - first + 1]
    sym_first = np.flatnonzero(np.r_[True, bar_code[1:] != bar_code[:-1]])
    sums = np.column_stack([np.add.reduceat(col, sym_first) for col in cols])
    return bar_code[sym_first], sums


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--host")                                   # accepted and ignored
    p.add_argument("--set", required=True)
    p.add_argument("--basket-day", required=True)
    p.add_argument("--out", required=True)
    a = p.parse_args()
    manifest = json.load(open(f"/import/{a.set}/manifest.json"))
    right = max(manifest["symbols"], key=lambda s: manifest["symbols"][s]["rows"])
    basket = [s for s in BASKET if s in manifest["symbols"]] or sorted(manifest["symbols"])[1:51]   # small test sets
    codes, ohlc, asof, asof_basket, carry, total, t0 = {}, {}, [], None, None, 0, time.time()
    files = manifest["csv"].get("files") or [{"day": a.set[-10:], "file": f"{a.set}/trades.csv"}]   # a set, or one day
    for f in files:
        day = f["day"]
        ts, code, tid, px, qty = read_day(f"/import/{f['file']}", codes)
        total += len(ts)
        names = sorted(codes, key=codes.get)
        present, sums = ohlc_sums(ts, code, px, qty)
        del qty
        ohlc[day] = {names[c]: [int(v) for v in row] for c, row in zip(present, sums)}
        r = code == codes[right]
        rts, rtid, rpx = ts[r], tid[r], px[r]
        left_ts = ts[~r]
        idx = np.searchsorted(rts, left_ts, side="right") - 1  # last right-hand trade with ts <= the left trade's ts
        inside = idx >= 0
        n, matched = len(left_ts), int(inside.sum())
        sum_id, sum_ticks = int(rtid[idx[inside]].sum()), int(rpx[idx[inside]].astype(np.int64).sum())
        sum_lag = int((left_ts[inside] - rts[idx[inside]]).sum())
        before = n - matched                                    # left rows earlier than the day's first right-hand trade
        if before and carry is not None:
            matched += before
            sum_id += before * carry[0]
            sum_ticks += before * carry[1]
            sum_lag += int((left_ts[~inside] - carry[2]).sum())
        asof.append({"day": day, "rows": n, "matched": matched, "sum_lag_us": sum_lag,
                     "sum_trade_id": sum_id, "sum_price_ticks": sum_ticks})
        if day == a.basket_day:                                 # the same join for the basket symbols, per symbol
            asof_basket = {}
            for s in basket:
                lts = ts[code == codes[s]]
                i = np.searchsorted(rts, lts, side="right") - 1
                assert (i >= 0).all(), "a basket trade before the day's first right-hand trade"
                asof_basket[s] = {"rows": len(lts), "matched": len(lts), "sum_lag_us": int((lts - rts[i]).sum()),
                                  "sum_trade_id": int(rtid[i].sum()), "sum_price_ticks": int(rpx[i].astype(np.int64).sum())}
        carry = (int(rtid[-1]), int(rpx[-1]), int(rts[-1]))
        print(f"{day}: {len(ts):,} rows, {time.time() - t0:.0f} s", file=sys.stderr, flush=True)
    assert asof_basket is not None, "the basket day is not in the set"
    ref = {"set": a.set, "rows": total, "left": "*", "right": right, "ohlc_fields": FIELDS, "ohlc": ohlc, "asof": asof,
           "basket": basket, "basket_day": a.basket_day, "asof_basket": asof_basket}
    with open(a.out, "w", encoding="utf-8") as out:
        json.dump(ref, out)
    print(json.dumps({"rows": total, "right": right, "bars": sum(v[0] for d in ohlc.values() for v in d.values()),
                      "basket_rows": sum(v["rows"] for v in asof_basket.values()),
                      "asof_rows": sum(d["rows"] for d in asof), "asof_matched": sum(d["matched"] for d in asof),
                      "seconds": round(time.time() - t0)}))


if __name__ == "__main__":
    main()
