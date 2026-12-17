"""Generate simulated US-equity-style trades for many symbols, in the study's common CSV format.

Model (textbook parts only; nothing is fitted to any exchange's data):
  * Symbols S0001..S{n}. Activity across symbols is lognormal: symbol i gets a share of the day's orders proportional
    to exp(2 z_i), where z_i is the standard normal quantile at 1 - (i - 0.5)/n, so S0001 is the busiest. Every symbol
    gets at least 50 orders a day.
  * Trading days are weekdays; the session is 09:30-16:00 New York time, taken as 14:30-21:00 UTC (winter).
  * Within the session, order times follow a U-shaped intensity 1 + 2(2x-1)^2 for x in [0, 1]: the open and the close
    are three times as busy as midday. A symbol's orders are independent draws from that density, sorted.
  * Each order fills as 1, 2, 3, ... trades (geometric, mean 2) that share one timestamp and price.
  * Each symbol also has one opening print at 14:30:00.000000 and one closing print at 21:00:00.000000, each a single
    trade, of 1% and 5% of the symbol's other volume that day.
  * The price follows geometric Brownian motion between a symbol's orders, rounded to the 0.01 tick. Each symbol has its
    own starting price (log-uniform 5 to 500) and annual volatility (uniform 0.2 to 0.6). Each day opens at a level
    from the symbol's own daily random walk, so there is an overnight gap.
  * Trade size: half the trades are odd lots, uniform on 1 to 99 shares; the other half are 100 shares times a
    geometric count (mean 2).
  * Exchange: one letter per trade. D (off-exchange) has 40%; fifteen other letters share the rest in proportion
    1, 1/2, 1/3, ... in the order QNPZKUVJYXBAMCH. The opening and closing prints carry the symbol's listing exchange:
    N for odd-numbered symbols, Q for even.
  * Trade IDs are DAY_NUMBER * 1e9 + a per-symbol counter that restarts each day.

Random numbers: numpy PCG64, seeded by (seed, purpose, day); only uniform doubles are drawn and every other
distribution is built from them here, so the result does not depend on numpy's distribution code. Each manifest
records the CSV's SHA-256.

Usage (inside tickbench-client:1):
    python simulate3.py --out DIR [--start 2026-11-02] [--days 21] [--symbols 7691] [--trades-per-day 113.9e6]
                        [--seed 20261102] [--jobs 1] [--set NAME]

Writes DIR/daily-YYYY-MM-DD/{trades.csv,manifest.json} per trading day, and with --set a DIR/NAME/manifest.json that
lists the days and adds up their totals; --concat also writes DIR/NAME/trades.csv, the days joined into one file
(QuestDB's COPY needs an empty table, so a multi-day backfill has to be one file).
Refuses to overwrite existing output.
"""

import argparse
import hashlib
import json
import math
import platform
import resource
import sys
import time
from datetime import date, datetime, timedelta, timezone
from multiprocessing import Pool
from pathlib import Path
from statistics import NormalDist

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pcsv

SCALE = 10**8
TICK = 1_000_000                 # 0.01 at the 1e8 scale
LOT = 100_000_000                # one share at the 1e8 scale
COLUMNS = ["ts", "symbol", "trade_id", "price", "qty", "exchange"]
OPEN_S, SESSION_S = 14 * 3600 + 30 * 60, 6 * 3600 + 30 * 60
SESSION_US = SESSION_S * 1_000_000
U_SHAPE = 2.0                    # intensity 1 + U_SHAPE * (2x - 1)^2
YEAR_DAYS = 252
ACTIVITY_SIGMA, MIN_ORDERS = 2.0, 50
ODD_LOT_SHARE = 0.5
OPEN_PRINT, CLOSE_PRINT = 0.01, 0.05   # share of the symbol's other volume that day
EXCHANGES, OFF_EXCHANGE = "DQNPZKUVJYXBAMCH", 0.40
PRICE_RANGE, VOL_RANGE = (5.0, 500.0), (0.2, 0.6)
CHUNK = 4_000_000                # rows per CSV write


def rng(seed, purpose, day=0):
    return np.random.Generator(np.random.PCG64([seed, purpose, day]))


def normals(r, n):
    """Standard normals by Box-Muller from uniform doubles."""
    return np.sqrt(-2.0 * np.log(1.0 - r.random(n))) * np.cos(2.0 * math.pi * r.random(n))


def trading_days(start, n):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


def symbol_table(seed, n):
    r = rng(seed, 0)
    nd = NormalDist()
    weight = np.exp(ACTIVITY_SIGMA * np.array([nd.inv_cdf(1 - (i - 0.5) / n) for i in range(1, n + 1)]))
    lo, hi = math.log(PRICE_RANGE[0]), math.log(PRICE_RANGE[1])
    return {"names": [f"S{i:04d}" for i in range(1, n + 1)], "weight": weight / weight.sum(),
            "log_price0": lo + (hi - lo) * r.random(n),
            "vol": VOL_RANGE[0] + (VOL_RANGE[1] - VOL_RANGE[0]) * r.random(n)}


def session_time(u):
    """Inverse CDF of the U-shaped intensity, by linear interpolation on a fine grid."""
    x = np.linspace(0.0, 1.0, 200_001)
    cdf = (x + U_SHAPE * ((2 * x - 1) ** 3 + 1) / 6) / (1 + U_SHAPE / 3)
    cdf[-1] = 1.0
    return np.interp(u, cdf, x)


def iso(us):
    return datetime.fromtimestamp(us // 1_000_000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S") + f".{us % 1_000_000:06d}Z"


class HashingSink:
    def __init__(self, path):
        self.f, self.digest, self.size = open(path, "xb"), hashlib.sha256(), 0
        self.closed = False

    def write(self, data):
        self.f.write(data)
        self.digest.update(data)
        self.size += len(data)
        return len(data)

    def flush(self):
        self.f.flush()

    def close(self):
        if not self.closed:
            self.f.close()
            self.closed = True


def make_day(job):
    out, day, day_number, seed, n_sym, per_day, generator = job
    t0 = time.time()
    sym = symbol_table(seed, n_sym)
    names = sym["names"]
    # The day's opening level: the symbol's daily random walk up to this day.
    log_open = sym["log_price0"].copy()
    for d in range(1, day_number):
        log_open += sym["vol"] / math.sqrt(YEAR_DAYS) * normals(rng(seed, 1, d), n_sym)
    r = rng(seed, 2, day_number)

    # Orders: a fixed count per symbol, times drawn from the session curve and sorted within the symbol.
    # Each symbol's first and last order are its opening and closing print.
    m = np.maximum(MIN_ORDERS, np.rint(per_day / 2 * sym["weight"])).astype(np.int64) + 2
    o_sym = np.repeat(np.arange(n_sym, dtype=np.int16), m)
    start, end = np.r_[0, np.cumsum(m)[:-1]], np.cumsum(m) - 1                          # first and last order of each symbol
    x = session_time(r.random(len(o_sym)))
    x[start], x[end] = 0.0, 1.0 - 1e-12
    key = np.sort(o_sym + x)
    del x
    o_ts = np.minimum((key - o_sym) * SESSION_US, SESSION_US - 1).astype(np.int64)     # microseconds since the open
    del key
    o_ts[start], o_ts[end] = 0, SESSION_US
    dt = np.diff(o_ts, prepend=0).astype(np.float64)
    dt[start] = o_ts[start]
    dt /= 1e6
    vol = (sym["vol"] / math.sqrt(YEAR_DAYS * SESSION_S))[o_sym]
    step = np.cumsum(-0.5 * vol * vol * dt + vol * np.sqrt(dt) * normals(r, len(o_sym)))
    del dt, vol
    base = np.r_[0.0, step[start[1:] - 1]]
    o_ticks = np.maximum(1, np.rint(np.exp(step - base[o_sym] + log_open[o_sym]) * 100)).astype(np.int64)
    del step
    # Fills per order: geometric with mean 2, exactly, from the binary exponent of a uniform.
    fills = np.maximum(1, 1 - np.frexp(1.0 - r.random(len(o_sym)))[1]).astype(np.int64)
    fills[start] = fills[end] = 1

    # Trades, still grouped by symbol and in time order within it.
    n = int(fills.sum())
    t_order = np.repeat(np.arange(len(o_sym), dtype=np.int32), fills)
    odd = r.random(n) < ODD_LOT_SHARE
    lots = np.maximum(1, 1 - np.frexp(1.0 - r.random(n))[1])
    shares = np.where(odd, 1 + np.floor(99 * r.random(n)), 100 * lots).astype(np.int64)
    del odd, lots
    t_start = np.r_[0, np.cumsum(np.add.reduceat(fills, start))[:-1]]                  # first trade of each symbol
    t_rows = np.diff(np.r_[t_start, n])
    t_last = t_start + t_rows - 1
    del fills
    shares[t_start] = shares[t_last] = 0
    other = np.add.reduceat(shares, t_start)
    shares[t_start] = np.maximum(1, np.rint(OPEN_PRINT * other)).astype(np.int64)
    shares[t_last] = np.maximum(1, np.rint(CLOSE_PRINT * other)).astype(np.int64)
    weights = np.r_[OFF_EXCHANGE, (1 - OFF_EXCHANGE) / np.arange(1, len(EXCHANGES)) / (1 / np.arange(1, len(EXCHANGES))).sum()]
    ex = np.minimum(np.searchsorted(np.cumsum(weights), r.random(n), side="right"), len(EXCHANGES) - 1).astype(np.int8)
    ex[t_start] = ex[t_last] = np.where(np.arange(n_sym) % 2 == 0, EXCHANGES.index("N"), EXCHANGES.index("Q"))

    # Per-symbol totals for the manifest (exact integers).
    px_qty = o_ticks[t_order] * shares
    assert float(px_qty.astype(np.float64).sum()) < 9e18
    sum_shares = np.add.reduceat(shares, t_start)
    sum_px_qty = np.add.reduceat(px_qty, t_start)
    off = np.add.reduceat((ex == 0).astype(np.int64), t_start)
    del px_qty
    day_us = int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp()) * 1_000_000 + OPEN_S * 1_000_000
    id_base = day_number * 1_000_000_000
    symbols = {}
    for i, name in enumerate(names):
        a, b = int(t_start[i]), int(t_start[i] + t_rows[i])
        symbols[name] = {"rows": b - a, "first_trade_id": id_base + 1, "last_trade_id": id_base + b - a,
                         "first_ts": iso(day_us + int(o_ts[t_order[a]])), "last_ts": iso(day_us + int(o_ts[t_order[b - 1]])),
                         "sum_qty": str(int(sum_shares[i]) * LOT), "sum_price_x_qty": str(int(sum_px_qty[i]) * TICK * LOT),
                         "off_exchange_rows": int(off[i])}

    # File order: (ts, symbol, trade_id). A stable sort on (ts, symbol) keeps each symbol's trades in ID order.
    order = np.argsort(o_ts[t_order] * 8192 + o_sym[t_order], kind="stable")
    folder = out / f"daily-{day}"
    folder.mkdir(parents=True, exist_ok=False)
    sink = HashingSink(folder / "trades.csv")
    sink.write((",".join(COLUMNS) + "\n").encode("ascii"))
    name_arr, ex_arr = pa.array(names), pa.array(list(EXCHANGES))
    for a in range(0, n, CHUNK):
        rows = order[a:a + CHUNK]
        o = t_order[rows]
        s = o_sym[o]
        ts = pa.array(day_us + o_ts[o], type=pa.timestamp("us", tz="UTC"))
        table = pa.table({
            "ts": pc.strftime(ts, format="%Y-%m-%dT%H:%M:%SZ"),
            "symbol": name_arr.take(pa.array(s)),
            "trade_id": id_base + 1 + rows - t_start[s],
            "price": o_ticks[o] * TICK,
            "qty": shares[rows] * LOT,
            "exchange": ex_arr.take(pa.array(ex[rows]))})
        pcsv.write_csv(table, pa.PythonFile(sink, mode="w"),
                       pcsv.WriteOptions(include_header=False, quoting_style="none"))
    sink.close()
    manifest = write_manifest(folder, symbols, {"file": "trades.csv", "rows": n, "bytes": sink.size,
                                               "sha256": sink.digest.hexdigest()}, generator)
    print(f"{day}: {n:,} rows, {sink.size:,} bytes, {time.time() - t0:.0f} s, peak memory "
          f"{resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1048576:.1f} GB", file=sys.stderr, flush=True)
    return str(day), manifest


def write_manifest(folder, symbols, csv, generator):
    manifest = {
        "format": "normalized trades CSV (DECISIONS.md D8)",
        "data": "SIMULATED trades; not from any exchange",
        "columns": COLUMNS,
        "timestamp": "ISO 8601 UTC, microseconds, Z suffix",
        "price_qty_scale": SCALE,
        "sum_qty_unit": "1e-8", "sum_price_x_qty_unit": "1e-16",
        "order": ["ts", "symbol", "trade_id"],
        "csv": csv,
        "symbols": symbols,
        "sources": [],
        "generator": generator,
        "created_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "python": platform.python_version(), "numpy": np.__version__, "pyarrow": pa.__version__,
    }
    (folder / "manifest.json").write_text(json.dumps(manifest, indent=1) + "\n", encoding="utf-8")
    return manifest


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--start", default="2026-11-02", type=date.fromisoformat)
    ap.add_argument("--days", default=22, type=int)
    ap.add_argument("--symbols", default=7691, type=int)
    ap.add_argument("--trades-per-day", default=113.9e6, type=float)
    ap.add_argument("--seed", default=20261102, type=int)
    ap.add_argument("--jobs", default=1, type=int)
    ap.add_argument("--set")
    ap.add_argument("--concat", action="store_true", help="with --set: also write NAME/trades.csv, the days joined")
    a = ap.parse_args()
    assert a.symbols < 8192
    generator = {"script": "simulate3.py", "script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                 "seed": a.seed, "start": str(a.start), "days": a.days, "symbols": a.symbols,
                 "trades_per_day": a.trades_per_day, "session_utc": "14:30-21:00", "u_shape": U_SHAPE,
                 "activity": "lognormal by rank", "activity_sigma": ACTIVITY_SIGMA, "min_orders": MIN_ORDERS,
                 "fill_continue": 0.5, "odd_lot_share": ODD_LOT_SHARE, "open_print": OPEN_PRINT, "close_print": CLOSE_PRINT,
                 "exchanges": EXCHANGES, "off_exchange": OFF_EXCHANGE,
                 "price_range": PRICE_RANGE, "annual_vol_range": VOL_RANGE}
    days = trading_days(a.start, a.days)
    a.out.mkdir(parents=True, exist_ok=True)
    if a.set:
        (a.out / a.set).mkdir(exist_ok=False)
    jobs = [(a.out, d, i + 1, a.seed, a.symbols, a.trades_per_day, generator) for i, d in enumerate(days)]
    t0 = time.time()
    if a.jobs > 1:
        with Pool(a.jobs) as pool:
            done = pool.map(make_day, jobs, chunksize=1)
    else:
        done = [make_day(j) for j in jobs]
    print(f"{len(done)} days in {time.time() - t0:.0f} s", file=sys.stderr)
    if a.set:
        total, files, size, rows = {}, [], 0, 0
        for day, m in done:
            files.append({"day": day, "file": f"daily-{day}/trades.csv", **{k: m["csv"][k] for k in ("rows", "bytes", "sha256")}})
            size += m["csv"]["bytes"]
            rows += m["csv"]["rows"]
            for name, s in m["symbols"].items():
                t = total.get(name)
                if t is None:
                    total[name] = dict(s)
                    continue
                t["rows"] += s["rows"]
                t["off_exchange_rows"] += s["off_exchange_rows"]
                for k in ("sum_qty", "sum_price_x_qty"):
                    t[k] = str(int(t[k]) + int(s[k]))
                t["last_trade_id"], t["last_ts"] = s["last_trade_id"], s["last_ts"]
        csv = {"rows": rows, "bytes": size, "files": files}
        if a.concat:                       # COPY needs an empty table, so a multi-day backfill is one file
            sink, t1 = HashingSink(a.out / a.set / "trades.csv"), time.time()
            sink.write((",".join(COLUMNS) + "\n").encode("ascii"))
            for f in files:
                with open(a.out / f["file"], "rb") as src:
                    src.readline()
                    while block := src.read(1 << 24):
                        sink.write(block)
            sink.close()
            csv.update(file="trades.csv", bytes=sink.size, sha256=sink.digest.hexdigest())
            print(f"joined in {time.time() - t1:.0f} s", file=sys.stderr)
        m = write_manifest(a.out / a.set, total, csv, generator)
        print(f"{a.set}: rows={rows:,} bytes={size:,}", file=sys.stderr)


if __name__ == "__main__":
    main()
