"""Paced replay of a recorded interval.

Run inside tickbench-client:1 (scripts/client.sh replay.py ...):
  headline : --set day-2026-11-23 --start 2026-11-23T00:00:00Z --minutes 30 --batch 500 --table rt --out /results/...json
  freshness: the same plus --flush-ms 100

Arrival: each trade "arrives" at its event-time offset from --start, divided by --speed.
Writer: QuestDB Python client 6.1.0, ILP over HTTP (Sender, auto_flush off), one flush per batch; flush() returns when
QuestDB acknowledges the request (committed to the WAL). A batch is closed and sent
  - when it holds --batch rows: sent at the arrival of its last trade (the 500-row headline), or
  - with --flush-ms F > 0, also at the next tick of a fixed F-ms grid (from the start) after its first trade,
    if that comes first: a timer flush that sends whatever has arrived ("100 ms or 500 rows, whichever first").
If the writer is behind schedule, it sends immediately.
Reader: an independent thread polls count() over one kept-alive HTTP connection every --poll seconds (default 5 ms).
A batch is visible at the completion of the first poll whose count covers it: an upper bound, resolution = poll period
plus query time (both reported).
Reported: offered/acked rows/s, batch ack latency, lag behind schedule, backlog at the final scheduled arrival, drain,
visibility after ack, and per-trade latencies from arrival: to send (batch-fill wait), to ack, to visible. Verified afterwards.
"""

import argparse
import http.client
import json
import sys
import threading
import time
import urllib.parse
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute  # noqa: F401  (makes pa.compute available)
import pyarrow.csv as pcsv

sys.path.insert(0, "/scripts")
from qdbcommon import sql, volume_usage, wait_applied  # noqa: E402


def stats(xs, keys=(50, 95, 99)):
    xs = np.asarray(xs, dtype=float)
    if not len(xs):
        return None
    d = {f"p{k}": round(float(np.percentile(xs, k)), 4) for k in keys}
    d["max"] = round(float(xs.max()), 4)
    return d


def plan_batches(arr, batch, flush_s):
    """Split trades (arrival times arr, seconds, sorted) into batches: (first_row, end_row_exclusive, send_due_s)."""
    out, i, n = [], 0, len(arr)
    while i < n:
        j = min(i + batch, n)
        if flush_s > 0:
            tick = (np.floor(arr[i] / flush_s) + 1) * flush_s          # next grid tick after the first trade
            k = int(np.searchsorted(arr, tick, side="right"))           # trades that arrived by the tick
            if k < j:
                out.append((i, k, float(tick))); i = k; continue
        out.append((i, j, float(arr[j - 1]))); i = j
    return out


class CountPoller:
    """count() over one kept-alive HTTP connection; reconnects on error."""

    def __init__(self, host, table):
        self.host, self.path = host, "/exec?" + urllib.parse.urlencode({"query": f"SELECT count() FROM {table}"})
        self.conn = None

    def __call__(self):
        for attempt in range(3):
            try:
                if self.conn is None:
                    self.conn = http.client.HTTPConnection(self.host, 9000, timeout=30)
                self.conn.request("GET", self.path)
                return json.loads(self.conn.getresponse().read())["dataset"][0][0]
            except (OSError, http.client.HTTPException, KeyError):
                if self.conn is not None:
                    self.conn.close()
                self.conn = None
                if attempt == 2:
                    raise


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--host", default="questdb")
    p.add_argument("--set", required=True)
    p.add_argument("--file", help="CSV to read in place of /import/SET/trades.csv, e.g. one day's file")
    p.add_argument("--start", required=True)
    p.add_argument("--minutes", type=float, default=30)
    p.add_argument("--speed", type=float, default=1.0)
    p.add_argument("--batch", type=int, default=500)
    p.add_argument("--flush-ms", type=float, default=0, help="timer flush on a fixed grid; 0 = size-only batches")
    p.add_argument("--table", default="trades_rt")
    p.add_argument("--poll", type=float, default=0.005)
    p.add_argument("--out", required=True)
    a = p.parse_args()
    from questdb import Sender

    # Stream the time-ordered CSV and keep only the window, so memory holds the window and not the whole file.
    w0 = int(np.datetime64(a.start.rstrip("Z"), "us").astype(np.int64))
    w1 = w0 + int(a.minutes * 60_000_000)
    reader = pcsv.open_csv(a.file or f"/import/{a.set}/trades.csv", read_options=pcsv.ReadOptions(block_size=64 << 20),
                           convert_options=pcsv.ConvertOptions(column_types={
        "ts": pa.timestamp("us", tz="UTC"), "symbol": pa.string(), "trade_id": pa.int64(), "price": pa.int64(),
        "qty": pa.int64(), "is_buyer_maker": pa.bool_(), "exchange": pa.string()}))
    parts = []
    for b in reader:
        ts_b = pa.compute.cast(b.column("ts"), pa.int64()).to_numpy()
        if not len(ts_b) or ts_b[-1] < w0:
            continue
        keep = (ts_b >= w0) & (ts_b < w1)
        if keep.any():
            parts.append(b.filter(pa.array(keep)))
        if ts_b[-1] >= w1:
            break
    t = pa.Table.from_batches(parts)
    ts_win = pa.compute.cast(t["ts"], pa.int64()).to_numpy()
    win = t.to_pandas()
    del t, parts
    win["symbol"] = win["symbol"].astype("category")
    sym_cols = [c for c in ("symbol", "exchange") if c in win.columns]
    if "exchange" in win.columns:
        win["exchange"] = win["exchange"].astype("category")
    n = len(win)
    arr = (ts_win - w0) / 1e6 / a.speed                               # arrival offset of every trade, seconds
    plan = plan_batches(arr, a.batch, a.flush_ms / 1000.0)
    g = win.groupby("symbol", observed=True)["qty"].agg(["count", "sum"])
    expected = {k: {"rows": int(r["count"]), "sum_qty": int(r["sum"])} for k, r in g.iterrows()}

    before = sql(a.host, f"SELECT count() FROM {a.table}")[0][0]
    poll_t0, poll_t1, poll_c = [], [], []
    stop = threading.Event()
    poller = CountPoller(a.host, a.table)

    def reader():
        while not stop.is_set():
            s0 = time.perf_counter()
            c = poller()
            s1 = time.perf_counter()
            poll_t0.append(s0); poll_t1.append(s1); poll_c.append(c - before)
            stop.wait(a.poll)

    th = threading.Thread(target=reader, daemon=True)
    send_t, ack_t = np.empty(len(plan)), np.empty(len(plan))
    with Sender.from_conf(f"http::addr={a.host}:9000;auto_flush=off;") as s:
        th.start()
        t0 = time.perf_counter()
        t0_wall = time.time()
        for bi, (i, j, due) in enumerate(plan):
            now = time.perf_counter() - t0
            if due > now:
                time.sleep(due - now)
            send_t[bi] = time.perf_counter() - t0
            s.dataframe(win.iloc[i:j], table_name=a.table, symbols=sym_cols, at="ts")
            s.flush()
            ack_t[bi] = time.perf_counter() - t0
        t_end = time.perf_counter() - t0
    wait_applied(a.host, a.table)
    t_applied = time.perf_counter() - t0
    time.sleep(max(1.0, 20 * a.poll))
    stop.set()
    th.join()

    starts = np.array([b[0] for b in plan]); ends = np.array([b[1] for b in plan]); due = np.array([b[2] for b in plan])
    rows = ends - starts
    # Visibility of each batch: completion of the first poll whose count covers the batch's last row.
    pt1 = np.array(poll_t1) - t0; pc_ = np.array(poll_c)
    cover = np.maximum.accumulate(pc_)                                 # count never decreases; guard against reorder
    k = np.searchsorted(cover, ends, side="left")
    seen = k < len(pt1)
    vis_t = np.where(seen, pt1[np.minimum(k, len(pt1) - 1)], np.nan)
    # Per-trade latencies from arrival.
    row_batch = np.repeat(np.arange(len(plan)), rows)
    fill_wait = send_t[row_batch] - arr
    to_ack = ack_t[row_batch] - arr
    to_vis = vis_t[row_batch] - arr
    gaps = np.diff(np.array(poll_t0))
    qdur = np.array(poll_t1) - np.array(poll_t0)
    final_due = float(due[-1])
    got = {r[0]: {"rows": r[1], "sum_qty": r[2]} for r in sql(
        a.host, f"SELECT symbol, count(), sum(qty) FROM {a.table} WHERE ts >= {w0} AND ts < {w1} ORDER BY symbol")}
    rec = {
        "t0_wall": round(t0_wall, 3), "set": a.set, "start": a.start, "minutes": a.minutes, "speed": a.speed, "batch": a.batch,
        "flush_ms": a.flush_ms, "rows": n, "batches": len(plan),
        "batch_rows": {"mean": round(float(rows.mean()), 1), "p50": float(np.median(rows)), "max": int(rows.max())},
        "writer": "ILP/HTTP, questdb 6.1.0 Sender, one flush per batch",
        "offered_rows_per_s": round(n / (final_due if final_due else 1), 1),
        "acked_rows_per_s": round(n / ack_t[-1], 1),
        "batch_ack_latency_s": stats(ack_t - send_t),
        "lag_behind_schedule_s": stats(send_t - due),
        "final_scheduled_arrival_s": round(final_due, 3), "last_ack_s": round(float(ack_t[-1]), 3),
        "drain_after_final_arrival_s": round(max(0.0, float(ack_t[-1]) - final_due), 4),
        "backlog_rows_at_final_arrival": int(rows[ack_t > final_due].sum()),
        "writer_closed_s": round(t_end, 3), "all_applied_s": round(t_applied, 3),
        "batch_visible_after_ack_s": stats((vis_t - ack_t)[seen]),
        "batches_seen_by_reader": int(seen.sum()),
        "per_trade_from_arrival_s": {"to_send_batch_fill_wait": stats(fill_wait), "to_ack": stats(to_ack),
                                     "to_visible": stats(to_vis[~np.isnan(to_vis)])},
        "reader": {"poll_interval_set_s": a.poll, "polls": len(pt1), "poll_period_s": stats(gaps),
                   "count_query_s": stats(qdur), "transport": "HTTP /exec, one kept-alive connection"},
        "wal_txn": sql(a.host, f"SELECT writerTxn FROM wal_tables() WHERE name = '{a.table}'")[0][0],
        "pieces": sql(a.host, f"SELECT name, numRows FROM table_partitions('{a.table}')"),
        "verified": got == expected, "got": got, "expected": expected, "disk": volume_usage(),
    }
    batches_obs = [{"first_row": int(x), "rows": int(r), "due": round(float(d), 6), "send": round(float(sd), 6),
                    "ack": round(float(ak), 6), "visible": None if np.isnan(v) else round(float(v), 6)}
                   for x, r, d, sd, ak, v in zip(starts, rows, due, send_t, ack_t, vis_t)]
    Path(a.out).write_text(json.dumps({**rec, "batches_obs": batches_obs}, indent=1))
    print(json.dumps(rec))


if __name__ == "__main__":
    main()
