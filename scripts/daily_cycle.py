"""Build a month with the daily cycle: COPY the first day into an empty table, then for each later day
append it with /imp and convert the previous day to Parquet. Records per-day times and disk.

Run inside tickbench-client:1 (scripts/client.sh daily_cycle.py ...):
  --first 2026-11-01 --last 2026-11-30 --out /results/explore/daily-cycle.json
Inputs: data/normalized/daily-YYYY-MM-DD/ (both symbols). Verifies the whole table against month-2026-11.
"""

import argparse
import datetime as dt
import http.client
import json
import sys
import time
import urllib.parse
import uuid
from pathlib import Path

sys.path.insert(0, "/scripts")
from qdbcommon import load_manifest, sql, verify_symbols, volume_usage, wait_applied  # noqa: E402

SCHEMA = [{"name": "ts", "type": "TIMESTAMP", "pattern": "yyyy-MM-ddTHH:mm:ss.SSSUUUZ"}]


def imp(host, table, csv_path):
    boundary = uuid.uuid4().hex
    head = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"schema\"\r\n\r\n{json.dumps(SCHEMA)}\r\n"
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"data\"; filename=\"trades.csv\"\r\n"
            "Content-Type: text/csv\r\n\r\n").encode()
    tail = f"\r\n--{boundary}--\r\n".encode()

    def body():
        yield head
        with open(csv_path, "rb") as h:
            while block := h.read(1 << 20):
                yield block
        yield tail

    params = urllib.parse.urlencode({"name": table, "timestamp": "ts", "partitionBy": "DAY", "overwrite": "false",
                                     "atomicity": "abort", "forceHeader": "true", "fmt": "json"})
    conn = http.client.HTTPConnection(host, 9000, timeout=3600)
    try:
        conn.request("POST", f"/imp?{params}", body=body(), headers={
            "Content-Type": f"multipart/form-data; boundary={boundary}",
            "Content-Length": str(len(head) + Path(csv_path).stat().st_size + len(tail))})
        result = json.loads(conn.getresponse().read())
    finally:
        conn.close()
    if result.get("status") != "OK" or result.get("rowsRejected") != 0:
        raise RuntimeError(f"/imp failed: {result}")
    return result["rowsImported"]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--host", default="questdb")
    p.add_argument("--table", default="trades")
    p.add_argument("--first", required=True)
    p.add_argument("--last", required=True)
    p.add_argument("--month-set", default="month-2026-11")
    p.add_argument("--out", required=True)
    a = p.parse_args()

    days, d = [], dt.date.fromisoformat(a.first)
    while d <= dt.date.fromisoformat(a.last):
        days.append(d.isoformat())
        d += dt.timedelta(days=1)
    rec = {"baseline": volume_usage(), "days": []}
    t_all = time.perf_counter()
    for i, day in enumerate(days):
        m = load_manifest(f"/import/daily-{day}/manifest.json")
        e = {"day": day, "rows": m["csv"]["rows"]}
        t0 = time.perf_counter()
        if i == 0:
            iid = sql(a.host, f"COPY {a.table} FROM 'daily-{day}/trades.csv' WITH HEADER true TIMESTAMP 'ts' "
                              "FORMAT 'yyyy-MM-ddTHH:mm:ss.SSSUUUZ' PARTITION BY DAY ON ERROR ABORT")[0][0]
            while not sql(a.host, f"SELECT status FROM sys.text_import_log WHERE id = '{iid}' "
                                  "AND phase IS NULL AND status <> 'started'"):
                time.sleep(0.05)
            e["route"] = "copy"
        else:
            imp(a.host, a.table, f"/import/daily-{day}/trades.csv")
            e["sent_s"] = round(time.perf_counter() - t0, 3)
            e["wal_txn"] = wait_applied(a.host, a.table)
            e["route"] = "imp"
        e["append_s"] = round(time.perf_counter() - t0, 3)
        e["pieces"] = sql(a.host, f"SELECT count() FROM table_partitions('{a.table}') WHERE name LIKE '{day}%'")[0][0]
        e["after_append"] = volume_usage()
        if i > 0:
            prev = days[i - 1]
            tc = time.perf_counter()
            sql(a.host, f"ALTER TABLE {a.table} CONVERT PARTITION TO PARQUET WHERE ts < '{day}'")
            while sql(a.host, f"SELECT count() FROM table_partitions('{a.table}') "
                              f"WHERE name < '{day}' AND NOT isParquet")[0][0]:
                time.sleep(0.05)
            e["convert_s"] = round(time.perf_counter() - tc, 3)
            e["prev_parquet_bytes"] = sql(a.host, f"SELECT parquetFileSize FROM table_partitions('{a.table}') "
                                                  f"WHERE name = '{prev}'")[0][0]
        e["after_convert"] = volume_usage()
        e["cycle_s"] = round(time.perf_counter() - t0, 3)
        rec["days"].append(e)
        Path(a.out).write_text(json.dumps(rec, indent=1))  # keep partial results
        print(json.dumps({k: e.get(k) for k in ("day", "rows", "route", "append_s", "convert_s", "pieces",
                                                "prev_parquet_bytes")}), flush=True)
    rec["total_s"] = round(time.perf_counter() - t_all, 3)
    if a.month_set == "none":   # partial month: verify against the sum of the daily manifests
        dm = [load_manifest(f"/import/daily-{x}/manifest.json")["symbols"] for x in days]
        want = {s: sum(m[s]["rows"] for m in dm) for s in dm[0]}
        got = {r[0]: r[1] for r in sql(a.host, f"SELECT symbol, count() FROM {a.table} ORDER BY symbol")}
        ok, mm = got == want, {"symbols": want}
        rec["verify"] = {"ok": ok, "got": got, "want": want}
    else:
        mm = load_manifest(f"/import/{a.month_set}/manifest.json")
        tv = time.perf_counter()
        ok, detail = verify_symbols(a.host, a.table, mm)
        rec["verify"] = {"ok": ok, "query_s": round(time.perf_counter() - tv, 3), **detail}
    rec["id_breaks"] = {s: sql(a.host, f"SELECT count() FROM (SELECT trade_id, lag(trade_id) OVER () AS p FROM "
                                       f"{a.table} WHERE symbol = '{s}') WHERE p IS NOT NULL AND trade_id <> p + 1")[0][0]
                        for s in mm["symbols"]}
    rec["partitions"] = sql(a.host, f"SELECT name, numRows, isParquet, parquetFileSize FROM table_partitions('{a.table}')")
    rec["final"] = volume_usage()
    Path(a.out).write_text(json.dumps(rec, indent=1))
    print(json.dumps({"total_s": rec["total_s"], "verified": ok, "id_breaks": rec["id_breaks"],
                      "final_total": rec["final"]["total"]}))


if __name__ == "__main__":
    main()
