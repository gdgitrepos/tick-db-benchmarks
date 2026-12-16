"""Safe-reload check (standard questions, pass/fail): send days that are already stored a second time; the table must
not gain rows and must still match the manifest exactly.

Run inside tickbench-client:1 on the loaded table:
  scripts/client.sh reload_check.py --set reh5 --days 2026-11-03 2026-11-05 --out /results/.../reload.json
Each day's CSV (/import/daily-DAY/trades.csv) is sent through the HTTP import endpoint (/imp). Give one day stored as
Parquet and the last (native) day.
"""
import argparse
import json
import sys
import time

sys.path.insert(0, "/scripts")
from daily_cycle import imp                                         # noqa: E402
from qdbcommon import load_manifest, sql, verify_symbols, wait_applied  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--host", default="questdb")
p.add_argument("--table", default="trades")
p.add_argument("--set", required=True)
p.add_argument("--days", nargs="+", required=True)
p.add_argument("--max-rows", type=int, default=0, help="send only the first N rows of each day (0 = the whole day)")
p.add_argument("--out", required=True)
a = p.parse_args()
h, r = a.host, {"table": a.table, "set": a.set, "max_rows": a.max_rows, "days": {}}


def source(day):
    path = f"/import/daily-{day}/trades.csv"
    if not a.max_rows:
        return path
    head = f"/tmp/head-{day}.csv"
    with open(path, "rb") as src, open(head, "wb") as dst:
        for _ in range(a.max_rows + 1):                             # header + N rows
            line = src.readline()
            if not line:
                break
            dst.write(line)
    return head


parts = f"SELECT name, numRows, isParquet FROM table_partitions('{a.table}')"
for day in a.days:
    src = source(day)
    before = sql(h, f"SELECT count() FROM {a.table}")[0][0]
    parts_before = sql(h, parts)
    t0 = time.perf_counter()
    try:
        sent, err = imp(h, a.table, src), None
    except Exception as e:                                          # record, do not stop
        sent, err = None, str(e)[:500]
    sent_s = time.perf_counter() - t0
    try:
        txn, suspended = wait_applied(h, a.table), False
    except Exception as e:
        txn, suspended = str(e)[:300], True
    after = sql(h, f"SELECT count() FROM {a.table}")[0][0]
    r["days"][day] = {"rows_sent": sent, "error": err, "sent_s": round(sent_s, 3),
                      "applied_s": round(time.perf_counter() - t0, 3), "suspended": suspended, "wal_txn": txn,
                      "rows_before": before, "rows_after": after, "duplicates_created": after - before,
                      "parts_before": parts_before, "parts_after": sql(h, parts)}
    print(json.dumps({k: v for k, v in r["days"][day].items() if not k.startswith("parts")}), flush=True)
ok, detail = verify_symbols(h, a.table, load_manifest(f"/import/{a.set}/manifest.json"))
r["still_matches_manifest"] = ok
r["passed"] = bool(ok and all(d["duplicates_created"] == 0 and not d["error"] and not d["suspended"]
                              for d in r["days"].values()))
if not ok:
    r["verify_detail"] = detail
json.dump(r, open(a.out, "w"), indent=1)
print(json.dumps({"passed": r["passed"], "still_matches_manifest": ok}))
