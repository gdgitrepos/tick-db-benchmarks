"""Backfill one normalized set into an empty table with COPY, sampling disk and memory throughout.

Run inside tickbench-client:1:
  docker run --rm --network tickbench --pid container:questdb -v qdb-data:/qdbvol:ro \
    -v .../scripts:/scripts:ro -v .../data/normalized:/import:ro -v .../results:/results \
    tickbench-client:1 python -I /scripts/load_copy.py --set week-2026-11-23 --convert --out /results/x.json

Clock (client side): start = COPY submitted; copy_finished = sys.text_import_log reports finished;
queryable = count() equals the manifest total. Then waits for disk to settle; with --convert, converts every
day except the last to Parquet and settles again. Verifies every symbol against the manifest.
"""

import argparse
import json
import sys
import time

sys.path.insert(0, "/scripts")
from qdbcommon import Sampler, load_manifest, sql, verify_symbols, volume_usage  # noqa: E402


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--set", required=True, help="folder under data/normalized")
    p.add_argument("--table", default="trades")
    p.add_argument("--host", default="questdb")
    p.add_argument("--convert", action="store_true")
    p.add_argument("--quiet", type=float, default=60, help="seconds of unchanged disk that count as settled")
    p.add_argument("--max-settle", type=float, default=900)
    p.add_argument("--every", type=float, default=0.5)
    p.add_argument("--out", required=True)
    a = p.parse_args()

    m = load_manifest(f"/import/{a.set}/manifest.json")
    expected = m["csv"]["rows"]
    last_day = max(v["last_ts"] for v in m["symbols"].values())[:10]
    baseline = volume_usage()
    s = Sampler(a.every, a.out.replace(".json", ".timeline.jsonl")).start()
    r = {"set": a.set, "table": a.table, "rows": expected, "csv_bytes": m["csv"]["bytes"],
         "baseline": baseline}

    s.mark("start")
    t0 = time.perf_counter()
    import_id = sql(a.host, f"COPY {a.table} FROM '{a.set}/trades.csv' WITH HEADER true TIMESTAMP 'ts' "
                            "FORMAT 'yyyy-MM-ddTHH:mm:ss.SSSUUUZ' PARTITION BY DAY ON ERROR ABORT")[0][0]
    while True:
        st = sql(a.host, f"SELECT status, rows_imported, errors FROM sys.text_import_log "
                         f"WHERE id = '{import_id}' AND phase IS NULL AND status <> 'started'")
        if st:
            break
        time.sleep(0.05)
    t_copy = time.perf_counter() - t0
    s.mark("copy_finished")
    if st[0][0] != "finished":
        raise SystemExit(f"COPY {st}")
    while sql(a.host, f"SELECT count() FROM {a.table}")[0][0] != expected:
        time.sleep(0.05)
    t_query = time.perf_counter() - t0
    s.mark("queryable")
    r["copy"] = {"import_id": import_id, "status": st[0][0], "rows_imported": st[0][1], "errors": st[0][2],
                 "start_to_copy_finished_s": round(t_copy, 3), "start_to_queryable_s": round(t_query, 3),
                 "rows_per_s": round(expected / t_query),
                 "phases": sql(a.host, f"SELECT ts, phase, status, rows_handled, rows_imported, errors "
                                       f"FROM sys.text_import_log WHERE id = '{import_id}' ORDER BY ts")}
    r["peak_during_copy"] = {"total": s.peak("total"), "tmp": s.peak("tmp"), "rss": s.peak("rss")}
    r["settle_native_wait_s"] = s.wait_stable(a.quiet, a.max_settle)
    s.mark("settled_native")
    r["settled_native"] = s.samples[-1]
    r["partitions_native"] = sql(a.host, f"SELECT name, numRows FROM table_partitions('{a.table}')")

    if a.convert:
        tc = time.perf_counter()
        s.mark("convert_start")
        sql(a.host, f"ALTER TABLE {a.table} CONVERT PARTITION TO PARQUET WHERE ts < '{last_day}'")
        while sql(a.host, f"SELECT count() FROM table_partitions('{a.table}') "
                          f"WHERE name < '{last_day}' AND NOT isParquet")[0][0] != 0:
            time.sleep(0.05)
        r["convert_s"] = round(time.perf_counter() - tc, 3)
        s.mark("converted")
        r["peak_during_convert"] = {"total": s.peak("total", since=s.marks[-2]["t"]), "rss": s.peak("rss")}
        r["settle_parquet_wait_s"] = s.wait_stable(a.quiet, a.max_settle)
        s.mark("settled_parquet")
        r["settled_parquet"] = s.samples[-1]
        r["partitions_parquet"] = sql(a.host, f"SELECT name, numRows, isParquet, parquetFileSize "
                                              f"FROM table_partitions('{a.table}')")

    tv = time.perf_counter()
    ok, detail = verify_symbols(a.host, a.table, m)
    r["verify"] = {"ok": ok, "query_s": round(time.perf_counter() - tv, 3), **detail}
    s.stop()
    r["peak_overall"] = {"total": s.peak("total"), "rss": s.peak("rss")}
    r["marks"] = s.marks
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(r, f, indent=1)
    brief = {k: r.get(k) for k in ("set", "rows")}
    brief.update(copy_s=r["copy"]["start_to_queryable_s"], rows_per_s=r["copy"]["rows_per_s"],
                 peak_total=r["peak_overall"]["total"], peak_tmp=r["peak_during_copy"]["tmp"],
                 rss_peak=r["peak_overall"]["rss"], settled_native=r["settled_native"]["total"],
                 settled_parquet=(r.get("settled_parquet") or {}).get("total"), convert_s=r.get("convert_s"),
                 verified=ok, baseline=baseline["total"])
    print(json.dumps(brief))


if __name__ == "__main__":
    main()
