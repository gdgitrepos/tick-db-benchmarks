"""Gather a run_sim2.sh or run_sim3.sh run into summary.json and summary.md (standard library only).

Usage (pinned Python image, results mounted at /results):
  python -I /scripts/gather_sim.py /results/sim-rehearsal
Reads trial-N/{load.json,queries.jsonl,reload.json,velocity-*x.json}; writes summary.json and summary.md beside them.
A velocity step "holds" when every trade it sent was seen by the reader, the row check passed, the writer kept up
(acknowledged rate at least KEEP_UP of the offered rate) and the 99th percentile of trade arrival -> visible to a second
connection is at most LIMIT_S.
"""
import json
import statistics
import sys
from pathlib import Path

LIMIT_S = 1.0
KEEP_UP = 0.99
US_PEAK_PER_S = 113.9e6 / (6.5 * 3600)          # CTA trade feed peak day, 3Q 2026, over a 6.5 h session
root = Path(sys.argv[1])
NAMES = {"ohlc_basket": "bars, 50 symbols, one day", "asof_basket": "as-of join, 50 symbols, one day",
         "ohlc": "bars, all trades", "asof": "as-of join, all trades"}
QIDS = []


def med(xs):
    xs = [x for x in xs if x is not None]
    return {"median": statistics.median(xs), "min": min(xs), "max": max(xs), "n": len(xs)} if xs else None


def table_bytes(sample):
    return sum(v for k, v in sample.items() if k.startswith("db/trades/"))


trials = []
for d in sorted(root.glob("trial-*"), key=lambda p: int(p.name.split("-")[1])):
    t = {"trial": int(d.name.split("-")[1])}
    if (d / "load.json").exists():
        L = json.loads((d / "load.json").read_text())
        csv = L["csv_bytes"]
        native, parquet = table_bytes(L["settled_native"]), table_bytes(L["settled_parquet"])
        t["load"] = {
            "rows": L["rows"], "csv_bytes": csv,
            "backfill_s": L["copy"]["start_to_queryable_s"], "rows_per_s": L["copy"]["rows_per_s"],
            "verified": L["verify"]["ok"],
            "table_bytes_native": native, "native_pct_of_csv": round(100 * native / csv, 1),
            "table_bytes_parquet_layout": parquet, "parquet_pct_of_csv": round(100 * parquet / csv, 1),
            "convert_s": L.get("convert_s"),
            "peak_volume_bytes_above_baseline": L["peak_overall"]["total"] - L["baseline"]["total"],
            "peak_server_rss_bytes": L["peak_overall"]["rss"],
            "parquet_days_bytes": sum(p[3] for p in L.get("partitions_parquet", []) if p[2]),
            "parquet_days_rows": sum(p[1] for p in L.get("partitions_parquet", []) if p[2]),
            "parquet_partitions": sum(1 for p in L.get("partitions_parquet", []) if p[2]),
            "native_partitions": sum(1 for p in L.get("partitions_parquet", []) if not p[2]),
        }
    if (d / "queries.jsonl").exists():
        obs = [json.loads(l) for l in (d / "queries.jsonl").read_text().splitlines() if l.strip()]
        q = {}
        QIDS = [k for k in NAMES if any(o["query"] == k for o in obs)]
        for qid in QIDS:
            cold = [o["t_last_s"] for o in obs if o["query"] == qid and o["label"] == "cold"]
            warm = [o["t_last_s"] for o in obs if o["query"] == qid and o["label"] == "warm"]
            q[qid] = {"cold_s": cold[0] if cold else None, "warm_s": med(warm), "warm_runs_s": warm,
                      "result_rows": next((o.get("rows") for o in obs if o["query"] == qid), None),
                      "joined_rows": next((o.get("joined_rows") for o in obs if o["query"] == qid), None)}
        t["queries"] = q
        t["query_observations"] = len(obs)
        t["query_checks_failed"] = sum(1 for o in obs if not o["verified"])
        ties = [o["tie_exact"] for o in obs if "tie_exact" in o]
        t["asof_runs_with_tie_check"], t["asof_tie_exact"] = len(ties), sum(ties)
    if (d / "reload.json").exists():
        R = json.loads((d / "reload.json").read_text())
        t["reload"] = {"passed": R["passed"], "still_matches_manifest": R["still_matches_manifest"],
                       "days": {k: {x: v[x] for x in ("rows_sent", "duplicates_created", "applied_s", "error")}
                                for k, v in R["days"].items()}}
    steps = []
    for f in sorted(d.glob("velocity-*x.json"), key=lambda p: float(p.name[9:-6])):
        V = json.loads(f.read_text())
        vis = V["per_trade_from_arrival_s"]["to_visible"]
        seen_all = V["batches_seen_by_reader"] == V["batches"]
        kept_up = V["acked_rows_per_s"] >= KEEP_UP * V["offered_rows_per_s"]
        holds = bool(V["verified"] and seen_all and kept_up and vis and vis["p99"] <= LIMIT_S)
        steps.append({"speed": V["speed"], "rows": V["rows"], "offered_s": V["final_scheduled_arrival_s"],
                      "offered_rows_per_s": V["offered_rows_per_s"], "acked_rows_per_s": V["acked_rows_per_s"],
                      "arrival_to_visible_s": vis, "kept_up": kept_up, "ack_to_visible_s": V["batch_visible_after_ack_s"],
                      "backlog_rows_at_end": V["backlog_rows_at_final_arrival"], "ack_s": V["batch_ack_latency_s"],
                      "lag_behind_schedule_s": V["lag_behind_schedule_s"], "drain_s": V["drain_after_final_arrival_s"],
                      "batch_rows_mean": V["batch_rows"]["mean"], "verified": V["verified"], "holds": holds})
    if steps:
        held = [s for s in steps if s["holds"]]
        failed = [s for s in steps if not s["holds"]]
        t["velocity"] = {"steps": steps,
                         "highest_rate_held_rows_per_s": max((s["offered_rows_per_s"] for s in held), default=None),
                         "lowest_rate_failed_rows_per_s": min((s["offered_rows_per_s"] for s in failed), default=None)}
    if len(t) > 1:
        trials.append(t)

have = lambda k: [t for t in trials if k in t]            # noqa: E731
S = {"run": root.name, "limit_s": LIMIT_S, "us_peak_day_trades_per_s": round(US_PEAK_PER_S), "trials": trials}
if have("load"):
    L0 = have("load")[0]["load"]
    S["rows"], S["csv_bytes"] = L0["rows"], L0["csv_bytes"]
    S["disk"] = {k: med([t["load"][k] for t in have("load")]) for k in
                 ("table_bytes_native", "native_pct_of_csv", "table_bytes_parquet_layout", "parquet_pct_of_csv",
                  "peak_volume_bytes_above_baseline", "parquet_days_bytes", "parquet_days_rows")}
    S["disk"]["parquet_days_pct_of_their_csv"] = round(100 * S["disk"]["parquet_days_bytes"]["median"] / (S["csv_bytes"] * S["disk"]["parquet_days_rows"]["median"] / S["rows"]), 1)
    S["disk"]["native_last_day_share_of_table_pct"] = round(100 * (1 - S["disk"]["parquet_days_bytes"]["median"] / S["disk"]["table_bytes_parquet_layout"]["median"]), 0)
    S["backfill"] = {k: med([t["load"][k] for t in have("load")]) for k in ("backfill_s", "rows_per_s", "convert_s")}
    S["backfill"]["all_verified"] = all(t["load"]["verified"] for t in have("load"))
if have("queries"):
    S["queries"] = {q: {"cold_s": med([t["queries"][q]["cold_s"] for t in have("queries")]),
                        "warm_s": med([t["queries"][q]["warm_s"]["median"] for t in have("queries") if t["queries"][q]["warm_s"]]),
                        "result_rows": have("queries")[0]["queries"][q]["result_rows"],
                        "joined_rows": have("queries")[0]["queries"][q]["joined_rows"]} for q in QIDS}
    S["checks"] = {"timed_query_results": sum(t["query_observations"] for t in have("queries")),
                   "failed": sum(t["query_checks_failed"] for t in have("queries")),
                   "asof_runs_with_tie_check": sum(t["asof_runs_with_tie_check"] for t in have("queries")),
                   "asof_tie_exact": sum(t["asof_tie_exact"] for t in have("queries"))}
if have("reload"):
    S["reload_passed_all_trials"] = all(t["reload"]["passed"] for t in have("reload"))
if have("velocity"):
    speeds = sorted({s["speed"] for t in have("velocity") for s in t["velocity"]["steps"]})
    by = []
    for sp in speeds:
        ss = [s for t in have("velocity") for s in t["velocity"]["steps"] if s["speed"] == sp]
        by.append({"speed": sp, "offered_rows_per_s": med([s["offered_rows_per_s"] for s in ss]),
                   "offered_s": med([s["offered_s"] for s in ss]),
                   "visible_p50_s": med([s["arrival_to_visible_s"]["p50"] for s in ss]),
                   "visible_p99_s": med([s["arrival_to_visible_s"]["p99"] for s in ss]),
                   "visible_max_s": med([s["arrival_to_visible_s"]["max"] for s in ss]),
                   "acked_rows_per_s": med([s["acked_rows_per_s"] for s in ss]),
                   "ack_to_visible_p99_s": med([s["ack_to_visible_s"]["p99"] for s in ss]),
                   "kept_up_in_trials": sum(s["kept_up"] for s in ss),
                   "held_in_trials": sum(s["holds"] for s in ss), "trials": len(ss)})
    S["velocity"] = {"by_speed": by,
                     "highest_rate_held_rows_per_s": med([t["velocity"]["highest_rate_held_rows_per_s"] for t in have("velocity")]),
                     "held_in_every_trial_rows_per_s": max((b["offered_rows_per_s"]["median"] for b in by
                                                            if b["held_in_trials"] == b["trials"]), default=None)}
(root / "summary.json").write_text(json.dumps(S, indent=1))

gb = lambda b: f"{b / 1e9:.2f} GB"                        # noqa: E731
rng = lambda m, f="{:.2f}": "n/a" if not m else f"{f.format(m['median'])} ({f.format(m['min'])}-{f.format(m['max'])}, n={m['n']})"  # noqa: E731
out = [f"# Summary of `{root.name}`", "", f"Trials found: {len(trials)}. Medians, with the range across trials in brackets.", ""]
if "disk" in S:
    out += [f"Input: {S['rows']:,} simulated trades, {gb(S['csv_bytes'])} of CSV.", "",
            "## 1. Disk", "", "| Layout | Table size | % of CSV |", "|---|---|---|",
            f"| Parquet layout (every day converted) | {gb(S['disk']['table_bytes_parquet_layout']['median'])} | {rng(S['disk']['parquet_pct_of_csv'], '{:.1f}')} |",
            f"| All native | {gb(S['disk']['table_bytes_native']['median'])} | {rng(S['disk']['native_pct_of_csv'], '{:.1f}')} |",
            "", f"Peak volume use during the load, above the empty instance: {gb(S['disk']['peak_volume_bytes_above_baseline']['median'])}.", "",
            "## 2. Backfill", "",
            f"- CSV to verified full count: {rng(S['backfill']['backfill_s'])} s",
            f"- Rows per second: {rng(S['backfill']['rows_per_s'], '{:,.0f}')}",
            f"- Conversion to Parquet: {rng(S['backfill']['convert_s'])} s",
            f"- Every load matched the manifest: {S['backfill']['all_verified']}", ""]
if "velocity" in S:
    out += ["## 3. Arrival rate still queryable within one second", "",
            "| Speed | Trades/s offered | Seconds offered | Arrival to visible p50, s | p99, s | max, s | Held (trials) |", "|---|---|---|---|---|---|---|"]
    for b in S["velocity"]["by_speed"]:
        out.append(f"| {b['speed']:g}x | {b['offered_rows_per_s']['median']:,.0f} | {b['offered_s']['median']:.1f} | "
                   f"{b['visible_p50_s']['median']:.3f} | {b['visible_p99_s']['median']:.3f} | {b['visible_max_s']['median']:.3f} | {b['held_in_trials']}/{b['trials']} |")
    h = S["velocity"]["held_in_every_trial_rows_per_s"]
    out += ["", f"Highest rate held in every trial: {h:,.0f} trades/s, {h / US_PEAK_PER_S:.0f}x the US peak-day rate ({US_PEAK_PER_S:,.0f}/s)." if h else "No rate held in every trial.", ""]
if "queries" in S:
    out += ["## 4. Large queries", "", "| Query | Result rows | Warm, s | Cold, s |", "|---|---|---|---|"]
    for q, name in ((k, NAMES[k]) for k in QIDS):
        v = S["queries"][q]
        extra = f" (join of {v['joined_rows']:,} rows)" if v["joined_rows"] else ""
        out.append(f"| {name} | {v['result_rows']:,}{extra} | {rng(v['warm_s'], '{:.3f}')} | {rng(v['cold_s'], '{:.3f}')} |")
    out += ["", "## Checks", "", f"- Timed query results: {S['checks']['timed_query_results']}, failed: {S['checks']['failed']}"]
    if S["checks"]["asof_runs_with_tie_check"]:
        out.append(f"- As-of join runs that also took the highest trade ID on every tie: "
                   f"{S['checks']['asof_tie_exact']} of {S['checks']['asof_runs_with_tie_check']}")
if "reload_passed_all_trials" in S:
    out.append(f"- Reload of stored days created no duplicates in every trial: {S['reload_passed_all_trials']}")
(root / "summary.md").write_text("\n".join(out) + "\n", encoding="utf-8")
print("\n".join(out))
