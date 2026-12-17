# Summary of `aws-22day-2vcpu-v3`

Trials found: 1. Medians, with the range across trials in brackets.

Input: 2,506,567,759 simulated trades, 176.23 GB of CSV.

## 1. Disk

| Layout | Table size | % of CSV |
|---|---|---|
| Parquet layout (every day converted) | 33.73 GB | 19.1 (19.1-19.1, n=1) |
| All native | 100.37 GB | 57.0 (57.0-57.0, n=1) |

Peak volume use during the load, above the empty instance: 180.52 GB.

## 2. Backfill

- CSV to verified full count: 4465.68 (4465.68-4465.68, n=1) s
- Rows per second: 561,296 (561,296-561,296, n=1)
- Conversion to Parquet: 436.99 (436.99-436.99, n=1) s
- Every load matched the manifest: True

## 3. Arrival rate still queryable within one second

| Speed | Trades/s offered | Seconds offered | Arrival to visible p50, s | p99, s | max, s | Held (trials) |
|---|---|---|---|---|---|---|
| 1x | 8,858 | 60.0 | 0.062 | 0.462 | 0.462 | 1/1 |
| 50x | 369,492 | 60.0 | 0.143 | 0.317 | 0.444 | 1/1 |
| 60x | 428,867 | 60.0 | 0.586 | 1.193 | 1.217 | 0/1 |
| 65x | 456,966 | 60.0 | 2.033 | 2.718 | 2.752 | 0/1 |
| 70x | 484,088 | 60.0 | 4.085 | 4.995 | 5.027 | 0/1 |

Highest rate held in every trial: 369,492 trades/s, 76x the US peak-day rate (4,868/s).

## 4. Large queries

| Query | Result rows | Warm, s | Cold, s |
|---|---|---|---|
| bars, 50 symbols, one day | 14,722 | 2.309 (2.309-2.309, n=1) | 3.117 (3.117-3.117, n=1) |
| as-of join, 50 symbols, one day | 50 (join of 716,142 rows) | 4.515 (4.515-4.515, n=1) | 5.283 (5.283-5.283, n=1) |
| bars, all trades | 169,202 | 348.243 (348.243-348.243, n=1) | 324.176 (324.176-324.176, n=1) |

## Checks

- Timed query results: 12, failed: 0
- As-of join runs that also took the highest trade ID on every tie: 4 of 4
- Reload of stored days created no duplicates in every trial: True
