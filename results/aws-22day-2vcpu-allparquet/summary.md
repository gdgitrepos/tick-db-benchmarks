# Summary of `aws-22day-2vcpu-allparquet`

Trials found: 3. Medians, with the range across trials in brackets.

Input: 2,505,781,491 simulated trades, 185.21 GB of CSV.

## 1. Disk

| Layout | Table size | % of CSV |
|---|---|---|
| Parquet layout (every day converted) | 33.42 GB | 18.0 (18.0-18.0, n=3) |
| All native | 92.80 GB | 50.1 (50.1-50.1, n=3) |

Peak volume use during the load, above the empty instance: 172.90 GB.

## 2. Backfill

- CSV to verified full count: 3992.97 (3206.54-4369.57, n=3) s
- Rows per second: 627,549 (573,461-781,459, n=3)
- Conversion to Parquet: 399.16 (398.59-400.95, n=3) s
- Every load matched the manifest: True

## 3. Arrival rate still queryable within one second

| Speed | Trades/s offered | Seconds offered | Arrival to visible p50, s | p99, s | max, s | Held (trials) |
|---|---|---|---|---|---|---|
| 1x | 8,706 | 60.0 | 0.061 | 0.112 | 0.255 | 3/3 |
| 50x | 369,269 | 60.0 | 0.148 | 0.535 | 0.602 | 2/3 |
| 60x | 428,622 | 60.0 | 0.288 | 1.022 | 1.065 | 1/3 |
| 65x | 456,691 | 60.0 | 1.488 | 2.392 | 2.429 | 0/3 |
| 70x | 483,791 | 60.0 | 2.832 | 3.708 | 3.751 | 0/3 |

Highest rate held in every trial: 8,706 trades/s, 2x the US peak-day rate (4,868/s).

## 4. Large queries

| Query | Result rows | Warm, s | Cold, s |
|---|---|---|---|
| 4a one-minute OHLC, all trades | 169,202 | 237.591 (236.273-245.102, n=3) | 265.808 (262.488-266.256, n=3) |
| 4b as-of join, all trades | 22 (join of 2,242,713,178 rows) | 475.511 (463.914-553.595, n=3) | 465.034 (454.894-515.874, n=3) |

## Checks

- Timed query results: 18, failed: 0
- As-of join runs that also took the highest trade ID on every tie: 0 of 9
- Reload of stored days created no duplicates in every trial: True
