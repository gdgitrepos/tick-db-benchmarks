# Summary of `aws-21day-2vcpu`

Trials found: 3. Medians, with the range across trials in brackets.

Input: 2,391,868,193 simulated trades, 176.74 GB of CSV.

## 1. Disk

| Layout | Table size | % of CSV |
|---|---|---|
| Older days as Parquet, last day native | 34.66 GB | 19.6 (19.6-19.6, n=3) |
| All native | 88.58 GB | 50.1 (50.1-50.1, n=3) |

Peak volume use during the load, above the empty instance: 165.04 GB.

## 2. Backfill

- CSV to verified full count: 3714.65 (3692.41-3827.00, n=3) s
- Rows per second: 643,902 (624,998-647,781, n=3)
- Conversion of older days to Parquet: 360.96 (360.95-364.46, n=3) s
- Every load matched the manifest: True

## 3. Arrival rate still queryable within one second

| Speed | Trades/s offered | Seconds offered | Arrival to visible p50, s | p99, s | max, s | Held (trials) |
|---|---|---|---|---|---|---|
| 1x | 8,706 | 60.0 | 0.061 | 0.112 | 0.248 | 3/3 |
| 50x | 369,269 | 60.0 | 0.141 | 0.300 | 0.372 | 2/3 |
| 60x | 428,622 | 60.0 | 0.186 | 0.971 | 1.021 | 2/3 |
| 65x | 456,691 | 60.0 | 1.298 | 2.147 | 2.182 | 0/3 |
| 70x | 483,791 | 60.0 | 2.964 | 3.798 | 3.841 | 0/3 |

Highest rate held in every trial: 8,706 trades/s, 2x the US peak-day rate (4,868/s).

## 4. Large queries

| Query | Result rows | Warm, s | Cold, s |
|---|---|---|---|
| 4a one-minute OHLC, all trades | 161,511 | 236.807 (223.620-237.531, n=3) | 267.240 (260.588-269.798, n=3) |
| 4b as-of join, all trades | 21 (join of 2,140,757,034 rows) | 470.996 (470.897-494.271, n=3) | 434.123 (432.604-442.755, n=3) |

## Checks

- Timed query results: 18, failed: 0
- As-of join runs that also took the highest trade ID on every tie: 0 of 9
- Reload of stored days created no duplicates in every trial: True
