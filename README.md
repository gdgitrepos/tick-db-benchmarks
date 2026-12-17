# tick-db-benchmarks

Benchmarks of databases on tick data: one month of simulated US equity trades, loaded, stored, queried and ingested live, with every answer checked against values computed independently from the input files.

QuestDB is the first engine. Others will be added with the same data and the same four questions.

## Status

The only results here so far are from a **2-vCPU test machine**. `results/aws-22day-2vcpu-v3` is the current one. `results/aws-22day-2vcpu-allparquet` and `results/aws-21day-2vcpu` are earlier runs on an earlier version of the data and with different queries. They show that the method works at full data size. They are not the numbers for publication; those will come from a 16-vCPU run and will be added to this repository.

## The data

The trades are simulated by `scripts/simulate3.py` from a fixed seed, so anyone can regenerate the identical files. Each manifest records the SHA-256 of its CSV. Nothing is fitted to any exchange's data.

Columns: `ts, symbol, trade_id, price, qty, exchange`. Prices and quantities are integers scaled by 100,000,000.

- **Days.** 22 weekday sessions from 2 November to 1 December 2026, 09:30 to 16:00 New York time (14:30 to 21:00 UTC).
- **Size.** 7,691 symbols, about 113.9 million trades per day; 2,506,567,759 trades and 176.23 GB of CSV in total.
- **Activity per symbol.** The weight of symbol number i is exp(2 z), where z is the normal quantile at 1 - (i - 0.5) / 7691, and every symbol gets at least 50 orders a day. In the generated month S0001 has 3.75% of the trades, the top 10 symbols 14.5%, the top 100 40.3% and the less active half 2.33%.
- **Time of day.** A U-shaped curve: the open and the close are three times as busy as midday.
- **Orders and fills.** Each order fills as one or more trades that share one timestamp and one price. Timestamps are in microseconds.
- **Sizes.** Half the trades are odd lots of 1 to 99 shares; the rest are 100 shares times a geometric number with mean 2.
- **Auction prints.** Each symbol has one opening print at 14:30:00.000000 and one closing print at 21:00:00.000000, with 1% and 5% of the symbol's other volume that day.
- **Venue.** `exchange` is a one-letter code. `D` (off-exchange) is on 40% of trades; fifteen other letters share the rest in proportion 1, 1/2, 1/3 and so on. Auction prints carry `N` for odd-numbered symbols and `Q` for even-numbered ones.
- **Prices.** A geometric random walk per symbol, in cents.

`scripts/simulate2.py` is the earlier generator (a `is_buyer_maker` column in place of `exchange`, activity proportional to 1/i, no odd lots or auction prints). The two earlier runs used it.

## The four questions

1. **Disk space.** Table size against the CSV, in QuestDB's native format and with every day converted to Parquet.
2. **Load time.** One `COPY` of the whole month into an empty table, verified per symbol against the manifest.
3. **Query times.** One-minute bars (open, high, low, close, volume, trade count) and an as-of join against the most active symbol, both for a basket of 50 symbols over one day, and bars for every symbol over the whole month. Each is run once cold and three times warm and checked against `reference.json`.
4. **Live ingestion.** The first day replayed from the session open at multiples of real time, measuring the delay from arrival to visible in a query. Then part of two stored days is sent again to check that no duplicates appear.

## Layout

| Path | Contents |
|---|---|
| `scripts/simulate3.py` | The trade generator |
| `scripts/sim_reference3.py` | Reference answers, computed from the CSV files without the database |
| `scripts/run_sim3.sh` | The whole benchmark: load, queries, resend, arrival rates |
| `scripts/load_copy.py`, `big_queries3.py`, `reload_check.py`, `replay.py` | The four stages |
| `scripts/gather_sim.py` | Builds `summary.md` and `summary.json` from a run |
| `sql/` | Table definitions and the `COPY` statement |
| `docker/` | The Python client image, with pinned package versions |
| `aws/` | Scripts to prepare an EC2 instance and run everything on it; `capture_examples3.sh` records sample output after the benchmark; the files ending in `2` and `investigate.sh`, `load_variation.sh` belong to the earlier runs |
| `results/` | One folder per run, with the environment record and every raw measurement |

## Software

- QuestDB 10.2.0, Docker image pinned by digest in `scripts/fresh_qdb.sh`
- Python 3.12 with `questdb` 6.1.0, `pyarrow` 26.0.1, `numpy` 2.5.5, `pandas` 3.1.2
- Docker on Linux. The run needs root to drop the page cache before cold queries.

## Reproducing a run

On a Linux machine with a local NVMe disk (the scripts were run on AWS `i4i` instances), from this folder:

```bash
sudo bash aws/bootstrap3.sh my-run 22 8
```

The arguments are the run name, the number of days, and how many days to generate at once (about 5 GB of memory each). The script formats and mounts the instance-store disk at `/mnt/bench`, installs Docker, builds the client image, generates the data, runs the benchmark and writes `/mnt/bench/my-run.tar.gz`. The script trims the disk before the load. The options are listed at the top of `aws/bootstrap3.sh`.

For a small test that finishes in minutes:

```bash
sudo SIM_ARGS="--symbols 200 --trades-per-day 2e6" bash aws/bootstrap3.sh small-test 3 1
```

A full month needs about 176 GB for the daily files, 176 GB for the joined file, about 181 GB of working space during the load, and about 100 GB for the table.

`aws/remote.sh` uploads the scripts to an instance and fetches the results. Nothing in this repository creates or terminates AWS resources.

## The 2-vCPU test runs

All three were run on an `i4i.large` (2 vCPUs, 16 GB of memory, 468 GB local NVMe).

`results/aws-22day-2vcpu-v3` was run on 17 December 2026 with this command:

```bash
TRIM_ROWS=5000000 WARM=3 WALL=60 SPEEDS="1 50 60 65 70" bash aws/bootstrap3.sh aws-22day-2vcpu-v3 22 1
```

Start with `summary.md` in that folder; `examples/` holds sample rows and output.

`results/aws-22day-2vcpu-allparquet` was run on 16 December 2026 with this command:

```bash
TRIM_ROWS=5000000 WARM=2 WALL=60 SPEEDS="1 50 60 65 70" QDB_CREATE_SQL=12_create_table_capacity.sql \
  bash aws/bootstrap2.sh aws-22day-2vcpu-allparquet 22 3 1
```

`TRIM_ROWS` is there because the disk could not hold the daily files and the joined file together. Two sub-folders hold the follow-up checks: `investigation/` (the stored order of trades with equal timestamps, and the as-of join timed with and without the page cache) and `examples/` (sample rows and output).

`results/aws-21day-2vcpu` was run on 15 December 2026 with 21 days and an earlier `scripts/load_copy.py` that kept the newest day in the native format. The current script converts every day to Parquet.

The host names in the stored environment records were redacted by hand.

## Licence

The code is under the MIT licence (see `LICENSE`). The simulated data and the result files are free to use for any purpose; the data contains no real market data.
