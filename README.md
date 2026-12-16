# tick-db-benchmarks

Benchmarks of databases on tick data: one month of simulated US equity trades, loaded, stored, queried and ingested live, with every answer checked against values computed independently from the input files.

QuestDB is the first engine. Others will be added with the same data and the same four questions.

## Status

The only results here so far are from a **2-vCPU test machine**: `results/aws-22day-2vcpu-allparquet` (current) and `results/aws-21day-2vcpu` (earlier). They show that the method works at full data size. They are not the numbers for publication; those will come from a 16-vCPU run and will be added to this repository.

## The data

The trades are simulated by `scripts/simulate2.py` from a fixed seed, so anyone can regenerate the identical files. Each manifest records the SHA-256 of its CSV.

- 22 weekday sessions from 2 November to 1 December 2026, 09:30 to 16:00 New York time
- 7,691 symbols, with order flow following Zipf's law
- About 113.9 million trades per day; 2,505,781,491 trades and 185.21 GB of CSV in total
- Nothing is fitted to any exchange's data; the model is described at the top of the script

Columns: `ts, symbol, trade_id, price, qty, is_buyer_maker`. Prices and quantities are integers.

## The four questions

1. **Disk space.** Table size against the CSV, in QuestDB's native format and with every day converted to Parquet.
2. **Load time.** One `COPY` of the whole month into an empty table, verified per symbol against the manifest.
3. **Query times.** One-minute bars over every trade, and an as-of join of every trade against the most traded symbol. Each is run cold and warm and checked against `reference.json`.
4. **Live ingestion.** The first day replayed from the session open at multiples of real time, measuring the delay from arrival to visible in a query. Then part of two stored days is sent again to check that no duplicates appear.

## Layout

| Path | Contents |
|---|---|
| `scripts/simulate2.py` | The trade generator |
| `scripts/sim_reference2.py` | Reference answers, computed from the CSV files without the database |
| `scripts/run_sim2.sh` | The whole benchmark: load, queries, resend, arrival rates, for each trial |
| `scripts/load_copy.py`, `big_queries2.py`, `reload_check.py`, `replay.py` | The four stages |
| `scripts/gather_sim.py` | Builds `summary.md` and `summary.json` from a run |
| `sql/` | Table definitions and the `COPY` statement |
| `docker/` | The Python client image, with pinned package versions |
| `aws/` | Scripts to prepare an EC2 instance and run everything on it; `investigate.sh` and `capture_examples.sh` are follow-up checks run after the benchmark |
| `results/` | One folder per run, with the environment record and every raw measurement |

## Software

- QuestDB 10.2.0, Docker image pinned by digest in `scripts/fresh_qdb.sh`
- Python 3.12 with `questdb` 6.1.0, `pyarrow` 26.0.1, `numpy` 2.5.5, `pandas` 3.1.2
- Docker on Linux. The run needs root to drop the page cache before cold queries.

## Reproducing a run

On a Linux machine with a local NVMe disk (the scripts were run on AWS `i4i` instances), from this folder:

```bash
sudo QDB_CREATE_SQL=12_create_table_capacity.sql bash aws/bootstrap2.sh my-run 22 3 8
```

The arguments are the run name, the number of days, the number of trials, and how many days to generate at once (about 5 GB of memory each). The script formats and mounts the instance-store disk at `/mnt/bench`, installs Docker, builds the client image, generates the data, runs the benchmark and writes `/mnt/bench/my-run.tar.gz`. The options are listed at the top of `aws/bootstrap2.sh`.

For a small test that finishes in minutes:

```bash
sudo SIM_ARGS="--symbols 200 --trades-per-day 2e6" bash aws/bootstrap2.sh small-test 3 1 1
```

A full month needs about 185 GB for the daily files, 185 GB for the joined file, about 173 GB of working space during the load, and about 93 GB for the table.

`aws/remote.sh` uploads the scripts to an instance and fetches the results. Nothing in this repository creates or terminates AWS resources.

## The 2-vCPU test runs

Both were run on an `i4i.large` (2 vCPUs, 16 GB of memory, 468 GB local NVMe).

`results/aws-22day-2vcpu-allparquet` was run on 16 December 2026 with this command:

```bash
TRIM_ROWS=5000000 WARM=2 WALL=60 SPEEDS="1 50 60 65 70" QDB_CREATE_SQL=12_create_table_capacity.sql \
  bash aws/bootstrap2.sh aws-22day-2vcpu-allparquet 22 3 1
```

`TRIM_ROWS` is there because the disk could not hold the daily files and the joined file together. Start with `summary.md` in that folder. Two sub-folders hold the follow-up checks: `investigation/` (the stored order of trades with equal timestamps, and the as-of join timed with and without the page cache) and `examples/` (sample rows and output).

`results/aws-21day-2vcpu` was run on 15 December 2026 with 21 days and an earlier `scripts/load_copy.py` that kept the newest day in the native format. The current script converts every day to Parquet.

The host names in the stored environment records were redacted by hand.

## Licence

The code is under the MIT licence (see `LICENSE`). The simulated data and the result files are free to use for any purpose; the data contains no real market data.
