<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Dag version pin: storage strategy benchmark](#dag-version-pin-storage-strategy-benchmark)
  - [Strategies](#strategies)
  - [Queries](#queries)
  - [Cases](#cases)
  - [Method](#method)
  - [Run it](#run-it)
  - [Results](#results)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Dag version pin: storage strategy benchmark

Supports AIP-109 (Dag Version Release Control). It answers two questions about the scheduler's queries:

- **A.** What does pin awareness cost, compared with the queries Airflow runs today?
- **B.** How does a pin column on `dag` compare with a separate pin table?

It is a query benchmark. It does not measure the full scheduler loop, several schedulers or writes; the
harness in `airflow-core/tests/integration/performance` is the tool for the loop.

## Strategies

| Name | Storage | Models |
|---|---|---|
| `baseline` | no pin support | Airflow's own `DagModel` and `DagVersion` |
| `column` | `dag.active_dag_version_id`, composite FK `(dag_id, active_dag_version_id)` to `dag_version` | `ColumnPinDag`, `ColumnPinDagVersion` |
| `table` | `dag_version_pin`, one row per pinned Dag, same composite FK | `TablePinDag`, `TablePinDagVersion`, `DagVersionPin` |

`baseline_again` runs the baseline a second time. Its difference from `baseline` is the measurement noise.

## Queries

- **Scan:** `DagModel._needing_dagruns_select`, which `dags_needing_dagruns` uses to pick and lock the Dags that
  need a new run. With pin support, a stale Dag or one with import errors still passes if it is pinned.
- **Lookup:** `DagVersion._latest_version_select` for one Dag. With pin support, `_active_version_select` returns
  the pinned version, or the latest one if there is no pin.

The pin models are subclasses of Airflow's models on the same tables, and each holds its own version of the
queries. On main the scan is written inline in `dags_needing_dagruns`. This branch moves it to its own method so that the
subclasses can extend it; the SQL is the same.

## Cases

Each Dag has 20 versions. Pins point at version 10, not the latest.

| Case | State of the Dags | Pinned Dags | What it tests |
|---|---|---|---|
| `steady` | 5 Dags are due | none, or all | The fixed cost of a scan on a quiet loop |
| `backlog` | Every Dag is due, so the scan returns as many as the limit allows | none, or all | The cost per Dag returned |
| `stale` | 30% of the Dags are stale and overdue, and sort ahead of 5 healthy due Dags | none, or all except the stale ones | The cost per Dag skipped. A deliberately harsh case |
| `mixed` | The same as `stale` | every second stale Dag, and all healthy ones | Stale Dags that can run in between stale Dags that are skipped |

Stale Dags that are all pinned can all run, so that is the `backlog` case again.

In `mixed`, the strategies do different work on purpose. The baseline skips every stale Dag and returns the 5
healthy ones. With pin support, the pinned stale Dags run, so the scan reaches its limit early. Compare only the
column and the pin table there.

The limit is `[scheduler] max_dagruns_to_create_per_loop` (default 10). It is varied for `backlog` and `mixed`;
in the other cases fewer Dags can run than any limit tested.

## Method

- Times cover building the query, running it and loading the ORM objects. Connection checkout is left out.
- The strategies run interleaved in random order, with a rollback after each query, so drift affects all of
  them equally.
- 3 rounds of 300 iterations after 100 warm-up iterations. The tables show the median over the rounds of each
  round's median.
- Tables are analyzed after each change of state.

## Run it

Needs Docker and `uv`. The script creates its tables in an empty database: use a throwaway one.

```bash
docker run -d --rm --name pin-pg -e POSTGRES_PASSWORD=bench -e POSTGRES_DB=bench \
  -p 127.0.0.1:55432:5432 --shm-size=1g postgres:16 -c shared_buffers=4GB
docker run -d --rm --name pin-mysql -e MYSQL_ROOT_PASSWORD=bench -e MYSQL_DATABASE=bench \
  -p 127.0.0.1:33306:3306 mysql:8.0 --innodb-buffer-pool-size=4G

bench() {
  AIRFLOW_HOME=/tmp/pin-bench-home UV_PROJECT_ENVIRONMENT=/tmp/pin-bench-venv \
    uv run --frozen --project airflow-core --no-dev --with pymysql --with aiomysql --with cryptography \
    --with 'psycopg[binary]' --with asyncpg python dev/dag_version_pin_benchmark/pin_strategy_benchmark.py "$@"
}
bench postgresql+psycopg://postgres:bench@127.0.0.1:55432/bench --dags 10000 --iterations 300
bench mysql+pymysql://root:bench@127.0.0.1:33306/bench --dags 10000 --iterations 300

docker stop pin-pg pin-mysql
```

Start from an empty database for every run. `--limits 10 100 500` sets the limits for the `backlog` and `mixed` cases, and
`--scenarios stale mixed` runs only those two. `--plans` saves the SQL and the query plans to a file.

## Results

MySQL 8.0.46 and PostgreSQL 16.16 in local containers, with Airflow main at `b582335486`. Each cell is the baseline's
median in ms, then what the column and the pin table add to it. The noise check differed from the baseline by at most
0.04 ms where the baseline takes under 5 ms, and by at most 0.15 ms in the slower cases.

| Case | MySQL 10k Dags | MySQL 100k | PostgreSQL 10k | PostgreSQL 100k |
|---|---|---|---|---|
| scan/steady, limit 10, 0% pinned | 1.59 / +0.10 / +0.22 | 1.55 / +0.10 / +0.19 | 1.47 / +0.10 / +0.26 | 1.47 / +0.11 / +0.26 |
| lookup, 0% pinned | 0.83 / +0.30 / +0.30 | 0.87 / +0.31 / +0.30 | 0.97 / +0.21 / +0.23 | 0.97 / +0.22 / +0.23 |
| scan/steady, limit 10, 100% pinned | 1.52 / +0.12 / +0.20 | 1.54 / +0.11 / +0.20 | 1.49 / +0.11 / +0.32 | 1.46 / +0.10 / +0.34 |
| lookup, 100% pinned | 0.84 / +0.32 / +0.31 | 0.85 / +0.31 / +0.30 | 0.99 / +0.28 / +0.22 | 0.97 / +0.25 / +0.22 |
| scan/backlog, limit 10, 0% pinned | 1.73 / +0.10 / +0.19 | 1.75 / +0.11 / +0.20 | 1.55 / +0.11 / +0.29 | 1.56 / +0.10 / +0.31 |
| scan/backlog, limit 100, 0% pinned | 4.75 / +0.15 / +0.32 | 4.80 / +0.17 / +0.33 | 2.93 / +0.13 / +0.40 | 2.91 / +0.10 / +0.42 |
| scan/backlog, limit 500, 0% pinned | 50.45 / +0.94 / +7.35 | 18.46 / +0.40 / +0.98 | 9.54 / +0.18 / +0.89 | 9.34 / +0.17 / +0.96 |
| scan/backlog, limit 10, 100% pinned | 1.71 / +0.14 / +0.23 | 1.73 / +0.13 / +0.21 | 1.57 / +0.11 / +0.33 | 1.58 / +0.12 / +0.41 |
| scan/backlog, limit 100, 100% pinned | 4.75 / +0.31 / +0.55 | 4.79 / +0.30 / +0.54 | 2.91 / +0.15 / +0.94 | 2.96 / +0.16 / +1.16 |
| scan/backlog, limit 500, 100% pinned | 50.66 / +1.98 / +8.62 | 18.44 / +1.11 / +2.19 | 9.40 / +0.51 / +3.24 | 9.48 / +0.50 / +4.68 |
| scan/stale, limit 10, 0% pinned | 10.40 / +0.31 / +1.03 | 108.79 / +2.09 / +8.17 | 2.12 / +0.18 / +2.45 | 10.06 / +0.85 / +21.94 |
| scan/stale, limit 10, all others pinned | 10.65 / +0.33 / +4.78 | 108.58 / +1.81 / +64.38 | 2.13 / +0.19 / +11.72 | 11.47 / +0.80 / +161.84 |

For `mixed`, each cell is the median in ms of the baseline, the column and the pin table:

| Case | MySQL 10k Dags | MySQL 100k | PostgreSQL 10k | PostgreSQL 100k |
|---|---|---|---|---|
| scan/mixed, limit 10 | 10.64 / 1.91 / 2.05 | 108.94 / 2.29 / 2.51 | 2.10 / 1.63 / 1.90 | 9.50 / 1.73 / 2.10 |
| scan/mixed, limit 100 | 10.71 / 5.34 / 5.90 | 110.03 / 6.02 / 6.87 | 2.17 / 2.98 / 4.10 | 10.88 / 3.25 / 5.09 |
| scan/mixed, limit 500 | 31.05 / 48.26 / 51.74 | 109.73 / 21.59 / 24.98 | 2.54 / 9.31 / 14.35 | 12.24 / 9.94 / 17.55 |

- On MySQL with 10k Dags and limit 500, the optimizer chose `idx_dag_is_draining` and sorted every row, for all three
  strategies including the baseline. That raises all the times in those cells.
- On MySQL, the pin-aware lookups find the id of the version in a subquery first. This avoids "Out of sort memory" errors
  when large serialized Dags are loaded with the version.
- Most of the time in the small cases is Python: building the query and loading the objects.
- In `stale`, the pin table costs much more once other Dags are pinned. Every stale Dag the scan reads needs its pin
  checked, and with a pin table that means reading a second table. The outer join does this with one lookup per row.
  An empty pin table makes those lookups cheap.
