# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# ruff: noqa: E402  (Airflow reads the database URL from the environment when it is imported)
"""
Compare Dag pin storage strategies using the ORM models of an Airflow checkout.

- baseline: Airflow's own ``DagModel`` and ``DagVersion``, without pin support.
- column: ``ColumnPinDag`` and ``ColumnPinDagVersion``, with the pin in ``dag.active_dag_version_id``.
- table: ``TablePinDag`` and ``TablePinDagVersion``, with the pin in ``dag_version_pin``.

Each class holds its own version of the queries, so the strategies can be compared side by side.
``baseline_again`` repeats the baseline, so its difference from ``baseline`` is the measurement noise.
Measures the candidate scan and the per-Dag version lookup, including loading the ORM objects; not the full
scheduler loop.
"""

from __future__ import annotations

import argparse
import os
import random
import statistics
import time
from datetime import UTC, datetime, timedelta
from uuid import UUID

parser = argparse.ArgumentParser()
parser.add_argument("url", help="SQLAlchemy URL of an empty, throwaway database")
parser.add_argument("--dags", type=int, default=10_000)
parser.add_argument("--iterations", type=int, default=1000, help="measured iterations per round")
parser.add_argument("--rounds", type=int, default=3)
parser.add_argument(
    "--limits",
    type=int,
    nargs="+",
    default=[10, 100, 500],
    help="values of [scheduler] max_dagruns_to_create_per_loop for the backlog and mixed cases; the first one "
    "is used for the other cases, where fewer Dags can run than any limit",
)
parser.add_argument("--scenarios", nargs="+", help="run only these scenarios, for example: stale mixed")
parser.add_argument("--plans", help="write the SQL and the query plans to this file")
args = parser.parse_args()
os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = args.url  # read when airflow is imported

import uuid6
from sqlalchemy import Uuid, and_, event, insert, or_, select, text
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.sql import expression

from airflow import settings
from airflow.models import import_all_models
from airflow.models.base import Base, StringID
from airflow.models.dag import DagModel
from airflow.models.dag_version import DagVersion
from airflow.models.dagbundle import DagBundleModel
from airflow.utils.sqlalchemy import with_row_locks

VERSIONS = 20
PINNED_VERSION = VERSIONS // 2  # pins point at an older version, not the latest
# Which Dags are pinned in each scenario. Stale Dags that are all pinned can all run, like a backlog.
STATES = [
    ("steady", "0% pinned"),
    ("steady", "100% pinned"),
    ("backlog", "0% pinned"),
    ("backlog", "100% pinned"),
    ("stale", "0% pinned"),
    ("stale", "all others pinned"),
    ("mixed", "half of the stale and all others pinned"),
]
WARMUP = 100


class ColumnPinDag(DagModel):
    """Shares the ``dag`` table; only this class maps the pin column, so the baseline doesn't select it."""

    active_dag_version_id: Mapped[UUID | None] = mapped_column(Uuid(), nullable=True)

    @classmethod
    def is_stale_and_unpinned(cls):
        return and_(cls.is_stale, cls.active_dag_version_id.is_(None))

    @classmethod
    def _healthy_conditions(cls):
        # A pinned version is independent of source Dag staleness and import errors.
        return (
            ~cls.is_stale_and_unpinned(),
            or_(cls.has_import_errors == expression.false(), cls.active_dag_version_id.is_not(None)),
        )


class ColumnPinDagVersion(DagVersion):
    @classmethod
    def _active_version_select(cls, dag_id):
        query = cls._latest_version_select(dag_id).join(
            ColumnPinDag,
            and_(
                ColumnPinDag.dag_id == cls.dag_id,
                or_(
                    ColumnPinDag.active_dag_version_id == cls.id,
                    ColumnPinDag.active_dag_version_id.is_(None),
                ),
            ),
        )
        return select_by_id_on_mysql(cls, query)


class DagVersionPin(Base):
    """One row per pinned Dag."""

    __tablename__ = "dag_version_pin"
    dag_id: Mapped[str] = mapped_column(StringID(), primary_key=True)
    dag_version_id: Mapped[UUID] = mapped_column(Uuid(), nullable=False)


class TablePinDag(DagModel):
    @classmethod
    def is_stale_and_unpinned(cls):
        return and_(cls.is_stale, DagVersionPin.dag_version_id.is_(None))

    @classmethod
    def _healthy_conditions(cls):
        # A pinned version is independent of source Dag staleness and import errors.
        return (
            ~cls.is_stale_and_unpinned(),
            or_(cls.has_import_errors == expression.false(), DagVersionPin.dag_version_id.is_not(None)),
        )

    @classmethod
    def _needing_dagruns_select(cls, asset_triggered_dag_ids, asset_gated_ready_dag_ids):
        return (
            super()
            ._needing_dagruns_select(asset_triggered_dag_ids, asset_gated_ready_dag_ids)
            .add_columns(DagVersionPin.dag_version_id)
            .outerjoin(DagVersionPin, DagVersionPin.dag_id == cls.dag_id)
        )


class TablePinDagVersion(DagVersion):
    @classmethod
    def _active_version_select(cls, dag_id):
        query = (
            cls._latest_version_select(dag_id)
            .outerjoin(DagVersionPin, DagVersionPin.dag_id == cls.dag_id)
            .where(or_(DagVersionPin.dag_version_id == cls.id, DagVersionPin.dag_version_id.is_(None)))
        )
        return select_by_id_on_mysql(cls, query)


def select_by_id_on_mysql(version, query):
    """Sort only ids on MySQL, which can run out of sort memory when large serialized Dags are loaded too."""
    if settings.engine.dialect.name != "mysql":
        return query
    return select(version).where(version.id == query.with_only_columns(version.id).scalar_subquery())


# Added as DDL: a second FK in the models would make main's Dag <-> DagVersion relationships ambiguous.
PIN_FK = "FOREIGN KEY (dag_id, {}) REFERENCES dag_version (dag_id, id) ON DELETE RESTRICT"
CONSTRAINTS = [
    "ALTER TABLE dag_version ADD CONSTRAINT dag_version_dag_id_id_uq UNIQUE (dag_id, id)",
    f"ALTER TABLE dag ADD CONSTRAINT dag_active_version_fkey {PIN_FK.format('active_dag_version_id')}",
    f"ALTER TABLE dag_version_pin ADD CONSTRAINT dag_version_pin_fkey {PIN_FK.format('dag_version_id')}",
]


def run_scan(model):
    def run(session, dag_id):
        query = model._needing_dagruns_select(set(), set())
        return session.execute(with_row_locks(query, of=model, session=session, skip_locked=True)).all()

    return run


def run_lookup(build):
    return lambda session, dag_id: session.execute(build(dag_id)).all()


SCANS = {
    "baseline": run_scan(DagModel),
    "baseline_again": run_scan(DagModel),
    "column": run_scan(ColumnPinDag),
    "table": run_scan(TablePinDag),
}
LOOKUPS = {
    "baseline": run_lookup(DagVersion._latest_version_select),
    "baseline_again": run_lookup(DagVersion._latest_version_select),
    "column": run_lookup(ColumnPinDagVersion._active_version_select),
    "table": run_lookup(TablePinDagVersion._active_version_select),
}


def setup(session):
    import_all_models()
    Base.metadata.create_all(settings.engine)
    for ddl in CONSTRAINTS:
        session.execute(text(ddl))
    session.execute(insert(DagBundleModel.__table__), [{"name": "dags", "active": True}])
    dags = [f"team_{i % 200:03d}.pipeline_{i:06d}" for i in range(args.dags)]
    session.execute(
        insert(DagModel.__table__),
        [
            {
                "dag_id": dag_id,
                "is_paused": False,
                "is_stale": False,
                "bundle_name": "dags",
                "bundle_version": "0" * 40,
                "fileloc": f"/opt/airflow/dags/{dag_id.replace('.', '/')}.py",
                "relative_fileloc": f"{dag_id.replace('.', '/')}.py",
                "owners": "data-platform",
                "description": "x" * 200,
                "timetable_summary": "0 * * * *",
                "timetable_type": "airflow.timetables.interval.CronDataIntervalTimetable",
                "max_active_tasks": 16,
                "max_active_runs": 16,
                "max_consecutive_failed_dag_runs": 0,
                "has_task_concurrency_limits": False,
                "has_import_errors": False,
            }
            for dag_id in dags
        ],
    )
    pins, start = [], datetime(2026, 1, 1, tzinfo=UTC)
    for number in range(1, VERSIONS + 1):  # versions of one Dag are written over time, not side by side
        created = start + timedelta(days=number)
        rows = [
            {
                "id": uuid6.uuid7(),
                "dag_id": dag_id,
                "version_number": number,
                "bundle_name": "dags",
                "bundle_version": f"{number:040d}",
                "created_at": created,
                "last_updated": created,
            }
            for dag_id in dags
        ]
        session.execute(insert(DagVersion.__table__), rows)
        if number == PINNED_VERSION:
            pins = [{"d": r["dag_id"], "v": r["id"]} for r in rows]
    session.commit()
    return dags, pins


def set_state(session, dags, pins, scenario, state):
    """Due times are far in the past or future so eligibility doesn't drift during the run."""
    dag = DagModel.__table__
    due = len(dags) if scenario == "backlog" else 5
    stale = len(dags) * 3 // 10 if scenario in ("stale", "mixed") else 0
    order = random.Random(1).sample(dags, len(dags))
    unpinned = {
        "0% pinned": dags,
        "100% pinned": [],
        "all others pinned": order[:stale],
        "half of the stale and all others pinned": order[:stale:2],  # alternate in due order
    }[state]
    unpinned = set(unpinned)
    pins = [p for p in pins if p["d"] not in unpinned]
    session.execute(dag.update().values(active_dag_version_id=None))
    session.execute(DagVersionPin.__table__.delete())
    if pins:
        session.connection().execute(
            dag.update()
            .where(dag.c.dag_id == expression.bindparam("d"))
            .values(active_dag_version_id=expression.bindparam("v")),
            pins,
        )
        session.execute(
            insert(DagVersionPin.__table__), [{"dag_id": p["d"], "dag_version_id": p["v"]} for p in pins]
        )
    past = datetime(2020, 1, 1, tzinfo=UTC)
    future = datetime(2037, 1, 1, tzinfo=UTC)  # MySQL's TIMESTAMP ends in 2038
    rows = []
    for i, dag_id in enumerate(order):
        if i < stale:  # stale Dags with old due times sort ahead of the healthy ones
            rows.append({"d": dag_id, "s": True, "t": past + timedelta(seconds=i)})
        elif i < stale + due:
            rows.append({"d": dag_id, "s": False, "t": past + timedelta(days=30, seconds=i)})
        else:
            rows.append({"d": dag_id, "s": False, "t": future + timedelta(seconds=i)})
    session.connection().execute(
        dag.update()
        .where(dag.c.dag_id == expression.bindparam("d"))
        .values(is_stale=expression.bindparam("s"), next_dagrun_create_after=expression.bindparam("t")),
        rows,
    )
    session.commit()
    with settings.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        for table in ("dag", "dag_version", "dag_version_pin"):
            conn.exec_driver_sql(
                f"ANALYZE TABLE {table}" if conn.dialect.name == "mysql" else f"VACUUM ANALYZE {table}"
            )


def captured_sql(session, run):
    """Return the last statement that ``run`` sends to the database, with its parameters."""
    seen = []

    def record(conn, cursor, statement, parameters, context, executemany):
        seen.append((statement, parameters))

    event.listen(settings.engine, "before_cursor_execute", record)
    try:
        run(session)
    finally:
        event.remove(settings.engine, "before_cursor_execute", record)
        session.rollback()
        session.expunge_all()
    return seen[-1]


def measure(session, cases, dags):
    """Run the cases interleaved, in random order, so drift affects each of them equally."""
    times, rows = {name: [] for name in cases}, {}
    for i in range(args.iterations + WARMUP):
        for name in random.sample(list(cases), len(cases)):
            dag_id = random.choice(dags)
            session.connection()  # keep connection checkout out of the timing
            start = time.perf_counter()
            result = cases[name](session, dag_id)
            elapsed = time.perf_counter() - start
            rows[name] = len(result)
            session.rollback()
            session.expunge_all()
            if i >= WARMUP:
                times[name].append(elapsed * 1000)
    return {name: (statistics.median(t), rows[name]) for name, t in times.items()}


def report(session, label, cases, dags, plans):
    rounds = [measure(session, cases, dags) for _ in range(args.rounds)]
    for name in cases:
        medians = [r[name][0] for r in rounds]
        deltas = [r[name][0] - r["baseline"][0] for r in rounds]
        print(
            f"{settings.engine.dialect.name}|{args.dags}|{label}|{name}|{statistics.median(medians):.3f}"
            f"|{statistics.median(deltas):+.3f}|{min(deltas):+.3f}..{max(deltas):+.3f}|rows={rounds[0][name][1]}",
            flush=True,
        )
    options = "ANALYZE" if settings.engine.dialect.name == "mysql" else "(ANALYZE, BUFFERS, COSTS OFF)"
    for name, run in cases.items():
        if name == "baseline_again":
            continue
        statement, parameters = captured_sql(session, lambda s, run=run: run(s, dags[42]))
        plan = session.connection().exec_driver_sql(f"EXPLAIN {options} {statement}", parameters).scalars()
        plans.append(f"## {label} {name}\n{statement}\n\n" + "\n".join(plan))
        session.rollback()


def main():
    random.seed(7)
    session = settings.Session()
    dags, pins = setup(session)
    plans = []
    print("# engine|dags|case|strategy|median ms|vs baseline|range over rounds|rows")
    for scenario, state in STATES:
        if args.scenarios and scenario not in args.scenarios:
            continue
        set_state(session, dags, pins, scenario, state)
        for limit in args.limits if scenario in ("backlog", "mixed") else args.limits[:1]:
            DagModel.NUM_DAGS_PER_DAGRUN_QUERY = limit
            report(session, f"scan/{scenario}, limit {limit}, {state}", SCANS, dags, plans)
        if scenario == "steady":
            report(session, f"lookup, {state}", LOOKUPS, dags, plans)
    if args.plans:
        with open(args.plans, "w") as f:
            f.write("\n\n".join(plans) + "\n")


if __name__ == "__main__":
    main()
