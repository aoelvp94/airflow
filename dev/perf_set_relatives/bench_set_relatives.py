#!/usr/bin/env python3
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
#
# /// script
# requires-python = ">=3.10"
# ///
"""Fork-only microbenchmarks for DAGNode._set_relatives wiring cost.

Measures dependency-wiring time (not EmptyOperator construction) for several
shapes used by large generated Dags (Cosmos-style fan-out / chain / TaskGroup).

This script is intentionally fork-only research tooling under ``dev/``. Run it
against the workspace Task SDK (not a released wheel)::

    uv run --project task-sdk python dev/perf_set_relatives/bench_set_relatives.py
    uv run --project task-sdk python dev/perf_set_relatives/bench_set_relatives.py \\
        --sizes 1000,5000,10000 --label before
"""

from __future__ import annotations

import argparse
import importlib.metadata
import os
import platform
import statistics
import sys
import tempfile
import textwrap
import time
import traceback
from collections.abc import Callable
from pathlib import Path

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, TaskGroup, chain, cross_downstream, task
from airflow.sdk.definitions.dag import DAG as DAGClass


def _mean(xs: list[float]) -> float:
    return statistics.mean(xs) if xs else float("nan")


def bench_chain(n: int) -> Callable[[], None]:
    def run() -> None:
        with DAG("bench_chain", schedule=None, start_date=None) as dag:
            tasks = [EmptyOperator(task_id=f"t{i}") for i in range(n)]
            t0 = time.perf_counter()
            for i in range(n - 1):
                tasks[i] >> tasks[i + 1]
            run.last_wire = time.perf_counter() - t0  # type: ignore[attr-defined]
            run.last_tasks = len(dag.task_dict)  # type: ignore[attr-defined]
            run.last_edges = n - 1  # type: ignore[attr-defined]

    run.last_wire = 0.0  # type: ignore[attr-defined]
    return run


def bench_fan_out(n: int) -> Callable[[], None]:
    """One root >> all leaves (n-1 edges), then all leaves >> one sink."""

    def run() -> None:
        with DAG("bench_fan", schedule=None, start_date=None) as dag:
            root = EmptyOperator(task_id="root")
            sink = EmptyOperator(task_id="sink")
            mids = [EmptyOperator(task_id=f"m{i}") for i in range(max(n - 2, 1))]
            t0 = time.perf_counter()
            root >> mids
            mids >> sink
            run.last_wire = time.perf_counter() - t0  # type: ignore[attr-defined]
            run.last_tasks = len(dag.task_dict)  # type: ignore[attr-defined]
            run.last_edges = 2 * len(mids)  # type: ignore[attr-defined]

    run.last_wire = 0.0  # type: ignore[attr-defined]
    return run


def bench_chain_helper(n: int) -> Callable[[], None]:
    def run() -> None:
        with DAG("bench_chain_helper", schedule=None, start_date=None) as dag:
            tasks = [EmptyOperator(task_id=f"t{i}") for i in range(n)]
            t0 = time.perf_counter()
            chain(*tasks)
            run.last_wire = time.perf_counter() - t0  # type: ignore[attr-defined]
            run.last_tasks = len(dag.task_dict)  # type: ignore[attr-defined]
            run.last_edges = n - 1  # type: ignore[attr-defined]

    run.last_wire = 0.0  # type: ignore[attr-defined]
    return run


def bench_cross_downstream(n: int) -> Callable[[], None]:
    """cross_downstream between two layers of size ~sqrt(n)."""
    width = max(int(n**0.5), 2)

    def run() -> None:
        with DAG("bench_cross", schedule=None, start_date=None) as dag:
            from_tasks = [EmptyOperator(task_id=f"a{i}") for i in range(width)]
            to_tasks = [EmptyOperator(task_id=f"b{i}") for i in range(width)]
            t0 = time.perf_counter()
            cross_downstream(from_tasks, to_tasks)
            run.last_wire = time.perf_counter() - t0  # type: ignore[attr-defined]
            run.last_tasks = len(dag.task_dict)  # type: ignore[attr-defined]
            run.last_edges = width * width  # type: ignore[attr-defined]

    run.last_wire = 0.0  # type: ignore[attr-defined]
    return run


def bench_taskgroup(n: int) -> Callable[[], None]:
    def run() -> None:
        with DAG("bench_tg", schedule=None, start_date=None) as dag:
            start = EmptyOperator(task_id="start")
            end = EmptyOperator(task_id="end")
            with TaskGroup("g") as tg:
                tasks = [EmptyOperator(task_id=f"t{i}") for i in range(max(n - 2, 1))]
                for i in range(len(tasks) - 1):
                    tasks[i] >> tasks[i + 1]
            t0 = time.perf_counter()
            start >> tg >> end
            run.last_wire = time.perf_counter() - t0  # type: ignore[attr-defined]
            run.last_tasks = len(dag.task_dict)  # type: ignore[attr-defined]
            run.last_edges = 2  # type: ignore[attr-defined]  # TG expands to leaf/root edges

    run.last_wire = 0.0  # type: ignore[attr-defined]
    return run


def bench_taskflow_xcom(n: int) -> Callable[[], None]:
    def run() -> None:
        with DAG("bench_xcom", schedule=None, start_date=None) as dag:

            @task
            def produce(i: int) -> int:
                return i

            @task
            def consume(v: int) -> int:
                return v

            t0 = time.perf_counter()
            # Sequential XComArg dependencies: produce(i) >> consume for each i chained.
            prev = None
            for i in range(n):
                out = produce(i)  # type: ignore[operator]
                c = consume(out)  # type: ignore[operator]
                if prev is not None:
                    prev >> out
                prev = c
            run.last_wire = time.perf_counter() - t0  # type: ignore[attr-defined]
            run.last_tasks = len(dag.task_dict)  # type: ignore[attr-defined]
            run.last_edges = max(n - 1, 0) + n  # type: ignore[attr-defined]

    run.last_wire = 0.0  # type: ignore[attr-defined]
    return run


def bench_dynamic_mapping(n: int) -> Callable[[], None]:
    def run() -> None:
        with DAG("bench_map", schedule=None, start_date=None) as dag:

            @task
            def source() -> list[int]:
                return list(range(n))

            @task
            def mapped(x: int) -> int:
                return x

            t0 = time.perf_counter()
            mapped.expand(x=source())  # type: ignore[attr-defined]
            run.last_wire = time.perf_counter() - t0  # type: ignore[attr-defined]
            run.last_tasks = len(dag.task_dict)  # type: ignore[attr-defined]
            run.last_edges = 1  # type: ignore[attr-defined]

    run.last_wire = 0.0  # type: ignore[attr-defined]
    return run


def bench_label_edges(n: int) -> Callable[[], None]:
    from airflow.sdk.definitions.edges import Label

    def run() -> None:
        with DAG("bench_label", schedule=None, start_date=None) as dag:
            tasks = [EmptyOperator(task_id=f"t{i}") for i in range(n)]
            t0 = time.perf_counter()
            for i in range(n - 1):
                tasks[i] >> Label(f"e{i}") >> tasks[i + 1]
            run.last_wire = time.perf_counter() - t0  # type: ignore[attr-defined]
            run.last_tasks = len(dag.task_dict)  # type: ignore[attr-defined]
            run.last_edges = n - 1  # type: ignore[attr-defined]

    run.last_wire = 0.0  # type: ignore[attr-defined]
    return run


def count_dag_hash_calls(n: int) -> tuple[int, float]:
    """Return (DAG.__hash__ call count during chain wiring, wire seconds)."""
    calls = {"n": 0}
    real_hash = DAGClass.__hash__

    def counting_hash(self):
        calls["n"] += 1
        return real_hash(self)

    with DAG("count_hash", schedule=None, start_date=None):
        tasks = [EmptyOperator(task_id=f"t{i}") for i in range(n)]
        original = DAGClass.__hash__
        DAGClass.__hash__ = counting_hash  # type: ignore[method-assign]
        try:
            t0 = time.perf_counter()
            for i in range(n - 1):
                tasks[i] >> tasks[i + 1]
            wire = time.perf_counter() - t0
        finally:
            DAGClass.__hash__ = original  # type: ignore[method-assign]
    return calls["n"], wire


def bench_dagfile_import(n: int, n_runs: int) -> list[float]:
    """Write a large chain Dag file and time a fresh importlib reload-style load."""
    body = textwrap.dedent(
        f"""\
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.empty import EmptyOperator

        with DAG("generated_chain_{n}", schedule=None, start_date=None) as dag:
            tasks = [EmptyOperator(task_id=f"t{{i}}") for i in range({n})]
            for i in range({n} - 1):
                tasks[i] >> tasks[i + 1]
        """
    )
    times: list[float] = []
    with tempfile.TemporaryDirectory() as td:
        path = Path(td) / f"generated_chain_{n}.py"
        path.write_text(body)
        # Warm
        _load_module(path, f"gen_warm_{n}")
        for i in range(n_runs):
            t0 = time.perf_counter()
            _load_module(path, f"gen_{n}_{i}")
            times.append(time.perf_counter() - t0)
    return times


def _load_module(path: Path, name: str):
    import importlib.util

    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load module from {path}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


SCENARIOS: list[tuple[str, Callable[[int], Callable[[], None]]]] = [
    ("chain_rshift", bench_chain),
    ("fan_out", bench_fan_out),
    ("chain()", bench_chain_helper),
    ("cross_downstream", bench_cross_downstream),
    ("taskgroup_rshift", bench_taskgroup),
    ("taskflow_xcom", bench_taskflow_xcom),
    ("dynamic_mapping", bench_dynamic_mapping),
    ("label_edges", bench_label_edges),
]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sizes", default="500,2000,5000,10000", help="Comma-separated task counts")
    parser.add_argument("--runs", type=int, default=3, help="Timed repetitions per scenario")
    parser.add_argument(
        "--scenarios",
        default=",".join(s for s, _ in SCENARIOS),
        help="Comma-separated scenario names",
    )
    parser.add_argument("--skip-dagfile", action="store_true")
    parser.add_argument("--label", default="unlabeled", help="Tag for this run (before/after)")
    args = parser.parse_args()

    sizes = [int(x) for x in args.sizes.split(",") if x.strip()]
    wanted = {s.strip() for s in args.scenarios.split(",") if s.strip()}

    print("=== env ===")
    print(f"label: {args.label}")
    print(f"git: {os.popen('git rev-parse HEAD').read().strip()}")
    print(f"task-sdk: {importlib.metadata.version('apache-airflow-task-sdk')}")
    try:
        print(f"airflow: {importlib.metadata.version('apache-airflow')}")
    except importlib.metadata.PackageNotFoundError:
        print("airflow: (not installed as apache-airflow; task-sdk workspace)")
    print(f"python: {sys.version.split()[0]}")
    print(f"platform: {platform.platform()}")
    print(f"processor: {platform.processor() or 'unknown'}")
    print(f"cpus: {os.cpu_count()}")
    try:
        model = (
            next(line for line in open("/proc/cpuinfo") if line.startswith("model name"))
            .split(":", 1)[1]
            .strip()
        )
        print(f"cpu_model: {model}")
    except Exception:
        pass
    print()

    print("=== DAG.__hash__ calls during chain wiring ===")
    for n in sizes:
        calls, wire = count_dag_hash_calls(n)
        print(f"n={n}: hash_calls={calls} wire_s={wire:.4f}")
    print()

    print("=== wiring microbench (wire-only seconds) ===")
    print(f"{'scenario':<20} {'n':>6} {'edges':>8} {'mean_s':>10} {'runs':>20}")
    for name, factory in SCENARIOS:
        if name not in wanted:
            continue
        for n in sizes:
            # Skip very large sizes for heavier scenarios
            if name in {"taskflow_xcom", "label_edges"} and n > 5000:
                continue
            if name == "dynamic_mapping" and n > 5000:
                continue
            try:
                runner = factory(n)
                # For wire-only metrics we re-run and read last_wire
                wires: list[float] = []
                edges = 0
                tasks = 0
                # warm
                runner()
                for _ in range(args.runs):
                    runner()
                    wires.append(runner.last_wire)  # type: ignore[attr-defined]
                    edges = runner.last_edges  # type: ignore[attr-defined]
                    tasks = runner.last_tasks  # type: ignore[attr-defined]
                runs_s = ",".join(f"{t:.4f}" for t in wires)
                print(f"{name:<20} {tasks:>6} {edges:>8} {_mean(wires):>10.4f} {runs_s:>20}")
            except Exception as exc:
                print(f"{name:<20} {n:>6} ERROR: {exc}")
                traceback.print_exc()
    print()

    if not args.skip_dagfile:
        print("=== Dag file import (full module exec, includes construction+wire) ===")
        for n in sizes:
            if n > 10000:
                continue
            times = bench_dagfile_import(n, args.runs)
            print(f"dagfile_chain n={n}: mean={_mean(times):.4f}s runs={','.join(f'{t:.4f}' for t in times)}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
