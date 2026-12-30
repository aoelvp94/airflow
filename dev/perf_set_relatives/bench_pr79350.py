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
# requires-python = ">=3.11"
# ///
"""Fork-only benches for comparing merge-base vs a candidate _set_relatives patch.

Reports median/min/max over N runs for chain, fan-out, fan-in, chain(), Labels,
plus DagBag/dagfile import for a generated chain Dag.

    uv run --project task-sdk python /path/to/bench_pr79350.py --label before
"""

from __future__ import annotations

import argparse
import importlib.metadata
import importlib.util
import os
import platform
import statistics
import sys
import tempfile
import textwrap
import time
from pathlib import Path

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, chain
from airflow.sdk.definitions.dag import DAG as DAGClass
from airflow.sdk.definitions.edges import Label


def _stats(xs: list[float]) -> dict[str, float]:
    return {
        "median": statistics.median(xs),
        "mean": statistics.mean(xs),
        "min": min(xs),
        "max": max(xs),
        "stdev": statistics.stdev(xs) if len(xs) > 1 else 0.0,
    }


def wire_chain(n: int) -> float:
    with DAG(f"b_chain_{n}", schedule=None, start_date=None):
        tasks = [EmptyOperator(task_id=f"t{i}") for i in range(n)]
        t0 = time.perf_counter()
        for i in range(n - 1):
            tasks[i] >> tasks[i + 1]
        return time.perf_counter() - t0


def wire_fan_out(n: int) -> float:
    """root >> mids only (fan-out). Total tasks = n (1 root + n-1 mids)."""
    with DAG(f"b_fanout_{n}", schedule=None, start_date=None):
        root = EmptyOperator(task_id="root")
        mids = [EmptyOperator(task_id=f"m{i}") for i in range(max(n - 1, 1))]
        t0 = time.perf_counter()
        root >> mids
        return time.perf_counter() - t0


def wire_fan_in(n: int) -> float:
    """mids >> sink only (fan-in). Total tasks = n (n-1 mids + 1 sink)."""
    with DAG(f"b_fanin_{n}", schedule=None, start_date=None):
        sink = EmptyOperator(task_id="sink")
        mids = [EmptyOperator(task_id=f"m{i}") for i in range(max(n - 1, 1))]
        t0 = time.perf_counter()
        mids >> sink
        return time.perf_counter() - t0


def wire_chain_helper(n: int) -> float:
    with DAG(f"b_chainh_{n}", schedule=None, start_date=None):
        tasks = [EmptyOperator(task_id=f"t{i}") for i in range(n)]
        t0 = time.perf_counter()
        chain(*tasks)
        return time.perf_counter() - t0


def wire_labels(n: int) -> float:
    with DAG(f"b_label_{n}", schedule=None, start_date=None):
        tasks = [EmptyOperator(task_id=f"t{i}") for i in range(n)]
        t0 = time.perf_counter()
        for i in range(n - 1):
            tasks[i] >> Label(f"e{i}") >> tasks[i + 1]
        return time.perf_counter() - t0


def count_dag_hash_calls(n: int) -> tuple[int, float]:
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


def _load_module(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load module from {path}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def dagfile_import_times(n: int, n_runs: int) -> list[float]:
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
        _load_module(path, f"gen_warm_{n}_{time.time_ns()}")
        for i in range(n_runs):
            t0 = time.perf_counter()
            _load_module(path, f"gen_{n}_{i}_{time.time_ns()}")
            times.append(time.perf_counter() - t0)
    return times


def dagbag_times(n: int, n_runs: int) -> list[float]:
    """Time DagBag collection for a generated chain Dag file.

    Each timed run constructs a fresh DagBag pointed at a directory
    containing only that file (``collect_dags=True``), matching the
    processor-style parse used in earlier fork measurements.
    """
    try:
        from airflow.dag_processing.dagbag import DagBag
    except ImportError:
        from airflow.models.dagbag import DagBag

    body = textwrap.dedent(
        f"""\
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.empty import EmptyOperator

        with DAG("dagbag_chain_{n}", schedule=None, start_date=None) as dag:
            tasks = [EmptyOperator(task_id=f"t{{i}}") for i in range({n})]
            for i in range({n} - 1):
                tasks[i] >> tasks[i + 1]
        """
    )
    times: list[float] = []
    with tempfile.TemporaryDirectory() as td:
        path = Path(td) / f"dagbag_chain_{n}.py"
        path.write_text(body)
        # warm once
        DagBag(dag_folder=td, collect_dags=True, safe_mode=False)
        for _ in range(n_runs):
            t0 = time.perf_counter()
            bag = DagBag(dag_folder=td, collect_dags=True, safe_mode=False)
            times.append(time.perf_counter() - t0)
            if len(bag.dags) < 1:
                raise RuntimeError(f"expected dags, got {bag.dags!r} import_errors={bag.import_errors!r}")
    return times


def run_scenario(name: str, fn, sizes: list[int], n_runs: int, large_runs: int) -> None:
    print(f"=== {name} ===")
    print(f"{'size':>6} {'median':>10} {'min':>10} {'max':>10} {'mean':>10} {'stdev':>10}  n_runs  runs")
    for size in sizes:
        runs = large_runs if size >= 20000 else n_runs
        fn(size)  # warm
        xs = [fn(size) for _ in range(runs)]
        s = _stats(xs)
        runs_s = ",".join(f"{x:.5f}" for x in xs)
        print(
            f"{size:>6} {s['median']:10.5f} {s['min']:10.5f} {s['max']:10.5f} "
            f"{s['mean']:10.5f} {s['stdev']:10.5f}  {runs:>6}  {runs_s}"
        )
    print()


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--label", default="unlabeled")
    p.add_argument("--runs", type=int, default=10)
    p.add_argument("--large-runs", type=int, default=3, help="Runs for size>=20000")
    p.add_argument("--sizes", default="100,2000,10000,20000")
    p.add_argument("--skip-dagfile", action="store_true")
    p.add_argument("--skip-dagbag", action="store_true")
    p.add_argument(
        "--scenarios",
        default="chain,fan_out,fan_in,chain_helper,labels",
        help="Comma-separated: chain,fan_out,fan_in,chain_helper,labels",
    )
    args = p.parse_args()
    sizes = [int(x) for x in args.sizes.split(",") if x.strip()]
    wanted = {s.strip() for s in args.scenarios.split(",") if s.strip()}

    print("=== env ===")
    print(f"label: {args.label}")
    print(f"cwd: {os.getcwd()}")
    print(f"git: {os.popen('git rev-parse HEAD').read().strip()}")
    print(f"task-sdk: {importlib.metadata.version('apache-airflow-task-sdk')}")
    try:
        print(f"airflow: {importlib.metadata.version('apache-airflow')}")
    except importlib.metadata.PackageNotFoundError:
        print("airflow: (workspace / not installed as meta package)")
    print(f"python: {sys.version.split()[0]}")
    print(f"platform: {platform.platform()}")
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

    print("=== DAG.__hash__ calls during 10000-task chain wiring ===")
    for n in (10000,):
        calls, wire = count_dag_hash_calls(n)
        print(f"n={n}: hash_calls={calls} wire_s={wire:.4f}")
    print()

    scenarios = [
        ("chain", wire_chain),
        ("fan_out", wire_fan_out),
        ("fan_in", wire_fan_in),
        ("chain_helper", wire_chain_helper),
        ("labels", wire_labels),
    ]
    for name, fn in scenarios:
        if name not in wanted:
            continue
        # Labels at 20k can be slow on before; keep sizes as requested
        run_scenario(name, fn, sizes, args.runs, args.large_runs)

    if not args.skip_dagfile:
        print("=== dagfile import (construct+wire, module exec) n=10000 ===")
        xs = dagfile_import_times(10000, args.runs)
        s = _stats(xs)
        print(
            f"dagfile n=10000 median={s['median']:.5f} min={s['min']:.5f} "
            f"max={s['max']:.5f} mean={s['mean']:.5f} n_runs={len(xs)}"
        )
        print(f"  runs={','.join(f'{x:.5f}' for x in xs)}")
        print()

    if not args.skip_dagbag:
        print("=== DagBag process_file n=10000 ===")
        try:
            xs = dagbag_times(10000, args.runs)
            s = _stats(xs)
            print(
                f"dagbag n=10000 median={s['median']:.5f} min={s['min']:.5f} "
                f"max={s['max']:.5f} mean={s['mean']:.5f} n_runs={len(xs)}"
            )
            print(f"  runs={','.join(f'{x:.5f}' for x in xs)}")
        except Exception as exc:
            print(f"DagBag ERROR: {type(exc).__name__}: {exc}")
        print()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
