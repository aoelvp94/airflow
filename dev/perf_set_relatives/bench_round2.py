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
"""Round-2 microbench: n=10, median/min/max/stdev, small+large sizes.

uv run --project task-sdk python dev/perf_set_relatives/bench_round2.py --label after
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
from pathlib import Path

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG


def stats(xs: list[float]) -> dict[str, float]:
    return {
        "median": statistics.median(xs),
        "mean": statistics.mean(xs),
        "min": min(xs),
        "max": max(xs),
        "stdev": statistics.stdev(xs) if len(xs) > 1 else 0.0,
    }


def wire_chain(n: int) -> float:
    with DAG(f"r2_chain_{n}", schedule=None, start_date=None):
        tasks = [EmptyOperator(task_id=f"t{i}") for i in range(n)]
        t0 = time.perf_counter()
        for i in range(n - 1):
            tasks[i] >> tasks[i + 1]
        return time.perf_counter() - t0


def wire_fanout(n: int) -> float:
    with DAG(f"r2_fan_{n}", schedule=None, start_date=None):
        root = EmptyOperator(task_id="root")
        sink = EmptyOperator(task_id="sink")
        mids = [EmptyOperator(task_id=f"m{i}") for i in range(max(n - 2, 1))]
        t0 = time.perf_counter()
        root >> mids
        mids >> sink
        return time.perf_counter() - t0


def dagfile_import(n: int) -> float:
    body = textwrap.dedent(
        f"""\
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.empty import EmptyOperator
        with DAG("r2_file_{n}", schedule=None, start_date=None) as dag:
            tasks = [EmptyOperator(task_id=f"t{{i}}") for i in range({n})]
            for i in range({n} - 1):
                tasks[i] >> tasks[i + 1]
        """
    )
    with tempfile.TemporaryDirectory() as td:
        path = Path(td) / f"r2_{n}.py"
        path.write_text(body)
        import importlib.util

        name = f"r2mod_{n}_{time.time_ns()}"
        spec = importlib.util.spec_from_file_location(name, path)
        if spec is None or spec.loader is None:
            raise RuntimeError("load failed")
        mod = importlib.util.module_from_spec(spec)
        sys.modules[name] = mod
        t0 = time.perf_counter()
        spec.loader.exec_module(mod)
        return time.perf_counter() - t0


def run_scenario(name: str, fn, sizes: list[int], n_runs: int) -> None:
    print(f"=== {name} (n_runs={n_runs}) ===")
    print(f"{'size':>6} {'median':>10} {'mean':>10} {'min':>10} {'max':>10} {'stdev':>10}  runs")
    for size in sizes:
        # warm
        fn(size)
        xs = [fn(size) for _ in range(n_runs)]
        s = stats(xs)
        runs = ",".join(f"{x:.5f}" for x in xs)
        print(
            f"{size:>6} {s['median']:10.5f} {s['mean']:10.5f} {s['min']:10.5f} "
            f"{s['max']:10.5f} {s['stdev']:10.5f}  {runs}"
        )
    print()


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--label", default="unlabeled")
    p.add_argument("--runs", type=int, default=10)
    p.add_argument(
        "--sizes",
        default="10,50,100,500,2000,5000,10000,20000",
    )
    args = p.parse_args()
    sizes = [int(x) for x in args.sizes.split(",") if x.strip()]

    print("=== env ===")
    print(f"label: {args.label}")
    print(f"git: {os.popen('git rev-parse HEAD').read().strip()}")
    print(f"task-sdk: {importlib.metadata.version('apache-airflow-task-sdk')}")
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

    run_scenario("chain_rshift wire-only", wire_chain, sizes, args.runs)
    run_scenario("fan_out wire-only", wire_fanout, sizes, args.runs)
    # Dagfile import can be heavy at 20k — still run it
    run_scenario("dagfile_import", dagfile_import, sizes, args.runs)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
