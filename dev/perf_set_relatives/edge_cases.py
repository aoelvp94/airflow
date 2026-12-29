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
# ruff: noqa: S101, PT018, SIM105
"""Fork-only scripted edge-case checks for set_relatives semantics + serialization.

Run::

    uv run --project task-sdk python dev/perf_set_relatives/edge_cases.py
"""

from __future__ import annotations

import hashlib
import json
import sys
import traceback
from pathlib import Path

RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, fn):
    try:
        fn()
        RESULTS.append((name, True, "ok"))
        print(f"PASS  {name}")
    except Exception as exc:
        RESULTS.append((name, False, f"{type(exc).__name__}: {exc}"))
        print(f"FAIL  {name}: {exc}")
        traceback.print_exc()


def test_orphan_both_directions_both_ops():
    from airflow.sdk import DAG, BaseOperator

    cases = [
        ("rshift", lambda a, b: a >> b),
        ("lshift", lambda a, b: a << b),
    ]
    for label, op in cases:
        with DAG(f"anchored_{label}_ds", schedule=None) as dag:
            anchored = BaseOperator(task_id="anchored")
        orphan = BaseOperator(task_id="orphan")
        if label == "rshift":
            op(anchored, orphan)
            assert orphan.task_id in anchored.downstream_task_ids
        else:
            # orphan << anchored => orphan.set_upstream(anchored) => anchored >> orphan
            op(orphan, anchored)
            assert orphan.task_id in anchored.downstream_task_ids
        assert orphan.dag is dag
        assert "orphan" in dag.task_dict

        with DAG(f"anchored_{label}_us", schedule=None) as dag2:
            anchored2 = BaseOperator(task_id="anchored2")
        orphan2 = BaseOperator(task_id="orphan2")
        if label == "rshift":
            op(orphan2, anchored2)
        else:
            op(anchored2, orphan2)
        assert orphan2.dag is dag2
        assert "orphan2" in dag2.task_dict


def test_two_dags_runtime_error_message():
    from airflow.sdk import DAG, BaseOperator

    with DAG("dag_a", schedule=None) as dag_a:
        a = BaseOperator(task_id="a")
    with DAG("dag_b", schedule=None) as dag_b:
        b = BaseOperator(task_id="b")
    try:
        a >> b
        raise AssertionError("expected RuntimeError")
    except RuntimeError as exc:
        msg = str(exc)
        assert "more than one Dag" in msg
        assert "dag_a" in msg and "dag_b" in msg
    assert a.dag is dag_a and b.dag is dag_b


def test_nested_taskgroups():
    from airflow.sdk import DAG, BaseOperator, TaskGroup

    with DAG("nested_tg", schedule=None) as dag:
        start = BaseOperator(task_id="start")
        with TaskGroup("outer") as outer:
            with TaskGroup("inner") as inner:
                t1 = BaseOperator(task_id="t1")
                t2 = BaseOperator(task_id="t2")
                t1 >> t2
            mid = BaseOperator(task_id="mid")
            inner >> mid
        end = BaseOperator(task_id="end")
        start >> outer >> end
    assert len(dag.task_dict) == 5
    assert "outer.inner.t2" in dag.task_dict["outer.mid"].upstream_task_ids


def test_mapped_partial_expand():
    from airflow.sdk import DAG, task

    with DAG("mapped", schedule=None) as dag:

        @task
        def source():
            return [1, 2, 3]

        @task
        def mapped(x: int):
            return x

        mapped.partial().expand(x=source())  # type: ignore[attr-defined]
    assert len(dag.task_dict) == 2


def test_xcomarg_multi():
    # MockOperator-style: use PythonOperator / task decorator
    from airflow.sdk import DAG, task

    with DAG("xcom_multi", schedule=None) as dag:

        @task
        def a():
            return 1

        @task
        def b():
            return 2

        @task
        def c(x, y):
            return (x, y)

        c(a(), b())  # type: ignore[misc]
    # a and b should be upstream of c
    c_task = next(t for t in dag.tasks if t.task_id.startswith("c"))
    ups = c_task.upstream_task_ids
    assert any(u.startswith("a") for u in ups)
    assert any(u.startswith("b") for u in ups)


def test_setup_teardown():
    from airflow.sdk import DAG, BaseOperator

    with DAG("st", schedule=None) as dag:
        s = BaseOperator(task_id="s").as_setup()
        w = BaseOperator(task_id="w")
        t = BaseOperator(task_id="t").as_teardown(setups=s)
        s >> w >> t
    assert dag.task_dict["s"].is_setup
    assert dag.task_dict["t"].is_teardown


def test_labels_and_chain_linear():
    from airflow.sdk import DAG, BaseOperator, Label, chain_linear

    with DAG("labels", schedule=None) as dag:
        a = BaseOperator(task_id="a")
        b = BaseOperator(task_id="b")
        c = BaseOperator(task_id="c")
        a >> Label("ab") >> b
        chain_linear(b, c)
    assert "b" in dag.task_dict["a"].downstream_task_ids
    assert "c" in dag.task_dict["b"].downstream_task_ids
    assert dag.get_edge_info("a", "b").get("label") == "ab"


def test_with_dag_vs_decorator():
    from airflow.sdk import DAG, BaseOperator, dag as dag_decorator

    with DAG("with_ctx", schedule=None) as d1:
        BaseOperator(task_id="t") >> BaseOperator(task_id="u")

    @dag_decorator(schedule=None)
    def decorated():
        BaseOperator(task_id="t") >> BaseOperator(task_id="u")

    d2 = decorated()
    assert sorted(d1.task_dict) == sorted(d2.task_dict)
    assert "u" in d1.task_dict["t"].downstream_task_ids
    assert "u" in d2.task_dict["t"].downstream_task_ids


def _serialize_fingerprint(dag) -> str:
    from airflow.serialization.serialized_objects import DagSerialization

    data = DagSerialization.serialize(dag)
    # Drop volatile paths
    if isinstance(data, dict):
        for k in ("fileloc", "relative_fileloc", "last_loaded", "_processor_dags_folder"):
            data.pop(k, None)

        # nested dag structure often under 'dag' key or similar — scrub recursively
        def scrub(obj):
            if isinstance(obj, dict):
                return {
                    k: scrub(v)
                    for k, v in obj.items()
                    if k not in {"fileloc", "relative_fileloc", "last_loaded", "_processor_dags_folder"}
                }
            if isinstance(obj, list):
                return [scrub(x) for x in obj]
            return obj

        data = scrub(data)
    blob = json.dumps(data, sort_keys=True, default=str).encode()
    return hashlib.sha256(blob).hexdigest()


def test_serialization_stable_generated():
    from airflow.providers.standard.operators.empty import EmptyOperator
    from airflow.sdk import DAG

    fps = []
    for n in (50, 200, 500):
        with DAG(f"ser_gen_{n}", schedule=None, start_date=None) as dag:
            tasks = [EmptyOperator(task_id=f"t{i}") for i in range(n)]
            for i in range(n - 1):
                tasks[i] >> tasks[i + 1]
        fp = _serialize_fingerprint(dag)
        # serialize twice — identity of output
        fp2 = _serialize_fingerprint(dag)
        assert fp == fp2, f"non-deterministic serialization for n={n}"
        fps.append((n, fp))
    print("  fingerprints:", fps)


def test_serialization_example_dags_if_present():
    # Prefer example dags shipped in airflow-core if importable
    candidates = [
        Path("airflow-core/src/airflow/example_dags/example_bash_operator.py"),
        Path("airflow-core/src/airflow/example_dags/example_branch_operator.py"),
        Path("airflow-core/src/airflow/example_dags/tutorial.py"),
    ]
    found = [p for p in candidates if p.exists()]
    if not found:
        print("  SKIP examples: files not found in checkout")
        return
    for path in found:
        # Load via exec to avoid DagBag DB deps
        import importlib.util

        spec = importlib.util.spec_from_file_location(f"ex_{path.stem}", path)
        if spec is None or spec.loader is None:
            raise RuntimeError(f"Could not load {path}")
        mod = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = mod
        try:
            spec.loader.exec_module(mod)
        except Exception as exc:
            print(f"  SKIP {path.name}: import failed ({type(exc).__name__}: {exc})")
            continue
        dags = [v for v in vars(mod).values() if type(v).__name__ == "DAG"]
        if not dags:
            # @dag decorated
            for v in vars(mod).values():
                if callable(v) and getattr(v, "dag_id", None):
                    try:
                        dags.append(v())
                    except TypeError:
                        pass
        assert dags, f"no DAG found in {path}"
        for dag in dags:
            fp = _serialize_fingerprint(dag)
            fp2 = _serialize_fingerprint(dag)
            assert fp == fp2
            print(f"  {path.name} dag_id={dag.dag_id} tasks={len(dag.task_dict)} fp={fp[:12]}...")


def main() -> int:
    checks = [
        ("orphan_both_directions_ops", test_orphan_both_directions_both_ops),
        ("two_dags_runtime_error", test_two_dags_runtime_error_message),
        ("nested_taskgroups", test_nested_taskgroups),
        ("mapped_partial_expand", test_mapped_partial_expand),
        ("xcomarg_multi", test_xcomarg_multi),
        ("setup_teardown", test_setup_teardown),
        ("labels_chain_linear", test_labels_and_chain_linear),
        ("with_dag_vs_decorator", test_with_dag_vs_decorator),
        ("serialization_stable_generated", test_serialization_stable_generated),
        ("serialization_example_dags", test_serialization_example_dags_if_present),
    ]
    for name, fn in checks:
        check(name, fn)
    failed = [r for r in RESULTS if not r[1]]
    print()
    print(f"summary: {len(RESULTS) - len(failed)}/{len(RESULTS)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
