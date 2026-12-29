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

- [`DAGNode._set_relatives` wiring cost on Airflow `main`](#dagnode_set_relatives-wiring-cost-on-airflow-main)
  - [Environment](#environment)
  - [Root cause (confirmed on this commit)](#root-cause-confirmed-on-this-commit)
  - [Wiring-only microbench (mean seconds)](#wiring-only-microbench-mean-seconds)
  - [Dag file import (module exec = construct + wire)](#dag-file-import-module-exec--construct--wire)
  - [Other Task SDK paths audited](#other-task-sdk-paths-audited)
  - [Fix](#fix)
  - [Round 2](#round-2)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# `DAGNode._set_relatives` wiring cost on Airflow `main`

Fork-only measurement notes. Do not treat this folder as upstream-ready
documentation; it exists to support a contribution draft.

## Environment

| Field | Value |
| --- | --- |
| Git commit | `a45e43ba8be5ae5313afc80256e20b42b66ae069` (`upstream/main`) |
| Task SDK | `apache-airflow-task-sdk` 1.5.0 (workspace) |
| Airflow meta | `apache-airflow` 3.5.0 (workspace) |
| Python | 3.12.3 |
| Platform | Linux-6.12.120+-x86_64-with-glibc2.39 |
| CPUs | 4 |
| CPU model | Intel(R) Xeon(R) Processor |
| Runs per cell | n=3 (mean of three timed repetitions after one warm run) |
| Bench command | `uv run --project task-sdk python dev/perf_set_relatives/bench_set_relatives.py` |

## Root cause (confirmed on this commit)

`DAGNode._set_relatives` built `dags: set[DAG] = {task.dag for ...}`.

Inserting a `DAG` into a `set` calls `DAG.__hash__`, which hashes
`_DAG_HASH_ATTRS` including the `task_ids` property
(`list(self.task_dict)`). That makes each edge O(N) in the number of
tasks already on the Dag, so wiring E edges is O(E·N).

cProfile on a 3000-task chain (before the fix) showed
`DAG.__hash__` and `DAG.task_ids` dominating `_set_relatives`.

Instrumenting `DAG.__hash__` during chain wiring:

| n (tasks) | hash calls before | wire_s before | hash calls after | wire_s after |
| ---: | ---: | ---: | ---: | ---: |
| 500 | 998 | 0.0203 | 0 | 0.0028 |
| 2000 | 3998 | 0.2487 | 0 | 0.0095 |
| 5000 | 9998 | 1.4662 | 0 | 0.0254 |
| 10000 | 19998 | 4.6416 | 0 | 0.0342 |

Hash call count before ≈ `2 * (n - 1)` (self + other task per edge).

## Wiring-only microbench (mean seconds)

Construction of operators is excluded; only the dependency-wiring window
is timed.

### `chain_rshift` (`a >> b` loop)

| n | edges | before mean_s | after mean_s |
| ---: | ---: | ---: | ---: |
| 500 | 499 | 0.0122 | 0.0015 |
| 2000 | 1999 | 0.1552 | 0.0084 |
| 5000 | 4999 | 1.1769 | 0.0306 |
| 10000 | 9999 | 4.8486 | 0.0465 |

### `fan_out` (root >> mids >> sink)

| n | edges | before mean_s | after mean_s |
| ---: | ---: | ---: | ---: |
| 500 | 996 | 0.0187 | 0.0025 |
| 2000 | 3996 | 0.1674 | 0.0089 |
| 5000 | 9996 | 1.0227 | 0.0357 |
| 10000 | 19996 | 6.1980 | 0.0788 |

### `chain()` helper

| n | edges | before mean_s | after mean_s |
| ---: | ---: | ---: | ---: |
| 500 | 499 | 0.0196 | 0.0026 |
| 2000 | 1999 | 0.2507 | 0.0102 |
| 5000 | 4999 | 1.4640 | 0.0296 |
| 10000 | 9999 | 5.5119 | 0.0589 |

### `cross_downstream` (width ≈ √n each side)

| tasks | edges | before mean_s | after mean_s |
| ---: | ---: | ---: | ---: |
| 44 | 484 | 0.0036 | 0.0011 |
| 88 | 1936 | 0.0151 | 0.0042 |
| 140 | 4900 | 0.0434 | 0.0106 |
| 200 | 10000 | 0.1032 | 0.0223 |

### `taskgroup_rshift` (`start >> tg >> end` only; internal chain outside timer)

| n | edges timed | before mean_s | after mean_s |
| ---: | ---: | ---: | ---: |
| 500 | 2 | 0.0008 | 0.0009 |
| 2000 | 2 | 0.0040 | 0.0033 |
| 5000 | 2 | 0.0098 | 0.0077 |
| 10000 | 2 | 0.0154 | 0.0188 |

(Two edges; difference is within noise.)

### `label_edges` (`a >> Label(...) >> b`)

| n | edges | before mean_s | after mean_s |
| ---: | ---: | ---: | ---: |
| 500 | 499 | 0.0344 | 0.0086 |
| 2000 | 1999 | 0.3935 | 0.0320 |
| 5000 | 4999 | 2.1506 | 0.0840 |

### `dynamic_mapping` (`mapped.expand(...)`)

Parse-time edge count stays 1 (mapping expands at runtime). Means stayed
≈ 0.0007–0.0010 s before and after; not an O(E·N) path at parse time.

## Dag file import (module exec = construct + wire)

| n | before mean_s | after mean_s |
| ---: | ---: | ---: |
| 500 | 0.0616 | 0.0579 |
| 2000 | 0.4202 | 0.2719 |
| 5000 | 1.5831 | 0.5814 |
| 10000 | 6.9690 | 1.3557 |

Any component that executes the Dag Python file (Dag processor /
DagBag-style parse, and workers that re-import the file at task start)
pays this cost. Serialization itself does not call `DAG.__hash__`; after
the fix, `DagSerialization.serialize(dag)` for n=10000 averaged
**1.6893 s** (build mean **1.5297 s**) over n=3 — serialization time is
orthogonal to this bug.

## Other Task SDK paths audited

| Path | Hashes `DAG` per edge? | Notes |
| --- | --- | --- |
| `DAGNode._set_relatives` | **yes (before)** | Fixed: identity (`is`) walk |
| `TaskGroup.update_relative` / add | no | Already uses `self.dag is not task.dag` |
| `TaskGroup._set_relatives` | via task `set_*` | Benefits from the same fix |
| `MappedOperator` / `XComArg` deps | via `set_upstream`/`set_downstream` | Benefits |
| Edge modifiers / `Label` | via `set_downstream` | Benefits (see `label_edges`) |
| setup / teardown | via same relative setters | Benefits |
| `dag.task_dict[...]` | no | String-keyed dict |
| `DagContext.autoregistered_dags` | hashes once at register | Not per-edge |

## Fix

Replace the `set[DAG]` construction with an identity scan that keeps the
same `RuntimeError` / `ValueError` semantics and the "attach orphan task
to the other task's Dag" behaviour.

## Round 2

Additional validation requested before taking this upstream. Same machine
unless noted (4 vCPU Intel Xeon, Linux 6.12.120+).

### Environment notes

| Item | Value |
| --- | --- |
| Before baseline | worktree at `a45e43ba8b` (upstream/main tip used in Round 1) |
| After / fix branch | `cursor/fix-set-relatives-dag-hash-5b6d` @ `8e300914a7` + uncommitted Round 2 docs |
| Task SDK (main) | requires-python `>=3.11,!=3.15.*` — **Python 3.10 cannot resolve on main** |
| Release tag | Airflow `3.4.1` (`d598b0dce4`), task-sdk **1.4.1** |
| Round 2 bench | `bench_round2.py`, n_runs=10 (sizes ≤10000) / n_runs=3 (size 20000 before) |

### 1. Correctness — full / broad suites

#### Task SDK `definitions` + `bases` + `api` (same command both sides)

Command: `uv run --project task-sdk pytest task-sdk/tests/task_sdk/definitions task-sdk/tests/task_sdk/bases task-sdk/tests/task_sdk/api -q --tb=line`

| Side | Result |
| --- | --- |
| Before (`a45e43ba8b`) | **2361 passed**, **4 failed**, 1 warning |
| After (fix branch) | **2365 passed**, **4 failed**, 1 warning |

The +4 passed tests are the new `test_node.py` cases. The **same 4 failures** appear on both sides (pre-existing env / missing optional providers in this VM):

- `definitions/test_asset.py::test_uri_with_password`
- `bases/test_decorator.py::…::test_get_python_source_strips_decorator_and_comment` (needs `kubernetes` task decorator)
- `bases/test_hook.py::…::test_aget_hook` (Unknown hook type `http`)
- `bases/test_hook.py::…::test_get_connection_aws_auth_manager` (missing `amazon` provider)

Full `task-sdk/tests` collection hits **2 errors** on both trees without `kubernetes` installed (`serde/test_serde.py`, `serde/test_serializers.py`: `ModuleNotFoundError: kubernetes`). Not caused by this change.

#### Airflow-core serialization / DagBag / models

- `uv sync --project airflow-core` with default extras **failed** on this VM: building `gssapi` needs `krb5-config` (not installed). So the packaged `airflow-core` pytest suite could not be run here.
- DagBag **was** importable from the task-sdk environment and timed (below).
- Serialization fingerprints compared before/after for generated Dags (byte-identical SHA-256 after scrubbing `fileloc` / `last_loaded`).

### 2. Edge cases

Script: `dev/perf_set_relatives/edge_cases.py` → **10/10 passed** on the fix branch.

| Case | Result |
| --- | --- |
| Orphan ↔ anchored, `>>` and `<<`, both directions | PASS |
| Two different Dags → `RuntimeError` containing `more than one Dag` | PASS |
| Nested TaskGroups | PASS |
| MappedOperator `partial`/`expand` | PASS |
| XComArg / TaskFlow multi-upstream | PASS |
| `as_setup` / `as_teardown` | PASS |
| Labels + `chain_linear` | PASS |
| `with DAG()` vs `@dag` | PASS |
| Generated Dag serialize twice stable (n=50/200/500) | PASS; fingerprints match before worktree byte-for-byte |
| Example Dags serialize stable | PASS: `tutorial`, `example_complex`, `example_branch_labels`, `example_dag_decorator` |

Generated fingerprint equality before vs after (scrubbed JSON SHA-256):

| n | fingerprint (both sides) |
| ---: | --- |
| 50 | `b3bb8ad84e8426b7…` |
| 200 | `f40152db5ffeeda6…` |
| 500 | `210229c4b396f1b5…` |

**Semantic note (equal-but-distinct Dags):** pure identity rejects `copy.deepcopy(dag)` wiring even when `dag == other`. Open upstream PR [#79350](https://github.com/apache/airflow/pull/79350) preserves that case via identity-dedupe then `set` fallback. See `REVIEW_FAQ.md`.

### 3. Statistics (n=10; median / min / max / stdev)

#### Chain `>>` wire-only — AFTER (Python 3.12.3, n_runs=10)

| size | median | mean | min | max | stdev |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 0.00006 | 0.00007 | 0.00006 | 0.00008 | 0.00001 |
| 50 | 0.00029 | 0.00029 | 0.00026 | 0.00030 | 0.00001 |
| 100 | 0.00058 | 0.00162 | 0.00055 | 0.01089 | 0.00326 |
| 500 | 0.00305 | 0.00648 | 0.00276 | 0.01328 | 0.00472 |
| 2000 | 0.01160 | 0.01349 | 0.01004 | 0.01953 | 0.00375 |
| 5000 | 0.03026 | 0.03258 | 0.02939 | 0.03990 | 0.00438 |
| 10000 | 0.05991 | 0.06449 | 0.05500 | 0.09851 | 0.01276 |
| 20000 | 0.12346 | 0.12812 | 0.11774 | 0.16797 | 0.01514 |

#### Chain `>>` wire-only — BEFORE (Python 3.13.18 worktree, n_runs=10; 20000 with n_runs=3)

| size | median | mean | min | max | stdev |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 0.00012 | 0.00020 | 0.00011 | 0.00087 | 0.00024 |
| 50 | 0.00070 | 0.00178 | 0.00067 | 0.01081 | 0.00318 |
| 100 | 0.00184 | 0.00466 | 0.00161 | 0.01315 | 0.00414 |
| 500 | 0.01784 | 0.02109 | 0.01647 | 0.02813 | 0.00517 |
| 2000 | 0.26602 | 0.27462 | 0.20110 | 0.38791 | 0.07234 |
| 5000 | 1.35114 | 1.42544 | 1.15769 | 1.88983 | 0.20361 |
| 10000 | 5.77369 | 5.75742 | 5.39412 | 6.05458 | 0.20276 |
| 20000 | 29.09369 | 29.46520 | 28.74410 | 30.55781 | 0.96223 |

Small Dags (10/50/100): **no regression** — after is same order or faster. Large Dags: ~100× at 10k, ~235× at 20k (median).

#### Fan-out wire-only (selected)

| size | before median (py3.13) | after median (py3.12) |
| ---: | ---: | ---: |
| 100 | 0.00155 | 0.00050 |
| 500 | 0.01793 | 0.00295 |
| 10000 | 5.78313 | 0.08007 |
| 20000 | 28.69468 (n=3) | 0.16606 |

#### Dagfile import (selected)

| size | before median | after median |
| ---: | ---: | ---: |
| 100 | 0.01788 | 0.01285 |
| 500 | 0.06538 | 0.05977 |
| 10000 | 6.70601 | 1.35515 |
| 20000 | 31.01352 (n=3) | 3.21936 |

### 4. Python versions (AFTER fix, n_runs=5, chain median)

| Python | 100 | 500 | 2000 | 10000 |
| --- | ---: | ---: | ---: | ---: |
| 3.10 | **N/A** — Task SDK / workspace requires `>=3.11` (`uv` resolver refuses) | | | |
| 3.11.18 | 0.00081 | 0.00389 | 0.01610 | 0.08242 |
| 3.12.3 | 0.00057 | 0.00280 | 0.01243 | 0.06288 |
| 3.13.18 | 0.00057 | 0.00291 | 0.01203 | 0.06134 |

### 5. Released Airflow 3.4.1 / Task SDK 1.4.1

Same identity patch applied in worktree `/tmp/airflow-3.4.1` (not pushed). Python 3.13.18, n_runs=5.

| scenario / size | before median | after median |
| --- | ---: | ---: |
| chain 10000 | 5.64445 | 0.05932 |
| fan-out 10000 | 5.44059 | 0.07162 |
| dagfile 10000 | 7.24475 | 1.34021 |

**Cosmos 5000-model warm DagBag:** not run — `cosmos` is not installed in this VM (`importlib.util.find_spec("cosmos") is None`), and building a synthetic dbt-duckdb project was not requested as a hard dependency for this round. Round 1 already cited external Cosmos numbers; release-tag microbench above covers the SDK hotspot itself.

### 6. End-to-end DagBag / reserialize

#### `DagBag` (processor code path) — n=10000 generated file

| side | n_runs | median | mean | min | max |
| --- | ---: | ---: | ---: | ---: | ---: |
| Before | 3 | 6.8910 | 6.8436 | 6.7437 | 6.8961 |
| After | 5 | 1.5961 | 1.6224 | 1.4304 | 1.8139 |

#### `airflow dags reserialize`

**Could not run:** CLI requires a migrated metadata DB (`Database migration required. Please run airflow db migrate` using Airflow 3.5.0). No Docker/breeze DB was available for that step on this VM.

### 7. History and overlap

#### Why `set[DAG]` / `task_ids` in hash

- The `set[DAG]` check dates to Task SDK porting of definition code ([#43076](https://github.com/apache/airflow/pull/43076), `d8c7d28411`) and earlier BaseOperator relative logic (string still present through Dynamic Task Mapping [#19965](https://github.com/apache/airflow/pull/19965)).
- `DAG.__hash__` / equality via `_comps` including `task_ids` is long-standing (present when models were split out in [AIRFLOW-4259 / #5056](https://github.com/apache/airflow/pull/5056), `6970b23396`; later streamlined in [#13449](https://github.com/apache/airflow/pull/13449)). Ported to Task SDK as `_DAG_HASH_ATTRS` in [#47451](https://github.com/apache/airflow/pull/47451).
- Intent of hashing `task_ids`: value-equality of Dag objects (tests assert `hash(dag_eq) == hash(dag)` when comps match, including tasks). Used by `DagContext.autoregistered_dags: set[tuple[DAG, ModuleType]]` (once at register), and by any code putting Dag objects in sets/dicts by value. Hot path misuse was `_set_relatives` only.

#### Existing upstream work

- **Open PR [#79350](https://github.com/apache/airflow/pull/79350)** — *Speed up setting task dependencies on wide Dags* (opened 2026-12-18). Same root cause. Approach: dedupe by `id()` first, fall back to `set` only when multiple identities appear (preserves equal-by-value / `deepcopy` wiring). Fan-out medians claimed: 2000 tasks 55.8→1.9 ms; 8000 950→10.6 ms.
- Older issues mentioning `_set_relatives` ([#7995](https://github.com/apache/airflow/issues/7995), [#27859](https://github.com/apache/airflow/issues/27859)) are unrelated bugs, not this performance issue.
- No other open issue found that states the O(E·N) / `DAG.__hash__` diagnosis.

### Remaining costs after the fix (cProfile, full build)

At n=10000 / 20000 on the fix branch, wiring is no longer dominant. Top cumulative cost is **operator construction** (`apply_defaults` / `BaseOperator.__init__` / `__setattr__`). Wire-only `_set_relatives` is ~0.19 s of a ~4.8 s full build at 10k (~4%).
