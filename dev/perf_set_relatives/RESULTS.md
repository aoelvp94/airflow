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
