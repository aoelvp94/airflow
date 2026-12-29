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

- [Draft: upstream GitHub issue (do not post from this agent)](#draft-upstream-github-issue-do-not-post-from-this-agent)
  - [Body](#body)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Draft: upstream GitHub issue (do not post from this agent)

**Status:** draft only — do **not** open on `apache/airflow` until a human posts it.

**Suggested title:** Task dependency wiring is O(E·N) because `DAG.__hash__` includes all `task_ids`

## Body

### Apache Airflow version

`main` @ `a45e43ba8be5ae5313afc80256e20b42b66ae069` (also observed on Airflow 3.3.2 elsewhere)

### What happened

Wiring dependencies on a large Dag (`a >> b`, `chain()`, `cross_downstream`, TaskGroup edges, Labels, TaskFlow/`XComArg` edges) gets dramatically slower as the Dag grows. Profiling shows each edge goes through `DAGNode._set_relatives`, which builds:

```python
dags: set[DAG] = {task.dag for task in [*self.roots, *task_list] if task.has_dag() and task.dag}
```

Putting a `DAG` into a `set` calls `DAG.__hash__`. That hash includes the `task_ids` property (`list(self.task_dict)`), so each edge is O(N) in the number of tasks already on the Dag. Wiring E edges is O(E·N).

This shows up for large generated Dags (for example astronomer-cosmos / dbt model graphs) during DagBag / Dag processor parse and any worker path that re-imports the Dag file.

### What you think should happen

Same-Dag checks when setting relatives should be O(1) per edge (object identity), matching how `TaskGroup` already compares Dags with `is`.

### How to reproduce

```python
import time
from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator

N = 10000
with DAG("repro", schedule=None, start_date=None) as dag:
    tasks = [EmptyOperator(task_id=f"t{i}") for i in range(N)]
    t0 = time.perf_counter()
    for i in range(N - 1):
        tasks[i] >> tasks[i + 1]
    print("wire_s", time.perf_counter() - t0)
```

On the machine below, mean wire time was **4.85 s** before the identity fix and **0.05 s** after (n=3). Instrumenting `DAG.__hash__` counted **19998** calls during wiring for N=10000 (≈ 2·(N−1)).

Full tables (chain / fan-out / `chain()` / `cross_downstream` / Labels / Dag file import) are in the linked PR / `dev/perf_set_relatives/RESULTS.md` on the contributor fork.

### Operating System / environment used for numbers

- Linux 6.12.120+, 4 vCPU, Intel Xeon
- Python 3.12.3
- Workspace Task SDK 1.5.0 / Airflow 3.5.0 meta on the commit above

### Anything else

- `TaskGroup` already uses identity (`self.dag is not task.dag`) when adding children; only `_set_relatives` used the hashing `set`.
- Serialization does not call `DAG.__hash__` for this; the win is on parse / module exec (Dag processor and workers that re-import the file).
- No newsfragment expected: performance bugfix without user-facing API/behavior change beyond speed.

---

Drafted-by: Cursor Agent (Composer) (no human review before posting)
