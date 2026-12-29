<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Draft: upstream GitHub issue (do not post from this agent)](#draft-upstream-github-issue-do-not-post-from-this-agent)
  - [Body](#body)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->
 TODO: This license is not consistent with the license used in the project.
       Delete the inconsistent license and above line and rerun pre-commit to insert a good license.
 TODO: This license is not consistent with the license used in the project.
       Delete the inconsistent license and above line and rerun pre-commit to insert a good license.
 TODO: This license is not consistent with the license used in the project.
       Delete the inconsistent license and above line and rerun pre-commit to insert a good license.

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

# Draft: upstream GitHub issue (do not post from this agent)

**Status:** draft only — do **not** open on `apache/airflow` until a human posts it.

**Before posting:** open PR [#79350](https://github.com/apache/airflow/pull/79350) already fixes this hotspot. Prefer adding Round 2 measurements there over a duplicate issue.

**Suggested title:** Task dependency wiring is O(E·N) because `DAG.__hash__` includes all `task_ids`

## Body

### Apache Airflow version

- `main` @ `a45e43ba8be5ae5313afc80256e20b42b66ae069`
- Also **Airflow 3.4.1 / task-sdk 1.4.1**

### What happened

Wiring dependencies on a large Dag gets dramatically slower as the Dag grows. Each edge goes through `DAGNode._set_relatives`, which built `set[DAG]`, calling `DAG.__hash__` (includes all `task_ids`). Each edge is O(N); E edges are O(E·N).

Affects DagBag / Dag processor parse and workers that re-import the Dag file.

### What you think should happen

Same-Dag checks should be O(1) per edge (identity), as `TaskGroup` already does. #79350 uses identity-dedupe with a `set` fallback for equal-by-value distinct objects.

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

### Measured numbers (4 vCPU Xeon; Round 2 n=10 medians unless noted)

| n (chain wire) | before | after |
| ---: | ---: | ---: |
| 100 | 0.00184 s | 0.00058 s |
| 10000 | 5.77 s | 0.060 s |
| 20000 | 29.09 s (n=3) | 0.123 s |

DagBag n=10000: **6.89 s → 1.60 s** median. 3.4.1 chain 10000: **5.64 s → 0.059 s**. Hash calls n=10000: **19998 → 0**.

### Anything else

- Serialization fingerprints byte-identical before/after for generated Dags.
- Task SDK defs/bases/api: same 4 pre-existing failures before/after.
- Dropping `task_ids` from `__hash__` is not the right primary fix (breaks value equality).
- Labels: `area:task-sdk`, `affected_version:3.4`.

---

Drafted-by: Cursor Agent (Composer) (no human review before posting)
