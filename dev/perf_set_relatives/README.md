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

- [Fork-only: `_set_relatives` performance notes](#fork-only-_set_relatives-performance-notes)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Fork-only: `_set_relatives` performance notes

Research and contribution drafts for the Task SDK Dag-hashing wiring
bug. **Not** intended to land upstream as-is.

| File | Purpose |
| --- | --- |
| `bench_set_relatives.py` | Round 1 microbench |
| `bench_round2.py` | Round 2 stats (median/min/max/stdev, small+large sizes) |
| `bench_pr79350.py` | Independent before/after benches for the open upstream PR |
| `edge_cases.py` | Scripted semantic + serialization checks |
| `RESULTS.md` | Measured tables (Round 1 + Round 2, identity-only fix) |
| `PR79350_RESULTS.md` | Numbers for the open upstream PR's actual head (+ 3.4.1 / Cosmos) |
| `REVIEW_FAQ.md` | Likely review questions + suggested replies |
| `UPSTREAM_ISSUE.md` / `UPSTREAM_PR.md` | Drafts only — do not auto-post to apache/airflow |

**Overlap:** upstream [#79350](https://github.com/apache/airflow/pull/79350) already targets this fix.
Use `PR79350_RESULTS.md` when commenting on that PR (human posts only).

```shell
uv run --project task-sdk python dev/perf_set_relatives/bench_round2.py --label after --runs 10
uv run --project task-sdk python dev/perf_set_relatives/bench_pr79350.py --label after --runs 10
uv run --project task-sdk python dev/perf_set_relatives/edge_cases.py
```
