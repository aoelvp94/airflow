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

Measurement notes and scripts for Task SDK Dag dependency-wiring cost.

| File | Purpose |
| --- | --- |
| `PR79350_RESULTS.md` | Independent timings for the open upstream speedup PR (merge-base, release tag, Cosmos) |
| `RESULTS.md` | Timings for a local identity-check experiment on `_set_relatives` |
| `bench_pr79350.py` | Before/after microbench used for the open upstream PR measurements |
| `bench_set_relatives.py` | General wiring microbench (chain, fan shapes, Labels, Dag file import) |
| `edge_cases.py` | Scripted semantic and serialization checks |

```shell
uv run --project task-sdk python dev/perf_set_relatives/bench_set_relatives.py --label after
uv run --project task-sdk python dev/perf_set_relatives/bench_pr79350.py --label after --runs 10
uv run --project task-sdk python dev/perf_set_relatives/edge_cases.py
```
