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
| `bench_set_relatives.py` | Standalone microbench (run with `uv run --project task-sdk`) |
| `RESULTS.md` | Measured before/after tables on `main` |
| `UPSTREAM_ISSUE.md` | Draft GitHub issue body (do not auto-post) |
| `UPSTREAM_PR.md` | Draft PR title/body (do not auto-open against apache/airflow) |

```shell
uv run --project task-sdk python dev/perf_set_relatives/bench_set_relatives.py \
  --sizes 500,2000,5000,10000 --label after
```
