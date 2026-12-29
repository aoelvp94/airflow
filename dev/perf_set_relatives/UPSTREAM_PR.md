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

- [Draft: upstream pull request (do not open from this agent)](#draft-upstream-pull-request-do-not-open-from-this-agent)
  - [PR body (paste into GitHub)](#pr-body-paste-into-github)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Draft: upstream pull request (do not open from this agent)

**Status:** draft only — push is on the contributor fork; do **not** open a PR against `apache/airflow` from this agent.

**Suggested title:** Speed up dependency wiring by comparing Dags by identity

**Suggested base:** `main`

## PR body (paste into GitHub)

Wiring large Dags was dominated by `DAGNode._set_relatives` inserting `DAG` objects into a `set`. That called `DAG.__hash__`, which includes every `task_id`, so each `a >> b` was O(N) and E edges were O(E·N). Compare Dags with `is` instead (same pattern as `TaskGroup`), keeping the multi-Dag `RuntimeError` and orphan-task attachment behaviour.

### Why

Large generated Dags (Cosmos-style graphs, long chains, dense fan-outs) spent seconds in dependency wiring during Dag file parse. cProfile on `main` showed `DAG.__hash__` / `task_ids` as the hot path inside `_set_relatives`.

### Numbers (Intel Xeon, 4 vCPU, Python 3.12.3, commit `a45e43ba8b`, n=3)

| Scenario | n / edges | before mean | after mean |
| --- | ---: | ---: | ---: |
| `a >> b` chain wire | 10000 / 9999 | 4.8486 s | 0.0465 s |
| fan-out wire | 10000 / 19996 | 6.1980 s | 0.0788 s |
| `chain()` wire | 10000 / 9999 | 5.5119 s | 0.0589 s |
| Dag file import (construct+wire) | 10000 | 6.9690 s | 1.3557 s |
| `DAG.__hash__` calls during chain wire | 10000 | 19998 | 0 |

### Tests

- Regression: multi-Dag `RuntimeError`, orphan attach both directions, and a guard that `DAG.__hash__` is not called while wiring (including `Label` edges).
- Ran Task SDK suites covering node / mixins / taskgroup / xcom_arg / mappedoperator / setup-teardown / dag / operator dependency helpers: **395 passed** (+ focused operator/node selection **13 passed**).
- `prek run --files` on the changed files: **passed**.

### Newsfragment

Not added. This is a performance fix with unchanged public behaviour (same errors and attach semantics). Per contributing docs, ordinary bug fixes / improvements do not get a significant newsfragment.

related: *(link issue after a human opens it)*

---

#### Was generative AI tooling used to co-author this PR?

- [X] Yes (please specify the tool below)

<!--
Generated-by: Cursor Agent (Composer) following https://github.com/apache/airflow/blob/main/contributing-docs/05_pull_requests.rst#gen-ai-assisted-contributions
-->

---

* Read the **[Pull Request Guidelines](https://github.com/apache/airflow/blob/main/contributing-docs/05_pull_requests.rst#pull-request-guidelines)** for more information. Note: commit author/co-author name and email in commits become permanently public when merged.
* For fundamental code changes, an Airflow Improvement Proposal ([AIP](https://cwiki.apache.org/confluence/display/AIRFLOW/Airflow+Improvement+Proposals)) is needed.
* When adding dependency, check compliance with the [ASF 3rd Party License Policy](https://www.apache.org/legal/resolved.html#category-x).
* For significant user-facing changes create newsfragment: `{pr_number}.significant.rst`, in [airflow-core/newsfragments](https://github.com/apache/airflow/tree/main/airflow-core/newsfragments). You can add this file in a follow-up commit after the PR is created so you know the PR number.

---

Drafted-by: Cursor Agent (Composer) (no human review before posting)
