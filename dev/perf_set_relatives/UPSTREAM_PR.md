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

**Coordination:** prefer collaborating on / reviewing [#79350](https://github.com/apache/airflow/pull/79350) instead of opening a competing PR. That PR uses identity-dedupe + `set` fallback (keeps equal-by-value `deepcopy` wiring). This fork uses pure `is` (stricter). See `REVIEW_FAQ.md`.

**Suggested title:** Speed up dependency wiring by comparing Dags by identity

**Suggested base:** `main`

## PR body (paste into GitHub)

Wiring large Dags was dominated by `DAGNode._set_relatives` inserting `DAG` objects into a `set`, which called `DAG.__hash__` (includes every `task_id`). Each edge was O(N). Compare Dags by identity (as `TaskGroup` already does).

### Numbers (4 vCPU Xeon; Round 2 medians n=10 unless noted)

| Scenario | before | after |
| --- | ---: | ---: |
| chain wire n=10000 | 5.77 s | 0.060 s |
| chain wire n=20000 | 29.09 s (n=3) | 0.123 s |
| DagBag n=10000 | 6.89 s | 1.60 s |
| Airflow 3.4.1 chain n=10000 | 5.64 s | 0.059 s |
| `DAG.__hash__` calls (chain 10k) | 19998 | 0 |

Small Dags (10/50/100 tasks): no regression. Python 3.11–3.13 all benefit; 3.10 unsupported by Task SDK on main.

### Tests

- Regression + `__hash__` guard; edge-case script 10/10; serialization fingerprints identical before/after.
- Task SDK defs/bases/api: **2365 passed** after vs **2361** before (+4 new tests); **same 4** pre-existing env failures.
- After fix, cProfile shows operator construction dominates; wiring is linear.

### Newsfragment

Not added (perf bugfix, no API change).

related: #79350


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
