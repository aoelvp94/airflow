<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Likely review questions (evidence-backed)](#likely-review-questions-evidence-backed)
  - [1. Why does DAG hash include task_ids?](#1-why-does-dag-hash-include-task_ids)
  - [2. Other per-edge or per-task O(N) paths after the fix?](#2-other-per-edge-or-per-task-on-paths-after-the-fix)
  - [3. Prefer a different identity style?](#3-prefer-a-different-identity-style)
  - [4. Where should benches/tests live upstream?](#4-where-should-benchestests-live-upstream)
  - [5. Backport / Task SDK patch eligibility?](#5-backport--task-sdk-patch-eligibility)
  - [6. Risk with subclasses and equal-but-distinct Dags](#6-risk-with-subclasses-and-equal-but-distinct-dags)
  - [Coordination recommendation](#coordination-recommendation)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->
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

# Likely review questions (evidence-backed)

Fork-only notes for Aldo before engaging upstream. Suggested replies are
short and polite; adjust tone as needed. **Do not post from this agent.**

**Critical overlap:** open PR [#79350](https://github.com/apache/airflow/pull/79350)
already targets this hotspot (identity-dedupe + `set` fallback). Prefer
coordinating with that PR over opening a competing one.

---

## 1. Why does DAG hash include task_ids?

### Evidence

- `_DAG_HASH_ATTRS` (formerly `_comps`) includes `dag_id`, `task_ids`,
  `start_date`, `end_date`, `fileloc`, `template_searchpath`, `last_loaded`,
  `schedule`. Same fields drive `__eq__`.
- History: comps with `task_ids` already existed when Dag moved out of
  `models.py` ([#5056](https://github.com/apache/airflow/pull/5056)); Task SDK
  kept them as `_DAG_HASH_ATTRS` ([#47451](https://github.com/apache/airflow/pull/47451)).
- **Who hashes Dags today**
  - `DagContext.autoregistered_dags: set[tuple[DAG, ModuleType]]` — once per
    auto-register (not per edge).
  - Tests: `airflow-core/tests/unit/models/test_dag.py` asserts
    `hash(dag_eq) == hash(dag)` when comps match (including tasks).
  - `mark_tasks` keys by **`dag_id` string**, not by hashing Dag objects.
  - Serialization / scheduler paths inspected do **not** put live SDK `DAG`
    instances into sets per edge.

### Alternative experiments (Round 2)

| Approach | Chain wire median n=10000 | Semantics |
| --- | ---: | --- |
| Status quo `set[DAG]` | ~5.77 s (before) | Value equality |
| Drop `task_ids` from `_DAG_HASH_ATTRS` only (keep `set`) | **0.116 s** (n=5) | **Breaks** value equality: two Dags with same `dag_id` but different tasks → `a == b` and `len({a,b}) == 1` |
| Identity walk in `_set_relatives` (this branch) | **0.060 s** | Same-Dag check by `is`; does not change global `__hash__` |
| [#79350](https://github.com/apache/airflow/pull/79350) identity-dedupe then `set` | (their numbers) | Fast path + preserves equal-by-value multi-object case |

Dropping `task_ids` from the hash is a **broader behavioral change** (eq/hash
contract, autoregister set membership). Related operator/dag tests still
passed in a narrow `-k` selection under that experiment, but the semantic
demo alone is enough to reject it as the primary fix.

**Recommendation:** keep the PR **minimal** (fix `_set_relatives` only).
Mention changing `_DAG_HASH_ATTRS` only as an optional follow-up if someone
wants cheaper hashing elsewhere — not required to fix wiring.

### Suggested reply

> `task_ids` is part of Dag value-equality/`__hash__` for historical
> reasons (Dag comps / tests / autoregister). The bug is that `_set_relatives`
> put Dags in a `set` on every edge. We'd rather stop hashing there than
> change the global hash contract. Dropping `task_ids` from the hash alone
> still left residual cost and made unequal-task Dags compare equal in our
> experiment.

---

## 2. Other per-edge or per-task O(N) paths after the fix?

### Evidence (cProfile after fix)

Full build n=10000 (~4.79 s) / n=20000 (~7.40 s): dominant cost is
`BaseOperator` construction (`apply_defaults`, `__init__`, `__setattr__`),
not relatives. Wire-only `_set_relatives` ≈ **0.19 s / 0.37 s** respectively.

No remaining `DAG.__hash__` / `task_ids` in the wire-only profile. Remaining
wire cost is O(E) (`isinstance`, `get_edge_source` / loop helpers, set
`add` on upstream/downstream ids).

### Suggested reply

> After this change, profiling a 10k/20k chain shows operator construction
> dominating parse time; `_set_relatives` is a small linear slice. We didn't
> find another per-edge `DAG.__hash__` call site.

---

## 3. Prefer a different identity style?

### Evidence

Nearby Task SDK already uses identity:

```python
# taskgroup.py — adding children
if task.dag is not None and self.dag is not task.dag:
    raise ValueError(...)
```

Open [#79350](https://github.com/apache/airflow/pull/79350) uses an
`id(candidate)` dict then optional `set` fallback (to keep equal-by-value).

Our branch uses a single-pass `is` walk (same spirit as TaskGroup; slightly
stricter than #79350).

### Suggested reply

> We mirrored `TaskGroup`'s `is` check. Happy to switch to the
> identity-map + `set` fallback from #79350 if reviewers want equal-by-value
> `deepcopy` Dags to keep working — that's the main behavioral fork.

---

## 4. Where should benches/tests live upstream?

### Evidence

- CI-oriented perf: `airflow-core/tests/integration/performance/` (scheduler /
  executor harness; **not** for Dag authoring microbenches; needs breeze).
- Task SDK tests already avoid wall-clock asserts for topo sort (comment in
  `test_taskgroup.py` pointing at an external gist).
- Conventional guard here: mock/`side_effect` so `DAG.__hash__` must not run
  while wiring (behavior, not timing).

### Recommendation

| Upstream PR | Keep on fork / gist |
| --- | --- |
| Fix in `node.py` | `dev/perf_set_relatives/` benches & RESULTS |
| Regression: multi-Dag error, orphan attach, `__hash__` not called | Round 2 scripts, REVIEW_FAQ |
| Optionally adopt #79350's equal-Dag test if using their fallback | Cosmos end-to-end numbers |

### Suggested reply

> We'll keep timing scripts out of the PR (fork/gist). The PR should ship the
> behavioral regression (including a guard that wiring does not call
> `DAG.__hash__`), consistent with how other Task SDK perf-sensitive tests
> avoid CI wall-clock thresholds.

---

## 5. Backport / Task SDK patch eligibility?

### Evidence

- Bug is present on **Airflow 3.4.1 / task-sdk 1.4.1** (measured: chain 10k
  median 5.64 s → 0.059 s after the same patch).
- Task SDK changes are listed in Airflow release notes; newsfragments for
  significant items go under `airflow-core/newsfragments/`
  (`contributing-docs/18_contribution_workflow.rst`). This is a performance
  bugfix without API change — **no significant newsfragment** by default.
- Useful labels if opening an issue/PR: `area:task-sdk`,
  `affected_version:3.4` (and `main`), `backport-to-v3-4-test` if
  maintainers want it on the 3.4 maintenance line.
- Milestone: whatever the release managers assign for the next 3.4.x /
  task-sdk patch; contributors typically don't set milestones themselves.

### Suggested reply

> The same O(E·N) shows up on 3.4.1 / task-sdk 1.4.1, so a 3.4.x backport
> looks reasonable if maintainers want it. We'd mark `area:task-sdk` and
> `affected_version:3.4`; happy to follow whatever backport process you
> prefer. No significant newsfragment planned unless you ask for one.

---

## 6. Risk with subclasses and equal-but-distinct Dags

### Evidence

| Scenario | Status quo `set` | Pure `is` (this branch) | #79350 fallback |
| --- | --- | --- | --- |
| Normal `with DAG()` / shared object | OK | OK | OK |
| Two different `dag_id`s | `RuntimeError` | `RuntimeError` | `RuntimeError` |
| `copy.deepcopy(dag)` then wire across | Allowed if comps still equal | **`RuntimeError`** | Allowed |
| Subclass of `DAG` | `__eq__` already type-strict (`type(self) is not type(other)`) | Identity still fine for same instance | Same |

User code that subclasses `DAG` and relies on **value** equality between
distinct instances when calling `>>` is exotic; #79350's test
`test_set_dependencies_between_equal_dags` documents that they want to keep
it. Our Round 2 script confirmed pure `is` raises on deepcopy.

### Suggested reply

> For normal Dag authoring (one Dag object, TaskGroup already uses `is`)
> behavior matches today. The only intentional difference vs hashing is
> equal-but-not-identical Dag objects (e.g. `deepcopy`). If that matters,
> we should take #79350's identity-then-`set` fallback instead of pure `is`.

---

## Coordination recommendation

1. **Do not open a competing apache/airflow PR** while [#79350](https://github.com/apache/airflow/pull/79350) is open.
2. Offer Round 2 measurements / REVIEW_FAQ as review commentary **on that PR**
   (human-posted), or align this fork's patch with their fallback and ask to
   collaborate.
3. If #79350 stalls, open a new PR that either adopts their fallback or
   clearly justifies pure `is` (and drops/omits the equal-Dag test).
