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

# Independent measurements of the open `_set_relatives` speedup PR

Fork-only notes. Numbers below are for **that PR's actual head**
(`5e1bfae491`), not the identity-only experiment elsewhere in this
folder. Measured against the PR's merge-base on `main`
(`31dde5c3bd`). Do **not** post these notes upstream from this agent;
they are for a human review comment.

## Environment

| Field | Value |
| --- | --- |
| PR head | `5e1bfae491639385201fd6f388d434a2a9567964` |
| Merge-base (`main`) | `31dde5c3bd56ead7de60b4f0bd94a370b77d768c` |
| Release tag | Airflow `3.4.1` / task-sdk `1.4.1` (`d598b0dce4`, tag `task-sdk/1.4.1`) |
| Patch on 3.4.1 | Same `node.py` diff as the PR head (applies cleanly) |
| Python | **3.12.3** (all tables below) |
| Platform | Linux-6.12.120+-x86_64-with-glibc2.39 |
| CPUs / CPU | 4 / Intel(R) Xeon(R) Processor |
| Bench | `dev/perf_set_relatives/bench_pr79350.py` |
| Runs | n=10 timed (after one warm); size ≥ 20000 uses n=3 |
| Metric | wire-only seconds (operator construction excluded), median / min / max |

## 1. Merge-base vs PR head (wiring)

### `DAG.__hash__` calls during a 10000-task chain

| | hash calls | wire_s (instrumented) |
| --- | ---: | ---: |
| merge-base | **19998** | 7.5178 |
| PR head | **0** | 0.0712 |

### Chain (`t[i] >> t[i+1]`)

| n | before median (min–max) | after median (min–max) | speedup |
| ---: | ---: | ---: | ---: |
| 100 | 0.00188 (0.00175–0.02100) | 0.00062 (0.00054–0.00067) | ~3× |
| 2000 | 0.407 (0.253–0.549) | 0.0134 (0.0132–0.0142) | ~30× |
| 10000 | 7.85 (6.91–9.68) | 0.0671 (0.0658–0.0984) | ~117× |
| 20000 | 36.09 (36.03–37.35) | 0.141 (0.127–0.150) | ~256× |

### Fan-out (`root >> mids`)

| n | before median (min–max) | after median (min–max) | speedup |
| ---: | ---: | ---: | ---: |
| 100 | 0.00091 (0.00089–0.00108) | 0.00029 (0.00027–0.00031) | ~3× |
| 2000 | 0.130 (0.127–0.134) | 0.00752 (0.00705–0.00777) | ~17× |
| 10000 | 3.37 (3.24–3.65) | 0.0433 (0.0405–0.0633) | ~78× |
| 20000 | 17.90 (17.64–18.00) | 0.0859 (0.0843–0.0873) | ~208× |

### Fan-in (`mids >> sink`)

| n | before median (min–max) | after median (min–max) | speedup |
| ---: | ---: | ---: | ---: |
| 100 | 0.00097 (0.00090–0.00112) | 0.00029 (0.00027–0.00036) | ~3× |
| 2000 | 0.147 (0.118–0.244) | 0.00734 (0.00723–0.00806) | ~20× |
| 10000 | 3.38 (3.21–3.89) | 0.0424 (0.0415–0.0546) | ~80× |
| 20000 | 18.16 (17.78–18.37) | 0.0842 (0.0819–0.0914) | ~216× |

### `chain(*tasks)`

| n | before median (min–max) | after median (min–max) | speedup |
| ---: | ---: | ---: | ---: |
| 100 | 0.00186 (0.00170–0.00205) | 0.00063 (0.00060–0.00072) | ~3× |
| 2000 | 0.269 (0.253–0.375) | 0.0135 (0.0130–0.0139) | ~20× |
| 10000 | 6.95 (6.56–7.29) | 0.0674 (0.0614–0.0937) | ~103× |
| 20000 | 35.87 (35.46–36.09) | 0.140 (0.133–0.214) | ~256× |

### Labels (`t[i] >> Label(...) >> t[i+1]`)

| n | before median (min–max) | after median (min–max) | speedup |
| ---: | ---: | ---: | ---: |
| 100 | 0.00373 (0.00360–0.00542) | 0.00194 (0.00185–0.00471) | ~2× |
| 2000 | 0.423 (0.400–0.717) | 0.0392 (0.0383–0.208) | ~11× |
| 10000 | 10.60 (10.31–10.84) | 0.222 (0.192–0.376) | ~48× |
| 20000 | 57.28 (55.91–60.20) | 0.401 (0.401–0.537) | ~143× |

### Dag file import / DagBag (n=10000 generated chain)

Full module exec / `DagBag(dag_folder=..., collect_dags=True)` — includes
operator construction + wiring.

| path | before median (min–max) | after median (min–max) |
| --- | ---: | ---: |
| dagfile import | 8.47 (8.07–9.93) | 1.53 (1.22–1.90) |
| DagBag | 8.08 (7.82–9.28) | 1.44 (1.22–2.42) |

## 2. Airflow 3.4.1 / task-sdk 1.4.1 + the same `node.py` diff

Same machine / Python 3.12.3. Before = clean tag; after = PR's `node.py`
diff applied (tests hunk not required for the microbench).

### Hash calls (chain n=10000)

| | hash calls | wire_s |
| --- | ---: | ---: |
| 3.4.1 clean | 19998 | 7.6149 |
| 3.4.1 + diff | 0 | 0.0653 |

### Medians (before → after)

| scenario | n=100 | n=2000 | n=10000 | n=20000 |
| --- | ---: | ---: | ---: | ---: |
| chain | 0.00211 → 0.00062 | 0.326 → 0.0167 | 6.83 → 0.0718 | 36.14 → 0.242 |
| fan_out | 0.00091 → 0.00030 | 0.128 → 0.00691 | 3.23 → 0.0403 | 17.89 → 0.0809 |
| fan_in | 0.00089 → 0.00030 | 0.128 → 0.00694 | 3.25 → 0.0386 | 20.15 → 0.0755 |
| `chain()` | 0.00179 → 0.00061 | 0.257 → 0.0133 | 7.07 → 0.0661 | 38.49 → 0.184 |
| Labels | 0.00370 → 0.00195 | 0.404 → 0.0383 | 10.74 → 0.208 | 62.88 → 0.444 |

### Dagfile / DagBag n=10000 on 3.4.1

| path | before median | after median |
| --- | ---: | ---: |
| dagfile | 8.32 | 1.54 |
| DagBag | 8.70 | 1.76 |

Backport relevance: the hotspot and the fix are entirely in Task SDK
`node.py`; the same patch applies and yields the same order-of-magnitude
win on the 3.4.1 / task-sdk 1.4.1 release tag.

## 3. Correctness on the PR head

### Task SDK `definitions` + `bases` + `api`

| tree | result |
| --- | --- |
| merge-base | **2296 passed**, **4 failed**, 1 warning |
| PR head | **2300 passed**, **4 failed**, 1 warning |

The same four env failures on both trees
(`test_uri_with_password`, `test_get_python_source_strips_decorator_and_comment`,
`test_aget_hook`, `test_get_connection_aws_auth_manager`). The +4 passes on
the head are the PR's new tests (including the parametrized “does not
hash the Dag” case).

### Edge cases (`edge_cases.py`)

**10/10 passed** on the PR head (orphans both directions, two-Dag
`RuntimeError`, nested TaskGroups, mapped expand, XComArg, setup/teardown,
Labels, decorator vs context manager, serialization of generated Dags,
example Dag load).

### Equal-but-distinct Dags (`deepcopy`)

On the PR head: `a >> deepcopy(dag).get_task("b")` **succeeds** (identity
dedupe finds two objects → falls back to `set` / `__eq__`). That matches
the PR's design and its unit test.

### Serialization fingerprints

Generated chain Dags n=50/200/500: **byte-identical** SHA-256 of
`DagSerialization.serialize(...)` on merge-base vs PR head.

Example Dags (`tutorial`, `example_complex`, `example_branch_labels`):
identical after normalizing absolute `fileloc` / worktree paths (raw
fingerprints differ only because the two worktrees live under different
`/tmp/...` prefixes). `example_dag_decorator` is **non-deterministic even
on the same commit** (two consecutive loads on the PR head produce
different fingerprints after path normalization) — not introduced by the
PR.

### `__hash__` count (chain n=10000)

Already listed above: **19998 → 0**.

## 4. Cosmos warm DagBag (Airflow 3.4.1 ± the diff)

Feasible on this VM after installing `astronomer-cosmos==1.16.1` and
`dbt-duckdb==1.12.0` into the 3.4.1 task-sdk Python 3.12 venv, using the
synthetic project generator from
[aoelvp94/cosmos-parse-cache-bench](https://github.com/aoelvp94/cosmos-parse-cache-bench)
(`scripts/gen_project.py`). `LoadMode.DBT_LS`, duckdb profile, no Astro
CLI. Each size: one cold parse (fills Cosmos dbt-ls cache) then **n=3
warm** `DagBag` parses. Required
`AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT=600` for the 5000-model project
(default 30s timed out even with the patch on cold parse).

Cosmos renders **2 Airflow tasks per dbt model** here (model + tests) →
1000 models ≈ 2000 tasks, 5000 models ≈ 10000 tasks.

| models (tasks) | before warm median (min–max) | after warm median (min–max) | cold before → after |
| ---: | ---: | ---: | ---: |
| 1000 (2000) | 3.79 (3.30–4.71) | 3.33 (2.93–3.90) | 13.9 → 15.3 |
| 5000 (10000) | **28.77** (28.54–28.83) | **15.38** (15.28–16.64) | 137 → 120 |

Warm parse at 5000 models is about **1.9×** faster with the patch. At
1000 models the win is small (~12%): Cosmos warm time is dominated by
operator construction / graph materialization, not the O(E·N) hash path.
Cold times are noisy (dbt ls + cache fill) and not the focus.

## 5. Surprises / notes for reviewers

1. **Fan-out and fan-in are symmetric** after the fix (both ~0.04 s at
   10k); before, both were ~3.4 s — the set-of-Dags hash hit both
   directions equally.
2. **Labels** pay roughly 1.5× chain cost before (extra `_set_relatives`
   via `EdgeModifier`) — 57 s median at 20k before → 0.40 s after.
3. **DagBag ≈ dagfile import** at this scale: most of the 8 s → 1.5 s
   win is the wiring portion; construction of 10k `EmptyOperator`s is the
   residual ~1.5 s.
4. PR author's fan-out+fan-in table (2k / 8k, n=3) is in the same ballpark
   as these fan-out / fan-in cells; these runs add chain / `chain()` /
   Labels / 10k–20k / DagBag / 3.4.1 / Cosmos.
5. Example-decorator serialization fingerprint is flaky across loads;
   do not use it as a before/after signal.

## 6. Suggested supportive comment (for a human to post)

> Thanks for this — independently measured your PR head
> (`5e1bfae491`) against its merge-base on the same machine
> (Python 3.12.3, 4× Xeon). Confirming the win with a few extra shapes:
>
> **Wire-only medians (n=10; 20k is n=3):**
>
> | shape @ 10k tasks | main | this PR |
> | --- | ---: | ---: |
> | chain | 7.85 s | 0.067 s |
> | fan-out | 3.37 s | 0.043 s |
> | fan-in | 3.38 s | 0.042 s |
> | `chain()` | 6.95 s | 0.067 s |
> | Labels | 10.6 s | 0.222 s |
>
> At 20k tasks, chain is 36.1 s → 0.141 s. `DAG.__hash__` calls during a
> 10k chain: **19998 → 0**. DagBag on a generated 10k-task file:
> **8.08 s → 1.44 s** median.
>
> Same `node.py` diff on Airflow **3.4.1 / task-sdk 1.4.1**: chain 10k
> **6.83 s → 0.072 s**; DagBag **8.70 s → 1.76 s**. Looks like a clean
> backport candidate for the Task SDK line.
>
> Correctness on your head: task-sdk `definitions`+`bases`+`api` is
> 2300 passed / 4 failed vs 2296 / 4 on the merge-base (same 4 env
> failures; +4 from your new tests). Generated-Dag serialization
> fingerprints match. `deepcopy` equal-but-distinct Dags still wire via
> your set fallback — nice.
>
> Bonus: Cosmos `DbtDag` warm DagBag parse on 3.4.1 with a synthetic
> dbt-duckdb project (astronomer-cosmos 1.16.1) — 5000 models / ~10k
> tasks: **28.8 s → 15.4 s** warm median (n=3). At 1000 models the warm
> win is small (~3.8 → 3.3 s); other Cosmos costs dominate there.
>
> Supportive of landing this. Happy to help with backport labeling if
> useful.

---

Raw logs: `/tmp/round3_out/` on the measurement VM
(`before_main_py312.txt`, `after_main_py312.txt`, `before_341.txt`,
`after_341.txt`, `cosmos_n*_*.txt`, `tests/`).
