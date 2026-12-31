 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

.. _howto/operator:iceberg_table_health:

Iceberg Table Health Census
===========================

Use :class:`~airflow.providers.apache.iceberg.operators.health.IcebergTableHealthOperator`
or :meth:`~airflow.providers.apache.iceberg.hooks.iceberg.IcebergHook.namespace_health` to
run a read-only health census across Apache Iceberg tables.

The census inspects table metadata, snapshot summaries, refs, properties, and manifests without
modifying any table. Each inspected table produces a JSON-serializable
:class:`~airflow.providers.apache.iceberg.health.TableHealth` dictionary containing its metrics,
severity (``ok``, ``warning``, or ``critical``), eligibility flag, and human-readable reasons.

Census strategies
-----------------

* ``prefilter`` (default): Reads the current snapshot summary first and uses exact file-count
  and byte-size bounds to settle the small-file rule without reading manifests whenever possible.
  Tables in the ambiguous range fall back to reading manifest files.
* ``manifests``: Reads ``table.inspect.files()`` and ``table.inspect.manifests()`` for every table.
* ``summary``: Uses only snapshot summary totals and average file size; fastest, but can miss
  skewed file-size distributions.
* ``partition_aware``: Reads manifests and flags small files only when at least one partition
  individually meets the small-file threshold.

Eligibility gates
-----------------

Thresholds are configured via :class:`~airflow.providers.apache.iceberg.health.HealthRules`:

* **Delete files**: flags tables with more than ``max_delete_files`` (default ``0``).
* **Small files**: flags tables with at least ``min_data_files`` data files where at least
  ``small_file_ratio`` are smaller than ``small_file_bytes``.
* **Commit churn**: flags tables with more than ``max_recent_commits`` within
  ``commit_window_hours`` when total table size is at least ``min_churn_table_bytes``.
* **Snapshot count**: flags tables exceeding ``max_snapshots``.
* **Stale branches**: flags non-``main`` branch refs older than ``stale_branch_days``
  (optionally restricted to ``stale_branch_prefix``).
* **Expected properties**: flags tables whose properties differ from ``expected_properties``.

Example
-------

.. exampleinclude:: /../providers/apache/iceberg/tests/system/apache/iceberg/example_iceberg_table_health.py
    :language: python
    :start-after: [START howto_operator_iceberg_table_health]
    :end-before: [END howto_operator_iceberg_table_health]

Asset events and Airflow 3 UI plugin
------------------------------------

Pass ``emit_asset_events=True`` to
:class:`~airflow.providers.apache.iceberg.operators.health.IcebergTableHealthOperator` to emit one
Airflow asset event per inspected table under an ``iceberg://<conn_id>/<namespace>.<table>`` URI
(via an :class:`~airflow.sdk.AssetAlias`, default ``"iceberg_table_health"``). Events are emitted
for every inspected table, even when ``only_eligible=True`` filters the XCom output, so cleared
warnings return to ``ok``.

On Airflow 3.1+, the bundled :class:`~airflow.providers.apache.iceberg.plugins.health.IcebergHealthPlugin`
registers a read-only **Iceberg Health** view under **Browse** (backed by a FastAPI app at
``/iceberg-health``) that displays the latest health event per table directly from Airflow's
``AssetEvent`` table without adding new database tables.
