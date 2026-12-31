# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

# [START howto_operator_iceberg_table_health]
from airflow.providers.apache.iceberg.health import HealthRules
from airflow.providers.apache.iceberg.operators.health import IcebergTableHealthOperator
from airflow.sdk import DAG, task

with DAG(dag_id="example_iceberg_table_health", schedule=None) as dag:
    census = IcebergTableHealthOperator(
        task_id="census_analytics",
        namespace="analytics",
        include="*",
        exclude="tmp_*",
        rules=HealthRules(
            small_file_bytes=32 * 1024 * 1024,
            max_snapshots=100,
            max_delete_files=0,
        ),
        only_eligible=True,
        emit_asset_events=True,
    )

    @task
    def report_candidate(health: dict) -> str:
        reasons = "; ".join(health["reasons"])
        return f"{health['table']} [{health['severity']}]: {reasons}"

    report_candidate.expand(health=census.output)
# [END howto_operator_iceberg_table_health]


from tests_common.test_utils.system_tests import get_test_run

# Needed to run the example DAG with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)
