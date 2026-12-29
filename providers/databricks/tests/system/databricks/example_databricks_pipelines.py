#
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
"""Run and follow updates of a Lakeflow Declarative Pipeline."""

from __future__ import annotations

import os
from datetime import datetime

from airflow.providers.common.compat.sdk import DAG
from airflow.providers.databricks.operators.pipelines import DatabricksPipelineUpdateOperator
from airflow.providers.databricks.sensors.pipelines import DatabricksPipelineUpdateSensor

PIPELINE_ID = os.environ.get("DATABRICKS_PIPELINE_ID", "your-pipeline-id")

with DAG(
    dag_id="example_databricks_pipelines",
    schedule=None,
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=["example"],
) as dag:
    # [START howto_operator_databricks_pipeline_update]
    update_pipeline = DatabricksPipelineUpdateOperator(
        task_id="update_pipeline",
        pipeline_id=PIPELINE_ID,
        deferrable=True,
    )
    # [END howto_operator_databricks_pipeline_update]

    # [START howto_operator_databricks_pipeline_selective_refresh]
    refresh_customers = DatabricksPipelineUpdateOperator(
        task_id="refresh_customers",
        pipeline_name="my_pipeline",
        refresh_selection=["customers"],
        full_refresh_selection=["sales_orders"],
    )
    # [END howto_operator_databricks_pipeline_selective_refresh]

    # [START howto_operator_databricks_pipeline_start_only]
    start_full_refresh = DatabricksPipelineUpdateOperator(
        task_id="start_full_refresh",
        pipeline_id=PIPELINE_ID,
        full_refresh=True,
        wait_for_termination=False,
    )

    wait_for_full_refresh = DatabricksPipelineUpdateSensor(
        task_id="wait_for_full_refresh",
        pipeline_id=PIPELINE_ID,
        update_id=start_full_refresh.output,
        deferrable=True,
    )
    # [END howto_operator_databricks_pipeline_start_only]

    update_pipeline >> refresh_customers >> start_full_refresh >> wait_for_full_refresh

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag)
