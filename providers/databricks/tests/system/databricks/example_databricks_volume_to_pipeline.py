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
"""Load a CSV into a Unity Catalog volume and update a Lakeflow Declarative Pipeline that reads it."""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import PurePosixPath

from airflow.providers.common.compat.sdk import DAG
from airflow.providers.databricks.operators.pipelines import DatabricksPipelineUpdateOperator
from airflow.providers.databricks.sensors.volume import DatabricksVolumeFileSensor
from airflow.providers.databricks.transfers.volume import (
    DatabricksVolumeToLocalFilesystemOperator,
    LocalFilesystemToDatabricksVolumeOperator,
)

VOLUME_DIR = os.environ.get("DATABRICKS_VOLUME_DIR", "/Volumes/main/default/airflow_demo")
LOCAL_CSV = os.environ.get("DATABRICKS_LOCAL_CSV", "/tmp/orders.csv")
DOWNLOAD_DIR = os.environ.get("DATABRICKS_DOWNLOAD_DIR", "/tmp/databricks_download/")
PIPELINE_ID = os.environ.get("DATABRICKS_PIPELINE_ID", "your-pipeline-id")
VOLUME_FILE = f"{VOLUME_DIR}/input/{PurePosixPath(LOCAL_CSV).name}"

with DAG(
    dag_id="example_databricks_volume_to_pipeline",
    schedule=None,
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=["example"],
) as dag:
    upload_csv = LocalFilesystemToDatabricksVolumeOperator(
        task_id="upload_csv",
        local_path=LOCAL_CSV,
        volume_path=f"{VOLUME_DIR}/input/",
        create_parent_directory=True,
    )

    wait_for_file = DatabricksVolumeFileSensor(
        task_id="wait_for_file",
        volume_path=VOLUME_FILE,
        poke_interval=10,
        timeout=600,
    )

    # The pipeline reads the uploaded file from the volume.
    update_pipeline = DatabricksPipelineUpdateOperator(
        task_id="update_pipeline",
        pipeline_id=PIPELINE_ID,
        deferrable=True,
        polling_period_seconds=10,
    )

    download_csv = DatabricksVolumeToLocalFilesystemOperator(
        task_id="download_csv",
        volume_path=VOLUME_FILE,
        local_path=DOWNLOAD_DIR,
    )

    upload_csv >> wait_for_file >> update_pipeline >> download_csv

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag)
