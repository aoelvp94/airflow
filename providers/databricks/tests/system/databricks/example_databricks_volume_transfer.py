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
"""Move files between the local filesystem and a Unity Catalog volume."""

from __future__ import annotations

import os
from datetime import datetime

from airflow.providers.common.compat.sdk import DAG
from airflow.providers.databricks.sensors.volume import DatabricksVolumeFileSensor
from airflow.providers.databricks.transfers.volume import (
    DatabricksVolumeToLocalFilesystemOperator,
    LocalFilesystemToDatabricksVolumeOperator,
)

VOLUME_DIR = os.environ.get("DATABRICKS_VOLUME_DIR", "/Volumes/main/default/airflow_demo")

with DAG(
    dag_id="example_databricks_volume_transfer",
    schedule=None,
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=["example"],
) as dag:
    # [START howto_transfer_local_to_databricks_volume]
    upload = LocalFilesystemToDatabricksVolumeOperator(
        task_id="upload",
        local_path="/tmp/data.csv",
        volume_path=f"{VOLUME_DIR}/input/",
        create_parent_directory=True,
    )
    # [END howto_transfer_local_to_databricks_volume]

    wait_for_file = DatabricksVolumeFileSensor(
        task_id="wait_for_file",
        volume_path=f"{VOLUME_DIR}/input/data.csv",
        poke_interval=30,
        timeout=600,
    )

    # [START howto_transfer_databricks_volume_to_local]
    download = DatabricksVolumeToLocalFilesystemOperator(
        task_id="download",
        volume_path=f"{VOLUME_DIR}/input/data.csv",
        local_path="/tmp/downloaded/",
    )
    # [END howto_transfer_databricks_volume_to_local]

    upload >> wait_for_file >> download

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag)
