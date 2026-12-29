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
from __future__ import annotations

from unittest import mock

import pytest

from airflow.providers.databricks.exceptions import DatabricksVolumeTransferError
from airflow.providers.databricks.sensors.volume import DatabricksVolumeFileSensor
from airflow.providers.databricks.transfers.volume import (
    DatabricksVolumeToLocalFilesystemOperator,
    LocalFilesystemToDatabricksVolumeOperator,
)

HOOK = "airflow.providers.databricks.transfers.volume.DatabricksFilesHook"
SENSOR_HOOK = "airflow.providers.databricks.sensors.volume.DatabricksFilesHook"


class TestLocalFilesystemToDatabricksVolumeOperator:
    @mock.patch(f"{HOOK}.upload_file", autospec=True, return_value=3)
    def test_upload(self, upload, tmp_path):
        src = tmp_path / "data.csv"
        src.write_bytes(b"abc")
        op = LocalFilesystemToDatabricksVolumeOperator(
            task_id="upload",
            local_path=str(src),
            volume_path="/Volumes/main/raw/landing/in/data.csv",
            overwrite=False,
        )
        assert op.execute({}) == "/Volumes/main/raw/landing/in/data.csv"
        upload.assert_called_once_with(
            mock.ANY, "/Volumes/main/raw/landing/in/data.csv", str(src), overwrite=False
        )

    @mock.patch(f"{HOOK}.create_directory", autospec=True)
    @mock.patch(f"{HOOK}.upload_file", autospec=True, return_value=3)
    def test_directory_destination_appends_file_name(self, upload, mkdir, tmp_path):
        src = tmp_path / "data.csv"
        src.write_bytes(b"abc")
        op = LocalFilesystemToDatabricksVolumeOperator(
            task_id="upload",
            local_path=str(src),
            volume_path="/Volumes/main/raw/landing/in/",
            create_parent_directory=True,
        )
        assert op.execute({}) == "/Volumes/main/raw/landing/in/data.csv"
        mkdir.assert_called_once_with(mock.ANY, "/Volumes/main/raw/landing/in")

    def test_missing_local_file(self, tmp_path):
        op = LocalFilesystemToDatabricksVolumeOperator(
            task_id="upload", local_path=str(tmp_path / "missing"), volume_path="/Volumes/a/b/c/d"
        )
        with pytest.raises(DatabricksVolumeTransferError, match="does not exist"):
            op.execute({})

    def test_invalid_volume_path(self, tmp_path):
        src = tmp_path / "data.csv"
        src.write_bytes(b"abc")
        op = LocalFilesystemToDatabricksVolumeOperator(
            task_id="upload", local_path=str(src), volume_path="/dbfs/data.csv"
        )
        with pytest.raises(ValueError, match="/Volumes/"):
            op.execute({})


class TestDatabricksVolumeToLocalFilesystemOperator:
    @mock.patch(f"{HOOK}.download_file", autospec=True, return_value=3)
    def test_download_into_directory(self, download, tmp_path):
        op = DatabricksVolumeToLocalFilesystemOperator(
            task_id="download",
            volume_path="/Volumes/main/raw/landing/out/result.csv",
            local_path=str(tmp_path),
        )
        assert op.execute({}) == str(tmp_path / "result.csv")
        download.assert_called_once_with(
            mock.ANY, "/Volumes/main/raw/landing/out/result.csv", tmp_path / "result.csv", overwrite=True
        )


class TestDatabricksVolumeFileSensor:
    @pytest.mark.parametrize(("metadata", "expected"), [(None, False), ({"content_length": 1}, True)])
    @mock.patch(f"{SENSOR_HOOK}.get_file_metadata", autospec=True)
    def test_poke(self, get_metadata, metadata, expected):
        get_metadata.return_value = metadata
        sensor = DatabricksVolumeFileSensor(
            task_id="wait", volume_path="/Volumes/main/raw/landing/in/data.csv"
        )
        assert sensor.poke({}) is expected
