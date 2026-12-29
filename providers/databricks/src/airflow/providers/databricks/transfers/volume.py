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
"""Transfer files between the local filesystem and Databricks Unity Catalog volumes."""

from __future__ import annotations

import os
from collections.abc import Sequence
from functools import cached_property
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING

from airflow.providers.common.compat.sdk import BaseOperator
from airflow.providers.databricks.exceptions import DatabricksVolumeTransferError
from airflow.providers.databricks.hooks.files import DatabricksFilesHook, validate_volume_path

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context


class LocalFilesystemToDatabricksVolumeOperator(BaseOperator):
    """
    Upload a file from the local filesystem to a Databricks Unity Catalog volume.

    Uses the `Files API <https://docs.databricks.com/api/workspace/files/upload>`_.
    The name follows the Airflow convention for local-to-storage transfers, such as
    :class:`~airflow.providers.amazon.aws.transfers.local_to_s3.LocalFilesystemToS3Operator`.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:LocalFilesystemToDatabricksVolumeOperator`

    :param local_path: Path of the local file to upload. (templated)
    :param volume_path: Destination path, ``/Volumes/<catalog>/<schema>/<volume>/<path>``.
        If it ends with ``/``, the local file name is appended. (templated)
    :param overwrite: Overwrite the destination if it exists. Defaults to ``True``, the Files API default.
    :param create_parent_directory: Create the destination directory (and parents) before uploading.
    :param databricks_conn_id: Reference to the :ref:`Databricks connection <howto/connection:databricks>`.
        (templated)
    """

    template_fields: Sequence[str] = ("local_path", "volume_path", "databricks_conn_id")
    ui_color = "#1CB1C2"
    ui_fgcolor = "#fff"

    def __init__(
        self,
        *,
        local_path: str,
        volume_path: str,
        overwrite: bool = True,
        create_parent_directory: bool = False,
        databricks_conn_id: str = "databricks_default",
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.local_path = local_path
        self.volume_path = volume_path
        self.overwrite = overwrite
        self.create_parent_directory = create_parent_directory
        self.databricks_conn_id = databricks_conn_id

    @cached_property
    def hook(self) -> DatabricksFilesHook:
        return DatabricksFilesHook(self.databricks_conn_id, caller=type(self).__name__)

    def execute(self, context: Context) -> str:
        if not os.path.isfile(self.local_path):
            raise DatabricksVolumeTransferError(f"Local file {self.local_path} does not exist.")
        destination = self.volume_path
        if destination.endswith("/"):
            destination = destination + os.path.basename(self.local_path)
        destination = validate_volume_path(destination, allow_volume_root=False)
        if self.create_parent_directory:
            self.hook.create_directory(str(PurePosixPath(destination).parent))
        size = self.hook.upload_file(destination, self.local_path, overwrite=self.overwrite)
        self.log.info("Uploaded %s (%s bytes) to %s.", self.local_path, size, destination)
        return destination


class DatabricksVolumeToLocalFilesystemOperator(BaseOperator):
    """
    Download a file from a Databricks Unity Catalog volume to the local filesystem.

    Uses the `Files API <https://docs.databricks.com/api/workspace/files/download>`_.
    The name follows the Airflow convention for storage-to-local transfers, such as
    :class:`~airflow.providers.google.cloud.transfers.gcs_to_local.GCSToLocalFilesystemOperator`.

    :param volume_path: Source path, ``/Volumes/<catalog>/<schema>/<volume>/<path>/<file>``. (templated)
    :param local_path: Local destination. If it is an existing directory or ends with a path
        separator, the volume file name is appended. Missing parent directories are created. (templated)
    :param overwrite: Overwrite the local file if it exists. Defaults to ``True``.
    :param databricks_conn_id: Reference to the :ref:`Databricks connection <howto/connection:databricks>`.
        (templated)
    """

    template_fields: Sequence[str] = ("volume_path", "local_path", "databricks_conn_id")
    ui_color = "#1CB1C2"
    ui_fgcolor = "#fff"

    def __init__(
        self,
        *,
        volume_path: str,
        local_path: str,
        overwrite: bool = True,
        databricks_conn_id: str = "databricks_default",
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.volume_path = volume_path
        self.local_path = local_path
        self.overwrite = overwrite
        self.databricks_conn_id = databricks_conn_id

    @cached_property
    def hook(self) -> DatabricksFilesHook:
        return DatabricksFilesHook(self.databricks_conn_id, caller=type(self).__name__)

    def execute(self, context: Context) -> str:
        source = validate_volume_path(self.volume_path, allow_volume_root=False)
        destination = Path(self.local_path)
        if self.local_path.endswith(os.sep) or destination.is_dir():
            destination = destination / PurePosixPath(source).name
        size = self.hook.download_file(source, destination, overwrite=self.overwrite)
        self.log.info("Downloaded %s (%s bytes) to %s.", source, size, destination)
        return str(destination)
