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
"""Sensor for files in Databricks Unity Catalog volumes."""

from __future__ import annotations

from collections.abc import Sequence
from functools import cached_property
from typing import TYPE_CHECKING

from airflow.providers.common.compat.sdk import BaseSensorOperator
from airflow.providers.databricks.hooks.files import DatabricksFilesHook, validate_volume_path

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context


class DatabricksVolumeFileSensor(BaseSensorOperator):
    """
    Wait for a file to exist in a Databricks Unity Catalog volume.

    Checks the file with `HEAD <https://docs.databricks.com/api/workspace/files/getmetadata>`_.

    :param volume_path: File path, ``/Volumes/<catalog>/<schema>/<volume>/<path>/<file>``. (templated)
    :param databricks_conn_id: Reference to the :ref:`Databricks connection <howto/connection:databricks>`.
        (templated)
    """

    template_fields: Sequence[str] = ("volume_path", "databricks_conn_id")
    ui_color = "#1CB1C2"
    ui_fgcolor = "#fff"

    def __init__(
        self,
        *,
        volume_path: str,
        databricks_conn_id: str = "databricks_default",
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.volume_path = volume_path
        self.databricks_conn_id = databricks_conn_id

    @cached_property
    def hook(self) -> DatabricksFilesHook:
        return DatabricksFilesHook(self.databricks_conn_id, caller=type(self).__name__)

    def poke(self, context: Context) -> bool:
        path = validate_volume_path(self.volume_path, allow_volume_root=False)
        metadata = self.hook.get_file_metadata(path)
        if metadata is None:
            self.log.info("File %s does not exist yet.", path)
            return False
        self.log.info("File %s exists (%s bytes).", path, metadata["content_length"])
        return True
