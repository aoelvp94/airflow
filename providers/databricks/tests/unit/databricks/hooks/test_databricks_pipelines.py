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

from airflow.providers.databricks.exceptions import DatabricksApiError
from airflow.providers.databricks.hooks.databricks import DatabricksHook

PIPELINE_ID = "pipeline-1"
UPDATE_ID = "update-1"


class TestDatabricksHookPipelineUpdates:
    @pytest.mark.parametrize(
        ("kwargs", "expected"),
        [
            ({}, {}),
            ({"full_refresh": True}, {"full_refresh": True}),
            (
                {"refresh_selection": ["customers"], "full_refresh_selection": ["orders"]},
                {"refresh_selection": ["customers"], "full_refresh_selection": ["orders"]},
            ),
            ({"validate_only": True}, {"validate_only": True}),
        ],
    )
    @mock.patch.object(DatabricksHook, "_do_api_call", autospec=True)
    def test_start_pipeline_update(self, api, kwargs, expected):
        api.return_value = {"update_id": UPDATE_ID}
        hook = DatabricksHook("databricks_default")
        assert hook.start_pipeline_update(PIPELINE_ID, **kwargs) == UPDATE_ID
        api.assert_called_once_with(hook, ("POST", "2.0/pipelines/pipeline-1/updates"), expected)

    @mock.patch.object(DatabricksHook, "_do_api_call", autospec=True)
    def test_start_pipeline_update_without_update_id(self, api):
        api.return_value = {}
        with pytest.raises(DatabricksApiError, match="update_id"):
            DatabricksHook("databricks_default").start_pipeline_update(PIPELINE_ID)

    @mock.patch.object(DatabricksHook, "_a_do_api_call", autospec=True)
    @pytest.mark.asyncio
    async def test_a_start_pipeline_update(self, api):
        api.return_value = {"update_id": UPDATE_ID}
        hook = DatabricksHook("databricks_default")
        assert await hook.a_start_pipeline_update(PIPELINE_ID, full_refresh=True) == UPDATE_ID
        api.assert_awaited_once_with(
            hook, ("POST", "2.0/pipelines/pipeline-1/updates"), {"full_refresh": True}
        )

    @mock.patch.object(DatabricksHook, "_do_api_call", autospec=True)
    def test_get_pipeline_update(self, api):
        api.return_value = {"update": {"update_id": UPDATE_ID, "state": "RUNNING"}}
        hook = DatabricksHook("databricks_default")
        assert hook.get_pipeline_update(PIPELINE_ID, UPDATE_ID)["state"] == "RUNNING"
        assert hook.get_pipeline_update_state(PIPELINE_ID, UPDATE_ID) == "RUNNING"
        api.assert_called_with(hook, ("GET", "2.0/pipelines/pipeline-1/updates/update-1"))

    @mock.patch.object(DatabricksHook, "_a_do_api_call", autospec=True)
    @pytest.mark.asyncio
    async def test_a_get_pipeline_update(self, api):
        api.return_value = {"update": {"update_id": UPDATE_ID, "state": "COMPLETED"}}
        hook = DatabricksHook("databricks_default")
        assert await hook.a_get_pipeline_update_state(PIPELINE_ID, UPDATE_ID) == "COMPLETED"
        api.assert_awaited_with(hook, ("GET", "2.0/pipelines/pipeline-1/updates/update-1"))

    @mock.patch.object(DatabricksHook, "_do_api_call", autospec=True)
    def test_stop_pipeline(self, api):
        hook = DatabricksHook("databricks_default")
        hook.stop_pipeline(PIPELINE_ID)
        api.assert_called_once_with(hook, ("POST", "2.0/pipelines/pipeline-1/stop"), {})

    @mock.patch.object(DatabricksHook, "_a_do_api_call", autospec=True)
    @pytest.mark.asyncio
    async def test_a_stop_pipeline(self, api):
        hook = DatabricksHook("databricks_default")
        await hook.a_stop_pipeline(PIPELINE_ID)
        api.assert_awaited_once_with(hook, ("POST", "2.0/pipelines/pipeline-1/stop"), {})
