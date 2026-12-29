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

from airflow.providers.databricks.triggers.pipelines import DatabricksPipelineUpdateTrigger

HOOK = "airflow.providers.databricks.triggers.pipelines.DatabricksHook"


def _trigger(**kwargs):
    return DatabricksPipelineUpdateTrigger(
        pipeline_id="pipeline-1", update_id="update-1", polling_period_seconds=1, **kwargs
    )


def test_serialize_roundtrip():
    trigger = _trigger(cancel_on_kill=True)
    path, kwargs = trigger.serialize()
    assert path == "airflow.providers.databricks.triggers.pipelines.DatabricksPipelineUpdateTrigger"
    assert DatabricksPipelineUpdateTrigger(**kwargs).serialize() == (path, kwargs)


@pytest.mark.asyncio
@mock.patch("airflow.providers.databricks.triggers.pipelines.asyncio.sleep")
@mock.patch(HOOK)
async def test_run_yields_terminal_state(hook_cls, sleep):
    hook = hook_cls.return_value
    hook.__aenter__ = mock.AsyncMock(return_value=hook)
    hook.__aexit__ = mock.AsyncMock(return_value=None)
    hook.a_get_pipeline_update_state = mock.AsyncMock(side_effect=["RUNNING", "COMPLETED"])
    events = [event async for event in _trigger().run()]
    assert [e.payload for e in events] == [
        {"pipeline_id": "pipeline-1", "update_id": "update-1", "state": "COMPLETED"}
    ]
    sleep.assert_awaited_once_with(1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("cancel_on_kill", "state", "stopped"),
    [(True, "RUNNING", True), (True, "COMPLETED", False), (False, "RUNNING", False)],
)
@mock.patch(HOOK)
async def test_on_kill(hook_cls, cancel_on_kill, state, stopped):
    hook = hook_cls.return_value
    hook.a_get_pipeline_update_state = mock.AsyncMock(return_value=state)
    hook.a_stop_pipeline = mock.AsyncMock()
    await _trigger(cancel_on_kill=cancel_on_kill).on_kill()
    assert hook.a_stop_pipeline.await_count == int(stopped)
