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

from airflow.providers.databricks.hooks.databricks import DatabricksHook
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


@pytest.fixture
def hook(mocker):
    instance = mocker.MagicMock(spec=DatabricksHook)
    instance.__aenter__.return_value = instance
    mocker.patch(HOOK, autospec=True, return_value=instance)
    return instance


@pytest.mark.asyncio
async def test_run_yields_terminal_state(hook, mocker):
    sleep = mocker.patch("airflow.providers.databricks.triggers.pipelines.asyncio.sleep", autospec=True)
    hook.a_get_pipeline_update_state.side_effect = ["RUNNING", "COMPLETED"]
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
async def test_on_kill(hook, cancel_on_kill, state, stopped):
    hook.a_get_pipeline_update_state.return_value = state
    await _trigger(cancel_on_kill=cancel_on_kill).on_kill()
    assert hook.a_stop_pipeline.await_count == int(stopped)


class _SessionAwareHook(DatabricksHook):
    """Real hook whose async API calls fail like aiohttp does when no session was opened."""

    def __init__(self, state: str) -> None:
        super().__init__("databricks_default", caller="test")
        self.state = state
        self.calls: list[tuple[str, str]] = []

    async def _a_do_api_call(self, endpoint_info, json=None, wrap_http_errors=True):
        # The real implementation issues the request through ``self._session``.
        assert self._session is not None
        method, endpoint = endpoint_info
        self.calls.append((method, endpoint))
        if method == "GET":
            return {"update": {"update_id": "update-1", "state": self.state}}
        return {}


class TestOnKillWithRealHook:
    """``on_kill`` runs on a fresh hook, so it must open the hook's async session itself."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("cancel_on_kill", "state", "expected_calls"),
        [
            (
                True,
                "RUNNING",
                [
                    ("GET", "2.0/pipelines/pipeline-1/updates/update-1"),
                    ("POST", "2.0/pipelines/pipeline-1/stop"),
                ],
            ),
            (True, "COMPLETED", [("GET", "2.0/pipelines/pipeline-1/updates/update-1")]),
            (False, "RUNNING", []),
        ],
    )
    async def test_on_kill_opens_async_session(self, cancel_on_kill, state, expected_calls):
        hook = _SessionAwareHook(state)
        with mock.patch(HOOK, return_value=hook):
            await _trigger(cancel_on_kill=cancel_on_kill).on_kill()
        assert hook.calls == expected_calls
        # The session opened for the kill is closed again.
        assert getattr(hook, "_session", None) is None
