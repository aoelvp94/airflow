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

from airflow.providers.common.compat.sdk import TaskDeferred
from airflow.providers.databricks.exceptions import (
    DatabricksPipelineError,
    DatabricksPipelineUpdateFailedError,
    DatabricksPipelineUpdateTimeout,
)
from airflow.providers.databricks.hooks.databricks import DatabricksHook
from airflow.providers.databricks.operators.pipelines import DatabricksPipelineUpdateOperator
from airflow.providers.databricks.sensors.pipelines import DatabricksPipelineUpdateSensor
from airflow.providers.databricks.triggers.pipelines import DatabricksPipelineUpdateTrigger

PIPELINE_ID = "pipeline-1"
UPDATE_ID = "update-1"
URL = "https://example.cloud.databricks.com/pipelines/pipeline-1/updates/update-1"
HOOK = "airflow.providers.databricks.operators.pipelines.DatabricksHook"
SENSOR_HOOK = "airflow.providers.databricks.sensors.pipelines.DatabricksHook"


def _context():
    ti = mock.MagicMock(spec=["xcom_push", "stats_tags"])
    return {"ti": ti}, ti


class TestDatabricksPipelineUpdateOperator:
    @pytest.mark.parametrize(
        "kwargs",
        [{}, {"pipeline_id": PIPELINE_ID, "pipeline_name": "p"}],
    )
    def test_requires_exactly_one_identifier(self, kwargs):
        with pytest.raises(ValueError, match="pipeline"):
            DatabricksPipelineUpdateOperator(task_id="update", **kwargs)

    @mock.patch(f"{HOOK}.get_pipeline_update_url", autospec=True, return_value=URL)
    @mock.patch(
        f"{HOOK}.get_pipeline_update_state",
        autospec=True,
        side_effect=["RUNNING", "SETTING_UP_TABLES", "COMPLETED"],
    )
    @mock.patch(f"{HOOK}.start_pipeline_update", autospec=True, return_value=UPDATE_ID)
    @mock.patch("airflow.providers.databricks.operators.pipelines.time.sleep", autospec=True)
    def test_waits_until_completed(self, sleep, start, state, url):
        context, ti = _context()
        op = DatabricksPipelineUpdateOperator(
            task_id="update",
            pipeline_id=PIPELINE_ID,
            full_refresh=True,
            refresh_selection=["a"],
            polling_period_seconds=1,
        )
        assert op.execute(context) == UPDATE_ID
        start.assert_called_once_with(
            mock.ANY,
            PIPELINE_ID,
            full_refresh=True,
            refresh_selection=["a"],
            full_refresh_selection=None,
            validate_only=False,
        )
        assert state.call_count == 3
        assert sleep.call_count == 2
        pushed = {c.kwargs["key"]: c.kwargs["value"] for c in ti.xcom_push.call_args_list}
        assert pushed == {"pipeline_id": PIPELINE_ID, "update_id": UPDATE_ID, "pipeline_update_url": URL}

    @pytest.mark.parametrize("final", ["FAILED", "CANCELED"])
    @mock.patch(f"{HOOK}.get_pipeline_update_url", autospec=True, return_value=URL)
    @mock.patch(f"{HOOK}.start_pipeline_update", autospec=True, return_value=UPDATE_ID)
    def test_failed_update_fails_task(self, start, url, final):
        context, _ = _context()
        with mock.patch(f"{HOOK}.get_pipeline_update_state", autospec=True, return_value=final):
            op = DatabricksPipelineUpdateOperator(task_id="update", pipeline_id=PIPELINE_ID)
            with pytest.raises(DatabricksPipelineUpdateFailedError, match=f"finished in state {final}"):
                op.execute(context)

    @mock.patch(f"{HOOK}.get_pipeline_update_url", autospec=True, return_value=URL)
    @mock.patch(f"{HOOK}.find_pipeline_id_by_name", autospec=True, return_value=PIPELINE_ID)
    @mock.patch(f"{HOOK}.start_pipeline_update", autospec=True, return_value=UPDATE_ID)
    @mock.patch(f"{HOOK}.get_pipeline_update_state", autospec=True)
    def test_resolves_pipeline_name_and_returns_without_waiting(self, state, start, find, url):
        context, _ = _context()
        op = DatabricksPipelineUpdateOperator(
            task_id="update", pipeline_name="my pipeline", wait_for_termination=False
        )
        assert op.execute(context) == UPDATE_ID
        find.assert_called_once_with(mock.ANY, "my pipeline")
        state.assert_not_called()

    @mock.patch(f"{HOOK}.find_pipeline_id_by_name", autospec=True, return_value=None)
    def test_unknown_pipeline_name(self, find):
        op = DatabricksPipelineUpdateOperator(task_id="update", pipeline_name="missing")
        with pytest.raises(DatabricksPipelineError, match="was not found"):
            op.execute({})

    @mock.patch(f"{HOOK}.get_pipeline_update_url", autospec=True, return_value=URL)
    @mock.patch(f"{HOOK}.stop_pipeline", autospec=True)
    @mock.patch(f"{HOOK}.get_pipeline_update_state", autospec=True, return_value="RUNNING")
    @mock.patch(f"{HOOK}.start_pipeline_update", autospec=True, return_value=UPDATE_ID)
    def test_timeout_stops_pipeline(self, start, state, stop, url):
        context, _ = _context()
        op = DatabricksPipelineUpdateOperator(task_id="update", pipeline_id=PIPELINE_ID, timeout=0)
        with pytest.raises(DatabricksPipelineUpdateTimeout, match="did not finish within"):
            op.execute(context)
        stop.assert_called_once_with(mock.ANY, PIPELINE_ID)

    @mock.patch(f"{HOOK}.get_pipeline_update_url", autospec=True, return_value=URL)
    @mock.patch(f"{HOOK}.start_pipeline_update", autospec=True, return_value=UPDATE_ID)
    def test_deferrable_defers_and_completes(self, start, url):
        context, _ = _context()
        op = DatabricksPipelineUpdateOperator(task_id="update", pipeline_id=PIPELINE_ID, deferrable=True)
        with pytest.raises(TaskDeferred) as deferred:
            op.execute(context)
        trigger = deferred.value.trigger
        assert isinstance(trigger, DatabricksPipelineUpdateTrigger)
        path, kwargs = trigger.serialize()
        assert type(trigger)(**kwargs).serialize() == (path, kwargs)
        assert kwargs["cancel_on_kill"] is True
        ref = {"pipeline_id": PIPELINE_ID, "update_id": UPDATE_ID}
        assert deferred.value.kwargs == {"ref": ref}
        event = {**ref, "state": "COMPLETED"}
        assert op.execute_complete(context, event, **deferred.value.kwargs) == UPDATE_ID
        with pytest.raises(DatabricksPipelineUpdateFailedError, match="finished in state FAILED"):
            op.execute_complete(context, {**ref, "state": "FAILED"}, **deferred.value.kwargs)
        with pytest.raises(DatabricksPipelineError, match="Invalid event"):
            op.execute_complete(context, None, **deferred.value.kwargs)

    @mock.patch(f"{HOOK}.get_pipeline_update_state", autospec=True)
    @mock.patch(f"{HOOK}.stop_pipeline", autospec=True)
    def test_on_kill_stops_active_pipeline(self, stop, get_state):
        get_state.return_value = "RUNNING"
        op = DatabricksPipelineUpdateOperator(task_id="update", pipeline_id=PIPELINE_ID)
        op.on_kill()
        stop.assert_not_called()
        op._active_update = {"pipeline_id": PIPELINE_ID, "update_id": UPDATE_ID}
        op.on_kill()
        stop.assert_called_once_with(mock.ANY, PIPELINE_ID)

    @pytest.mark.parametrize("state", ["COMPLETED", "FAILED", "CANCELED"])
    @mock.patch(f"{HOOK}.get_pipeline_update_state", autospec=True)
    @mock.patch(f"{HOOK}.stop_pipeline", autospec=True)
    def test_on_kill_does_not_stop_pipeline_when_update_is_terminal(self, stop, get_state, state):
        get_state.return_value = state
        op = DatabricksPipelineUpdateOperator(task_id="update", pipeline_id=PIPELINE_ID)
        op._active_update = {"pipeline_id": PIPELINE_ID, "update_id": UPDATE_ID}
        op.on_kill()
        stop.assert_not_called()


class TestDatabricksPipelineUpdateSensor:
    @pytest.mark.parametrize(
        ("state", "expected"),
        [("RUNNING", False), ("COMPLETED", True)],
    )
    @mock.patch(f"{SENSOR_HOOK}.get_pipeline_update_state", autospec=True)
    def test_poke(self, get_state, state, expected):
        get_state.return_value = state
        sensor = DatabricksPipelineUpdateSensor(task_id="wait", pipeline_id=PIPELINE_ID, update_id=UPDATE_ID)
        assert sensor.poke({}) is expected

    @mock.patch(f"{SENSOR_HOOK}.get_pipeline_update_state", autospec=True, return_value="FAILED")
    def test_poke_failed(self, get_state):
        sensor = DatabricksPipelineUpdateSensor(task_id="wait", pipeline_id=PIPELINE_ID, update_id=UPDATE_ID)
        with pytest.raises(DatabricksPipelineUpdateFailedError, match="finished in state FAILED"):
            sensor.poke({})

    @mock.patch(f"{SENSOR_HOOK}.get_pipeline_update_state", autospec=True, return_value="RUNNING")
    def test_deferrable(self, get_state):
        sensor = DatabricksPipelineUpdateSensor(
            task_id="wait", pipeline_id=PIPELINE_ID, update_id=UPDATE_ID, deferrable=True
        )
        with pytest.raises(TaskDeferred) as deferred:
            sensor.execute({})
        assert deferred.value.trigger.cancel_on_kill is False
        sensor.execute_complete({}, {"state": "COMPLETED"})
        with pytest.raises(DatabricksPipelineUpdateFailedError, match="CANCELED"):
            sensor.execute_complete({}, {"state": "CANCELED"})


def test_hook_url_uses_connection_host(mocker):
    conn = mocker.Mock(spec=["host", "extra_dejson", "port", "schema", "conn_type"])
    conn.host = "https://example.cloud.databricks.com/"
    conn.extra_dejson = {}
    conn.port = None
    conn.schema = "https"
    conn.conn_type = "databricks"
    mocker.patch.object(DatabricksHook, "databricks_conn", new_callable=mock.PropertyMock, return_value=conn)
    hook = DatabricksHook("databricks_default")
    assert hook.get_pipeline_update_url(PIPELINE_ID, UPDATE_ID).endswith(
        "/pipelines/pipeline-1/updates/update-1"
    )
