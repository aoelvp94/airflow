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
"""Sensor that waits for a Lakeflow Declarative Pipeline update to finish."""

from __future__ import annotations

from collections.abc import Sequence
from functools import cached_property
from typing import TYPE_CHECKING, Any

from airflow.providers.common.compat.sdk import BaseSensorOperator, conf
from airflow.providers.databricks.exceptions import (
    DatabricksPipelineError,
    DatabricksPipelineUpdateFailedError,
)
from airflow.providers.databricks.hooks.databricks import PIPELINE_TERMINAL_UPDATE_STATES, DatabricksHook
from airflow.providers.databricks.triggers.pipelines import DatabricksPipelineUpdateTrigger

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context


class DatabricksPipelineUpdateSensor(BaseSensorOperator):
    """
    Wait for an existing Lakeflow Declarative Pipeline update to reach a terminal state.

    This is useful after :class:`~airflow.providers.databricks.operators.pipelines.DatabricksPipelineUpdateOperator`
    ran with ``wait_for_termination=False``, or to follow an update started outside Airflow.
    The sensor succeeds only if the update ends in ``COMPLETED``; ``FAILED`` and ``CANCELED`` fail it.
    It never stops the pipeline.

    :param pipeline_id: ID of the pipeline. (templated)
    :param update_id: ID of the update to watch. (templated)
    :param deferrable: If ``True``, wait in the triggerer. Defaults to the
        ``operators.default_deferrable`` setting.
    :param databricks_conn_id: Reference to the :ref:`Databricks connection <howto/connection:databricks>`.
        (templated)
    """

    template_fields: Sequence[str] = ("pipeline_id", "update_id", "databricks_conn_id")
    ui_color = "#1CB1C2"
    ui_fgcolor = "#fff"

    def __init__(
        self,
        *,
        pipeline_id: str,
        update_id: str,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        databricks_conn_id: str = "databricks_default",
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.pipeline_id = pipeline_id
        self.update_id = update_id
        self.deferrable = deferrable
        self.databricks_conn_id = databricks_conn_id

    @cached_property
    def hook(self) -> DatabricksHook:
        return DatabricksHook(self.databricks_conn_id, caller=type(self).__name__)

    def _check_state(self, state: str) -> bool:
        if state not in PIPELINE_TERMINAL_UPDATE_STATES:
            self.log.info("Pipeline %s update %s is %s.", self.pipeline_id, self.update_id, state)
            return False
        if state == "COMPLETED":
            return True
        raise DatabricksPipelineUpdateFailedError(self.pipeline_id, self.update_id, state)

    def execute(self, context: Context) -> None:
        if not self.deferrable:
            super().execute(context)
            return
        if self._check_state(self.hook.get_pipeline_update_state(self.pipeline_id, self.update_id)):
            return
        self.defer(
            trigger=DatabricksPipelineUpdateTrigger(
                pipeline_id=self.pipeline_id,
                update_id=self.update_id,
                databricks_conn_id=self.databricks_conn_id,
                polling_period_seconds=self.poke_interval,
            ),
            method_name="execute_complete",
        )

    def poke(self, context: Context) -> bool:
        return self._check_state(self.hook.get_pipeline_update_state(self.pipeline_id, self.update_id))

    def execute_complete(self, context: Context, event: dict[str, Any] | None = None) -> None:
        if not event:
            raise DatabricksPipelineError("Invalid event for the pipeline update.")
        self._check_state(str(event.get("state")))
