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
"""Trigger that waits for a Lakeflow Declarative Pipeline update to finish."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any

from airflow.providers.databricks.hooks.databricks import (
    PIPELINE_TERMINAL_UPDATE_STATES,
    DatabricksHook,
)
from airflow.triggers.base import BaseTrigger, TriggerEvent


class DatabricksPipelineUpdateTrigger(BaseTrigger):
    """
    Poll a Lakeflow Declarative Pipeline update until it reaches a terminal state.

    The trigger yields one event with the final ``state`` (``COMPLETED``, ``FAILED`` or
    ``CANCELED``). Deciding whether that state is a success is left to the operator or sensor
    that resumes from the event.

    :param pipeline_id: The ID of the pipeline.
    :param update_id: The ID of the update to watch.
    :param databricks_conn_id: Reference to the :ref:`Databricks connection <howto/connection:databricks>`.
    :param polling_period_seconds: Interval between status checks. Defaults to 30 seconds.
    :param cancel_on_kill: Stop the pipeline if the trigger is cancelled by a user action.
        Defaults to ``False``, which suits sensors that only observe an update.
    """

    def __init__(
        self,
        *,
        pipeline_id: str,
        update_id: str,
        databricks_conn_id: str = "databricks_default",
        polling_period_seconds: float = 30,
        cancel_on_kill: bool = False,
    ) -> None:
        super().__init__()
        self.pipeline_id = pipeline_id
        self.update_id = update_id
        self.databricks_conn_id = databricks_conn_id
        self.polling_period_seconds = polling_period_seconds
        self.cancel_on_kill = cancel_on_kill

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            "airflow.providers.databricks.triggers.pipelines.DatabricksPipelineUpdateTrigger",
            {
                "pipeline_id": self.pipeline_id,
                "update_id": self.update_id,
                "databricks_conn_id": self.databricks_conn_id,
                "polling_period_seconds": self.polling_period_seconds,
                "cancel_on_kill": self.cancel_on_kill,
            },
        )

    async def on_kill(self) -> None:
        """Stop the pipeline when the trigger is cancelled by a user action."""
        if not self.cancel_on_kill:
            return
        hook = DatabricksHook(self.databricks_conn_id, caller=type(self).__name__)
        # The async hook methods need the aiohttp session that ``async with hook`` opens.
        async with hook:
            state = await hook.a_get_pipeline_update_state(self.pipeline_id, self.update_id)
            if state not in PIPELINE_TERMINAL_UPDATE_STATES:
                self.log.info("Stopping pipeline %s (update %s).", self.pipeline_id, self.update_id)
                await hook.a_stop_pipeline(self.pipeline_id)

    async def run(self) -> AsyncIterator[TriggerEvent]:
        hook = DatabricksHook(self.databricks_conn_id, caller=type(self).__name__)
        async with hook:
            while True:
                state = await hook.a_get_pipeline_update_state(self.pipeline_id, self.update_id)
                if state in PIPELINE_TERMINAL_UPDATE_STATES:
                    yield TriggerEvent(
                        {"pipeline_id": self.pipeline_id, "update_id": self.update_id, "state": state}
                    )
                    return
                self.log.info(
                    "Pipeline %s update %s is %s; sleeping for %s seconds.",
                    self.pipeline_id,
                    self.update_id,
                    state,
                    self.polling_period_seconds,
                )
                await asyncio.sleep(self.polling_period_seconds)
