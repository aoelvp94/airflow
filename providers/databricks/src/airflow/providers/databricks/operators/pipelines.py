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
"""Operator that starts an update of a Lakeflow Declarative Pipeline (formerly Delta Live Tables)."""

from __future__ import annotations

import time
from collections.abc import Sequence
from functools import cached_property
from typing import TYPE_CHECKING, Any

from airflow.providers.common.compat.sdk import BaseOperator, ResumableJobMixin, conf
from airflow.providers.databricks.exceptions import (
    DatabricksPipelineError,
    DatabricksPipelineUpdateFailedError,
    DatabricksPipelineUpdateTimeout,
)
from airflow.providers.databricks.hooks.databricks import (
    PIPELINE_ACTIVE_UPDATE_STATES,
    PIPELINE_TERMINAL_UPDATE_STATES,
    DatabricksHook,
)
from airflow.providers.databricks.triggers.pipelines import DatabricksPipelineUpdateTrigger

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context

XCOM_PIPELINE_ID_KEY = "pipeline_id"
XCOM_UPDATE_ID_KEY = "update_id"
XCOM_PIPELINE_UPDATE_URL_KEY = "pipeline_update_url"


class DatabricksPipelineUpdateOperator(ResumableJobMixin, BaseOperator):
    """
    Start an update of a Lakeflow Declarative Pipeline (formerly Delta Live Tables).

    The operator calls `Start a pipeline <https://docs.databricks.com/api/workspace/pipelines/startupdate>`_
    and, by default, waits until the update reaches a terminal state
    (`Get a pipeline update <https://docs.databricks.com/api/workspace/pipelines/getupdate>`_).
    The task succeeds only if the update ends in ``COMPLETED``.

    Unlike a ``pipeline_task`` inside :class:`~airflow.providers.databricks.operators.databricks.DatabricksSubmitRunOperator`,
    this operator talks to the Pipelines API directly, so no Databricks job has to wrap the pipeline.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:DatabricksPipelineUpdateOperator`

    :param pipeline_id: ID of the pipeline to update. Mutually exclusive with ``pipeline_name``. (templated)
    :param pipeline_name: Name of the pipeline to update. Resolved with
        :meth:`~airflow.providers.databricks.hooks.databricks.DatabricksHook.find_pipeline_id_by_name`.
        (templated)
    :param full_refresh: If ``True``, reset all tables before running the update. (templated)
    :param refresh_selection: Tables to update without a full refresh. (templated)
    :param full_refresh_selection: Tables to update with a full refresh. (templated)
    :param validate_only: If ``True``, only validate the pipeline source code. (templated)
    :param wait_for_termination: If ``True`` (default), wait for the update to finish.
    :param deferrable: If ``True``, wait in the triggerer instead of the worker. Defaults to the
        ``operators.default_deferrable`` setting.
    :param polling_period_seconds: Interval between status checks. Defaults to 30 seconds.
    :param timeout: Maximum time in seconds to wait for the update in non-deferrable mode. When it is
        exceeded the pipeline is stopped and the task fails. Defaults to 3600 seconds.
    :param databricks_conn_id: Reference to the :ref:`Databricks connection <howto/connection:databricks>`.
        (templated)
    :param databricks_retry_limit: Number of times to retry a failing Databricks API request.
    :param databricks_retry_delay: Delay between retries, in seconds.
    :param databricks_retry_args: Optional arguments passed to ``tenacity.Retrying``.
    :param durable: Persist the update ID so a retry can reconnect to it. Enabled by default on
        Airflow 3.3 and later.
    """

    external_id_key = "databricks_pipeline_update"
    template_fields: Sequence[str] = (
        "pipeline_id",
        "pipeline_name",
        "full_refresh",
        "refresh_selection",
        "full_refresh_selection",
        "validate_only",
        "databricks_conn_id",
    )
    ui_color = "#1CB1C2"
    ui_fgcolor = "#fff"

    def __init__(
        self,
        *,
        pipeline_id: str | None = None,
        pipeline_name: str | None = None,
        full_refresh: bool = False,
        refresh_selection: list[str] | None = None,
        full_refresh_selection: list[str] | None = None,
        validate_only: bool = False,
        wait_for_termination: bool = True,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        polling_period_seconds: float = 30,
        timeout: float = 3600,
        databricks_conn_id: str = "databricks_default",
        databricks_retry_limit: int = 3,
        databricks_retry_delay: int = 1,
        databricks_retry_args: dict[Any, Any] | None = None,
        durable: bool | None = None,
        **kwargs,
    ) -> None:
        if pipeline_id is not None and pipeline_name is not None:
            raise ValueError("pipeline_id and pipeline_name are mutually exclusive.")
        if pipeline_id is None and pipeline_name is None:
            raise ValueError("Either pipeline_id or pipeline_name must be provided.")
        if durable is not None:
            kwargs["durable"] = durable
        super().__init__(**kwargs)
        self.pipeline_id = pipeline_id
        self.pipeline_name = pipeline_name
        self.full_refresh = full_refresh
        self.refresh_selection = refresh_selection
        self.full_refresh_selection = full_refresh_selection
        self.validate_only = validate_only
        self.wait_for_termination = wait_for_termination
        self.deferrable = deferrable
        self.polling_period_seconds = polling_period_seconds
        self.timeout = timeout
        self.databricks_conn_id = databricks_conn_id
        self.databricks_retry_limit = databricks_retry_limit
        self.databricks_retry_delay = databricks_retry_delay
        self.databricks_retry_args = databricks_retry_args
        self._active_update: dict[str, str] | None = None

    @cached_property
    def hook(self) -> DatabricksHook:
        return DatabricksHook(
            self.databricks_conn_id,
            retry_limit=self.databricks_retry_limit,
            retry_delay=self.databricks_retry_delay,
            retry_args=self.databricks_retry_args,
            caller=type(self).__name__,
        )

    def _resolve_pipeline_id(self) -> str:
        if self.pipeline_id:
            return self.pipeline_id
        pipeline_id = self.hook.find_pipeline_id_by_name(self.pipeline_name)  # type: ignore[arg-type]
        if not pipeline_id:
            raise DatabricksPipelineError(f"Pipeline with name {self.pipeline_name} was not found.")
        return pipeline_id

    def _push_update_xcoms(self, context: Context, ref: dict[str, str]) -> None:
        url = self.hook.get_pipeline_update_url(ref["pipeline_id"], ref["update_id"])
        if self.do_xcom_push and context is not None:
            ti = context["ti"]
            ti.xcom_push(key=XCOM_PIPELINE_ID_KEY, value=ref["pipeline_id"])
            ti.xcom_push(key=XCOM_UPDATE_ID_KEY, value=ref["update_id"])
            ti.xcom_push(key=XCOM_PIPELINE_UPDATE_URL_KEY, value=url)
        self.log.info("View the pipeline update at %s", url)

    def _check_terminal_state(self, ref: dict[str, str], state: str) -> None:
        if state == "COMPLETED":
            self.log.info(
                "Pipeline %s update %s completed successfully.", ref["pipeline_id"], ref["update_id"]
            )
            return
        raise DatabricksPipelineUpdateFailedError(ref["pipeline_id"], ref["update_id"], state)

    def execute(self, context: Context) -> str:
        return self.execute_resumable(context)

    def submit_job(self, context: Context) -> dict[str, Any]:
        pipeline_id = self._resolve_pipeline_id()
        update_id = self.hook.start_pipeline_update(
            pipeline_id,
            full_refresh=self.full_refresh,
            refresh_selection=self.refresh_selection,
            full_refresh_selection=self.full_refresh_selection,
            validate_only=self.validate_only,
        )
        self.log.info("Started update %s of pipeline %s.", update_id, pipeline_id)
        ref = {"pipeline_id": pipeline_id, "update_id": update_id}
        self._active_update = ref
        self._push_update_xcoms(context, ref)
        return ref

    def get_job_status(self, external_id: Any, context: Context) -> str:
        return self.hook.get_pipeline_update_state(external_id["pipeline_id"], external_id["update_id"])

    def is_job_active(self, status: str) -> bool:
        return status in PIPELINE_ACTIVE_UPDATE_STATES

    def is_job_succeeded(self, status: str) -> bool:
        return status == "COMPLETED"

    def poll_until_complete(self, external_id: Any, context: Context) -> Any:
        ref = dict(external_id)
        # On a durable reconnect submit_job did not run, so publish the IDs here as well.
        if self._active_update is None:
            self._push_update_xcoms(context, ref)
        if not self.wait_for_termination:
            return ref["update_id"]
        if self.deferrable:
            self.defer(
                trigger=DatabricksPipelineUpdateTrigger(
                    pipeline_id=ref["pipeline_id"],
                    update_id=ref["update_id"],
                    databricks_conn_id=self.databricks_conn_id,
                    polling_period_seconds=self.polling_period_seconds,
                    cancel_on_kill=True,
                ),
                method_name="execute_complete",
                kwargs={"ref": ref},
            )
        self._active_update = ref
        deadline = time.monotonic() + self.timeout
        try:
            while True:
                state = self.hook.get_pipeline_update_state(ref["pipeline_id"], ref["update_id"])
                if state in PIPELINE_TERMINAL_UPDATE_STATES:
                    self._check_terminal_state(ref, state)
                    return ref["update_id"]
                if time.monotonic() >= deadline:
                    self.log.info("Stopping pipeline %s after %s seconds.", ref["pipeline_id"], self.timeout)
                    self.hook.stop_pipeline(ref["pipeline_id"])
                    raise DatabricksPipelineUpdateTimeout(
                        f"Pipeline {ref['pipeline_id']} update {ref['update_id']} did not finish within "
                        f"{self.timeout} seconds; the pipeline was stopped."
                    )
                self.log.info(
                    "Pipeline %s update %s is %s; sleeping for %s seconds.",
                    ref["pipeline_id"],
                    ref["update_id"],
                    state,
                    self.polling_period_seconds,
                )
                time.sleep(self.polling_period_seconds)
        finally:
            self._active_update = None

    def get_job_result(self, external_id: Any, context: Context) -> str:
        ref = dict(external_id)
        if self._active_update is None and self.wait_for_termination:
            # Reached when a durable retry finds the stored update already COMPLETED.
            self._push_update_xcoms(context, ref)
        return ref["update_id"]

    def execute_complete(
        self, context: Context, event: dict[str, Any] | None = None, *, ref: dict[str, str]
    ) -> str:
        if not event or event.get("update_id") != ref["update_id"]:
            raise DatabricksPipelineError("Invalid event for the pipeline update.")
        self._check_terminal_state(ref, str(event.get("state")))
        return ref["update_id"]

    def on_kill(self) -> None:
        if self._active_update is not None:
            ref = self._active_update
            # ``stop`` cancels whichever update is active on the pipeline. Only stop it while the
            # update started by this task is still active, so a newer update started by someone
            # else is not canceled, matching ``DatabricksPipelineUpdateTrigger.on_kill``.
            state = self.hook.get_pipeline_update_state(ref["pipeline_id"], ref["update_id"])
            if state in PIPELINE_TERMINAL_UPDATE_STATES:
                self.log.info(
                    "Pipeline %s update %s is already %s; not stopping the pipeline.",
                    ref["pipeline_id"],
                    ref["update_id"],
                    state,
                )
                return
            self.log.info("Stopping pipeline %s (update %s).", ref["pipeline_id"], ref["update_id"])
            self.hook.stop_pipeline(ref["pipeline_id"])
