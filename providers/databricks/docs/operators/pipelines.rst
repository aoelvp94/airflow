 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

.. _howto/operator:DatabricksPipelineUpdateOperator:

Update a Lakeflow Declarative Pipeline
======================================

Use :class:`~airflow.providers.databricks.operators.pipelines.DatabricksPipelineUpdateOperator`
to start an update of a Lakeflow Declarative Pipeline (formerly Delta Live Tables) through the
Pipelines API, without wrapping the pipeline in a Databricks job. The operator calls
`Start a pipeline <https://docs.databricks.com/api/workspace/pipelines/startupdate>`_ and, by default,
polls `Get a pipeline update <https://docs.databricks.com/api/workspace/pipelines/getupdate>`_
until the update reaches a terminal state.

Identify the pipeline with ``pipeline_id`` or with ``pipeline_name``, but not both. Use
``full_refresh`` to reset every table, or ``refresh_selection`` and ``full_refresh_selection``
to refresh only some tables. ``validate_only=True`` checks the pipeline source code without
updating any dataset.

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks_pipelines.py
    :language: python
    :start-after: [START howto_operator_databricks_pipeline_update]
    :end-before: [END howto_operator_databricks_pipeline_update]

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks_pipelines.py
    :language: python
    :start-after: [START howto_operator_databricks_pipeline_selective_refresh]
    :end-before: [END howto_operator_databricks_pipeline_selective_refresh]

The task succeeds only when the update ends in ``COMPLETED``; ``FAILED`` and ``CANCELED`` fail it.
It returns the ``update_id`` and pushes ``pipeline_id``, ``update_id`` and
``pipeline_update_url`` to XCom. Set ``deferrable=True`` to release the worker while waiting.
If the task is killed while it waits, the pipeline is stopped
(`Stop a pipeline <https://docs.databricks.com/api/workspace/pipelines/stop>`_).

Set ``wait_for_termination=False`` to return right after the update starts. You can then wait for
that update with :class:`~airflow.providers.databricks.sensors.pipelines.DatabricksPipelineUpdateSensor`,
passing the returned ``update_id``.

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks_pipelines.py
    :language: python
    :start-after: [START howto_operator_databricks_pipeline_start_only]
    :end-before: [END howto_operator_databricks_pipeline_start_only]

Databricks allows only one active update per pipeline. If an update is already running, starting a
new one fails and the running update keeps going.
