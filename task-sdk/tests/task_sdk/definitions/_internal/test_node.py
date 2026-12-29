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

from airflow.sdk import DAG, BaseOperator, Label
from airflow.sdk.definitions.dag import DAG as DAGClass


def test_set_relatives_rejects_tasks_from_different_dags():
    with DAG("dag_a", schedule=None) as dag_a:
        a = BaseOperator(task_id="a")
    with DAG("dag_b", schedule=None) as dag_b:
        b = BaseOperator(task_id="b")

    with pytest.raises(RuntimeError, match="more than one Dag"):
        a >> b

    assert a.dag is dag_a
    assert b.dag is dag_b
    assert b.task_id not in a.downstream_task_ids
    assert a.task_id not in b.upstream_task_ids


def test_set_relatives_attaches_task_without_dag():
    with DAG("dag_attach", schedule=None) as dag:
        anchored = BaseOperator(task_id="anchored")
    orphan = BaseOperator(task_id="orphan")

    anchored >> orphan

    assert orphan.dag is dag
    assert "orphan" in dag.task_dict
    assert orphan.task_id in anchored.downstream_task_ids
    assert anchored.task_id in orphan.upstream_task_ids


def test_set_relatives_attaches_self_without_dag():
    with DAG("dag_attach_self", schedule=None) as dag:
        anchored = BaseOperator(task_id="anchored")
    orphan = BaseOperator(task_id="orphan")

    orphan >> anchored

    assert orphan.dag is dag
    assert "orphan" in dag.task_dict
    assert anchored.task_id in orphan.downstream_task_ids
    assert orphan.task_id in anchored.upstream_task_ids


def test_set_relatives_does_not_hash_dag():
    """Guard against reintroducing set[DAG] which makes each edge O(N) via DAG.__hash__."""
    with DAG("no_hash", schedule=None) as dag:
        tasks = [BaseOperator(task_id=f"t{i}") for i in range(20)]
        with mock.patch.object(DAGClass, "__hash__", autospec=True) as hash_mock:
            hash_mock.side_effect = AssertionError("DAG.__hash__ must not run during set_relatives")
            for i in range(len(tasks) - 1):
                tasks[i] >> tasks[i + 1]
            tasks[0] >> Label("edge") >> tasks[-1]
        assert tasks[-1].task_id in tasks[-2].downstream_task_ids
        assert len(dag.task_dict) == 20
