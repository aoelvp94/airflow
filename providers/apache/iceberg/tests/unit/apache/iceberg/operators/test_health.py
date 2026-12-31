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

from unittest.mock import patch

import pytest

from airflow.providers.apache.iceberg.health import (
    ICEBERG_HEALTH_EVENT_SOURCE,
    HealthRules,
    TableHealth,
    iceberg_asset_uri,
)
from airflow.providers.apache.iceberg.operators.health import IcebergTableHealthOperator
from airflow.providers.common.compat.sdk import Asset, AssetAlias


def _health(name: str, *, eligible: bool, severity: str = "ok") -> TableHealth:
    return TableHealth(
        table=name,
        eligible=eligible,
        severity=severity,  # type: ignore[typeddict-item]
        reasons=["reason"] if eligible else [],
        snapshot_count=1,
        recent_commits=1,
        data_files=1,
        delete_files=0,
        small_files=None,
        total_bytes=1024,
        manifest_count=None,
        branch_refs=[],
        stale_branches=[],
        properties={},
        strategy_used="prefilter_summary",
        error=None,
    )


class TestIcebergTableHealthOperator:
    def test_validation(self):
        with pytest.raises(ValueError, match="Either 'namespace' or 'tables'"):
            IcebergTableHealthOperator(task_id="t1")

        with pytest.raises(ValueError, match="Unsupported census strategy"):
            IcebergTableHealthOperator(task_id="t2", namespace="db", strategy="bad")  # type: ignore[arg-type]

        with pytest.raises(ValueError, match="Unsupported on_error"):
            IcebergTableHealthOperator(task_id="t3", namespace="db", on_error="ignore")  # type: ignore[arg-type]

    def test_template_fields(self):
        op = IcebergTableHealthOperator(task_id="t", namespace="db")
        assert set(op.template_fields) == {"namespace", "tables", "include", "exclude", "iceberg_conn_id"}

    @patch("airflow.providers.apache.iceberg.operators.health.IcebergHook", autospec=True)
    def test_execute_returns_all_or_only_eligible(self, mock_hook_cls):
        rows = [
            _health("db.ok", eligible=False, severity="ok"),
            _health("db.warn", eligible=True, severity="warning"),
            _health("db.crit", eligible=True, severity="critical"),
        ]
        mock_hook_cls.return_value.namespace_health.return_value = rows
        rules = HealthRules(max_snapshots=50)

        op_all = IcebergTableHealthOperator(
            task_id="census_all",
            namespace="db",
            include="db.*",
            exclude="db.tmp_*",
            iceberg_conn_id="my_iceberg",
            rules=rules,
            strategy="manifests",
            only_eligible=False,
            on_error="raise",
        )
        res_all = op_all.execute(context={})
        assert len(res_all) == 3
        mock_hook_cls.assert_called_with(iceberg_conn_id="my_iceberg")
        mock_hook_cls.return_value.namespace_health.assert_called_with(
            namespace="db",
            tables=None,
            include="db.*",
            exclude="db.tmp_*",
            rules=rules,
            strategy="manifests",
            on_error="raise",
        )

        op_elig = IcebergTableHealthOperator(
            task_id="census_elig",
            namespace="db",
            only_eligible=True,
        )
        res_elig = op_elig.execute(context={})
        assert [r["table"] for r in res_elig] == ["db.warn", "db.crit"]

    def test_emit_asset_events_default_off(self):
        op = IcebergTableHealthOperator(task_id="t_off", namespace="db")
        assert op.emit_asset_events is False
        assert not op.outlets

    @patch("airflow.providers.apache.iceberg.operators.health.IcebergHook", autospec=True)
    def test_emit_asset_events_emits_for_all_inspected_tables(self, mock_hook_cls):
        rows = [
            _health("db.ok", eligible=False, severity="ok"),
            _health("db.crit", eligible=True, severity="critical"),
        ]
        mock_hook_cls.return_value.namespace_health.return_value = rows

        op = IcebergTableHealthOperator(
            task_id="t_emit",
            namespace="db",
            iceberg_conn_id="iceberg_prod",
            only_eligible=True,
            emit_asset_events=True,
            asset_alias_name="custom_iceberg_health",
        )
        assert any(isinstance(o, AssetAlias) and o.name == "custom_iceberg_health" for o in op.outlets)

        recorded: list[tuple[Asset, dict]] = []

        class _FakeAccessor:
            def add(self, asset: Asset, extra: dict | None = None) -> None:
                recorded.append((asset, extra or {}))

        alias = AssetAlias(name="custom_iceberg_health")
        res = op.execute(context={"outlet_events": {alias: _FakeAccessor()}})  # type: ignore[arg-type]

        assert [r["table"] for r in res] == ["db.crit"]
        assert len(recorded) == 2
        assert recorded[0][0].uri == iceberg_asset_uri("db.ok", "iceberg_prod")
        assert recorded[0][1]["source"] == ICEBERG_HEALTH_EVENT_SOURCE
        assert recorded[0][1]["severity"] == "ok"
        assert recorded[1][0].uri == "iceberg://iceberg_prod/db.crit"
        assert recorded[1][1]["severity"] == "critical"
        assert recorded[1][1]["eligible"] is True
