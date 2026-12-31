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

from unittest.mock import MagicMock, patch

import pytest
from pyiceberg.table import Table

from airflow.providers.apache.iceberg.health import HealthRules, TableHealth
from airflow.providers.apache.iceberg.hooks.iceberg import IcebergHook


def _ok_health(name: str) -> TableHealth:
    return TableHealth(
        table=name,
        eligible=False,
        severity="ok",
        reasons=[],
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


class TestIcebergHookHealth:
    @patch("airflow.providers.apache.iceberg.hooks.iceberg.evaluate_table_health", autospec=True)
    def test_table_health_loads_and_evaluates(self, mock_eval):
        hook = IcebergHook(iceberg_conn_id="iceberg_default")
        mock_table = MagicMock(spec=Table)
        mock_eval.return_value = _ok_health("db.orders")

        with patch.object(hook, "load_table", autospec=True, return_value=mock_table) as mock_load:
            rules = HealthRules(max_snapshots=50)
            result = hook.table_health("db.orders", rules=rules, strategy="manifests", now_ms=12345)

        mock_load.assert_called_once_with("db.orders")
        mock_eval.assert_called_once_with(
            mock_table, "db.orders", rules=rules, strategy="manifests", now_ms=12345
        )
        assert result["table"] == "db.orders"

    def test_namespace_health_filters_and_sorts(self):
        hook = IcebergHook(iceberg_conn_id="iceberg_default")
        with (
            patch.object(
                hook, "list_tables", autospec=True, return_value=["db.tmp_1", "db.events_b", "db.events_a"]
            ),
            patch.object(
                hook, "table_health", autospec=True, side_effect=lambda name, **_: _ok_health(name)
            ) as mock_th,
        ):
            results = hook.namespace_health("db", include="events_*", exclude="*_b")

        assert [r["table"] for r in results] == ["db.events_a"]
        assert mock_th.call_count == 1

    def test_namespace_health_explicit_tables_qualifies_short_names(self):
        hook = IcebergHook(iceberg_conn_id="iceberg_default")
        with patch.object(
            hook, "table_health", autospec=True, side_effect=lambda name, **_: _ok_health(name)
        ):
            results = hook.namespace_health("db", tables=["orders", "other.events"])

        assert [r["table"] for r in results] == ["db.orders", "other.events"]

    def test_namespace_health_on_error_warn_continues(self):
        hook = IcebergHook(iceberg_conn_id="iceberg_default")

        def side_effect(name, **_):
            if name == "db.bad":
                raise RuntimeError("corrupt metadata")
            return _ok_health(name)

        with (
            patch.object(hook, "list_tables", autospec=True, return_value=["db.bad", "db.good"]),
            patch.object(hook, "table_health", autospec=True, side_effect=side_effect),
        ):
            results = hook.namespace_health("db", on_error="warn")

        assert len(results) == 2
        assert results[0]["table"] == "db.bad"
        assert results[0]["error"] == "RuntimeError: corrupt metadata"
        assert results[0]["severity"] == "critical"
        assert results[0]["eligible"] is False
        assert results[1]["table"] == "db.good"
        assert results[1]["error"] is None

    def test_namespace_health_on_error_raise_aborts(self):
        hook = IcebergHook(iceberg_conn_id="iceberg_default")
        with (
            patch.object(hook, "list_tables", autospec=True, return_value=["db.bad", "db.good"]),
            patch.object(hook, "table_health", autospec=True, side_effect=RuntimeError("corrupt")),
            pytest.raises(RuntimeError, match="corrupt"),
        ):
            hook.namespace_health("db", on_error="raise")

    def test_namespace_health_requires_namespace_or_tables(self):
        hook = IcebergHook(iceberg_conn_id="iceberg_default")
        with pytest.raises(ValueError, match="Either 'namespace' or 'tables'"):
            hook.namespace_health()

    def test_namespace_health_invalid_on_error_raises(self):
        hook = IcebergHook(iceberg_conn_id="iceberg_default")
        with pytest.raises(ValueError, match="Unsupported on_error"):
            hook.namespace_health("db", on_error="ignore")  # type: ignore[arg-type]
