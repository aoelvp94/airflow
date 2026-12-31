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

from types import SimpleNamespace
from unittest.mock import MagicMock

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.table.inspect import InspectTable
from pyiceberg.table.metadata import TableMetadataV2
from pyiceberg.table.refs import SnapshotRef, SnapshotRefType
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import LongType, NestedField, StringType

from airflow.providers.apache.iceberg.health import (
    DAY_MS,
    HealthRules,
    error_table_health,
    evaluate_table_health,
    matches_table_filter,
)

NOW_MS = 1_750_000_000_000


def _make_mock_table(
    *,
    snapshots: list[SimpleNamespace] | None = None,
    summary: dict[str, str] | None = None,
    files_rows: list[dict] | None = None,
    manifest_count: int = 1,
    refs: dict[str, SnapshotRef] | None = None,
    properties: dict[str, str] | None = None,
) -> MagicMock:
    table = MagicMock(spec=Table)
    table.metadata = MagicMock(spec=TableMetadataV2)
    table.inspect = MagicMock(spec=InspectTable)
    snaps = (
        snapshots
        if snapshots is not None
        else [SimpleNamespace(snapshot_id=1, timestamp_ms=NOW_MS - 1000, summary=summary)]
    )
    table.metadata.snapshots = snaps
    table.metadata.refs = (
        refs
        or {
            "main": SnapshotRef.model_validate(
                {"snapshot-id": snaps[-1].snapshot_id, "type": SnapshotRefType.BRANCH}
            )
        }
        if snaps
        else {}
    )
    snap_by_id = {s.snapshot_id: s for s in snaps}
    table.metadata.snapshot_by_id.side_effect = lambda sid: snap_by_id.get(sid)
    table.current_snapshot.return_value = snaps[-1] if snaps else None
    table.properties = properties or {}

    if files_rows is None:
        files_table = pa.table(
            {
                "content": pa.array([], type=pa.int32()),
                "file_size_in_bytes": pa.array([], type=pa.int64()),
                "partition": pa.array([], type=pa.string()),
            }
        )
    else:
        files_table = pa.Table.from_pylist(files_rows)
    table.inspect.files.return_value = files_table
    table.inspect.manifests.return_value = pa.table({"path": [f"m{i}" for i in range(manifest_count)]})
    return table


class TestHealthRulesValidation:
    def test_defaults_valid(self):
        rules = HealthRules()
        assert rules.small_file_bytes == 32 * 1024 * 1024
        assert rules.max_delete_files == 0
        assert rules.max_snapshots == 100

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"small_file_bytes": 0},
            {"small_file_ratio": -0.1},
            {"small_file_ratio": 1.5},
            {"min_data_files": 0},
            {"max_delete_files": -1},
            {"critical_delete_files": 0},
            {"max_snapshots": -1},
            {"max_recent_commits": -1},
            {"commit_window_hours": 0},
            {"min_churn_table_bytes": -1},
            {"stale_branch_days": -1},
        ],
    )
    def test_invalid_rules_raise(self, kwargs):
        with pytest.raises(ValueError, match="must be"):
            HealthRules(**kwargs)


class TestMatchesTableFilter:
    def test_include_and_exclude(self):
        assert matches_table_filter("analytics.events_raw", include="events_*")
        assert matches_table_filter("analytics.events_raw", include="analytics.*")
        assert not matches_table_filter("analytics.orders", include="events_*")
        assert not matches_table_filter("analytics.tmp_staging", exclude="tmp_*")
        assert matches_table_filter("analytics.orders", include="*", exclude="tmp_*")


class TestEvaluateTableHealth:
    def test_empty_table_without_snapshots(self):
        table = _make_mock_table(snapshots=[])
        res = evaluate_table_health(table, "db.empty", now_ms=NOW_MS)
        assert res["eligible"] is False
        assert res["severity"] == "ok"
        assert res["snapshot_count"] == 0
        assert res["data_files"] == 0
        assert res["strategy_used"] == "prefilter_summary"

    def test_prefilter_settles_healthy_table_without_reading_manifests(self):
        table = _make_mock_table(
            summary={"total-data-files": "3", "total-delete-files": "0", "total-files-size": str(200_000_000)}
        )
        res = evaluate_table_health(table, "db.healthy", now_ms=NOW_MS)
        assert res["eligible"] is False
        assert res["severity"] == "ok"
        assert res["strategy_used"] == "prefilter_summary"
        assert res["small_files"] is None
        table.inspect.files.assert_not_called()

    def test_prefilter_falls_back_to_manifests_for_ambiguous_skewed_distribution(self):
        # 10 files, 1 large (500 MB) + 9 small (1 MB each): avg is 50.9 MB > 32 MB,
        # so summary alone misses it, while prefilter falls back to manifests.
        rows = [{"content": 0, "file_size_in_bytes": 500_000_000, "partition": "p1"}] + [
            {"content": 0, "file_size_in_bytes": 1_000_000, "partition": "p1"} for _ in range(9)
        ]
        total = sum(r["file_size_in_bytes"] for r in rows)
        table = _make_mock_table(
            summary={"total-data-files": "10", "total-delete-files": "0", "total-files-size": str(total)},
            files_rows=rows,
        )

        summary_res = evaluate_table_health(table, "db.skewed", strategy="summary", now_ms=NOW_MS)
        assert summary_res["eligible"] is False

        prefilter_res = evaluate_table_health(table, "db.skewed", strategy="prefilter", now_ms=NOW_MS)
        assert prefilter_res["eligible"] is True
        assert prefilter_res["severity"] == "critical"
        assert prefilter_res["small_files"] == 9
        assert prefilter_res["strategy_used"] == "prefilter_manifests"
        table.inspect.files.assert_called_once()

    def test_delete_files_and_severity_escalation(self):
        table_warn = _make_mock_table(
            summary={"total-data-files": "2", "total-delete-files": "3", "total-files-size": "1000"}
        )
        res_warn = evaluate_table_health(table_warn, "db.del_warn", now_ms=NOW_MS)
        assert res_warn["eligible"] is True
        assert res_warn["severity"] == "warning"
        assert res_warn["delete_files"] == 3

        table_crit = _make_mock_table(
            summary={"total-data-files": "2", "total-delete-files": "12", "total-files-size": "1000"}
        )
        res_crit = evaluate_table_health(table_crit, "db.del_crit", now_ms=NOW_MS)
        assert res_crit["eligible"] is True
        assert res_crit["severity"] == "critical"

    def test_commit_churn_requires_min_table_size(self):
        snaps = [
            SimpleNamespace(
                snapshot_id=i,
                timestamp_ms=NOW_MS - i * 1000,
                summary={"total-data-files": "2", "total-delete-files": "0", "total-files-size": "1000"},
            )
            for i in range(1, 26)
        ]
        small_table = _make_mock_table(snapshots=snaps)
        res_small = evaluate_table_health(small_table, "db.tiny_churn", now_ms=NOW_MS)
        assert res_small["eligible"] is False

        snaps_big = [
            SimpleNamespace(
                snapshot_id=i,
                timestamp_ms=NOW_MS - i * 1000,
                summary={
                    "total-data-files": "2",
                    "total-delete-files": "0",
                    "total-files-size": str(200 * 1024 * 1024),
                },
            )
            for i in range(1, 26)
        ]
        big_table = _make_mock_table(snapshots=snaps_big)
        res_big = evaluate_table_health(big_table, "db.big_churn", now_ms=NOW_MS)
        assert res_big["eligible"] is True
        assert res_big["severity"] == "warning"
        assert any("commits in last 24h" in r for r in res_big["reasons"])

    def test_snapshot_backstop_and_stale_branches_and_expected_properties(self):
        snaps = [
            SimpleNamespace(
                snapshot_id=i,
                timestamp_ms=NOW_MS - 10 * DAY_MS - i * 1000,
                summary={"total-data-files": "2", "total-delete-files": "0", "total-files-size": "1000"},
            )
            for i in range(1, 15)
        ]
        refs = {
            "main": SnapshotRef.model_validate({"snapshot-id": 14, "type": SnapshotRefType.BRANCH}),
            "staging_old": SnapshotRef.model_validate({"snapshot-id": 1, "type": SnapshotRefType.BRANCH}),
            "release_v1": SnapshotRef.model_validate({"snapshot-id": 1, "type": SnapshotRefType.TAG}),
        }
        table = _make_mock_table(snapshots=snaps, refs=refs, properties={"write.format.default": "parquet"})
        rules = HealthRules(
            max_snapshots=10,
            stale_branch_prefix="staging_",
            stale_branch_days=7,
            expected_properties={"history.expire.max-snapshot-age-ms": "432000000"},
        )
        res = evaluate_table_health(table, "db.complex", rules=rules, now_ms=NOW_MS)
        assert res["eligible"] is True
        assert res["snapshot_count"] == 14
        assert res["branch_refs"] == ["staging_old"]
        assert res["stale_branches"] == ["staging_old"]
        assert len(res["reasons"]) == 3

    def test_partition_aware_ignores_one_small_file_per_partition(self):
        rows = [
            {"content": 0, "file_size_in_bytes": 1000, "partition": {"day": f"2026-01-0{i}"}}
            for i in range(1, 7)
        ]
        table = _make_mock_table(
            summary={"total-data-files": "6", "total-delete-files": "0", "total-files-size": "6000"},
            files_rows=rows,
        )
        res_manifest = evaluate_table_health(table, "db.part", strategy="manifests", now_ms=NOW_MS)
        assert res_manifest["eligible"] is True

        res_part = evaluate_table_health(table, "db.part", strategy="partition_aware", now_ms=NOW_MS)
        assert res_part["eligible"] is False
        assert res_part["strategy_used"] == "partition_aware"

    def test_missing_summary_falls_back_to_manifests(self):
        rows = [{"content": 0, "file_size_in_bytes": 100, "partition": "p"} for _ in range(5)]
        table = _make_mock_table(summary={}, files_rows=rows)
        res = evaluate_table_health(table, "db.no_summary", strategy="summary", now_ms=NOW_MS)
        assert res["eligible"] is True
        assert res["strategy_used"] == "manifests"

    def test_manifests_without_partition_column_pyiceberg_08_compat(self):
        rows = [{"content": 0, "file_size_in_bytes": 100} for _ in range(5)]
        table = _make_mock_table(summary={}, files_rows=rows)
        res = evaluate_table_health(table, "db.no_part_col", strategy="manifests", now_ms=NOW_MS)
        assert res["eligible"] is True
        assert res["small_files"] == 5

    def test_invalid_strategy_raises(self):
        table = _make_mock_table()
        with pytest.raises(ValueError, match="Unsupported census strategy"):
            evaluate_table_health(table, "db.t", strategy="invalid")  # type: ignore[arg-type]

    def test_error_table_health_shape(self):
        rec = error_table_health("db.broken", RuntimeError("boom"), "prefilter")
        assert rec["eligible"] is False
        assert rec["severity"] == "critical"
        assert rec["error"] == "RuntimeError: boom"


class TestSqlCatalogIntegration:
    def test_real_sql_catalog_shapes(self, tmp_path):
        wh = tmp_path / "wh"
        wh.mkdir()
        catalog = SqlCatalog(
            "test_health",
            **{"uri": f"sqlite:///{tmp_path / 'catalog.db'}", "warehouse": f"file://{wh}"},
        )
        catalog.create_namespace("demo")

        schema = Schema(
            NestedField(1, "id", LongType(), required=False),
            NestedField(2, "bucket", StringType(), required=False),
            NestedField(3, "payload", StringType(), required=False),
        )
        pa_schema = pa.schema([("id", pa.int64()), ("bucket", pa.string()), ("payload", pa.string())])

        # Healthy table: 2 large-ish files
        t_ok = catalog.create_table("demo.healthy", schema=schema)
        t_ok.append(
            pa.table(
                {"id": list(range(200)), "bucket": ["a"] * 200, "payload": ["x" * 200] * 200},
                schema=pa_schema,
            )
        )

        # Many small files table
        t_small = catalog.create_table("demo.small_files", schema=schema)
        for i in range(6):
            t_small.append(pa.table({"id": [i], "bucket": ["a"], "payload": ["s"]}, schema=pa_schema))

        # Many snapshots table
        t_snaps = catalog.create_table("demo.many_snaps", schema=schema)
        for i in range(7):
            t_snaps.append(pa.table({"id": [i], "bucket": ["a"], "payload": ["x" * 500]}, schema=pa_schema))

        # Partitioned table with 1 small file per partition
        spec = PartitionSpec(
            PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="bucket")
        )
        t_part = catalog.create_table("demo.one_per_part", schema=schema, partition_spec=spec)
        for b in ["p1", "p2", "p3", "p4", "p5"]:
            t_part.append(pa.table({"id": [1], "bucket": [b], "payload": ["s"]}, schema=pa_schema))

        rules = HealthRules(small_file_bytes=4096, min_data_files=4, max_snapshots=5, max_recent_commits=100)

        h_ok = evaluate_table_health(catalog.load_table("demo.healthy"), "demo.healthy", rules=rules)
        assert h_ok["eligible"] is False
        assert h_ok["severity"] == "ok"

        h_small = evaluate_table_health(
            catalog.load_table("demo.small_files"), "demo.small_files", rules=rules
        )
        assert h_small["eligible"] is True
        assert any("data files" in r for r in h_small["reasons"])

        h_snaps = evaluate_table_health(catalog.load_table("demo.many_snaps"), "demo.many_snaps", rules=rules)
        assert h_snaps["eligible"] is True
        assert h_snaps["snapshot_count"] == 7
        assert any("snapshots" in r for r in h_snaps["reasons"])

        h_part_pa = evaluate_table_health(
            catalog.load_table("demo.one_per_part"),
            "demo.one_per_part",
            rules=rules,
            strategy="partition_aware",
        )
        assert h_part_pa["eligible"] is False
