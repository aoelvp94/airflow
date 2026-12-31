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

import fnmatch
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, TypedDict

import pyarrow.compute as pc
from pyiceberg.table.refs import SnapshotRefType

if TYPE_CHECKING:
    from pyiceberg.table import Table

HOUR_MS = 3_600_000
ICEBERG_ASSET_SCHEME = "iceberg"
ICEBERG_HEALTH_EVENT_SOURCE = "iceberg_table_health"
DAY_MS = 86_400_000

Severity = Literal["ok", "warning", "critical"]
CensusStrategy = Literal["prefilter", "manifests", "summary", "partition_aware"]
CENSUS_STRATEGIES: tuple[CensusStrategy, ...] = ("prefilter", "manifests", "summary", "partition_aware")


@dataclass(frozen=True)
class HealthRules:
    """
    Thresholds for evaluating Iceberg table maintenance health.

    All checks are read-only and rely solely on Iceberg metadata, snapshot
    summaries, refs, properties, and manifest files.
    """

    small_file_bytes: int = 32 * 1024 * 1024
    small_file_ratio: float = 0.5
    min_data_files: int = 4
    max_delete_files: int = 0
    critical_delete_files: int = 10
    max_snapshots: int = 100
    max_recent_commits: int = 20
    commit_window_hours: int = 24
    min_churn_table_bytes: int = 128 * 1024 * 1024
    stale_branch_prefix: str | None = None
    stale_branch_days: int | None = 7
    expected_properties: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.small_file_bytes <= 0:
            raise ValueError("small_file_bytes must be positive")
        if not 0.0 <= self.small_file_ratio <= 1.0:
            raise ValueError("small_file_ratio must be between 0.0 and 1.0")
        if self.min_data_files < 1:
            raise ValueError("min_data_files must be at least 1")
        if self.max_delete_files < 0:
            raise ValueError("max_delete_files must be non-negative")
        if self.critical_delete_files < 1:
            raise ValueError("critical_delete_files must be at least 1")
        if self.max_snapshots < 0:
            raise ValueError("max_snapshots must be non-negative")
        if self.max_recent_commits < 0:
            raise ValueError("max_recent_commits must be non-negative")
        if self.commit_window_hours <= 0:
            raise ValueError("commit_window_hours must be positive")
        if self.min_churn_table_bytes < 0:
            raise ValueError("min_churn_table_bytes must be non-negative")
        if self.stale_branch_days is not None and self.stale_branch_days < 0:
            raise ValueError("stale_branch_days must be non-negative")


DEFAULT_HEALTH_RULES = HealthRules()


class TableHealth(TypedDict):
    """JSON-serializable health summary for a single Iceberg table."""

    table: str
    eligible: bool
    severity: Severity
    reasons: list[str]
    snapshot_count: int
    recent_commits: int
    data_files: int
    delete_files: int
    small_files: int | None
    total_bytes: int
    manifest_count: int | None
    branch_refs: list[str]
    stale_branches: list[str]
    properties: dict[str, str]
    strategy_used: str
    error: str | None


def error_table_health(table_name: str, error: Exception, strategy: str) -> TableHealth:
    """Build a TableHealth record representing a per-table inspection failure."""
    message = f"{type(error).__name__}: {error}"
    return TableHealth(
        table=table_name,
        eligible=False,
        severity="critical",
        reasons=[f"inspection failed: {message}"],
        snapshot_count=0,
        recent_commits=0,
        data_files=0,
        delete_files=0,
        small_files=None,
        total_bytes=0,
        manifest_count=None,
        branch_refs=[],
        stale_branches=[],
        properties={},
        strategy_used=strategy,
        error=message,
    )


def matches_table_filter(table_name: str, include: str | None = None, exclude: str | None = None) -> bool:
    """Match a fully-qualified table name against optional fnmatch include/exclude patterns."""
    short_name = table_name.rsplit(".", 1)[-1]
    if include is not None and not (
        fnmatch.fnmatchcase(table_name, include) or fnmatch.fnmatchcase(short_name, include)
    ):
        return False
    if exclude is not None and (
        fnmatch.fnmatchcase(table_name, exclude) or fnmatch.fnmatchcase(short_name, exclude)
    ):
        return False
    return True


def _partition_key(value: object) -> tuple[tuple[str, str], ...] | tuple[str]:
    if isinstance(value, dict):
        return tuple(sorted((str(k), str(v)) for k, v in value.items()))
    return (str(value),)


def _summary_file_stats(table: Table) -> dict[str, int] | None:
    snapshot = table.current_snapshot()
    if snapshot is None:
        return {"data_files": 0, "delete_files": 0, "total_bytes": 0}
    summary = snapshot.summary
    if summary is None:
        return None
    try:
        raw_data = summary["total-data-files"]
        raw_deletes = summary["total-delete-files"]
        raw_bytes = summary["total-files-size"]
        if raw_data is None or raw_deletes is None or raw_bytes is None:
            return None
        return {
            "data_files": int(raw_data),
            "delete_files": int(raw_deletes),
            "total_bytes": int(raw_bytes),
        }
    except (KeyError, TypeError, ValueError):
        return None


def _manifest_file_stats(table: Table, rules: HealthRules) -> dict[str, int]:
    files = table.inspect.files()
    stats = {
        "data_files": 0,
        "delete_files": 0,
        "small_files": 0,
        "total_bytes": 0,
        "compactable_partitions": 0,
    }
    if not files.num_rows:
        return stats

    content = files.column("content")
    data = files.filter(pc.equal(content, 0))
    stats["delete_files"] = files.num_rows - data.num_rows
    stats["data_files"] = data.num_rows
    if not data.num_rows:
        return stats

    sizes = data.column("file_size_in_bytes")
    stats["small_files"] = pc.sum(pc.less(sizes, rules.small_file_bytes)).as_py() or 0
    stats["total_bytes"] = pc.sum(sizes).as_py() or 0

    per_partition: dict[tuple, list[int]] = {}
    partitions_col = (
        data.column("partition").to_pylist() if "partition" in data.column_names else [None] * data.num_rows
    )
    for part, size in zip(partitions_col, sizes.to_pylist()):
        counts = per_partition.setdefault(_partition_key(part), [0, 0])
        counts[0] += 1
        counts[1] += int(size < rules.small_file_bytes)
    stats["compactable_partitions"] = sum(
        1
        for n, small in per_partition.values()
        if small >= 2 and n >= rules.min_data_files and small / n >= rules.small_file_ratio
    )
    return stats


def _stale_branches(table: Table, rules: HealthRules, now_ms: int) -> tuple[list[str], list[str]]:
    branches: list[str] = []
    stale: list[str] = []
    for name, ref in table.metadata.refs.items():
        if name == "main" or ref.snapshot_ref_type != SnapshotRefType.BRANCH:
            continue
        branches.append(name)
        if rules.stale_branch_days is None:
            continue
        if rules.stale_branch_prefix is not None and not name.startswith(rules.stale_branch_prefix):
            continue
        head = table.metadata.snapshot_by_id(ref.snapshot_id)
        if head is None:
            continue
        if now_ms - head.timestamp_ms >= rules.stale_branch_days * DAY_MS:
            stale.append(name)
    return sorted(branches), sorted(stale)


def _decide(
    table_name: str,
    table: Table,
    rules: HealthRules,
    now_ms: int,
    *,
    data_files: int,
    delete_files: int,
    small_files: int | None,
    total_bytes: int,
    small_file_hit: bool,
    small_file_critical: bool,
    manifest_count: int | None,
    strategy_used: str,
) -> TableHealth:
    snapshots = table.metadata.snapshots
    snapshot_count = len(snapshots)
    commit_cutoff = now_ms - rules.commit_window_hours * HOUR_MS
    recent_commits = sum(1 for snap in snapshots if snap.timestamp_ms >= commit_cutoff)
    branches, stale = _stale_branches(table, rules, now_ms)
    properties = dict(table.properties)

    reasons: list[str] = []
    levels: list[Severity] = []

    if delete_files > rules.max_delete_files:
        reasons.append(f"{delete_files} delete file(s) present (threshold: {rules.max_delete_files})")
        levels.append("critical" if delete_files >= rules.critical_delete_files else "warning")

    if small_file_hit:
        if small_files is None:
            avg_bytes = total_bytes // max(data_files, 1)
            reasons.append(
                f"{data_files} data files (avg {avg_bytes} bytes, threshold {rules.small_file_bytes} bytes)"
            )
        else:
            reasons.append(f"{small_files}/{data_files} data files below {rules.small_file_bytes} bytes")
        levels.append("critical" if small_file_critical else "warning")

    if recent_commits > rules.max_recent_commits and total_bytes >= rules.min_churn_table_bytes:
        reasons.append(
            f"{recent_commits} commits in last {rules.commit_window_hours}h on {total_bytes} bytes "
            f"(threshold: {rules.max_recent_commits})"
        )
        levels.append("critical" if recent_commits > 2 * rules.max_recent_commits else "warning")

    if snapshot_count > rules.max_snapshots:
        reasons.append(f"{snapshot_count} snapshots (threshold: {rules.max_snapshots})")
        levels.append("critical" if snapshot_count > 2 * rules.max_snapshots else "warning")

    if stale:
        reasons.append(f"stale branches: {', '.join(stale)}")
        levels.append("warning")

    if rules.expected_properties:
        mismatched = sorted(k for k, v in rules.expected_properties.items() if properties.get(k) != v)
        if mismatched:
            reasons.append(f"properties not matching expected values: {', '.join(mismatched)}")
            levels.append("warning")

    severity: Severity = "critical" if "critical" in levels else "warning" if levels else "ok"
    return TableHealth(
        table=table_name,
        eligible=bool(reasons),
        severity=severity,
        reasons=reasons,
        snapshot_count=snapshot_count,
        recent_commits=recent_commits,
        data_files=data_files,
        delete_files=delete_files,
        small_files=small_files,
        total_bytes=total_bytes,
        manifest_count=manifest_count,
        branch_refs=branches,
        stale_branches=stale,
        properties=properties,
        strategy_used=strategy_used,
        error=None,
    )


def evaluate_table_health(
    table: Table,
    table_name: str,
    *,
    rules: HealthRules = DEFAULT_HEALTH_RULES,
    strategy: CensusStrategy = "prefilter",
    now_ms: int | None = None,
) -> TableHealth:
    """Evaluate read-only health metrics and maintenance eligibility for an Iceberg table."""
    if strategy not in CENSUS_STRATEGIES:
        raise ValueError(f"Unsupported census strategy {strategy!r}; expected one of {CENSUS_STRATEGIES}")

    effective_now = now_ms if now_ms is not None else int(time.time() * 1000)

    if strategy == "summary":
        stats = _summary_file_stats(table)
        if stats is not None:
            n = stats["data_files"]
            avg_small = n > 0 and stats["total_bytes"] / n < rules.small_file_bytes
            return _decide(
                table_name,
                table,
                rules,
                effective_now,
                data_files=n,
                delete_files=stats["delete_files"],
                small_files=None,
                total_bytes=stats["total_bytes"],
                small_file_hit=n >= rules.min_data_files and avg_small,
                small_file_critical=False,
                manifest_count=None,
                strategy_used="summary",
            )
        strategy = "manifests"

    if strategy == "prefilter":
        stats = _summary_file_stats(table)
        if stats is not None:
            n = stats["data_files"]
            total = stats["total_bytes"]
            threshold = rules.small_file_bytes
            settled: bool | None = None
            critical = False
            if n < rules.min_data_files:
                settled = False
            else:
                min_small = max(0, n - total // threshold)
                max_small = n if total < n * threshold else n - 1
                if min_small / n >= rules.small_file_ratio:
                    settled = True
                    critical = min_small / n >= 0.8
                elif max_small / n < rules.small_file_ratio:
                    settled = False
            if settled is not None:
                return _decide(
                    table_name,
                    table,
                    rules,
                    effective_now,
                    data_files=n,
                    delete_files=stats["delete_files"],
                    small_files=None,
                    total_bytes=total,
                    small_file_hit=settled,
                    small_file_critical=critical,
                    manifest_count=None,
                    strategy_used="prefilter_summary",
                )
        manifest_stats = _manifest_file_stats(table, rules)
        n = manifest_stats["data_files"]
        ratio = manifest_stats["small_files"] / n if n else 0.0
        return _decide(
            table_name,
            table,
            rules,
            effective_now,
            data_files=n,
            delete_files=manifest_stats["delete_files"],
            small_files=manifest_stats["small_files"],
            total_bytes=manifest_stats["total_bytes"],
            small_file_hit=n >= rules.min_data_files and ratio >= rules.small_file_ratio,
            small_file_critical=ratio >= 0.8,
            manifest_count=table.inspect.manifests().num_rows,
            strategy_used="prefilter_manifests",
        )

    manifest_stats = _manifest_file_stats(table, rules)
    n = manifest_stats["data_files"]
    ratio = manifest_stats["small_files"] / n if n else 0.0
    if strategy == "partition_aware":
        small_file_hit = manifest_stats["compactable_partitions"] > 0
        used = "partition_aware"
    else:
        small_file_hit = n >= rules.min_data_files and ratio >= rules.small_file_ratio
        used = "manifests"

    return _decide(
        table_name,
        table,
        rules,
        effective_now,
        data_files=n,
        delete_files=manifest_stats["delete_files"],
        small_files=manifest_stats["small_files"],
        total_bytes=manifest_stats["total_bytes"],
        small_file_hit=small_file_hit,
        small_file_critical=ratio >= 0.8,
        manifest_count=table.inspect.manifests().num_rows,
        strategy_used=used,
    )


def iceberg_asset_uri(table_name: str, iceberg_conn_id: str | None = None) -> str:
    """Build a canonical iceberg:// asset URI for an Iceberg table."""
    if iceberg_conn_id:
        return f"{ICEBERG_ASSET_SCHEME}://{iceberg_conn_id}/{table_name}"
    return f"{ICEBERG_ASSET_SCHEME}://{table_name}"


def health_event_extra(
    health: TableHealth,
    *,
    iceberg_conn_id: str | None = None,
) -> dict[str, Any]:
    """Build compact JSON-serializable asset event extra metadata from a TableHealth record."""
    return {
        "source": ICEBERG_HEALTH_EVENT_SOURCE,
        "iceberg_conn_id": iceberg_conn_id,
        "table": health["table"],
        "eligible": health["eligible"],
        "severity": health["severity"],
        "reasons": list(health["reasons"]),
        "snapshot_count": health["snapshot_count"],
        "recent_commits": health["recent_commits"],
        "data_files": health["data_files"],
        "delete_files": health["delete_files"],
        "small_files": health["small_files"],
        "total_bytes": health["total_bytes"],
        "manifest_count": health["manifest_count"],
        "stale_branches": list(health["stale_branches"]),
        "strategy_used": health["strategy_used"],
        "error": health["error"],
    }
