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

from collections.abc import Sequence
from functools import cached_property
from typing import TYPE_CHECKING, Any, Literal

from airflow.providers.apache.iceberg.health import (
    CENSUS_STRATEGIES,
    CensusStrategy,
    HealthRules,
    TableHealth,
    health_event_extra,
    iceberg_asset_uri,
)
from airflow.providers.apache.iceberg.hooks.iceberg import IcebergHook
from airflow.providers.common.compat.sdk import Asset, AssetAlias, BaseOperator

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context

DEFAULT_ASSET_ALIAS_NAME = "iceberg_table_health"


class IcebergTableHealthOperator(BaseOperator):
    """
    Run a read-only health census across Iceberg tables in a namespace.

    Returns a JSON-serializable list of :class:`~airflow.providers.apache.iceberg.health.TableHealth`
    dictionaries via XCom so downstream tasks can fan out per table with ``.expand()``.
    When ``emit_asset_events=True``, emits one Airflow asset event per inspected table under
    an ``iceberg://`` URI with the health metrics attached as event metadata.

    :param namespace: Iceberg namespace to inspect. Optional when ``tables`` contains
        fully-qualified ``namespace.table`` identifiers.
    :param tables: Explicit table names to inspect instead of listing the entire namespace.
        Unqualified names are resolved under ``namespace``.
    :param include: Optional ``fnmatch`` pattern to include matching tables.
    :param exclude: Optional ``fnmatch`` pattern to exclude matching tables.
    :param iceberg_conn_id: Airflow connection ID for the Iceberg catalog.
    :param rules: Optional :class:`~airflow.providers.apache.iceberg.health.HealthRules`
        defining maintenance eligibility thresholds.
    :param strategy: Census strategy: ``"prefilter"`` (default), ``"manifests"``,
        ``"summary"``, or ``"partition_aware"``.
    :param only_eligible: When ``True``, return only tables flagged as eligible for maintenance.
    :param on_error: Per-table failure handling: ``"warn"`` (default, record error and continue)
        or ``"raise"`` (fail the task on the first table error).
    :param emit_asset_events: When ``True``, emit one ``iceberg://`` asset event per inspected
        table with its health summary in ``extra``. Defaults to ``False``.
    :param asset_alias_name: Name of the :class:`~airflow.sdk.AssetAlias` attached as an outlet
        when ``emit_asset_events=True``. Defaults to ``"iceberg_table_health"``.
    """

    template_fields: Sequence[str] = ("namespace", "tables", "include", "exclude", "iceberg_conn_id")

    def __init__(
        self,
        *,
        namespace: str | None = None,
        tables: Sequence[str] | None = None,
        include: str | None = None,
        exclude: str | None = None,
        iceberg_conn_id: str = IcebergHook.default_conn_name,
        rules: HealthRules | None = None,
        strategy: CensusStrategy = "prefilter",
        only_eligible: bool = False,
        on_error: Literal["warn", "raise"] = "warn",
        emit_asset_events: bool = False,
        asset_alias_name: str = DEFAULT_ASSET_ALIAS_NAME,
        **kwargs: Any,
    ) -> None:
        if emit_asset_events:
            existing_outlets = list(kwargs.get("outlets") or [])
            alias = AssetAlias(name=asset_alias_name)
            if not any(isinstance(o, AssetAlias) and o.name == asset_alias_name for o in existing_outlets):
                existing_outlets.append(alias)
            kwargs["outlets"] = existing_outlets
        super().__init__(**kwargs)
        if namespace is None and tables is None:
            raise ValueError("Either 'namespace' or 'tables' must be provided")
        if strategy not in CENSUS_STRATEGIES:
            raise ValueError(f"Unsupported census strategy {strategy!r}; expected one of {CENSUS_STRATEGIES}")
        if on_error not in ("warn", "raise"):
            raise ValueError(f"Unsupported on_error mode {on_error!r}; expected 'warn' or 'raise'")

        self.namespace = namespace
        self.tables = tables
        self.include = include
        self.exclude = exclude
        self.iceberg_conn_id = iceberg_conn_id
        self.rules = rules
        self.strategy: CensusStrategy = strategy
        self.only_eligible = only_eligible
        self.on_error: Literal["warn", "raise"] = on_error
        self.emit_asset_events = emit_asset_events
        self.asset_alias_name = asset_alias_name

    @cached_property
    def hook(self) -> IcebergHook:
        return IcebergHook(iceberg_conn_id=self.iceberg_conn_id)

    def _emit_events(self, context: Context, results: Sequence[TableHealth]) -> None:
        outlet_events = context.get("outlet_events")
        if outlet_events is None:
            return
        alias = AssetAlias(name=self.asset_alias_name)
        accessor = outlet_events[alias]
        for row in results:
            uri = iceberg_asset_uri(row["table"], self.iceberg_conn_id)
            accessor.add(
                Asset(uri=uri),
                extra=health_event_extra(row, iceberg_conn_id=self.iceberg_conn_id),
            )

    def execute(self, context: Context) -> list[TableHealth]:
        results = self.hook.namespace_health(
            namespace=self.namespace,
            tables=self.tables,
            include=self.include,
            exclude=self.exclude,
            rules=self.rules,
            strategy=self.strategy,
            on_error=self.on_error,
        )
        if self.emit_asset_events:
            self._emit_events(context, results)
        eligible = [row for row in results if row["eligible"]]
        critical = sum(1 for row in results if row["severity"] == "critical")
        warning = sum(1 for row in results if row["severity"] == "warning")
        errors = sum(1 for row in results if row["error"] is not None)
        self.log.info(
            "Iceberg table health census inspected %d table(s): %d eligible (%d critical, %d warning, %d errors)",
            len(results),
            len(eligible),
            critical,
            warning,
            errors,
        )
        return eligible if self.only_eligible else results
