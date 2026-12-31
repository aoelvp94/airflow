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

from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from airflow.api_fastapi.common.db.common import _get_session
from airflow.models.asset import AssetEvent, AssetModel
from airflow.providers.apache.iceberg.health import ICEBERG_HEALTH_EVENT_SOURCE
from airflow.providers.apache.iceberg.plugins.health import (
    IcebergHealthPlugin,
    create_health_app,
    query_latest_table_health,
)


@pytest.fixture
def asset_session():
    engine = create_engine(
        "sqlite:///:memory:", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    AssetModel.__table__.create(engine)
    AssetEvent.__table__.create(engine)
    factory = sessionmaker(bind=engine)
    with factory() as session:
        a_ok = AssetModel(uri="iceberg://conn1/analytics.healthy", name="iceberg://conn1/analytics.healthy")
        a_crit = AssetModel(uri="iceberg://conn1/analytics.skewed", name="iceberg://conn1/analytics.skewed")
        a_warn = AssetModel(uri="iceberg://conn2/analytics.snaps", name="iceberg://conn2/analytics.snaps")
        a_other = AssetModel(uri="s3://bucket/unrelated", name="s3://bucket/unrelated")
        session.add_all([a_ok, a_crit, a_warn, a_other])
        session.flush()

        # Older critical event on analytics.healthy, superseded by newer ok event
        session.add(
            AssetEvent(
                asset_id=a_ok.id,
                extra={
                    "source": ICEBERG_HEALTH_EVENT_SOURCE,
                    "iceberg_conn_id": "conn1",
                    "table": "analytics.healthy",
                    "eligible": True,
                    "severity": "critical",
                    "reasons": ["old issue"],
                },
                timestamp=datetime(2026, 12, 29, 10, 0, tzinfo=UTC),
                source_dag_id="census_dag",
            )
        )
        session.flush()
        session.add(
            AssetEvent(
                asset_id=a_ok.id,
                extra={
                    "source": ICEBERG_HEALTH_EVENT_SOURCE,
                    "iceberg_conn_id": "conn1",
                    "table": "analytics.healthy",
                    "eligible": False,
                    "severity": "ok",
                    "reasons": [],
                    "data_files": 2,
                    "delete_files": 0,
                    "snapshot_count": 2,
                    "total_bytes": 50000,
                    "strategy_used": "prefilter_summary",
                },
                timestamp=datetime(2026, 12, 30, 10, 0, tzinfo=UTC),
                source_dag_id="census_dag",
            )
        )
        session.add(
            AssetEvent(
                asset_id=a_crit.id,
                extra={
                    "source": ICEBERG_HEALTH_EVENT_SOURCE,
                    "iceberg_conn_id": "conn1",
                    "table": "analytics.skewed",
                    "eligible": True,
                    "severity": "critical",
                    "reasons": ["5/6 data files below 16384 bytes"],
                    "data_files": 6,
                    "small_files": 5,
                    "delete_files": 0,
                    "snapshot_count": 6,
                    "total_bytes": 212000,
                    "strategy_used": "prefilter_manifests",
                },
                timestamp=datetime(2026, 12, 30, 10, 5, tzinfo=UTC),
                source_dag_id="census_dag",
            )
        )
        session.add(
            AssetEvent(
                asset_id=a_warn.id,
                extra={
                    "source": ICEBERG_HEALTH_EVENT_SOURCE,
                    "iceberg_conn_id": "conn2",
                    "table": "analytics.snaps",
                    "eligible": True,
                    "severity": "warning",
                    "reasons": ["12 snapshots (threshold: 10)"],
                    "data_files": 12,
                    "delete_files": 0,
                    "snapshot_count": 12,
                    "total_bytes": 300000,
                    "strategy_used": "prefilter_manifests",
                },
                timestamp=datetime(2026, 12, 30, 10, 6, tzinfo=UTC),
                source_dag_id="census_dag",
            )
        )
        session.add(
            AssetEvent(
                asset_id=a_other.id,
                extra={"severity": "critical"},
                timestamp=datetime(2026, 12, 30, 10, 7, tzinfo=UTC),
            )
        )
        session.commit()
        yield session


class TestIcebergHealthPluginQuery:
    def test_latest_event_per_table_and_sorting(self, asset_session):
        payload = query_latest_table_health(asset_session)
        assert payload["summary"] == {"total": 3, "critical": 1, "warning": 1, "ok": 1, "eligible": 2}
        assert [t["table"] for t in payload["tables"]] == [
            "analytics.skewed",
            "analytics.snaps",
            "analytics.healthy",
        ]
        assert payload["tables"][2]["severity"] == "ok"
        assert payload["tables"][2]["eligible"] is False

    def test_filters(self, asset_session):
        assert [
            t["table"] for t in query_latest_table_health(asset_session, severity="critical")["tables"]
        ] == ["analytics.skewed"]
        assert [
            t["table"] for t in query_latest_table_health(asset_session, eligible_only=True)["tables"]
        ] == [
            "analytics.skewed",
            "analytics.snaps",
        ]
        assert [t["table"] for t in query_latest_table_health(asset_session, conn_id="conn2")["tables"]] == [
            "analytics.snaps"
        ]
        assert [t["table"] for t in query_latest_table_health(asset_session, search="skew")["tables"]] == [
            "analytics.skewed"
        ]


class TestIcebergHealthFastAPIApp:
    def test_routes_html_and_json(self, asset_session):
        app = create_health_app()
        app.dependency_overrides[_get_session] = lambda: asset_session
        for route in app.routes:
            if hasattr(route, "dependant"):
                for dep in route.dependant.dependencies:
                    if dep.call is not None and dep.call.__name__ == "inner":
                        app.dependency_overrides[dep.call] = lambda: None

        client = TestClient(app)
        resp_html = client.get("/")
        assert resp_html.status_code == 200
        assert "Iceberg Table Health" in resp_html.text

        resp_api = client.get("/api/tables?eligible_only=true")
        assert resp_api.status_code == 200
        body = resp_api.json()
        assert body["summary"]["total"] == 3
        assert len(body["tables"]) == 2

    def test_plugin_metadata(self):
        assert IcebergHealthPlugin.name == "iceberg_table_health"
        assert len(IcebergHealthPlugin.fastapi_apps) == 1
        assert IcebergHealthPlugin.fastapi_apps[0]["url_prefix"] == "/iceberg-health"
        assert len(IcebergHealthPlugin.external_views) == 1
        assert IcebergHealthPlugin.external_views[0]["url_route"] == "iceberg-health"
        assert IcebergHealthPlugin.external_views[0]["category"] == "browse"
