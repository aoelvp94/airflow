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

from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

from sqlalchemy import func, select
from sqlalchemy.orm import Session  # noqa: TC002

from airflow.providers.apache.iceberg.health import ICEBERG_ASSET_SCHEME, ICEBERG_HEALTH_EVENT_SOURCE
from airflow.providers.apache.iceberg.version_compat import AIRFLOW_V_3_1_PLUS
from airflow.providers.common.compat.sdk import AirflowPlugin, conf

if TYPE_CHECKING:
    from fastapi import FastAPI

    from airflow.plugins_manager import ExternalViewDict, FastAPIAppDict

_PLUGIN_PREFIX = "/iceberg-health"
_SEVERITY_ORDER = {"critical": 0, "warning": 1, "ok": 2}
_DASHBOARD_HTML = '<!DOCTYPE html>\n<html lang="en">\n<head>\n<meta charset="utf-8" />\n<meta name="viewport" content="width=device-width, initial-scale=1" />\n<title>Iceberg Table Health</title>\n<style>\n  :root {\n    --bg: #f8fafc; --card: #ffffff; --border: #e2e8f0; --text: #0f172a; --muted: #64748b;\n    --ok-bg: #dcfce7; --ok-fg: #166534;\n    --warn-bg: #fef9c3; --warn-fg: #854d0e;\n    --crit-bg: #fee2e2; --crit-fg: #991b1b;\n    --accent: #017cee;\n  }\n  * { box-sizing: border-box; }\n  body { margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: var(--bg); color: var(--text); font-size: 14px; }\n  .wrap { max-width: 1360px; margin: 0 auto; padding: 20px 24px 36px; }\n  header { display: flex; justify-content: space-between; align-items: baseline; flex-wrap: wrap; gap: 12px; margin-bottom: 18px; }\n  h1 { margin: 0; font-size: 20px; font-weight: 600; }\n  .subtitle { color: var(--muted); font-size: 13px; }\n  .cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 12px; margin-bottom: 18px; }\n  .card { background: var(--card); border: 1px solid var(--border); border-radius: 8px; padding: 14px 16px; }\n  .card-label { font-size: 12px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.04em; }\n  .card-val { font-size: 26px; font-weight: 700; margin-top: 4px; }\n  .card-val.crit { color: var(--crit-fg); }\n  .card-val.warn { color: var(--warn-fg); }\n  .card-val.ok { color: var(--ok-fg); }\n  .controls { display: flex; flex-wrap: wrap; gap: 10px; align-items: center; margin-bottom: 14px; }\n  input[type="search"], select { padding: 7px 10px; border: 1px solid var(--border); border-radius: 6px; background: var(--card); color: var(--text); font-size: 13px; }\n  input[type="search"] { min-width: 240px; }\n  label.toggle { display: inline-flex; align-items: center; gap: 6px; font-size: 13px; cursor: pointer; }\n  button { padding: 7px 12px; border: 1px solid var(--border); border-radius: 6px; background: var(--card); color: var(--text); font-size: 13px; cursor: pointer; }\n  button:hover { border-color: var(--accent); color: var(--accent); }\n  .table-wrap { background: var(--card); border: 1px solid var(--border); border-radius: 8px; overflow-x: auto; }\n  table { width: 100%; border-collapse: collapse; }\n  th, td { text-align: left; padding: 10px 12px; border-bottom: 1px solid var(--border); vertical-align: top; }\n  th { font-size: 12px; text-transform: uppercase; letter-spacing: 0.03em; color: var(--muted); background: #f1f5f9; white-space: nowrap; }\n  tr:last-child td { border-bottom: none; }\n  .badge { display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 12px; font-weight: 600; text-transform: uppercase; }\n  .badge.ok { background: var(--ok-bg); color: var(--ok-fg); }\n  .badge.warning { background: var(--warn-bg); color: var(--warn-fg); }\n  .badge.critical { background: var(--crit-bg); color: var(--crit-fg); }\n  .mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12.5px; }\n  .reasons { margin: 0; padding-left: 16px; }\n  .reasons li { margin-bottom: 2px; }\n  .muted { color: var(--muted); font-size: 12px; }\n  .empty { padding: 36px; text-align: center; color: var(--muted); }\n</style>\n</head>\n<body>\n<div class="wrap">\n  <header>\n    <div>\n      <h1>Iceberg Table Health</h1>\n      <div class="subtitle">Latest read-only census emitted via Airflow <code>iceberg://</code> asset events</div>\n    </div>\n    <div class="muted" id="status">Loading...</div>\n  </header>\n\n  <section class="cards">\n    <div class="card"><div class="card-label">Tables</div><div class="card-val" id="c-total">-</div></div>\n    <div class="card"><div class="card-label">Critical</div><div class="card-val crit" id="c-crit">-</div></div>\n    <div class="card"><div class="card-label">Warning</div><div class="card-val warn" id="c-warn">-</div></div>\n    <div class="card"><div class="card-label">Healthy</div><div class="card-val ok" id="c-ok">-</div></div>\n    <div class="card"><div class="card-label">Eligible</div><div class="card-val" id="c-elig">-</div></div>\n  </section>\n\n  <section class="controls">\n    <input id="search" type="search" placeholder="Filter by table or URI..." />\n    <select id="severity">\n      <option value="">All severities</option>\n      <option value="critical">Critical</option>\n      <option value="warning">Warning</option>\n      <option value="ok">OK</option>\n    </select>\n    <label class="toggle"><input id="eligible-only" type="checkbox" /> Eligible only</label>\n    <button id="refresh" type="button">Refresh</button>\n  </section>\n\n  <div class="table-wrap">\n    <table>\n      <thead>\n        <tr>\n          <th>Table</th>\n          <th>Severity</th>\n          <th>Reasons</th>\n          <th>Data / Small / Delete Files</th>\n          <th>Snapshots</th>\n          <th>Total Size</th>\n          <th>Strategy</th>\n          <th>Last Checked</th>\n        </tr>\n      </thead>\n      <tbody id="tbody">\n        <tr><td colspan="8" class="empty">Loading table health...</td></tr>\n      </tbody>\n    </table>\n  </div>\n</div>\n<script>\nconst apiBase = window.location.pathname.replace(/\\/+$/, "");\nfunction fmtBytes(n) {\n  if (n == null) return "-";\n  const units = ["B", "KiB", "MiB", "GiB", "TiB"];\n  let v = Number(n), i = 0;\n  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }\n  return (i === 0 ? v : v.toFixed(1)) + " " + units[i];\n}\nfunction esc(s) {\n  return String(s ?? "").replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", \'"\': "&quot;" }[c]));\n}\nasync function load() {\n  const params = new URLSearchParams();\n  const q = document.getElementById("search").value.trim();\n  const sev = document.getElementById("severity").value;\n  const elig = document.getElementById("eligible-only").checked;\n  if (q) params.set("search", q);\n  if (sev) params.set("severity", sev);\n  if (elig) params.set("eligible_only", "true");\n  const statusEl = document.getElementById("status");\n  try {\n    const resp = await fetch(apiBase + "/api/tables?" + params.toString(), { credentials: "same-origin" });\n    if (!resp.ok) throw new Error("HTTP " + resp.status);\n    const data = await resp.json();\n    document.getElementById("c-total").textContent = data.summary.total;\n    document.getElementById("c-crit").textContent = data.summary.critical;\n    document.getElementById("c-warn").textContent = data.summary.warning;\n    document.getElementById("c-ok").textContent = data.summary.ok;\n    document.getElementById("c-elig").textContent = data.summary.eligible;\n    const tbody = document.getElementById("tbody");\n    if (!data.tables.length) {\n      tbody.innerHTML = \'<tr><td colspan="8" class="empty">No Iceberg table health events found. Run IcebergTableHealthOperator with emit_asset_events=True.</td></tr>\';\n    } else {\n      tbody.innerHTML = data.tables.map(r => {\n        const reasons = (r.reasons && r.reasons.length)\n          ? \'<ul class="reasons">\' + r.reasons.map(x => \'<li>\' + esc(x) + \'</li>\').join("") + \'</ul>\'\n          : \'<span class="muted">None</span>\';\n        const small = r.small_files == null ? "-" : r.small_files;\n        const ts = r.timestamp ? new Date(r.timestamp).toLocaleString() : "-";\n        const src = r.source_dag_id ? \'<div class="muted">\' + esc(r.source_dag_id) + \'</div>\' : "";\n        const conn = r.iceberg_conn_id ? \'<div class="muted">\' + esc(r.iceberg_conn_id) + \'</div>\' : "";\n        return \'<tr>\'\n          + \'<td><div class="mono">\' + esc(r.table) + \'</div>\' + conn + \'</td>\'\n          + \'<td><span class="badge \' + esc(r.severity) + \'">\' + esc(r.severity) + \'</span></td>\'\n          + \'<td>\' + reasons + \'</td>\'\n          + \'<td class="mono">\' + esc(r.data_files) + \' / \' + esc(small) + \' / \' + esc(r.delete_files) + \'</td>\'\n          + \'<td class="mono">\' + esc(r.snapshot_count) + \'</td>\'\n          + \'<td class="mono">\' + fmtBytes(r.total_bytes) + \'</td>\'\n          + \'<td class="mono">\' + esc(r.strategy_used) + \'</td>\'\n          + \'<td><div>\' + esc(ts) + \'</div>\' + src + \'</td>\'\n          + \'</tr>\';\n      }).join("");\n    }\n    statusEl.textContent = "Updated " + new Date().toLocaleTimeString();\n  } catch (err) {\n    statusEl.textContent = "Error: " + err.message;\n  }\n}\ndocument.getElementById("search").addEventListener("input", load);\ndocument.getElementById("severity").addEventListener("change", load);\ndocument.getElementById("eligible-only").addEventListener("change", load);\ndocument.getElementById("refresh").addEventListener("click", load);\nload();\n</script>\n</body>\n</html>\n'


def _get_base_url_path(path: str) -> str:
    base_url = conf.get("api", "base_url", fallback="/")
    base_path = urlsplit(base_url).path if base_url.startswith(("http://", "https://")) else base_url
    return base_path.rstrip("/") + path


def query_latest_table_health(
    session: Session,
    *,
    severity: str | None = None,
    eligible_only: bool = False,
    conn_id: str | None = None,
    search: str | None = None,
) -> dict[str, Any]:
    """Return latest Iceberg table health records stored in Airflow AssetEvent metadata."""
    from airflow.models.asset import AssetEvent, AssetModel

    latest_subq = (
        select(
            AssetEvent.asset_id,
            func.max(AssetEvent.id).label("max_id"),
        )
        .join(AssetModel, AssetModel.id == AssetEvent.asset_id)
        .where(AssetModel.uri.like(f"{ICEBERG_ASSET_SCHEME}://%"))
        .group_by(AssetEvent.asset_id)
        .subquery()
    )

    stmt = (
        select(AssetModel.uri, AssetEvent)
        .join(latest_subq, AssetModel.id == latest_subq.c.asset_id)
        .join(AssetEvent, AssetEvent.id == latest_subq.c.max_id)
    )

    all_records: list[dict[str, Any]] = []
    for uri, event in session.execute(stmt).all():
        extra = event.extra if isinstance(event.extra, dict) else {}
        if extra.get("source") != ICEBERG_HEALTH_EVENT_SOURCE and "severity" not in extra:
            continue
        rec_severity = str(extra.get("severity", "ok"))
        all_records.append(
            {
                "uri": uri,
                "table": str(extra.get("table") or uri.removeprefix(f"{ICEBERG_ASSET_SCHEME}://")),
                "iceberg_conn_id": extra.get("iceberg_conn_id"),
                "eligible": bool(extra.get("eligible", False)),
                "severity": rec_severity,
                "reasons": list(extra.get("reasons") or []),
                "snapshot_count": extra.get("snapshot_count"),
                "recent_commits": extra.get("recent_commits"),
                "data_files": extra.get("data_files"),
                "delete_files": extra.get("delete_files"),
                "small_files": extra.get("small_files"),
                "total_bytes": extra.get("total_bytes"),
                "manifest_count": extra.get("manifest_count"),
                "stale_branches": list(extra.get("stale_branches") or []),
                "strategy_used": extra.get("strategy_used"),
                "error": extra.get("error"),
                "timestamp": event.timestamp.isoformat() if event.timestamp else None,
                "source_dag_id": event.source_dag_id,
                "source_task_id": event.source_task_id,
                "source_run_id": event.source_run_id,
            }
        )

    summary = {
        "total": len(all_records),
        "critical": sum(1 for r in all_records if r["severity"] == "critical"),
        "warning": sum(1 for r in all_records if r["severity"] == "warning"),
        "ok": sum(1 for r in all_records if r["severity"] == "ok"),
        "eligible": sum(1 for r in all_records if r["eligible"]),
    }

    filtered = all_records
    if severity:
        filtered = [r for r in filtered if r["severity"] == severity]
    if eligible_only:
        filtered = [r for r in filtered if r["eligible"]]
    if conn_id:
        filtered = [r for r in filtered if r["iceberg_conn_id"] == conn_id]
    if search:
        needle = search.lower()
        filtered = [r for r in filtered if needle in r["table"].lower() or needle in r["uri"].lower()]

    filtered.sort(key=lambda r: (_SEVERITY_ORDER.get(r["severity"], 9), r["table"]))
    return {"summary": summary, "tables": filtered}


def create_health_app() -> FastAPI:
    """Create the FastAPI app serving the Iceberg table health view and JSON API."""
    from fastapi import Depends, FastAPI
    from fastapi.responses import HTMLResponse

    from airflow.api_fastapi.common.db.common import _get_session
    from airflow.api_fastapi.core_api.security import requires_access_asset

    app = FastAPI(
        title="Iceberg Table Health",
        description="Read-only table health overview sourced from Iceberg asset events.",
    )

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    def health_page() -> HTMLResponse:
        return HTMLResponse(content=_DASHBOARD_HTML)

    @app.get(
        "/api/tables",
        dependencies=[Depends(requires_access_asset(method="GET"))],
    )
    def list_table_health(
        session: Session = Depends(_get_session),
        severity: str | None = None,
        eligible_only: bool = False,
        conn_id: str | None = None,
        search: str | None = None,
    ) -> dict[str, Any]:
        return query_latest_table_health(
            session,
            severity=severity,
            eligible_only=eligible_only,
            conn_id=conn_id,
            search=search,
        )

    return app


class IcebergHealthPlugin(AirflowPlugin):
    """Airflow 3 plugin exposing latest Iceberg table health from asset events."""

    name = "iceberg_table_health"
    fastapi_apps: list[FastAPIAppDict] = []
    external_views: list[ExternalViewDict] = []

    if AIRFLOW_V_3_1_PLUS:
        fastapi_apps = [
            {
                "name": "iceberg-health",
                "app": create_health_app(),
                "url_prefix": _PLUGIN_PREFIX,
            }
        ]
        external_views = [
            {
                "name": "Iceberg Health",
                "href": _get_base_url_path(f"{_PLUGIN_PREFIX}/"),
                "destination": "nav",
                "url_route": "iceberg-health",
                "category": "browse",
            }
        ]
