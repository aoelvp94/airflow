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

import importlib
import json
import logging
import sys
from unittest import mock

import pytest
from duckdb import DuckDBPyConnection

from airflow.models.connection import Connection
from airflow.providers.common.compat.sdk import (
    AirflowNotFoundException,
    AirflowOptionalProviderFeatureException,
)
from airflow.providers.duckdb.hooks.duckdb import DuckDBHook
from airflow.providers.duckdb.operators.duckdb import DuckDBExecuteQueryOperator
from airflow.providers.google.cloud.hooks.duckdb import GoogleDuckDBHook

MODULE = "airflow.providers.google.cloud.hooks.duckdb"
HMAC_EXTRA = {"credential_strategy": "hmac", "hmac_key_id": "GOOG1KEY", "hmac_secret": "hmac-value"}


@pytest.fixture
def duckdb_extra():
    """Extra of the DuckDB connection; a test changes it before it uses the hook."""
    return {}


@pytest.fixture(autouse=True)
def duckdb_connection(duckdb_extra):
    def get_connection(conn_id):
        if not duckdb_extra:
            raise AirflowNotFoundException(conn_id)
        return Connection(conn_id=conn_id, conn_type="duckdb_google", extra=json.dumps(duckdb_extra))

    with mock.patch.object(
        GoogleDuckDBHook, "get_connection", spec=GoogleDuckDBHook.get_connection, side_effect=get_connection
    ):
        yield


@pytest.fixture(autouse=True)
def google_base_hook():
    with mock.patch(f"{MODULE}.GoogleBaseHook", autospec=True) as hook_class:
        hook_class.return_value._get_access_token.return_value = "ya29.token"
        yield hook_class


@pytest.fixture(autouse=True)
def mask_secret():
    with mock.patch(f"{MODULE}.mask_secret", autospec=True) as masker:
        yield masker


def get_statements(hook: GoogleDuckDBHook) -> list[str]:
    """Run configure_secrets against a fake DuckDB connection; return the statements it issued."""
    conn = mock.create_autospec(DuckDBPyConnection, instance=True)
    hook.configure_secrets(conn)
    return [call.args[0] for call in conn.execute.call_args_list]


class TestGoogleDuckDBHookConnectionType:
    def test_the_generic_operator_resolves_this_hook_from_the_connection(self):
        connection = Connection(conn_id="google_duck", conn_type="duckdb_google")
        operator = DuckDBExecuteQueryOperator(task_id="t", sql="SELECT 1", conn_id="google_duck")
        with mock.patch.object(
            DuckDBHook, "get_connection", spec=DuckDBHook.get_connection, return_value=connection
        ):
            hook = operator.get_db_hook()

        assert isinstance(hook, GoogleDuckDBHook)
        assert hook.get_conn_id() == "google_duck"

    def test_default_connection_id(self):
        assert GoogleDuckDBHook().get_conn_id() == "duckdb_google_default"

    def test_ui_hides_the_fields_it_does_not_use(self):
        behaviour = GoogleDuckDBHook.get_ui_field_behaviour()
        assert set(behaviour["hidden_fields"]) == {"login", "password", "port", "schema"}
        assert behaviour["relabeling"] == {"host": "Database path"}

    def test_reports_no_openlineage_database(self):
        assert GoogleDuckDBHook().get_openlineage_database_info(None) is None


class TestGoogleDuckDBHookImport:
    def test_duckdb_is_not_imported_without_the_duckdb_provider(self):
        """Importing duckdb starts a thread pool that crashes forked processes, like gunicorn workers."""
        with mock.patch.dict(sys.modules, {"airflow.providers.duckdb.hooks.duckdb": None}):
            del sys.modules["duckdb"]
            del sys.modules[MODULE]
            with pytest.raises(AirflowOptionalProviderFeatureException, match=r"google\[duckdb\]"):
                importlib.import_module(MODULE)
            assert "duckdb" not in sys.modules


class TestGoogleDuckDBHookExtensions:
    def test_httpfs_is_kept_when_more_extensions_are_requested(self):
        assert GoogleDuckDBHook(extensions=["iceberg"]).get_extensions() == ["httpfs", "iceberg"]

    @pytest.mark.parametrize(
        ("hook_kwargs", "expected"), [({}, True), ({"autoinstall_extensions": False}, False)]
    )
    def test_extension_downloads_are_enabled_unless_forbidden(self, hook_kwargs, expected):
        config = GoogleDuckDBHook(**hook_kwargs).get_connect_config()
        assert config["autoinstall_known_extensions"] is expected


class TestGoogleDuckDBHookSecret:
    def test_access_token_is_the_default(self, google_base_hook):
        assert get_statements(GoogleDuckDBHook()) == [
            "CREATE OR REPLACE SECRET airflow_google (TYPE gcs, BEARER_TOKEN 'ya29.token');"
        ]
        google_base_hook.assert_called_once_with(gcp_conn_id="google_cloud_default", impersonation_chain=None)

    def test_hmac_uses_the_keys_of_the_connection(self, duckdb_extra, google_base_hook):
        duckdb_extra.update(HMAC_EXTRA)
        assert get_statements(GoogleDuckDBHook()) == [
            "CREATE OR REPLACE SECRET airflow_google (TYPE gcs, KEY_ID 'GOOG1KEY', SECRET 'hmac-value');"
        ]
        google_base_hook.assert_not_called()

    @pytest.mark.parametrize("missing", ["hmac_key_id", "hmac_secret"])
    def test_hmac_without_both_keys_is_rejected(self, duckdb_extra, missing):
        duckdb_extra.update(HMAC_EXTRA)
        del duckdb_extra[missing]
        with pytest.raises(ValueError, match="hmac_key_id and hmac_secret"):
            get_statements(GoogleDuckDBHook())

    def test_none_creates_no_secret(self, google_base_hook):
        assert get_statements(GoogleDuckDBHook(credential_strategy="none")) == []
        google_base_hook.assert_not_called()

    def test_unknown_strategy_is_rejected(self):
        with pytest.raises(ValueError, match="Unknown credential_strategy 'bogus'"):
            get_statements(GoogleDuckDBHook(credential_strategy="bogus"))  # type: ignore[arg-type]

    def test_quotes_in_the_token_are_escaped(self, google_base_hook):
        google_base_hook.return_value._get_access_token.return_value = "to'ken"
        assert "BEARER_TOKEN 'to''ken'" in get_statements(GoogleDuckDBHook())[0]

    def test_quotes_in_hmac_keys_are_escaped(self, duckdb_extra):
        duckdb_extra.update(HMAC_EXTRA, hmac_key_id="k'1", hmac_secret="s'1")
        assert "KEY_ID 'k''1', SECRET 's''1'" in get_statements(GoogleDuckDBHook())[0]

    def test_invalid_secret_name_is_rejected_before_a_token_is_requested(self, google_base_hook):
        with pytest.raises(ValueError, match="Invalid DuckDB secret name"):
            get_statements(GoogleDuckDBHook(secret_name="bad name; DROP"))
        google_base_hook.assert_not_called()


class TestGoogleDuckDBHookParameterPrecedence:
    extra = {
        "gcp_conn_id": "extra_conn",
        "impersonation_chain": ["extra@example.com"],
        "credential_strategy": "access_token",
        "secret_name": "from_extra",
    }

    def test_connection_extra_wins_over_the_defaults(self, duckdb_extra, google_base_hook):
        duckdb_extra.update(self.extra)
        statement = get_statements(GoogleDuckDBHook())[0]

        assert statement.startswith("CREATE OR REPLACE SECRET from_extra (")
        google_base_hook.assert_called_once_with(
            gcp_conn_id="extra_conn", impersonation_chain=["extra@example.com"]
        )

    def test_arguments_win_over_the_connection_extra(self, duckdb_extra, google_base_hook):
        duckdb_extra.update(self.extra, credential_strategy="none")
        statement = get_statements(
            GoogleDuckDBHook(
                gcp_conn_id="arg_conn",
                impersonation_chain="arg@example.com",
                credential_strategy="access_token",
                secret_name="from_arg",
            )
        )[0]

        assert statement.startswith("CREATE OR REPLACE SECRET from_arg (")
        google_base_hook.assert_called_once_with(
            gcp_conn_id="arg_conn", impersonation_chain="arg@example.com"
        )


class TestGoogleDuckDBHookLogging:
    @pytest.mark.parametrize(
        ("extra", "credential"), [({}, "ya29.token"), (HMAC_EXTRA, "hmac-value")], ids=["token", "hmac"]
    )
    def test_credentials_are_masked_and_not_logged(self, duckdb_extra, mask_secret, extra, credential):
        duckdb_extra.update(extra)
        conn = mock.create_autospec(DuckDBPyConnection, instance=True)
        # Masked before DuckDB sees it, so an error that quotes the statement is redacted too.
        conn.execute.side_effect = lambda _: mask_secret.assert_called_once_with(credential)
        with mock.patch.object(GoogleDuckDBHook, "log", spec=logging.Logger) as log:
            GoogleDuckDBHook().configure_secrets(conn)

        conn.execute.assert_called_once()
        assert log.method_calls
        assert credential not in str(log.method_calls)
