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

from typing import TYPE_CHECKING, Any, Literal

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException, mask_secret
from airflow.providers.google.common.hooks.base_google import GoogleBaseHook

try:
    from airflow.providers.duckdb.hooks.duckdb import DuckDBHook
except ImportError:
    raise AirflowOptionalProviderFeatureException(
        "This feature requires the 'duckdb' provider to be installed. Install it with: "
        "pip install 'apache-airflow-providers-google[duckdb]'"
    )

if TYPE_CHECKING:
    from collections.abc import Sequence

    from duckdb import DuckDBPyConnection

CredentialStrategy = Literal["access_token", "hmac", "none"]

#: Used when neither an argument nor the connection extra names a Google Cloud connection.
DEFAULT_GCP_CONN_ID = "google_cloud_default"


class GoogleDuckDBHook(DuckDBHook):
    """
    Interact with DuckDB with access to Google Cloud Storage.

    Extends :class:`~airflow.providers.duckdb.hooks.duckdb.DuckDBHook` with a DuckDB GCS secret, so
    ``read_parquet('gs://...')`` and ``COPY ... TO 'gs://...'`` work with no credential wiring in the
    Dag. It is the Google counterpart of
    :class:`~airflow.providers.amazon.aws.hooks.duckdb.AwsDuckDBHook`.

    Two credential strategies are supported:

    ``access_token`` (the default)
        Gets an OAuth access token from the :ref:`Google Cloud connection <howto/connection:google_cloud_platform>`,
        so every way that connection can authenticate works, impersonation included. The token is
        fixed when the DuckDB connection is opened and DuckDB does not refresh it: a query that runs
        longer than the token is valid, typically one hour, can fail partway through.

    ``hmac``
        Uses a GCS HMAC key, read from ``hmac_key_id`` and ``hmac_secret`` in the extra of the DuckDB
        connection. They are not hook parameters, which keeps them out of the Dag. The Google Cloud
        connection is not used.

    Either way the credentials become part of the SQL statement that creates the secret.

    This hook needs the ``httpfs`` extension and installs it if it is missing, as ``AwsDuckDBHook``
    does. Set ``autoinstall_extensions=False`` to forbid the download.

    :param gcp_conn_id: the Google Cloud connection the access token comes from. Defaults to
        ``google_cloud_default``.
    :param impersonation_chain: service account to impersonate, or chained list of accounts, as in
        :class:`~airflow.providers.google.common.hooks.base_google.GoogleBaseHook`. Defaults to the
        one of the Google Cloud connection. Only used with the ``access_token`` strategy.
    :param credential_strategy: ``access_token``, ``hmac``, or ``none`` to create no secret at all
        (for public objects, or a DuckDB database that never touches GCS).
    :param secret_name: name of the DuckDB secret to create.

    As with :class:`~airflow.providers.duckdb.hooks.duckdb.DuckDBHook`, every parameter may also be set
    in the DuckDB connection ``extra``, and an explicit argument wins.
    """

    #: ``httpfs`` provides the ``gs://`` filesystem and the GCS secret type.
    required_extensions = ("httpfs",)

    # A connection type is what lets DuckDBExecuteQueryOperator reach this hook: the operator
    # resolves the hook from the connection a Dag names.
    conn_type = "duckdb_google"
    hook_name = "DuckDB on Google Cloud"
    default_conn_name = "duckdb_google_default"

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return custom UI field behaviour for the DuckDB on Google Cloud connection."""
        return {
            "hidden_fields": ["login", "password", "port", "schema"],
            "relabeling": {"host": "Database path"},
            "placeholders": {
                "host": "/tmp/analytics.duckdb (leave empty for an in-memory database)",
                "extra": '{"gcp_conn_id": "google_cloud_default", "credential_strategy": "access_token", '
                '"memory_limit": "2GB", "threads": 4}',
            },
        }

    def __init__(
        self,
        *args,
        gcp_conn_id: str | None = None,
        impersonation_chain: str | Sequence[str] | None = None,
        credential_strategy: CredentialStrategy | None = None,
        secret_name: str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(*args, **kwargs)
        self._gcp_conn_id = gcp_conn_id
        self._impersonation_chain = impersonation_chain
        self._credential_strategy = credential_strategy
        self._secret_name = secret_name

    @property
    def gcp_conn_id(self) -> str:
        return self.resolve_parameter("gcp_conn_id", self._gcp_conn_id, DEFAULT_GCP_CONN_ID)

    @property
    def impersonation_chain(self) -> str | Sequence[str] | None:
        return self.resolve_parameter("impersonation_chain", self._impersonation_chain)

    @property
    def credential_strategy(self) -> CredentialStrategy:
        return self.resolve_parameter("credential_strategy", self._credential_strategy, "access_token")

    @property
    def secret_name(self) -> str:
        return self.resolve_parameter("secret_name", self._secret_name, "airflow_google")

    @property
    def autoinstall_extensions(self) -> bool:
        """
        Default to installing missing extensions, unlike the generic hook.

        Reaching for the Google hook is a statement that the task runs against GCS, so ``httpfs``
        should just work. The generic hook cannot assume that and leaves downloads off.
        """
        return bool(self.resolve_parameter("autoinstall_extensions", self._autoinstall_extensions, True))

    def configure_secrets(self, conn: DuckDBPyConnection) -> None:
        """Create the DuckDB GCS secret for this connection."""
        strategy = self.credential_strategy
        if strategy == "none":
            self.log.debug("credential_strategy is 'none'; not creating a DuckDB GCS secret.")
            return

        self._validate_identifier(self.secret_name, "secret")
        parts = ["TYPE gcs", *self._get_credential_clauses(strategy)]
        self.log.info("Creating DuckDB GCS secret %r using the %r strategy.", self.secret_name, strategy)
        conn.execute(f"CREATE OR REPLACE SECRET {self.secret_name} ({', '.join(parts)});")

    def _get_credential_clauses(self, strategy: CredentialStrategy) -> list[str]:
        if strategy == "access_token":
            google_hook = GoogleBaseHook(
                gcp_conn_id=self.gcp_conn_id, impersonation_chain=self.impersonation_chain
            )
            token = google_hook._get_access_token()
            mask_secret(token)
            return [f"BEARER_TOKEN '{self._quote(token)}'"]
        if strategy == "hmac":
            key_id = self.connection_extra.get("hmac_key_id")
            secret = self.connection_extra.get("hmac_secret")
            if not (key_id and secret):
                raise ValueError(
                    "The 'hmac' credential strategy needs hmac_key_id and hmac_secret in the extra of the "
                    f"DuckDB connection {self.get_conn_id()!r}."
                )
            mask_secret(secret)
            return [f"KEY_ID '{self._quote(key_id)}'", f"SECRET '{self._quote(secret)}'"]
        raise ValueError(
            f"Unknown credential_strategy {strategy!r}. Expected 'access_token', 'hmac' or 'none'."
        )

    @staticmethod
    def _quote(value: str) -> str:
        """Escape single quotes so a value cannot break out of its SQL literal."""
        return value.replace("'", "''")

    def get_openlineage_database_info(self, connection: Any) -> Any:
        """Return no lineage metadata; a DuckDB database is task-local and has no stable namespace."""
        return None
