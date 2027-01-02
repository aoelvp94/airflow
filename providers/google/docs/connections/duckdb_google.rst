 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

.. _howto/connection:duckdb_google:

DuckDB on Google Cloud Connection
=================================

The DuckDB on Google Cloud connection type is used by
:class:`~airflow.providers.google.cloud.hooks.duckdb.GoogleDuckDBHook` to query data in Google Cloud
Storage with DuckDB. See :doc:`../operators/cloud/duckdb` for usage.

Two connections are involved:

* A **DuckDB on Google Cloud** (``duckdb_google``) connection which configures DuckDB itself, i.e.:
  *which DuckDB database and with what settings*. Its id is what you pass to
  :class:`~airflow.providers.duckdb.operators.duckdb.DuckDBExecuteQueryOperator` as ``conn_id``, and its
  type is also what selects :class:`~airflow.providers.google.cloud.hooks.duckdb.GoogleDuckDBHook`.
* A :ref:`Google Cloud connection <howto/connection:google_cloud_platform>` says *which Google identity*. The DuckDB
  connection points at it through ``gcp_conn_id``, which defaults to ``google_cloud_default``.

The ``duckdb_google`` connection can be empty. Create it, name it whatever you like, and leave every
field blank to get an in-memory database. Pass its id to ``DuckDBExecuteQueryOperator`` as ``conn_id``;
the operator needs the connection to exist, and with no ``conn_id`` it uses ``duckdb_default`` and the
plain DuckDB hook, which has no access to private GCS objects. ``GoogleDuckDBHook`` used on its own
defaults to ``duckdb_google_default``, and opens an in-memory database if that connection does not exist.

Configuring the Connection
--------------------------

Database path (optional)
    Path to a DuckDB database file, for example ``/tmp/analytics.duckdb``. Leave empty for an
    in-memory database.

Extra (optional)
    A JSON object. Every parameter of ``GoogleDuckDBHook`` can be set here, and ``hook_params`` on the
    operator overrides it per task. The Google keys are:

    * ``gcp_conn_id``: the Google Cloud connection the access token comes from. Defaults to
      ``google_cloud_default``.
    * ``impersonation_chain``: the service account to impersonate, or a list of accounts. Defaults to
      the one of the Google Cloud connection.
    * ``credential_strategy``: ``access_token`` (default), ``hmac`` or ``none``. See
      :ref:`howto/operator:duckdb_google:credentials`.
    * ``hmac_key_id`` and ``hmac_secret``: the GCS HMAC key the ``hmac`` strategy uses. They can only be
      set here, not in ``hook_params``, so that they stay out of the Dag.
    * ``secret_name``: name of the DuckDB secret to create. Defaults to ``airflow_google``.

    The DuckDB engine keys, such as ``memory_limit``, ``threads`` and ``extensions``, are the same as
    in the :doc:`DuckDB connection <apache-airflow-providers-duckdb:connections/duckdb>`. One default
    differs: ``autoinstall_extensions`` is ``true`` here, so missing extensions, including ``httpfs``,
    are downloaded from DuckDB's extension repository.

Examples
--------

An in-memory database with explicit resource limits. The credentials come from
``google_cloud_default``:

.. code-block:: json

    {
      "gcp_conn_id": "google_cloud_default",
      "memory_limit": "2GB",
      "threads": 4
    }

A database file, with a GCS HMAC key:

.. code-block:: bash

    export AIRFLOW_CONN_DUCKDB_GOOGLE_DEFAULT='{
        "conn_type": "duckdb_google",
        "host": "/tmp/analytics.duckdb",
        "extra": {"credential_strategy": "hmac", "hmac_key_id": "GOOG1E...", "hmac_secret": "..."}
    }'
