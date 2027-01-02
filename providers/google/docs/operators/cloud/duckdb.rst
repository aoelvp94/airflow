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

======================
DuckDB on Google Cloud
======================

`DuckDB <https://duckdb.org/>`__ is an in-process analytical database. With its ``httpfs`` extension it
reads and writes Google Cloud Storage (``gs://`` paths) directly.

DuckDB is not a Google service, so the generic hook, operator and ``duckdb`` connection type live in the
:doc:`DuckDB provider <apache-airflow-providers-duckdb:index>`. What this provider adds is the Google
auth: it uses an Airflow Google Cloud connection to create the DuckDB secret that grants access to the
storage, so there is no credential wiring in the Dag. It is the Google counterpart of
:doc:`DuckDB on AWS <apache-airflow-providers-amazon:operators/duckdb>`.

You run :class:`~airflow.providers.duckdb.operators.duckdb.DuckDBExecuteQueryOperator` and point it at a
``duckdb_google`` connection when the SQL should reach GCS.

Prerequisite Tasks
------------------

.. include:: /operators/_partials/prerequisite_tasks.rst

DuckDB support is an optional extra:

.. code-block:: bash

    pip install 'apache-airflow-providers-google[duckdb]'

The extra needs DuckDB 1.5.0 or later. Earlier versions do not support access tokens for GCS, or support
them only in part.

.. note::

    GCS access needs DuckDB's ``httpfs`` extension. This provider installs it if it is missing by
    default. If your workers should not download anything at runtime, set
    ``autoinstall_extensions=False`` and make the extension available yourself, either in an
    ``extension_directory`` or baked into your image.

Run a DuckDB query against GCS
==============================

Two connections are involved: a :ref:`DuckDB on Google Cloud connection <howto/connection:duckdb_google>`
that says which DuckDB database to open and with what settings, and a
:ref:`Google Cloud connection <howto/connection:google_cloud_platform>` that gives the Google identity. The DuckDB on Google
Cloud connection can be empty, but the operator needs it to exist.

Given those connections, the hook loads the ``httpfs`` extension and creates the GCS secret, so the task
supplies only SQL:

.. exampleinclude:: /../../google/tests/system/google/cloud/gcs/example_duckdb.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_google_duckdb]
    :end-before: [END howto_operator_google_duckdb]

Pass the id explicitly. With no ``conn_id`` the operator uses ``duckdb_default`` and the vendor-neutral
hook, which has no access to private GCS objects.

Everything :class:`~airflow.providers.google.cloud.hooks.duckdb.GoogleDuckDBHook` accepts can be set in
the DuckDB connection ``extra``, and ``hook_params`` on the operator overrides it per task. Set
``memory_limit`` and ``threads`` explicitly: DuckDB otherwise sizes itself from the resources it detects on
the host.

Using the hook directly
=======================

For work that is not a single statement (e.g. chaining several queries against one database, or returning
results to Python) use the hook directly:

.. code-block:: python

    from airflow.providers.google.cloud.hooks.duckdb import GoogleDuckDBHook
    from airflow.sdk import task


    @task
    def compare_regions():
        hook = GoogleDuckDBHook(gcp_conn_id="google_cloud_default")
        with hook.get_conn() as conn:
            conn.execute("CREATE TABLE sales AS SELECT * FROM read_parquet('gs://my-bucket/sales/*.parquet')")
            return conn.execute("SELECT region, SUM(revenue) FROM sales GROUP BY region").fetchall()

.. _howto/operator:duckdb_google:credentials:

How credentials reach DuckDB
============================

DuckDB does not use the Google Cloud client libraries. The hook therefore issues a ``CREATE SECRET``
statement that tells DuckDB how to authenticate, and the ``credential_strategy`` parameter selects how:

``access_token`` (default)
    Gets an OAuth access token from the Google Cloud connection and writes it into the secret. Every way
    that connection can authenticate works: a key file, Application Default Credentials, and
    ``impersonation_chain``.

``hmac``
    Uses a `GCS HMAC key <https://cloud.google.com/storage/docs/authentication/hmackeys>`__, read from
    ``hmac_key_id`` and ``hmac_secret`` in the extra of the DuckDB connection. The Google Cloud connection
    is not used.

``none``
    Creates no secret. Use for public objects, or for a DuckDB database that never touches GCS.

.. warning::

    With ``access_token``, the token is fixed when the hook opens the DuckDB connection, and neither the
    hook nor DuckDB refreshes it. Access tokens typically last one hour. A query that is still running
    when the token expires can fail partway through with an ``HTTP 401`` error. Split long work into
    several tasks, or use ``hmac``, whose keys do not expire on their own.

Reference
=========

* `DuckDB Google Cloud Storage import <https://duckdb.org/docs/stable/guides/network_cloud_storage/gcs_import>`__
* `DuckDB secrets manager <https://duckdb.org/docs/stable/configuration/secrets_manager>`__
