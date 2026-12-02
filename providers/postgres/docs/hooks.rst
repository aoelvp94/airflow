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

Postgres hooks
==============

Streaming between databases
---------------------------

``PostgresHook.copy_to`` streams a source table, optionally selecting columns,
into an existing destination table using PostgreSQL COPY. It forwards raw
blocks from ``COPY ... TO STDOUT`` to ``COPY ... FROM STDIN`` without decoding
rows, collecting the result in Python, or using a client temporary file.
Client buffering depends on the COPY blocks and driver buffers, including the
size of an individual row, rather than the total number of rows.

.. code-block:: python

    from airflow.providers.postgres.hooks.postgres import PostgresHook

    source = PostgresHook(postgres_conn_id="source_postgres")
    destination = PostgresHook(postgres_conn_id="destination_postgres")
    result = source.copy_to(
        destination,
        source_table=("public", "orders"),
        destination_table=("staging", "orders"),
        columns=["id", "attributes", "tags"],
        destination_columns=["order_id", "attributes", "tags"],
        copy_format="text",
    )
    print(result.rows, result.bytes_written)

The source is specified only as a table and optional column identifiers.
Arbitrary SELECT strings, SQL expressions and raw COPY options are not accepted.
This prevents a closing parenthesis, semicolon or SQL comment from changing
the generated COPY statement. Every identifier is quoted; a string containing
a dot is a single literal identifier, while a tuple specifies schema and table.
Source and destination column order and types must agree. When both column
lists are supplied they must have the same length.

Formats and options
-------------------

``copy_format`` must be ``text`` (the default), ``csv`` or ``binary``.
Both ends always use the same format and options:

* Text and CSV use explicit UTF-8 encoding. ``delimiter`` is an optional
  single-byte character; ``null`` is an optional NULL marker.
* CSV additionally accepts single-byte ``quote`` and ``escape`` characters.
  The quote and delimiter must differ. Text does not accept these options.
* Binary accepts none of these text options. Source and destination must
  use compatible PostgreSQL versions and identical binary representations
  of the column types. This method does not infer types or convert formats.

Character options reject CR, LF, NUL and multibyte characters. NULL markers
cannot contain CR, LF, NUL, the delimiter or, in CSV mode, the quote character.
PostgreSQL defaults apply to omitted options. Text representations are normalized
using transaction-local ISO dates, PostgreSQL intervals, UTC, maximum float
precision and hex bytea output on both connections.

Connections and transactions
----------------------------

This method requires the provider's psycopg 3 driver path, selected when
``psycopg`` is available and SQLAlchemy is version 2 or later. It raises
``NotImplementedError`` before opening connections when the provider uses
psycopg 2. Existing psycopg 2 methods retain their behavior.

Each hook supplies a fresh dedicated idle connection through ``get_conn()``.
The method owns both connections and closes them and both cursors on success
or failure. Explicit transaction contexts provide rollback even if a hook
returns an autocommit connection. Do not override ``get_conn()`` to return a
shared connection or one with pending SQL work: these are rejected and closed.

``PostgresCopyResult.rows`` is the destination cursor row count after COPY,
not a count of Python blocks. ``bytes_written`` counts the bytes forwarded.
A destination failure rolls back that load. There is no distributed commit,
and retrying an append after an uncertain outcome may duplicate rows.

Truncate, staging creation, DDL, merge and staging promotion are separate SQL
tasks with their own transactions. In particular, TRUNCATE holds an ACCESS
EXCLUSIVE lock until its transaction ends; it must not share the long-running
COPY transaction. No operator or database lifecycle policy is added here.
