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

import uuid
from collections.abc import Iterator
from contextlib import closing
from typing import cast

import psycopg
import pytest
from psycopg import sql

from airflow.providers.common.compat.sdk import Connection
from airflow.providers.postgres.hooks.postgres import USE_PSYCOPG3, PostgresHook

pytestmark = [
    pytest.mark.backend("postgres"),
    pytest.mark.skipif(not USE_PSYCOPG3, reason="copy_to requires psycopg 3"),
]

SOURCE = ("public", "source data")
DESTINATION = ("odd.schema", 'target"; DROP TABLE sentinel; --')
FIELDS = ["id", "numbers", "payload", "note"]


class RecordingHook(PostgresHook):
    """Dedicated test connections with explicit autocommit and closure tracking."""

    autocommit_enabled: bool = False

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.opened: list[psycopg.Connection] = []

    def get_conn(self) -> psycopg.Connection:
        conn = cast("psycopg.Connection", super().get_conn())
        conn.autocommit = self.autocommit_enabled
        self.opened.append(conn)
        return conn


@pytest.fixture
def hooks() -> Iterator[tuple[RecordingHook, RecordingHook]]:
    prefix = "copy_test_" + uuid.uuid4().hex
    database_names = [prefix + "_source", prefix + "_destination"]
    admin = PostgresHook(
        connection=Connection(
            conn_id="copy_admin", host="postgres", login="postgres", password="airflow", schema="postgres"
        )
    )
    created = []
    try:
        with closing(cast("psycopg.Connection", admin.get_conn())) as conn:
            conn.autocommit = True
            for database in database_names:
                conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
                created.append(database)
        source, destination = (
            RecordingHook(
                connection=Connection(
                    conn_id=name, host="postgres", login="postgres", password="airflow", schema=name
                )
            )
            for name in database_names
        )
        with source.get_conn() as conn:
            conn.execute(
                sql.SQL("CREATE TABLE {} (id integer, numbers integer[], payload json, note text)").format(
                    sql.Identifier(*SOURCE)
                )
            )
        with destination.get_conn() as conn:
            conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(DESTINATION[0])))
            conn.execute(
                sql.SQL("CREATE TABLE {} (id integer, numbers integer[], payload json, note text)").format(
                    sql.Identifier(*DESTINATION)
                )
            )
            conn.execute("CREATE TABLE sentinel (id integer)")
        yield source, destination
        assert all(conn.closed for hook in (source, destination) for conn in hook.opened)
    finally:
        with closing(cast("psycopg.Connection", admin.get_conn())) as conn:
            conn.autocommit = True
            for database in created:
                conn.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(database)))


def seed(source: RecordingHook, count: int) -> None:
    with source.get_conn() as conn:
        conn.execute(
            sql.SQL("""
            INSERT INTO {}
            SELECT n,
                   CASE WHEN n = 2 THEN NULL ELSE ARRAY[n, NULL, -n] END,
                   CASE WHEN n = 2 THEN NULL WHEN n = 3 THEN 'null'::json
                        ELSE json_build_object('n', n, 'value', E'tab\\tnewline\\nslash\\\\') END,
                   CASE WHEN n = 2 THEN NULL ELSE E'tab\\tnewline\\nslash\\\\ café' END
            FROM generate_series(1, %s) AS n
        """).format(sql.Identifier(*SOURCE)),
            (count,),
        )


def fingerprint(hook: RecordingHook, table: tuple[str, ...]) -> tuple:
    with hook.get_conn() as conn:
        row = conn.execute(
            sql.SQL("""
            SELECT count(*), md5(string_agg(md5(ROW(id,numbers,payload,note)::text), '' ORDER BY id)),
                   count(*) FILTER (WHERE numbers IS NULL),
                   count(*) FILTER (WHERE payload IS NULL),
                   count(*) FILTER (WHERE note IS NULL)
            FROM {}
        """).format(sql.Identifier(*table))
        ).fetchone()
        assert row is not None
        return row


@pytest.mark.parametrize("copy_format", ["text", "csv", "binary"])
def test_copy_large_table_between_databases(hooks, copy_format):
    source, destination = hooks
    seed(source, 300_000)
    result = source.copy_to(
        destination,
        SOURCE,
        DESTINATION,
        columns=FIELDS,
        destination_columns=FIELDS,
        copy_format=copy_format,
    )
    assert result.rows == 300_000
    assert result.bytes_written > 0
    assert fingerprint(source, SOURCE) == fingerprint(destination, DESTINATION)
    with destination.get_conn() as conn:
        assert conn.execute("SELECT count(*) FROM sentinel").fetchone() == (0,)


@pytest.mark.parametrize("autocommit", [False, True])
def test_sink_failure_rolls_back_and_closes_connections(hooks, autocommit):
    source, destination = hooks
    seed(source, 4)
    with destination.get_conn() as conn:
        conn.execute(sql.SQL("ALTER TABLE {} ADD CHECK (id < 3)").format(sql.Identifier(*DESTINATION)))
    source.autocommit_enabled = destination.autocommit_enabled = autocommit
    with pytest.raises(psycopg.errors.CheckViolation):
        source.copy_to(destination, SOURCE, DESTINATION)
    assert all(conn.closed for hook in hooks for conn in hook.opened)
    assert fingerprint(destination, DESTINATION)[0] == 0


def test_empty_source_returns_zero_rows(hooks):
    source, destination = hooks
    result = source.copy_to(destination, SOURCE, DESTINATION)
    assert result.rows == 0
    assert result.bytes_written == 0


def test_selected_columns_can_have_different_destination_names(hooks):
    source, destination = hooks
    seed(source, 4)
    with destination.get_conn() as conn:
        conn.execute(
            sql.SQL("ALTER TABLE {} RENAME COLUMN note TO renamed").format(sql.Identifier(*DESTINATION))
        )
    result = source.copy_to(
        destination,
        SOURCE,
        DESTINATION,
        columns=["id", "note"],
        destination_columns=["id", "renamed"],
        copy_format="csv",
        delimiter="|",
        quote="'",
        escape="\\",
        null="NA",
    )
    assert result.rows == 4
    with destination.get_conn() as conn:
        assert conn.execute(
            sql.SQL("SELECT count(*) FROM {} WHERE renamed IS NULL").format(sql.Identifier(*DESTINATION))
        ).fetchone() == (1,)
