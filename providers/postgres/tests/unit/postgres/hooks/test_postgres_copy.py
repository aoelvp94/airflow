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

from types import SimpleNamespace
from unittest import mock

import psycopg
import pytest
from psycopg.pq import TransactionStatus

from airflow.providers.postgres.hooks.postgres import PostgresCopyResult, PostgresHook


@pytest.fixture
def pair(mocker):
    source = PostgresHook(postgres_conn_id="source")
    destination = PostgresHook(postgres_conn_id="destination")
    connections = []
    cursors = []
    copies = []
    transactions = []
    for _ in range(2):
        conn = mock.create_autospec(psycopg.Connection, instance=True)
        conn.info = mock.create_autospec(psycopg.ConnectionInfo, instance=True)
        conn.info.transaction_status = TransactionStatus.IDLE
        cursor = mock.create_autospec(psycopg.Cursor, instance=True)
        cursor.__enter__.return_value = cursor
        cursor.rowcount = 42
        conn.cursor.return_value = cursor
        stream = mock.create_autospec(psycopg.Copy, instance=True)
        stream.__enter__.return_value = stream
        stream.__iter__.return_value = iter([b"1\n", b"2\n"])
        cursor.copy.return_value = stream
        transaction = mock.create_autospec(psycopg.Transaction, instance=True)
        conn.transaction.return_value = transaction
        connections.append(conn)
        cursors.append(cursor)
        copies.append(stream)
        transactions.append(transaction)
    get_conn = mocker.patch.object(PostgresHook, "get_conn", autospec=True, side_effect=connections)
    mocker.patch("airflow.providers.postgres.hooks.postgres.USE_PSYCOPG3", True)
    return SimpleNamespace(
        source=source,
        destination=destination,
        connections=connections,
        cursors=cursors,
        copies=copies,
        transactions=transactions,
        get_conn=get_conn,
    )


@pytest.mark.parametrize("copy_format", ["text", "csv", "binary"])
def test_copy_streams_blocks_and_returns_destination_rows(pair, copy_format):
    result = pair.source.copy_to(pair.destination, "source", "destination", copy_format=copy_format)
    assert result == PostgresCopyResult(rows=42, bytes_written=4)
    assert pair.copies[1].write.call_args_list == [mock.call(b"1\n"), mock.call(b"2\n")]
    for cursor, direction in zip(pair.cursors, ("TO STDOUT", "FROM STDIN")):
        statement = cursor.copy.call_args.args[0].as_string()
        assert direction in statement
        assert f"FORMAT {copy_format}" in statement
    for conn, cursor, transaction in zip(pair.connections, pair.cursors, pair.transactions):
        conn.close.assert_called_once_with()
        assert cursor.__exit__.call_count == 1
        assert cursor.__exit__.call_args.args[-3:] == (None, None, None)
        assert transaction.__exit__.call_count == 1
        assert transaction.__exit__.call_args.args[-3:] == (None, None, None)


def test_quotes_tables_columns_and_option_values(pair):
    pair.source.copy_to(
        pair.destination,
        ('s"rc', "table;name"),
        ("dst", 't"able'),
        columns=['c"ol'],
        destination_columns=["column;--"],
        null="it's null",
    )
    source_sql = pair.cursors[0].copy.call_args.args[0].as_string()
    destination_sql = pair.cursors[1].copy.call_args.args[0].as_string()
    assert '"s""rc"."table;name" ("c""ol") TO STDOUT' in source_sql
    assert '"dst"."t""able" ("column;--") FROM STDIN' in destination_sql
    assert "NULL 'it''s null'" in source_sql
    assert "NULL 'it''s null'" in destination_sql


def test_csv_options_are_explicit_on_both_ends(pair):
    pair.source.copy_to(
        pair.destination,
        "src",
        "dst",
        copy_format="csv",
        delimiter="|",
        null="NA",
        quote="'",
        escape="\\",
    )
    for cursor in pair.cursors:
        statement = cursor.copy.call_args.args[0].as_string()
        assert "DELIMITER '|'" in statement
        assert "NULL 'NA'" in statement
        assert "QUOTE " in statement
        assert "ESCAPE " in statement


@pytest.mark.parametrize(
    "options",
    [
        {"copy_format": "csv); DROP TABLE t; --"},
        {"copy_format": "unknown"},
        {"copy_format": "binary", "delimiter": ","},
        {"copy_format": "binary", "null": "NA"},
        {"quote": '"'},
        {"escape": "\\"},
        {"delimiter": "xx"},
        {"delimiter": "é"},
        {"delimiter": "\n"},
        {"delimiter": "\r"},
        {"delimiter": "\x00"},
        {"delimiter": 1},
        {"delimiter": "\\"},
        {"copy_format": "csv", "delimiter": '"'},
        {"copy_format": "csv", "quote": "xx"},
        {"copy_format": "csv", "escape": "xx"},
        {"null": "a\tb"},
        {"null": "a\nb"},
        {"null": "a\rb"},
        {"null": "a\x00b"},
        {"null": 1},
        {"copy_format": "csv", "null": 'a"b'},
    ],
)
def test_invalid_options_fail_before_connections(pair, options):
    with pytest.raises(ValueError, match="COPY|copy_format|delimiter|quote|escape|null"):
        pair.source.copy_to(pair.destination, "src", "dst", **options)
    pair.get_conn.assert_not_called()


@pytest.mark.parametrize(
    "identifiers",
    [
        {"source_table": ""},
        {"source_table": ()},
        {"source_table": ("schema", "")},
        {"source_table": ("schema", 1)},
        {"destination_table": "bad\x00name"},
        {"columns": []},
        {"columns": "not-a-list"},
        {"columns": [""]},
        {"destination_columns": ["bad\x00name"]},
        {"columns": ["a"], "destination_columns": ["b", "c"]},
    ],
)
def test_invalid_identifiers_fail_before_connections(pair, identifiers):
    arguments = {"source_table": "src", "destination_table": "dst", **identifiers}
    with pytest.raises(ValueError, match="identifier|column lists"):
        pair.source.copy_to(pair.destination, **arguments)
    pair.get_conn.assert_not_called()


def test_raw_query_and_arbitrary_options_are_not_accepted(pair):
    with pytest.raises(TypeError, match="sql"):
        pair.source.copy_to(pair.destination, "src", "dst", sql="SELECT 1) TO STDOUT; --")
    with pytest.raises(TypeError, match="options"):
        pair.source.copy_to(pair.destination, "src", "dst", options="FORMAT CSV); --")
    pair.get_conn.assert_not_called()


def test_psycopg2_fails_before_opening_connections(pair, mocker):
    mocker.patch("airflow.providers.postgres.hooks.postgres.USE_PSYCOPG3", False)
    with pytest.raises(NotImplementedError, match="psycopg 3"):
        pair.source.copy_to(pair.destination, "src", "dst")
    pair.get_conn.assert_not_called()


@pytest.mark.parametrize("side", [0, 1])
def test_unsupported_connection_is_closed(pair, side):
    connection = mock.Mock(spec=["close"])
    pair.connections[side] = connection
    pair.get_conn.side_effect = pair.connections
    with pytest.raises(TypeError, match="psycopg 3"):
        pair.source.copy_to(pair.destination, "src", "dst")
    for conn in pair.connections:
        conn.close.assert_called_once_with()


def test_shared_connection_is_rejected(pair):
    pair.get_conn.side_effect = [pair.connections[0], pair.connections[0]]
    with pytest.raises(ValueError, match="distinct"):
        pair.source.copy_to(pair.destination, "src", "dst")
    assert pair.connections[0].close.call_count == 2


@pytest.mark.parametrize("side", [0, 1])
def test_non_idle_connection_is_rejected(pair, side):
    pair.connections[side].info.transaction_status = TransactionStatus.INTRANS
    with pytest.raises(ValueError, match="idle"):
        pair.source.copy_to(pair.destination, "src", "dst")
    for conn in pair.connections:
        conn.close.assert_called_once_with()


def test_source_closed_when_destination_connect_fails(pair):
    pair.get_conn.side_effect = [pair.connections[0], RuntimeError("connection failed")]
    with pytest.raises(RuntimeError, match="connection failed"):
        pair.source.copy_to(pair.destination, "src", "dst")
    pair.connections[0].close.assert_called_once_with()


@pytest.mark.parametrize("failure", ["write", "rowcount"])
def test_failure_unwinds_both_transactions_and_closes_resources(pair, failure):
    if failure == "write":
        pair.copies[1].write.side_effect = RuntimeError("write failed")
    else:
        pair.cursors[1].rowcount = -1
    with pytest.raises(RuntimeError):
        pair.source.copy_to(pair.destination, "src", "dst")
    for conn, cursor, transaction in zip(pair.connections, pair.cursors, pair.transactions):
        conn.close.assert_called_once_with()
        assert cursor.__exit__.call_args.args[-3] is RuntimeError
        assert transaction.__exit__.call_args.args[-3] is RuntimeError
