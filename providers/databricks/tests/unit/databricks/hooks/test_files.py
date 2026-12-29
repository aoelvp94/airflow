#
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

from unittest import mock

import pytest
import responses

from airflow.providers.databricks.exceptions import DatabricksApiError, DatabricksVolumeTransferError
from airflow.providers.databricks.hooks.files import DatabricksFilesHook, validate_volume_path

HOST = "https://example.cloud.databricks.com"
FILE = "/Volumes/main/raw/landing/in/data.csv"


@pytest.fixture
def hook(mocker):
    h = DatabricksFilesHook("databricks_default", retry_limit=1)
    conn = mocker.Mock(spec=["port", "schema", "extra_dejson"])
    conn.port = None
    conn.schema = "https"
    conn.extra_dejson = {}
    mocker.patch.object(DatabricksFilesHook, "_get_token", autospec=True, return_value="token")
    mocker.patch.object(DatabricksFilesHook, "_get_aad_headers", autospec=True, return_value={})
    mocker.patch.object(
        DatabricksFilesHook,
        "host",
        new_callable=mock.PropertyMock,
        return_value="example.cloud.databricks.com",
    )
    mocker.patch.object(
        DatabricksFilesHook, "databricks_conn", new_callable=mock.PropertyMock, return_value=conn
    )
    return h


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("/Volumes/main/raw/landing/in/data.csv", "/Volumes/main/raw/landing/in/data.csv"),
        ("dbfs:/Volumes/main/raw/landing/", "/Volumes/main/raw/landing"),
        ("/Volumes/main/raw/landing//in/data.csv", "/Volumes/main/raw/landing/in/data.csv"),
    ],
)
def test_validate_volume_path(path, expected):
    assert validate_volume_path(path) == expected


@pytest.mark.parametrize(
    "path",
    ["", "/dbfs/file", "/Volumes/main/raw", "s3://bucket/key", "/Volumes/main/raw/landing/../x.csv"],
)
def test_validate_volume_path_rejects(path):
    with pytest.raises(ValueError, match="[Vv]olume"):
        validate_volume_path(path)


def test_validate_volume_root_rejected_for_files():
    with pytest.raises(ValueError, match="file path inside a volume"):
        validate_volume_path("/Volumes/main/raw/landing", allow_volume_root=False)


@responses.activate
def test_upload_file(hook, tmp_path):
    src = tmp_path / "data.csv"
    src.write_bytes(b"a,b\n1,2\n")
    responses.add(responses.PUT, f"{HOST}/api/2.0/fs/files{FILE}", status=204)
    assert hook.upload_file(FILE, src, overwrite=False) == 8
    request = responses.calls[0].request
    assert request.params == {"overwrite": "false"}
    assert request.body == b"a,b\n1,2\n"
    assert request.headers["Authorization"] == "Bearer token"


@responses.activate
def test_upload_error(hook, tmp_path):
    src = tmp_path / "data.csv"
    src.write_bytes(b"x")
    responses.add(
        responses.PUT,
        f"{HOST}/api/2.0/fs/files{FILE}",
        status=409,
        json={"error_code": "RESOURCE_ALREADY_EXISTS"},
    )
    with pytest.raises(DatabricksApiError) as err:
        hook.upload_file(FILE, src, overwrite=False)
    assert err.value.http_status_code == 409


@responses.activate
def test_download_file_streams_to_destination(hook, tmp_path):
    responses.add(responses.GET, f"{HOST}/api/2.0/fs/files{FILE}", body=b"hello world", status=200)
    dest = tmp_path / "out" / "data.csv"
    assert hook.download_file(FILE, dest) == 11
    assert dest.read_bytes() == b"hello world"
    assert list(dest.parent.iterdir()) == [dest]


@responses.activate
def test_download_without_overwrite(hook, tmp_path):
    dest = tmp_path / "data.csv"
    dest.write_bytes(b"old")
    with pytest.raises(DatabricksVolumeTransferError, match="already exists"):
        hook.download_file(FILE, dest, overwrite=False)
    assert dest.read_bytes() == b"old"
    assert len(responses.calls) == 0


@responses.activate
def test_download_failure_leaves_no_partial_file(hook, tmp_path):
    responses.add(
        responses.GET, f"{HOST}/api/2.0/fs/files{FILE}", status=404, json={"error_code": "NOT_FOUND"}
    )
    dest = tmp_path / "data.csv"
    with pytest.raises(DatabricksApiError):
        hook.download_file(FILE, dest)
    assert not dest.exists()
    assert list(tmp_path.iterdir()) == []


@responses.activate
def test_get_file_metadata(hook):
    responses.add(
        responses.HEAD,
        f"{HOST}/api/2.0/fs/files{FILE}",
        status=200,
        headers={"Content-Length": "42", "Content-Type": "application/octet-stream"},
    )
    metadata = hook.get_file_metadata(FILE)
    assert metadata["content_length"] == 42
    responses.replace(responses.HEAD, f"{HOST}/api/2.0/fs/files{FILE}", status=404)
    assert hook.get_file_metadata(FILE) is None


@responses.activate
def test_create_directory(hook):
    responses.add(responses.PUT, f"{HOST}/api/2.0/fs/directories/Volumes/main/raw/landing/in", status=204)
    hook.create_directory("/Volumes/main/raw/landing/in")
    assert len(responses.calls) == 1


@responses.activate
def test_list_directory_follows_pages(hook):
    url = f"{HOST}/api/2.0/fs/directories/Volumes/main/raw/landing"
    responses.add(
        responses.GET,
        url,
        json={"contents": [{"path": "/Volumes/main/raw/landing/a"}], "next_page_token": "t2"},
    )
    responses.add(responses.GET, url, json={"contents": [{"path": "/Volumes/main/raw/landing/b"}]})
    entries = hook.list_directory("/Volumes/main/raw/landing")
    assert [e["path"] for e in entries] == ["/Volumes/main/raw/landing/a", "/Volumes/main/raw/landing/b"]
    assert responses.calls[1].request.params == {"page_token": "t2"}


def test_path_with_spaces_is_encoded(hook):
    assert hook._file_endpoint("/Volumes/main/raw/landing/a b.csv").endswith("/a%20b.csv")
