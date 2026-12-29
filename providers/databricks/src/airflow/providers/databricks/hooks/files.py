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
"""Hook for the Databricks Files API on Unity Catalog volumes."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import IO, Any
from urllib.parse import quote

import requests
from requests.auth import AuthBase, HTTPBasicAuth

from airflow.providers.databricks.exceptions import DatabricksApiError, DatabricksVolumeTransferError
from airflow.providers.databricks.hooks.databricks_base import BaseDatabricksHook, _TokenAuth

FILES_ENDPOINT = "2.0/fs/files"
DIRECTORIES_ENDPOINT = "2.0/fs/directories"
CHUNK_SIZE = 8 * 1024 * 1024
# The Files API accepts uploads of up to 5 GiB in a single request.
MAX_UPLOAD_SIZE = 5 * 1024**3
VOLUME_PREFIX = "/Volumes/"


def validate_volume_path(path: str, *, allow_volume_root: bool = True) -> str:
    """
    Validate a Unity Catalog volume path and return it normalized.

    Valid paths look like ``/Volumes/<catalog>/<schema>/<volume>`` or
    ``/Volumes/<catalog>/<schema>/<volume>/<path>``. A ``dbfs:`` scheme is stripped.
    """
    if not isinstance(path, str) or not path:
        raise ValueError("A volume path must be provided.")
    normalized = path[len("dbfs:") :] if path.startswith("dbfs:") else path
    if not normalized.startswith(VOLUME_PREFIX):
        raise ValueError(f"Volume paths must start with {VOLUME_PREFIX!r}, got {path!r}.")
    parts = [p for p in normalized[len(VOLUME_PREFIX) :].split("/") if p]
    if len(parts) < 3:
        raise ValueError(
            f"Volume paths must include catalog, schema and volume: /Volumes/<catalog>/<schema>/<volume>/..., got {path!r}."
        )
    if not allow_volume_root and len(parts) == 3:
        raise ValueError(f"Expected a file path inside a volume, got {path!r}.")
    if any(p in (".", "..") for p in parts):
        raise ValueError(f"Volume paths must not contain '.' or '..' segments, got {path!r}.")
    return "/" + "/".join(["Volumes", *parts])


class DatabricksFilesHook(BaseDatabricksHook):
    """
    Interact with files and directories in Unity Catalog volumes through the Databricks Files API.

    See: https://docs.databricks.com/api/workspace/files
    """

    def _request(
        self,
        method: str,
        endpoint: str,
        *,
        params: dict[str, Any] | None = None,
        data: IO[bytes] | None = None,
        headers: dict[str, str] | None = None,
        stream: bool = False,
    ) -> requests.Response:
        """Send an authenticated request to the Files API with the hook's retry policy."""
        url = self._endpoint_url(f"api/{endpoint}")
        request_headers = {**self.user_agent_header, **self._get_aad_headers(), **(headers or {})}
        auth: AuthBase
        token = self._get_token()
        if token:
            auth = _TokenAuth(token)
        else:
            auth = HTTPBasicAuth(self._get_connection_attr("login"), self.databricks_conn.password)

        try:
            for attempt in self._get_retry_object():
                with attempt:
                    if data is not None:
                        data.seek(0)
                    response = requests.request(
                        method,
                        url,
                        params=params,
                        data=data,
                        auth=auth,
                        headers=request_headers,
                        timeout=self.timeout_seconds,
                        stream=stream,
                        **self._get_requests_kwargs(),
                    )
                    response.raise_for_status()
                    return response
        except requests.HTTPError as e:
            raise DatabricksApiError(
                f"Response: {e.response.content.decode(errors='replace')}, Status Code: {e.response.status_code}",
                http_status_code=e.response.status_code,
                error_code=self._get_error_code(e) or None,
            ) from e
        raise DatabricksVolumeTransferError("API requests to Databricks failed. Giving up.")

    @staticmethod
    def _file_endpoint(path: str) -> str:
        return f"{FILES_ENDPOINT}{quote(validate_volume_path(path, allow_volume_root=False), safe='/')}"

    @staticmethod
    def _directory_endpoint(path: str) -> str:
        return f"{DIRECTORIES_ENDPOINT}{quote(validate_volume_path(path), safe='/')}"

    def upload_file(self, volume_path: str, local_path: str | os.PathLike, overwrite: bool = True) -> int:
        """
        Upload a local file to a volume. Returns the number of bytes uploaded.

        The file is streamed from disk, so large files are not loaded into memory.
        See: https://docs.databricks.com/api/workspace/files/upload
        """
        endpoint = self._file_endpoint(volume_path)
        size = os.path.getsize(local_path)
        if size > MAX_UPLOAD_SIZE:
            raise DatabricksVolumeTransferError(
                f"{local_path} is {size} bytes; the Files API accepts uploads of up to 5 GiB."
            )
        with open(local_path, "rb") as fh:
            self._request(
                "PUT",
                endpoint,
                params={"overwrite": str(overwrite).lower()},
                data=fh,
                headers={"Content-Type": "application/octet-stream"},
            )
        return size

    def download_file(self, volume_path: str, local_path: str | os.PathLike, overwrite: bool = True) -> int:
        """
        Download a file from a volume to the local filesystem. Returns the number of bytes written.

        The response is streamed to a temporary file next to the destination and moved into place
        once complete, so a failed download does not leave a partial file at ``local_path``.
        See: https://docs.databricks.com/api/workspace/files/download
        """
        endpoint = self._file_endpoint(volume_path)
        destination = Path(local_path)
        if destination.exists() and not overwrite:
            raise DatabricksVolumeTransferError(f"{destination} already exists and overwrite is False.")
        destination.parent.mkdir(parents=True, exist_ok=True)
        response = self._request("GET", endpoint, stream=True)
        written = 0
        fd, tmp_name = tempfile.mkstemp(dir=destination.parent, prefix=f".{destination.name}.")
        try:
            with os.fdopen(fd, "wb") as out:
                for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
                    if chunk:
                        out.write(chunk)
                        written += len(chunk)
            os.replace(tmp_name, destination)
        except BaseException:
            if os.path.exists(tmp_name):
                os.remove(tmp_name)
            raise
        finally:
            response.close()
        return written

    def get_file_metadata(self, volume_path: str) -> dict[str, Any] | None:
        """
        Return metadata of a file (``content_length``, ``content_type``, ``last_modified``), or None if it does not exist.

        See: https://docs.databricks.com/api/workspace/files/getmetadata
        """
        endpoint = self._file_endpoint(volume_path)
        try:
            response = self._request("HEAD", endpoint)
        except DatabricksApiError as err:
            if err.http_status_code == 404:
                return None
            raise
        length = response.headers.get("Content-Length")
        return {
            "content_length": int(length) if length is not None else None,
            "content_type": response.headers.get("Content-Type"),
            "last_modified": response.headers.get("Last-Modified"),
        }

    def create_directory(self, volume_path: str) -> None:
        """
        Create a directory, including missing parents. Succeeds if it already exists.

        See: https://docs.databricks.com/api/workspace/files/createdirectory
        """
        self._request("PUT", self._directory_endpoint(volume_path))

    def list_directory(self, volume_path: str) -> list[dict[str, Any]]:
        """
        List the contents of a directory, following pagination.

        See: https://docs.databricks.com/api/workspace/files/listdirectorycontents
        """
        endpoint = self._directory_endpoint(volume_path)
        entries: list[dict[str, Any]] = []
        params: dict[str, Any] = {}
        while True:
            payload = self._request("GET", endpoint, params=params).json()
            entries.extend(payload.get("contents", []))
            token = payload.get("next_page_token")
            if not token:
                return entries
            params = {"page_token": token}
