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
"""
Copy one ``ObjectStoragePath`` object to an exact key without leaving a partial object.

:func:`copy_object` takes an ``ObjectStoragePath`` from either import location
(``airflow.sdk`` on Airflow 3, ``airflow.io.path`` on Airflow 2.11) and needs no
core change. Within one store the object is copied by the filesystem
(``fs.copy``); across stores it is streamed in chunks, so memory use follows the
chunk size and not the object size.
"""

from __future__ import annotations

import contextlib
import posixpath
import shutil
import uuid
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from fsspec import AbstractFileSystem

    # Only the public path API is used at run time, so a path from ``airflow.sdk``
    # (Airflow 3) and one from ``airflow.io.path`` (Airflow 2.11) both work and
    # nothing here imports the Task SDK when the module is loaded.
    from airflow.sdk import ObjectStoragePath

__all__ = [
    "DEFAULT_CHUNK_SIZE",
    "copy_object",
]

#: Bytes read and written at a time when an object is streamed across stores.
DEFAULT_CHUNK_SIZE = 8 * 1024 * 1024

# Object stores have no directories, so nothing has to be created before a write.
_FLAT_PROTOCOLS = frozenset({"s3", "s3a", "gs", "gcs", "abfs", "abfss", "az", "adl", "memory", "msgraph"})

# Object stores publish an object only when its upload is completed, and a server-side copy
# replaces the key in one step; a rename there would be a second copy plus a delete. Every
# other filesystem (local disk, memory, SFTP, HDFS, ...) writes the target in place, so a
# failed write would leave a truncated object, and a rename is cheap.
_OBJECT_STORE_PROTOCOLS = _FLAT_PROTOCOLS - {"memory"}


def _writes_in_place(path: ObjectStoragePath) -> bool:
    return (path.protocol or "file") not in _OBJECT_STORE_PROTOCOLS


def _temp_path(path: str) -> str:
    # A hidden sibling of the destination, so the final rename stays within one directory.
    return posixpath.join(posixpath.dirname(path), f".{posixpath.basename(path)}.{uuid.uuid4().hex}.tmp")


def _discard(writer: Any) -> None:
    # fsspec writers publish what was written when they are closed, also after an error.
    # ``discard`` aborts the upload (an S3 multipart upload, a GCS resumable upload), and
    # marking the file closed stops ``close`` / ``__del__`` from completing it later.
    # Uncommitted Azure blocks are never published either.
    with contextlib.suppress(Exception):
        writer.discard()
    with contextlib.suppress(Exception):
        writer.closed = True


def _stream(
    source_fs: AbstractFileSystem,
    source: str,
    destination_fs: AbstractFileSystem,
    target: str,
    chunk_size: int,
) -> None:
    with source_fs.open(source, "rb") as reader:
        writer = destination_fs.open(target, "wb")
        try:
            shutil.copyfileobj(reader, writer, chunk_size)
            writer.close()
        except BaseException:
            _discard(writer)
            raise


def _copy_with_filesystems(
    src: ObjectStoragePath,
    dst: ObjectStoragePath,
    source_fs: AbstractFileSystem,
    destination_fs: AbstractFileSystem,
    chunk_size: int,
    *,
    same_store: bool,
) -> None:
    if dst.protocol not in _FLAT_PROTOCOLS:
        destination_fs.makedirs(posixpath.dirname(str(dst.path)), exist_ok=True)
    target = str(dst.path)
    if not _writes_in_place(dst):
        # Object store: the server-side copy is atomic, and a stream is published only
        # by its final ``close``; on failure it is discarded, so ``dst`` is left as it was.
        if same_store:
            source_fs.copy(str(src.path), target)
        else:
            _stream(source_fs, str(src.path), destination_fs, target, chunk_size)
        return
    if destination_fs.isdir(target):
        # A rename onto a directory would move the temporary object inside it.
        raise IsADirectoryError(
            f"Cannot copy {src} to {dst}: the destination is an existing directory; "
            "copy to a key inside it instead"
        )
    # Write next to the destination and rename into place once complete, so a reader or a
    # retry with ``if_exists="skip"`` never sees a truncated object at ``dst``.
    temp = _temp_path(target)
    try:
        if same_store:
            source_fs.copy(str(src.path), temp)
        else:
            _stream(source_fs, str(src.path), destination_fs, temp, chunk_size)
        destination_fs.mv(temp, target)
    except BaseException:
        with contextlib.suppress(Exception):  # best effort, keep the original error
            if destination_fs.exists(temp):
                destination_fs.rm(temp)
        raise


def copy_object(
    src: ObjectStoragePath,
    dst: ObjectStoragePath,
    *,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> None:
    """
    Copy one object to the exact key ``dst``.

    Within one store this is the filesystem's own copy. Across stores the object is
    streamed in chunks of ``chunk_size`` bytes.

    A failed copy leaves ``dst`` as it was: absent, or the object that was there
    before. It never leaves a partial object, so a retry copies the object again.

    * On object stores (S3, GCS, Azure, OneDrive/SharePoint) the server-side copy
      replaces the key in one step, and a streamed upload is only published when it
      completes; a failed upload is discarded.
    * On every other filesystem (local disk, memory, SFTP, ...) the object is written
      to a hidden temporary sibling (``.<name>.<random>.tmp``) and renamed onto ``dst``
      once complete. The temporary object is removed if the copy fails. A task that is
      killed before it can clean up may leave one behind; it never shadows ``dst``.

    Temporary-and-rename is not used on object stores because a rename there is a
    second full copy plus a delete.

    On those other filesystems, ``dst`` must not be an existing directory:
    ``IsADirectoryError`` is raised before anything is written. On object stores a
    key may sit next to a prefix of the same name, so no check is made there.
    """
    if chunk_size <= 0:
        raise ValueError(f"chunk_size must be positive, got {chunk_size}")
    _copy_with_filesystems(src, dst, src.fs, dst.fs, chunk_size, same_store=src.samestore(dst))
