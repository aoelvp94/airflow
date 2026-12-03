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

import ast
import uuid
from pathlib import Path
from unittest import mock

import fsspec
import pytest
from fsspec.implementations.memory import MemoryFileSystem
from fsspec.spec import AbstractBufferedFile

from airflow.providers.common.io import path_copy
from airflow.providers.common.io.path_copy import copy_object

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk import ObjectStoragePath
    from airflow.sdk.io import attach
else:
    from airflow.io import attach  # type: ignore[no-redef,attr-defined]
    from airflow.io.path import ObjectStoragePath  # type: ignore[no-redef]


@pytest.fixture
def memory_root():
    attach(protocol="memory", conn_id=None, fs=fsspec.filesystem("memory"))
    root = ObjectStoragePath(f"memory://bucket-{uuid.uuid4().hex}/")
    yield root
    fs = fsspec.filesystem("memory")
    if fs.exists(root.path):
        fs.rm(root.path, recursive=True)


def _write(root: ObjectStoragePath, files: dict[str, bytes]) -> None:
    for key, data in files.items():
        path = root / key
        if path.protocol == "file":
            path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)


def _read_all(root: ObjectStoragePath) -> dict[str, bytes]:
    """Every object under ``root``, by its key relative to ``root``, temporary siblings included."""
    prefix = str(root.path).rstrip("/")
    return {
        name[len(prefix) :].lstrip("/"): root.fs.cat_file(name)
        for name in root.fs.find(prefix)
        if not name.endswith("/")
    }


class TestCopyObject:
    def test_failed_stream_removes_partial_destination(self, memory_root, tmp_path):
        _write(memory_root, {"src.bin": b"x" * 100})
        dst = ObjectStoragePath(f"file://{tmp_path}/dst.bin")
        with mock.patch.object(path_copy.shutil, "copyfileobj", side_effect=OSError("boom")):
            with pytest.raises(OSError, match="boom"):
                copy_object(memory_root / "src.bin", dst)
        assert not dst.exists()

    def test_source_that_cannot_be_opened_leaves_the_destination(self, memory_root, tmp_path):
        _write(memory_root, {"src.bin": b"new"})
        src = memory_root / "src.bin"
        dst = ObjectStoragePath(f"file://{tmp_path}/dst.bin")
        dst.write_bytes(b"old")
        with mock.patch.object(type(src.fs), "_open", side_effect=PermissionError("denied")):
            with pytest.raises(PermissionError, match="denied"):
                copy_object(src, dst)
        assert dst.read_bytes() == b"old"

    def test_creates_local_parent_directories(self, memory_root, tmp_path):
        _write(memory_root, {"src.txt": b"1"})
        dst = ObjectStoragePath(f"file://{tmp_path}/a/b/c.txt")
        copy_object(memory_root / "src.txt", dst)
        assert dst.read_bytes() == b"1"

    @pytest.mark.parametrize("chunk_size", [0, -1])
    def test_rejects_bad_chunk_size(self, memory_root, chunk_size):
        _write(memory_root, {"src.txt": b"1"})
        with pytest.raises(ValueError, match="chunk_size must be positive"):
            copy_object(memory_root / "src.txt", memory_root / "dst.txt", chunk_size=chunk_size)


PAYLOAD = b"0123456789abcdef" * 64


def _root(kind: str, tmp_path: Path, memory_root: ObjectStoragePath, name: str) -> ObjectStoragePath:
    if kind == "file":
        (tmp_path / name).mkdir()
        return ObjectStoragePath(f"file://{tmp_path / name}")
    return memory_root / name


def _fail_mid_write(monkeypatch, src: ObjectStoragePath) -> None:
    """Write the first 32 bytes, then fail: in the stream, and in a same-store ``fs.copy``."""

    def copyfileobj(reader, writer, length=0):
        writer.write(reader.read(32))
        raise OSError("simulated mid-copy failure")

    def fs_copy(self, path1, path2, *args, **kwargs):
        with self.open(path2, "wb") as target:
            target.write(PAYLOAD[:32])
        raise OSError("simulated mid-copy failure")

    monkeypatch.setattr(path_copy.shutil, "copyfileobj", copyfileobj)
    monkeypatch.setattr(type(src.fs), "copy", fs_copy)


@pytest.mark.parametrize(
    ("source_kind", "destination_kind"),
    [("memory", "file"), ("file", "memory"), ("file", "file"), ("memory", "memory")],
)
class TestNoPartialObjects:
    """A failed copy never leaves a partial object; temporary siblings are cleaned up."""

    def test_failed_copy_leaves_no_object_and_a_retry_copies_it(
        self, source_kind, destination_kind, memory_root, tmp_path, monkeypatch
    ):
        src = _root(source_kind, tmp_path, memory_root, "src")
        dst = _root(destination_kind, tmp_path, memory_root, "dst")
        _write(src, {"big.bin": PAYLOAD})
        _write(dst, {"keep.txt": b"keep"})
        with monkeypatch.context() as patched:
            _fail_mid_write(patched, src)
            with pytest.raises(OSError, match="simulated mid-copy failure"):
                copy_object(src / "big.bin", dst / "big.bin")
        assert _read_all(dst) == {"keep.txt": b"keep"}
        copy_object(src / "big.bin", dst / "big.bin")
        assert _read_all(dst) == {"big.bin": PAYLOAD, "keep.txt": b"keep"}

    def test_failed_overwrite_keeps_the_previous_object(
        self, source_kind, destination_kind, memory_root, tmp_path, monkeypatch
    ):
        src = _root(source_kind, tmp_path, memory_root, "src")
        dst = _root(destination_kind, tmp_path, memory_root, "dst")
        _write(src, {"big.bin": PAYLOAD})
        _write(dst, {"big.bin": b"previous"})
        with monkeypatch.context() as patched:
            _fail_mid_write(patched, src)
            with pytest.raises(OSError, match="simulated mid-copy failure"):
                copy_object(src / "big.bin", dst / "big.bin")
        assert _read_all(dst) == {"big.bin": b"previous"}

    def test_existing_directory_at_the_key_raises_and_is_left_alone(
        self, source_kind, destination_kind, memory_root, tmp_path
    ):
        src = _root(source_kind, tmp_path, memory_root, "src")
        dst = _root(destination_kind, tmp_path, memory_root, "dst")
        _write(src, {"out": PAYLOAD})
        _write(dst, {"out/inner.txt": b"inner"})
        with pytest.raises(IsADirectoryError, match="the destination is an existing directory"):
            copy_object(src / "out", dst / "out")
        assert _read_all(dst) == {"out/inner.txt": b"inner"}

    def test_success_leaves_no_temporary_object(self, source_kind, destination_kind, memory_root, tmp_path):
        src = _root(source_kind, tmp_path, memory_root, "src")
        dst = _root(destination_kind, tmp_path, memory_root, "dst")
        _write(src, {"big.bin": PAYLOAD})
        _write(dst, {"big.bin": b"previous"})
        copy_object(src / "big.bin", dst / "big.bin")
        assert _read_all(dst) == {"big.bin": PAYLOAD}


class _UploadFile(AbstractBufferedFile):
    """An object-store style writer: parts are uploaded, the object is published on the final flush."""

    def _initiate_upload(self):
        self._uploaded = b""

    def _upload_chunk(self, final=False):
        self._uploaded += self.buffer.getvalue()
        self.fs.parts_uploaded += 1
        if final:
            self.fs.pipe_file(self.path, self._uploaded)
        return True

    def discard(self):
        self.fs.discarded.append(self.path)


class _ObjectStoreFileSystem(MemoryFileSystem):
    protocol = "s3"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.store = {}
        self.pseudo_dirs = [""]
        self.discarded: list[str] = []
        self.parts_uploaded = 0

    def _open(self, path, mode="rb", **kwargs):
        if "w" in mode and "data" not in kwargs:  # ``pipe_file`` (data=...) publishes directly
            return _UploadFile(self, path, mode, block_size=64)
        return super()._open(path, mode, **kwargs)

    def mv(self, *args, **kwargs):
        raise AssertionError("no rename on an object store")


class TestObjectStoreWrites:
    @pytest.fixture
    def object_store(self):
        fs = _ObjectStoreFileSystem(skip_instance_cache=True)
        conn_id = f"fake_s3_{uuid.uuid4().hex}"
        attach(protocol="s3", conn_id=conn_id, fs=fs)
        return fs, ObjectStoragePath("s3://bucket/dst/", conn_id=conn_id)

    def test_failed_stream_is_discarded_and_keeps_the_previous_object(
        self, object_store, memory_root, monkeypatch
    ):
        fs, dst = object_store
        _write(memory_root, {"big.bin": PAYLOAD})
        fs.pipe_file(str((dst / "big.bin").path), b"previous")

        def copyfileobj(reader, writer, length=0):
            writer.write(reader.read(200))  # more than one part
            raise OSError("simulated mid-copy failure")

        monkeypatch.setattr(path_copy.shutil, "copyfileobj", copyfileobj)
        with pytest.raises(OSError, match="simulated mid-copy failure"):
            copy_object(memory_root / "big.bin", dst / "big.bin")
        assert fs.parts_uploaded >= 1
        key = fs._strip_protocol(str((dst / "big.bin").path))
        assert fs.discarded == [key]
        assert fs.cat_file(key) == b"previous"
        assert sorted(fs.store) == [key]

    def test_stream_is_published_without_a_temporary_object(self, object_store, memory_root):
        fs, dst = object_store
        _write(memory_root, {"big.bin": PAYLOAD})
        copy_object(memory_root / "big.bin", dst / "big.bin")
        key = fs._strip_protocol(str((dst / "big.bin").path))
        assert fs.cat_file(key) == PAYLOAD
        assert sorted(fs.store) == [key]
        assert fs.discarded == []


def test_no_runtime_import_of_a_path_class():
    """The helpers accept a path from airflow.sdk or airflow.io.path, so neither is imported at run time."""
    tree = ast.parse(Path(path_copy.__file__).read_text())
    runtime_imports = [
        node.module
        for node in tree.body
        if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("airflow")
    ]
    assert runtime_imports == []
