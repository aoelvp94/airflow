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
from unittest import mock

import fsspec
import pytest

from airflow.providers.common.compat.openlineage.facet import Dataset
from airflow.providers.common.io import path_copy
from airflow.providers.common.io.operators.file_transfer import FileTransferOperator

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk import ObjectStoragePath
    from airflow.sdk.io import attach
else:
    from airflow.io import attach  # type: ignore[no-redef,attr-defined]
    from airflow.io.path import ObjectStoragePath  # type: ignore[no-redef]


def test_file_transfer_copy():
    with mock.patch(
        "airflow.providers.common.io.operators.file_transfer.ObjectStoragePath"
    ) as mock_object_storage_path:
        source_path = mock.MagicMock()
        target_path = mock.MagicMock()
        mock_object_storage_path.side_effect = [source_path, target_path]
        source_path.exists.return_value = True
        target_path.exists.return_value = False
        operator = FileTransferOperator(
            task_id="test_common_io_file_transfer_task",
            src="test_source",
            dst="test_target",
        )
        operator.execute(context={})
        mock_object_storage_path.assert_has_calls(
            [
                mock.call("test_source", conn_id=None),
                mock.call("test_target", conn_id=None),
            ],
        )
        source_path.copy.assert_called_once_with(target_path)
        target_path.copy.assert_not_called()


def test_get_openlineage_facets_on_start():
    src_bucket = "src-bucket"
    src_key = "src-key"
    dst_bucket = "dst-bucket"
    dst_key = "dst-key"

    expected_input = Dataset(namespace=f"s3://{src_bucket}", name=src_key)
    expected_output = Dataset(namespace=f"s3://{dst_bucket}", name=dst_key)
    op = FileTransferOperator(
        task_id="test",
        src=f"s3://{src_bucket}/{src_key}",
        dst=f"s3://{dst_bucket}/{dst_key}",
    )

    lineage = op.get_openlineage_facets_on_start()
    assert len(lineage.inputs) == 1
    assert len(lineage.outputs) == 1
    assert lineage.inputs[0] == expected_input
    assert lineage.outputs[0] == expected_output


def test_get_openlineage_facets_on_start_without_namespace():
    mock_src = mock.MagicMock(key="/src_key", protocol="s3", bucket="src_bucket", sep="/")
    mock_dst = mock.MagicMock(key="dst_key", protocol="gcs", bucket="", sep="/")

    # Ensure the `namespace` attribute does not exist
    if hasattr(mock_src, "namespace"):
        delattr(mock_src, "namespace")
    if hasattr(mock_dst, "namespace"):
        delattr(mock_dst, "namespace")

    operator = FileTransferOperator(
        task_id="task",
        src=mock_src,
        dst=mock_dst,
        source_conn_id="source_conn_id",
        dest_conn_id="dest_conn_id",
    )
    # Make sure the _get_path method returns the mock objects
    operator._get_path = mock.Mock(side_effect=[mock_src, mock_dst])

    lineage = operator.get_openlineage_facets_on_start()
    assert len(lineage.inputs) == 1
    assert len(lineage.outputs) == 1
    assert lineage.inputs[0] == Dataset(namespace="s3://src_bucket", name="src_key")
    assert lineage.outputs[0] == Dataset(namespace="gcs", name="dst_key")


@pytest.fixture
def memory_prefix():
    attach(protocol="memory", conn_id=None, fs=fsspec.filesystem("memory"))
    root = f"memory://ftop-{uuid.uuid4().hex}"
    yield root
    fs = fsspec.filesystem("memory")
    if fs.exists(root):
        fs.rm(root, recursive=True)


def _write(root: str, files: dict[str, bytes]) -> None:
    for key, data in files.items():
        ObjectStoragePath(f"{root}/{key}").write_bytes(data)


@pytest.fixture
def roots(request, memory_prefix, tmp_path):
    """A source and a destination root of the requested kinds (``memory`` or ``file``)."""

    def root(kind: str, name: str) -> ObjectStoragePath:
        if kind == "memory":
            return ObjectStoragePath(f"{memory_prefix}/{name}/")
        (tmp_path / name).mkdir()
        return ObjectStoragePath(f"file://{tmp_path / name}/")

    source_kind, destination_kind = request.param
    return root(source_kind, "src"), root(destination_kind, "dst")


def _interrupt_copies(
    monkeypatch, source_root: ObjectStoragePath, destination_root: ObjectStoragePath
) -> None:
    """
    Make every copy fail part-way, the way each kind of backend fails.

    A stream writes its first chunk and then fails. A same-store copy on a filesystem that
    writes in place (local disk, memory) writes part of its target and then fails.
    """

    def copyfileobj(reader, writer, length=0):
        writer.write(reader.read(length or 16))
        raise OSError("interrupted copy")

    in_place = path_copy._writes_in_place(destination_root)
    fs = source_root.fs

    def fs_copy(path1, path2, *args, **kwargs):
        if in_place:
            with fs.open(path2, "wb") as target:
                target.write(b"partial")
        raise OSError("interrupted copy")

    monkeypatch.setattr(path_copy.shutil, "copyfileobj", copyfileobj)
    monkeypatch.setattr(fs, "copy", fs_copy)


PAIRS = [("memory", "file"), ("file", "memory"), ("file", "file"), ("memory", "memory")]


class TestFileTransferOperatorSingleFileAtomic:
    def test_exact_key_goes_through_copy_object(self, memory_prefix):
        _write(memory_prefix, {"a.txt": b"1"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt")
        with mock.patch("airflow.providers.common.io.operators.file_transfer.copy_object") as copy_object:
            assert op.execute(context={}) is None
        copy_object.assert_called_once_with(
            ObjectStoragePath(f"{memory_prefix}/a.txt"), ObjectStoragePath(f"{memory_prefix}/b.txt")
        )

    def test_exact_key_is_copied(self, memory_prefix, tmp_path):
        _write(memory_prefix, {"a.txt": b"1"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=f"file://{tmp_path}/x/b.txt")
        assert op.execute(context={}) is None
        assert (tmp_path / "x" / "b.txt").read_bytes() == b"1"
        assert sorted(p.name for p in (tmp_path / "x").iterdir()) == ["b.txt"]

    def test_exact_key_is_reported_to_hook_lineage(self, memory_prefix):
        _write(memory_prefix, {"a.txt": b"1"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt")
        with mock.patch(
            "airflow.providers.common.compat.lineage.hook.get_hook_lineage_collector"
        ) as get_collector:
            op.execute(context={})
        collector = get_collector.return_value
        src, dst = ObjectStoragePath(f"{memory_prefix}/a.txt"), ObjectStoragePath(f"{memory_prefix}/b.txt")
        collector.add_input_asset.assert_called_once_with(context=src, uri=str(src))
        collector.add_output_asset.assert_called_once_with(context=dst, uri=str(dst))

    def test_existing_destination_still_fails_without_overwrite(self, memory_prefix):
        _write(memory_prefix, {"a.txt": b"1", "b.txt": b"old"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt")
        with pytest.raises(ValueError, match="already exists"):
            op.execute(context={})
        assert ObjectStoragePath(f"{memory_prefix}/b.txt").read_bytes() == b"old"

    @pytest.mark.parametrize("trailing_slash", [True, False])
    def test_directory_destination_keeps_path_copy(self, memory_prefix, tmp_path, trailing_slash):
        _write(memory_prefix, {"a.txt": b"1"})
        (tmp_path / "out").mkdir()
        dst = f"file://{tmp_path}/out" + ("/" if trailing_slash else "")
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=dst)
        with mock.patch("airflow.providers.common.io.operators.file_transfer.copy_object") as copy_object:
            op.execute(context={})
        copy_object.assert_not_called()
        assert sorted(p.name for p in (tmp_path / "out").iterdir()) == ["a.txt"]
        assert (tmp_path / "out" / "a.txt").read_bytes() == b"1"

    @pytest.mark.parametrize("roots", PAIRS, indirect=True, ids=lambda pair: "-".join(pair))
    def test_interrupted_overwrite_keeps_the_previous_object(self, roots, monkeypatch):
        source_root, destination_root = roots
        (source_root / "a.bin").write_bytes(b"new payload " * 64)
        (destination_root / "a.bin").write_bytes(b"previous")
        op = FileTransferOperator(
            task_id="t", src=str(source_root / "a.bin"), dst=str(destination_root / "a.bin"), overwrite=True
        )
        with monkeypatch.context() as patched:
            _interrupt_copies(patched, source_root, destination_root)
            with pytest.raises(OSError, match="interrupted copy"):
                op.execute(context={})
        assert (destination_root / "a.bin").read_bytes() == b"previous"
        assert sorted(p.name for p in destination_root.iterdir()) == ["a.bin"]

    @pytest.mark.parametrize("roots", PAIRS, indirect=True, ids=lambda pair: "-".join(pair))
    def test_interrupted_copy_leaves_nothing_and_a_retry_copies_it(self, roots, monkeypatch):
        source_root, destination_root = roots
        payload = b"new payload " * 64
        (source_root / "a.bin").write_bytes(payload)
        (destination_root / "keep.txt").write_bytes(b"keep")
        op = FileTransferOperator(
            task_id="t", src=str(source_root / "a.bin"), dst=str(destination_root / "a.bin")
        )
        with monkeypatch.context() as patched:
            _interrupt_copies(patched, source_root, destination_root)
            with pytest.raises(OSError, match="interrupted copy"):
                op.execute(context={})
        assert sorted(p.name for p in destination_root.iterdir()) == ["keep.txt"]
        assert op.execute(context={}) is None
        assert (destination_root / "a.bin").read_bytes() == payload
