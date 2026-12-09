"""Reconcile a pinned Iceberg snapshot using official PyIceberg metadata APIs.

Only local files, unpartitioned V2 tables and unchanged schemas are supported.
The source metadata file is an explicit pin, never inferred from a directory.
A filesystem lock serializes this example's writers. Cloud deployments require
conditional distributed locking and a validated publication/catalog adapter.
"""
from __future__ import annotations

import copy
import hashlib
import os
import shutil
import tempfile
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import unquote, urlparse

from pyiceberg.table import StaticTable, Table
from pyiceberg.manifest import DataFile, DATA_FILE_TYPE


class ReviewRequired(ValueError):
    """A semantic mismatch requires review; retrying blindly is unsafe."""


def local_path(uri: str) -> Path:
    parsed = urlparse(uri)
    if parsed.scheme != "file" or parsed.netloc not in ("", "localhost"):
        raise ReviewRequired("This reference supports local file:// URIs only")
    value = unquote(parsed.path)
    if os.name == "nt" and len(value) > 2 and value[0] == "/" and value[2] == ":":
        value = value[1:]
    return Path(value).resolve()


def digest(path: Path) -> str:
    result = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            result.update(chunk)
    return result.hexdigest()


@contextmanager
def exclusive_lock(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    lock = root / ".replication.lock"
    # Never steal a stale lock. The operator must inspect interrupted work.
    fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    try:
        os.write(fd, str(os.getpid()).encode())
        yield
    finally:
        os.close(fd)
        lock.unlink()


def active_files(table: Table):
    result = {}
    if table.current_snapshot() is None:
        return result
    for task in table.scan().plan_files():
        if task.delete_files:
            raise ReviewRequired("Row-level delete files are not supported")
        result[task.file.file_path] = task.file
    return result


def copy_verified(source: Path, destination: Path, expected_size: int) -> bool:
    if not source.is_file() or source.stat().st_size != expected_size:
        raise ReviewRequired("Source file missing or size differs from manifest")
    source_hash = digest(source)
    if destination.exists():
        if destination.stat().st_size != expected_size or digest(destination) != source_hash:
            raise ReviewRequired("Existing destination file differs; refusing overwrite")
        return False
    destination.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=".copy-", dir=destination.parent)
    os.close(fd)
    staged = Path(name)
    try:
        shutil.copyfile(source, staged)
        if staged.stat().st_size != expected_size or digest(staged) != source_hash:
            raise ReviewRequired("Copied file checksum mismatch")
        os.replace(staged, destination)
    finally:
        staged.unlink(missing_ok=True)
    return True


def sync(metadata_uri: str, destination: Table) -> dict:
    """Copy changed immutable files, then atomically publish an Iceberg snapshot.

    Source markers live in the destination snapshot summary, making a catalog
    commit the checkpoint: a crash after commit does not lose separate state.
    Full current-file enumeration is used; data files themselves are incremental.
    """
    source = StaticTable.from_metadata(metadata_uri, properties={"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"})
    source_root = local_path(source.location())
    target_root = local_path(destination.location())
    if source_root == target_root or source_root in target_root.parents or target_root in source_root.parents:
        raise ReviewRequired("Source and destination must be disjoint")
    with exclusive_lock(target_root):
        destination.refresh()
        if source.metadata.format_version != 2 or destination.metadata.format_version != 2:
            raise ReviewRequired("Only Iceberg V2 is supported")
        if source.spec().fields or destination.spec().fields:
            raise ReviewRequired("Partitioned tables require a separate tested adapter")
        if source.schema() != destination.schema():
            raise ReviewRequired("Schema changed; explicit schema migration required")
        snapshot = source.current_snapshot()
        if snapshot is None:
            raise ReviewRequired("No source snapshot; do not infer an empty table")
        identity = str(source.metadata.table_uuid)
        current = destination.current_snapshot()
        summary = dict(current.summary.model_dump()) if current else {}
        previous = summary.get("bridge.source.snapshot")
        if current and summary.get("bridge.source.uuid") != identity:
            raise ReviewRequired("Destination is not owned by this source")
        if previous and int(previous) != snapshot.snapshot_id:
            retained = {s.snapshot_id: s for s in source.metadata.snapshots}
            cursor = snapshot.snapshot_id
            while cursor != int(previous):
                node = retained.get(cursor)
                if node is None or node.parent_snapshot_id is None:
                    raise ReviewRequired("Snapshot ancestry unavailable; explicit rebaseline required")
                cursor = node.parent_snapshot_id
        desired = {}
        copied = reused = copied_bytes = 0
        for uri, descriptor in active_files(source).items():
            src = local_path(uri)
            try:
                relative = src.relative_to(source_root)
            except ValueError as exc:
                raise ReviewRequired("Data file lies outside pinned source root") from exc
            if not relative.parts or relative.parts[0] != "data":
                raise ReviewRequired("Only files under the source data directory are supported")
            dst = (target_root / relative).resolve()
            if target_root not in dst.parents:
                raise ReviewRequired("Destination path escapes table root")
            changed = copy_verified(src, dst, descriptor.file_size_in_bytes)
            copied += int(changed)
            reused += int(not changed)
            copied_bytes += descriptor.file_size_in_bytes if changed else 0
            fields = {f.name: copy.deepcopy(getattr(descriptor, f.name))
                      for f in DATA_FILE_TYPE[2].fields}
            fields["file_path"] = dst.as_uri()
            mapped = DataFile.from_args(**fields)
            mapped.spec_id = destination.spec().spec_id
            desired[mapped.file_path] = mapped
        existing = active_files(destination)
        for path in set(existing) & set(desired):
            if existing[path].file_size_in_bytes != desired[path].file_size_in_bytes:
                raise ReviewRequired("Immutable descriptor size changed")
        if previous == str(snapshot.snapshot_id):
            if set(existing) != set(desired):
                raise ReviewRequired("Checkpoint and active destination files differ")
            return {"status": "SKIPPED_UNCHANGED", "copied_files": copied, "reused_files": reused}
        properties = {"bridge.source.uuid": identity,
                      "bridge.source.snapshot": str(snapshot.snapshot_id),
                      "bridge.source.metadata": metadata_uri}
        # PyIceberg serializes manifests and metadata; never string-replace JSON/Avro.
        with destination.transaction() as transaction:
            with transaction.update_snapshot(snapshot_properties=properties).overwrite() as update:
                for path in set(existing) - set(desired):
                    update.delete_data_file(existing[path])
                for path in set(desired) - set(existing):
                    update.append_data_file(desired[path])
        destination.refresh()
        published = active_files(destination)
        if set(published) != set(desired):
            raise ReviewRequired("Published file set differs; inspect before retry")
        return {"status": "SUCCEEDED", "source_snapshot": snapshot.snapshot_id,
                "destination_snapshot": destination.current_snapshot().snapshot_id,
                "copied_files": copied, "copied_bytes": copied_bytes,
                "reused_files": reused, "active_files": len(desired),
                "removed_active_files": len(set(existing) - set(desired))}
