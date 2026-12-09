from pathlib import Path
import pytest
from iceberg_bridge.demo import make_tables, rows, run
from iceberg_bridge.replicate import sync, local_path, ReviewRequired, exclusive_lock


def test_demo(tmp_path):
    reports = run(tmp_path)
    assert [r["rows"] for r in reports] == [2, 3, 2, 2, 0]
    assert reports[1]["reused_files"] >= 1
    assert reports[3]["status"] == "SKIPPED_UNCHANGED"
    assert reports[3]["copied_files"] == 0


def test_missing_source_leaves_destination_unchanged(tmp_path):
    _, source, target = make_tables(tmp_path)
    source.append(rows([(1, "one")]))
    sync(source.metadata_location, target)
    before = target.current_snapshot().snapshot_id
    source.append(rows([(2, "two")]))
    files = list(source.scan().plan_files())
    new_file = files[0].file
    local_path(new_file.file_path).unlink()
    with pytest.raises(ReviewRequired, match="missing"):
        sync(source.metadata_location, target)
    target.refresh()
    assert target.current_snapshot().snapshot_id == before


def test_foreign_source_rejected(tmp_path):
    c, source, target = make_tables(tmp_path)
    source.append(rows([(1, "one")]))
    sync(source.metadata_location, target)
    other = c.create_table("demo.other", schema=source.schema())
    other.append(rows([(9, "other")]))
    with pytest.raises(ReviewRequired, match="not owned"):
        sync(other.metadata_location, target)


def test_corrupt_copy_rejected(tmp_path):
    _, source, target = make_tables(tmp_path)
    source.append(rows([(1, "one")]))
    sync(source.metadata_location, target)
    file = next(iter(target.scan().plan_files())).file
    local_path(file.file_path).write_bytes(b"corrupted")
    with pytest.raises(ReviewRequired, match="differs"):
        sync(source.metadata_location, target)


def test_lock_not_stolen(tmp_path):
    with exclusive_lock(tmp_path):
        with pytest.raises(FileExistsError):
            with exclusive_lock(tmp_path):
                pass
        assert (tmp_path / ".replication.lock").exists()


def test_no_snapshot_is_not_empty(tmp_path):
    _, source, target = make_tables(tmp_path)
    with pytest.raises(ReviewRequired, match="No source snapshot"):
        sync(source.metadata_location, target)


def test_schema_change_requires_review(tmp_path):
    from pyiceberg.types import StringType
    _, source, target = make_tables(tmp_path)
    source.append(rows([(1, "one")]))
    sync(source.metadata_location, target)
    with source.update_schema() as update:
        update.add_column("new_value", StringType())
    with pytest.raises(ReviewRequired, match="Schema changed"):
        sync(source.metadata_location, target)

def test_old_snapshot_cannot_roll_back_target(tmp_path):
    _, source, target = make_tables(tmp_path)
    source.append(rows([(1, "one")]))
    old_pin = source.metadata_location
    sync(old_pin, target)
    source.append(rows([(2, "two")]))
    sync(source.metadata_location, target)
    current = target.current_snapshot().snapshot_id
    with pytest.raises(ReviewRequired, match="ancestry"):
        sync(old_pin, target)
    assert target.current_snapshot().snapshot_id == current


def test_copy_failure_then_retry_reuses_completed_files(tmp_path, monkeypatch):
    import iceberg_bridge.replicate as engine
    _, source, target = make_tables(tmp_path)
    source.append(rows([(1, "one")]))
    source.append(rows([(2, "two")]))
    original = engine.copy_verified
    calls = 0
    def interrupted(*args):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("simulated interruption")
        return original(*args)
    monkeypatch.setattr(engine, "copy_verified", interrupted)
    with pytest.raises(OSError, match="interruption"):
        sync(source.metadata_location, target)
    assert target.current_snapshot() is None
    monkeypatch.setattr(engine, "copy_verified", original)
    result = sync(source.metadata_location, target)
    assert result["status"] == "SUCCEEDED"
    assert result["reused_files"] == 1
    assert target.scan().to_arrow().num_rows == 2
