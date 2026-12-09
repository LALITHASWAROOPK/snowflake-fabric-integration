"""Create synthetic Iceberg tables and exercise initial/incremental publication."""
import argparse
import json
import tempfile
import time
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, LongType, StringType

from .replicate import sync

SCHEMA = Schema(NestedField(1, "id", LongType(), required=False),
                NestedField(2, "value", StringType(), required=False))


def make_tables(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    catalog = SqlCatalog("demo", uri="sqlite:///" + (root / "catalog.db").as_posix(),
                         warehouse=(root / "warehouse").as_uri(),
                         **{"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"})
    catalog.create_namespace("demo")
    source = catalog.create_table("demo.source", schema=SCHEMA, properties={"format-version": "2"})
    target = catalog.create_table("demo.target", schema=SCHEMA, properties={"format-version": "2"})
    return catalog, source, target


def rows(items):
    return pa.table({"id": pa.array([x[0] for x in items], type=pa.int64()),
                     "value": pa.array([x[1] for x in items], type=pa.string())})


def run(root: Path):
    _, source, target = make_tables(root)
    reports = []
    def replicate(label):
        started = time.perf_counter()
        result = sync(source.metadata_location, target)
        assert sorted(source.scan().to_arrow().to_pylist(), key=lambda r: r["id"]) == sorted(
            target.scan().to_arrow().to_pylist(), key=lambda r: r["id"])
        reports.append({"step": label, **result, "seconds": round(time.perf_counter()-started, 3),
                        "rows": target.scan().to_arrow().num_rows, "row_comparison": "PASS"})
    source.append(rows([(1, "alpha"), (2, "beta")]))
    replicate("initial")
    source.append(rows([(3, "gamma")]))
    replicate("insert")
    source.overwrite(rows([(1, "updated"), (3, "gamma")]))
    replicate("update_and_delete_copy_on_write")
    replicate("unchanged")
    source.delete("id >= 0")
    replicate("delete_all")
    (root / "report.json").write_text(json.dumps(reports, indent=2))
    return reports


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, help="New, empty output directory (default: temporary)")
    args = parser.parse_args()
    root = args.output.resolve() if args.output else Path(tempfile.mkdtemp(prefix="iceberg-bridge-"))
    if root.exists() and any(root.iterdir()):
        parser.error("Output directory must be empty; existing data is never removed")
    print(json.dumps({"output": str(root), "results": run(root)}, indent=2))

if __name__ == "__main__":
    main()
