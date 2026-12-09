# Local validation record

Validated December 9, 2026 with Python 3.13 on Windows and PyIceberg 0.10.0.
Nine tests passed. Upstream dependency deprecation warnings and a pure-Python
Avro decoder warning were observed; neither prevented the tests from completing.

| Synthetic step | Rows after sync | Files copied | Files reused | Row comparison |
|---|---:|---:|---:|---|
| Initial | 2 | 1 | 0 | PASS |
| Insert | 3 | 1 | 1 | PASS |
| Copy-on-write update and delete | 2 | 1 | 0 | PASS |
| Unchanged | 2 | 0 | 1 | PASS |
| Delete all | 0 | 0 | 0 | PASS |

Failure tests cover missing source files, corrupt destination bytes, foreign source
identity, schema change, exclusive locks, missing initial snapshot, attempted
snapshot rollback and interrupted-copy retry. These are local integration tests,
not cloud, Fabric conversion, distributed concurrency or production-scale tests.
