# Snowflake meets Microsoft Fabric: an Iceberg integration reference

A small, independently written example of copying immutable
Parquet files and publishing destination Iceberg metadata with official Apache
PyIceberg APIs. It contains synthetic data only and no organization-specific code,
configuration, identities or credentials.

This is a **runnable local reference**, not a deployable Snowflake/Fabric connector.
The local flow is tested; remote authentication, OneLake publication and Fabric
shortcut conversion need separately validated adapters. No production timings or
cost savings are claimed.

## Why this approach?

This design was motivated by a regional constraint: a Snowflake replica can place
Iceberg files in one OneLake region while the Fabric workspaces consuming them
remain in another. Microsoft currently documents a same-region requirement for
**OneLake shortcuts using Iceberg table-format virtualization**. This is a specific
limitation of that feature, not a claim that every Fabric shortcut is restricted
to one region.

The proposed approach copies the required files from the replica location into
OneLake storage in the consumer's region, then publishes Iceberg metadata whose
file references resolve to those local copies. A Fabric shortcut can point to that
local Iceberg folder and let Fabric generate the virtual Delta representation.
The original source and existing consumer workspaces do not need to move.

For example: **Snowflake replica in Azure Central US -> copy changed files into
OneLake in North Central US -> publish local Iceberg metadata -> same-region Fabric
shortcuts.** The Parquet data is copied; its file references must be relocated
through Iceberg APIs. Copying metadata files unchanged would still reference the
original storage location.

This repository demonstrates the copy-and-publish mechanics locally. It does not
claim to have validated cross-region cloud transport or Fabric conversion itself,
and localizing the files does not guarantee freedom from other conversion or
reader issues. Copying also introduces storage, transfer and orchestration costs.

See Microsoft's [availability and platform limitations](https://learn.microsoft.com/en-us/fabric/onelake/onelake-iceberg-tables#availability-and-platform-limitations),
checked December 9, 2026. Recheck the restriction before adopting this workaround;
Microsoft describes it as temporary.

```mermaid
flowchart LR
    A[Explicit source Iceberg metadata pin] --> B[Scan current active files]
    B --> C[Copy missing immutable files]
    C --> D[Verify bytes]
    D --> E[PyIceberg destination snapshot commit]
    E --> F[Read and compare synthetic rows]
    E -. Cloud adapter required .-> G[OneLake / Fabric shortcut]
```

## Run in five minutes

Requires Python 3.11+ and access to PyPI. No cloud account is needed.

```shell
python -m venv .venv
# Windows PowerShell: .venv\Scripts\Activate.ps1
# macOS/Linux: source .venv/bin/activate
python -m pip install -e ".[test]"
python -m pytest -q
iceberg-copy-demo
```

The demo creates a temporary SQLite catalog and two real Iceberg V2 tables with
real Parquet data. It exercises initial load, append, copy-on-write update/delete,
unchanged retry and deletion of all rows. Every step compares source and destination
rows. The output prints the temporary directory containing `report.json`.
For a chosen new directory: `iceberg-copy-demo --output .demo`.
Existing nonempty output directories are rejected, never deleted.

## What is incremental?

The engine scans the pinned current snapshot's active file descriptors and copies
files not already present locally. It adds/removes destination file references in
an Iceberg overwrite commit. It does **not** infer business updates from timestamps
or perform a primary-key MERGE. Removed files remain on disk for historical reads;
physical cleanup is deliberately excluded. Metadata scanning and checksum
verification still do work even on an unchanged run.

PyIceberg writes manifests and metadata. Parquet bytes are copied without rewriting.
Source and destination snapshot IDs are intentionally different. The source UUID
and snapshot are stored in the destination snapshot summary, so the destination
catalog commit also records the ingestion checkpoint.

## Boundaries

- Local `file://` storage, unpartitioned Iceberg V2 and fixed schemas only.
- Copy-on-write changes are supported; position/equality delete files are rejected.
- Missing ancestry, schema changes, foreign-source identity and corrupt files fail
  closed. There is no automatic reset, native Delta fallback or source mutation.
- One writer per destination; the local lock is not a distributed cloud lease.
- Full file enumeration and content hashing favor clarity/integrity over scale.
- The destination catalog is the authority. This example does not implement
  OneLake's externally visible metadata publication protocol.
- Translation does not fix incompatible Parquet physical/logical data types.
- Empty-state recovery and schema evolution are design topics, not enabled features.

See [local test results](docs/local-validation.md), [cloud integration](docs/cloud-integration.md), [failure behavior](docs/failure-behavior.md)
and [publication review](docs/publication-review.md).

## References

- [PyIceberg API](https://py.iceberg.apache.org/api/)
- [Iceberg snapshot updates](https://py.iceberg.apache.org/reference/pyiceberg/table/update/snapshot/)
- [Fabric Iceberg interoperability and limitations](https://learn.microsoft.com/en-us/fabric/onelake/onelake-iceberg-tables)

## License and scope

Licensed under the [MIT License](LICENSE). Dependencies retain their own licenses.
This is an educational reference, with no vendor affiliation or support guarantee.
Do not use it to mutate an existing production table. Cloud adapters and end-to-end
Snowflake/Fabric validation are outside the tested local example.
