# From local example to a Snowflake / Fabric deployment

## Regional motivation

The motivating case has replica files in Central US and consumers in North Central
US. For Iceberg virtualization through OneLake shortcuts, Microsoft documents that
the shortcut and its OneLake target must be in the same region. Copying the required
files into the consumer region and publishing relocated Iceberg metadata provides
a local target without moving the existing consumer workspaces. This is a proposed
architecture for that specific restriction, not a universal shortcut limitation or
a guarantee of downstream reliability.

Reference: [Microsoft platform limitations](https://learn.microsoft.com/en-us/fabric/onelake/onelake-iceberg-tables#availability-and-platform-limitations), checked December 9, 2026.

## Cloud deployment boundary

The proposed cloud flow is Snowflake secondary completion -> authoritative Iceberg
metadata pin -> immutable file copy to local OneLake -> official Iceberg metadata
commit/publication -> Fabric shortcut conversion -> independent downstream validation.

The repository deliberately does not embed a cloud implementation extracted from
an employer's deployment. The local engine proves a narrower algorithm with real
Iceberg files. A production adapter still needs:

1. An authorized metadata pointer from the intended Snowflake account; never guess
   the current snapshot from the largest filename or modification timestamp.
2. Renewable source/destination credentials, separate identities/permissions and
   a bounded streaming transport. Do not store tokens in configuration or logs.
3. Distributed conditional leases, per-table ownership, durable run records and
   single-writer publication. A local filesystem lock cannot protect cloud jobs.
4. A catalog/publication strategy validated for OneLake. SQLite catalog commits
   are not the same as making numeric metadata files discoverable to Fabric.
5. All referenced files and manifests present before exposing new metadata.
   Use supported Iceberg APIs; do not replace URI strings inside JSON or Avro.
6. Recovery for missing ancestry, expiration, schema evolution, partial copying,
   ambiguous commits and downstream metadata synchronization.
7. Separate ingestion and reader validation outcomes. Conversion success or TOP1
   does not prove all active files are accessible or business data is current.
8. Tests across real replication cycles, destination region restrictions, effective
   user identity, capacity pressure and billing evidence before recommending scale.

There is no included Snowflake task, Fabric schedule, service principal, shortcut
creation or external write. Those should be introduced as explicitly reviewed,
optional adapters with synthetic integration tests.
