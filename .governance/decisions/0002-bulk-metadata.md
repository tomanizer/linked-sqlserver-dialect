# Batch unfiltered linked column and key queries

[0010](0010-filtered-batches.md) supersedes the targeted reads for name filters below.
The rest still applies.

## Context

The SQL Server sandbox required 101 statements to reflect columns or primary
keys for 100 tables. SQL Server collation can also match caller spellings
that Python would treat as distinct. Joining metadata directly without
discovering objects first could lose keyless tables and hide ambiguous names.

## Decision

Preserve object discovery and its kind, scope and ambiguity checks. For two
or more unfiltered matches, read the effective schema's metadata once from
four-part linked INFORMATION_SCHEMA sources. Without a schema the query spans
visible schemas. Keep only rows matching the discovered owner and name.
Ordering by ordinal position preserves each object's internal order even
when rows from different objects interleave.

Keep targeted reads for single matches and nonempty name filters (superseded for
two or more names by [0010](0010-filtered-batches.md)). Preserve
schema-specific and generic key overrides. On a recognized permission denial
during a batch key read, retry individual reads to preserve other visible
keys. Unexpected failures still propagate.

## Consequences

Normal full-schema calls cost at most two statements, including discovery.
The batch may transfer extra rows for unmatched object kinds, and the client
groups the metadata in memory. Use schema and name filters to limit broad
reads. Permission retries can still cost many statements, as can large name lists
and filtered autoload before 0010. Ordinary SQL and DDL keep using the host connection.
