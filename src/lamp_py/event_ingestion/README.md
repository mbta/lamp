# CloudEvent ingestion

This service reads immutable NDJSON objects delivered to S3 by Firehose, validates
[RFC-19](https://github.com/mbta/technology-docs/blob/main/rfcs/accepted/0019-event-driven-architecture.md)
events against a pinned local bundle from [mbta/schemas](https://github.com/mbta/schemas),
projects configured columns, and writes Delta Lake tables using delta-rs (`deltalake`).
It is independent of the existing GTFS/Glides ingestion pipeline and does not replace it.

## Running

Provision a configuration JSON file and a copy of the upstream `schemas/` directory
from an explicitly selected commit. Keep all referenced schema files together;
`schema_dir` is resolved relative to the configuration file. The service never
downloads schemas or follows event-provided `dataschema` URLs. The schema bundle's
content hash is recorded with checkpoints.

```sh
poetry run event_ingestion --config /path/to/config.json --once
poetry run event_ingestion --config /path/to/config.json
```

The first command consumes through the current discovery ceiling and exits.
The second polls every
`poll_seconds` (default 60) until stopped. The existing LAMP Docker image includes
this entry point; mount the configuration and schema directory into the container
and use the same command. SIGTERM is checked between objects and during polling waits.

[`example.json`](example.json) illustrates Glides editor-change projection, not an
enabled production source. Replace its bucket/destination placeholders and key
pattern with the actual Firehose delivery contract. No AWS infrastructure, source
streams, or production table definitions are provisioned by this draft.

Use the AWS credential chain (including ECS task roles), not credentials in the
configuration. Grant input `ListBucket`/`GetObject`, checkpoint `GetObject`/`PutObject`,
and the S3 permissions needed by Delta reads, merges, and transaction-log writes.
Enable encryption and the necessary KMS permissions for private data. Input objects
are never moved or deleted. Checkpoints must live outside input prefixes and Delta
table directories. All tables should be private unless their contents are approved
for publication; the example deliberately omits user email addresses.

## Sources and ordering

Each source defines `name`, `bucket`, `prefix`, `key_pattern`, `cursor_type`, and
`types`. Patterns match the **whole key relative to the prefix**, and must contain
a named `(?P<cursor>...)` capture. Nonmatching objects under the prefix are errors,
except S3 directory markers. Use a dedicated input prefix.

The input can use any Hive partition layout. For example,
`cloudevents/glides/sent_at=2026-11-20T15:00:00Z/batch.ndjson.gz` matches the example.
A cursor can represent event time, send time, or a sequence number. Configure:

| `cursor_type` | Comparison |
| --- | --- |
| `integer` | Numeric, not lexicographic (`2` precedes `10`) |
| `timestamp` | Timezone-aware ISO timestamp, normalized to UTC |
| `string` | Lexicographic, suitable for consistently formatted composite/date keys |

The cursor orders **object discovery**, independently of output event-time
partitions. An optional string `start_at` sets an inclusive lower bound on a fresh
checkpoint. It must use the cursor's format.

**Source contract:** once an object with cursor C is visible, no new object with
cursor less than C may subsequently become visible. Equal values are allowed:
the service keeps the current boundary open and remembers all processed key/ETag
pairs there. Once it advances, lower cursors are skipped. Producer ordering alone
does not guarantee this with Firehose buffering or retries; verify the contract
at S3 delivery. This draft does not discover contract violations below the
checkpoint or use S3 modification time as an implicit cursor.

Each poll first discovers a cursor ceiling, then lists again and processes up to
that ceiling. S3 pagination is not an atomic snapshot: the second pass catches
lower-cursor arrivals missed by earlier pages of the first pass, without requiring
clock synchronization or an ingestion-time delay. Higher cursors wait until the
next poll. Both passes paginate the source prefix and sort matching keys. Source
objects must be immutable, including across retries. A changed object at the active
boundary fails ingestion; historical replacements below the cursor are not checked.

## Tables, validation and projections

The top-level `tables` dictionary is keyed by the full CloudEvent `type`. Sources
select from these definitions, so events of one type always share a destination.
Different types cannot share a destination. Unknown/unselected types are counted
and ignored, as required by RFC-19.

Each table supplies:

* `schema`: relative path to its upstream event schema in `schema_dir`.
* `destination`: Delta table URI (S3 in production; a local path works for tests).
* `columns`: output names mapped to JSON Pointers, with optional context and type.
* `expand`: optional ordered list of nested array expansions.
* `event_time`: JSON Pointer from the original event, default `/time`.
* `partition`: `day` (default) or `hour`, always using UTC event time.

CloudEvents must have `specversion: "1.0"` and nonempty `source` and `id`. Full event
schemas are validated with JSON Schema Draft 2020-12, including format checks and
local `$ref` resolution. Missing, null, invalid, or unzoned partition times fail;
there is no fallback to processing time.

Projection is compiled before S3 processing. Supported schema-derived types include
boolean, integer (int64), number (float64), string, date, UTC timestamp, homogeneous
arrays, and explicitly structured objects. References and `allOf` are resolved.
Nullable types are supported. Unions whose output structure/type is ambiguous,
recursive structures, untyped fields, and undeclared paths require explicit
`output_type` overrides. Typed scalar enum constraints do not require overrides.
Output columns/struct fields are nullable to accommodate optional input fields and
parent-preserving expansions; schema-required inputs are still validated.

Overrides are `string`, `bool`, `int16`, `int32`, `int64`, `float32`, `float64`,
`date`, `timestamp`, `{"list": TYPE}`, or `{"struct": {"field": TYPE}}`.
Overrides replace output typing, **not input validation**. Conversions are strict:
no automatic numeric-string parsing, object stringification, or fractional integer
truncation. Optional missing values become null. Values outside the chosen numeric
range fail. This is a type override facility, not a general transformation language.

Additional unmapped input fields allowed by the upstream schema are ignored.
No output types or columns are inferred from event data. This implements the
agreed "no inferred output types" policy, not blanket rejection of every unknown
input property. Schema or configuration changes invalidate existing checkpoints
rather than silently evolving tables.

## Nested arrays

Mappings use RFC 6901 JSON Pointers (`/data/id`, `~1` for `/`, `~0` for `~`).
`from` defaults to `event`; `path: ""` selects the entire context, including a scalar
array element. Arrays are never traversed implicitly by a column path.

```json
{
  "expand": [
    {"from": "event", "path": "/data/trips", "as": "trip"},
    {"from": "trip", "path": "/stops", "as": "stop", "preserve_parent": true}
  ],
  "columns": {
    "event_id": {"path": "/id"},
    "trip_id": {"from": "trip", "path": "/id"},
    "stop_id": {"from": "stop", "path": "/id"}
  }
}
```

This produces one row per stop, repeating trip/event fields. Missing, null, or
empty optional lists produce zero rows by default. `preserve_parent: true` emits a
null child context instead. Input validation still rejects missing/null lists when
the schema forbids them. Expansions must form a single nested chain; sibling-list
Cartesian products and positional zips are intentionally unsupported. Unexpanded
arrays remain typed list columns. Struct projections keep declared fields only.

## Delta writes, failure and replay

The service adds `lamp_row_id`, `lamp_event_date`, and (for hourly partitioning)
`lamp_event_hour`. These names are reserved. Delta uses Hive-style partition
directories and Parquet data files; consumers must read the **Delta table**, not
glob its Parquet files, because merges leave obsolete files until vacuum.

`lamp_row_id` hashes the CloudEvent `(source, id)` plus expansion indices. Repeated
deliveries must preserve the event payload and array order. Duplicate rows within a
batch are collapsed; subsequent batches use insert-only MERGE. This is an immutable
event log, not CDC/entity-state reconstruction. Existing event identities are not
updated, and conflicting payloads across different objects are not reconciled.

The service validates an object's events before writing its destination tables,
then saves a per-source S3 checkpoint only after all writes succeed. Retrying after
a crash or partial multi-table write does not duplicate rows. Objects containing
only unknown types or zero-row expansions still advance the checkpoint.

Validation, conversion, S3, and Delta errors fail the run and leave the failed
object unacknowledged. Later objects are not processed. Errors are logged through
LAMP's process logger; validation messages omit event payloads. Successfully
committed earlier objects/tables remain committed. There is no cross-table atomic
transaction or automatic quarantine.

Run **one worker** for this configuration/destination set. Conditional S3 checkpoint
writes detect stale workers but do not constitute a distributed lock around Delta
writes. Do not run replay/reset concurrently with ingestion.

For replay, stop the service, explicitly remove the affected output range using
Delta operations (or rebuild into new empty destinations), reset the affected
source checkpoint objects, set their inclusive `start_at`, and restart. Preserve
enough input to reconstruct every removed output row, including all sources that
share a table. Cursor ranges and event-time partitions need not align: a full
rebuild is safest when this relationship is unknown. A changed schema/mapping
requires compatible table migration or a rebuild as well as checkpoint reset.
This service never truncates tables or deletes checkpoints automatically.

## Draft limits

Input decoding is streamed, but one object's expanded rows are held in memory.
The service processes sources/objects sequentially and lists historical keys each
poll. This is intended for modest volumes, not million-event streaming workloads.
Compaction, retention/vacuum, monitoring alarms, and infrastructure deployment are
separate operational work. Initial production source definitions and the validated
S3 ordering/partition contract are still needed before deployment.

```sh
poetry run pytest tests/event_ingestion
```
