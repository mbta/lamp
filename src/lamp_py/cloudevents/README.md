# CloudEvent ingestion

This service reads immutable NDJSON objects from S3, validates
[RFC-19](https://github.com/mbta/technology-docs/blob/main/rfcs/accepted/0019-event-driven-architecture.md)
events against [mbta/schemas](https://github.com/mbta/schemas/tree/main/schemas),
and stores each complete event as one Delta Lake row using delta-rs (`deltalake`).
It is independent of the existing GTFS/Glides ingestion pipeline.

## Configuration and running

When `schema_dir` is omitted, the service loads schemas from `/lamp/schemas`,
where the Docker image packages the `schemas/` directory from
[mbta/schemas](https://github.com/mbta/schemas). The revision is chosen at build
time with `--build-arg SCHEMAS_REF=<branch|tag|commit>` (default `main`); pin it to a
commit for reproducible builds. For local testing, set `schema_dir` to an absolute
directory path or one relative to the config file. S3 schema paths are not
supported. At startup, the service stages JSON files under
`/tmp/lamp-event-ingestion-schemas`, preserves their relative paths, and removes
that run's snapshot after loading and compiling the schemas in memory. Schemas
are not refreshed during a run.

There is no separate ingestion schema, column mapping, or output-type override.
The service does not fetch external `$ref` or event-provided `dataschema` URLs.
Existing Delta tables must match the configured schema and partitioning.

```sh
poetry run event_ingestion --config /path/to/config.json --once
poetry run event_ingestion --config /path/to/config.json
```

The first command makes one pass over the incoming prefixes and exits.
The second polls every `poll_seconds` (default 60). SIGTERM is checked between
objects and during polling waits. The existing LAMP Docker image contains this
entry point; provide the configuration file to the container.

[`example.json`](example.json) illustrates RailDS ingestion. Replace the placeholder
buckets and prefixes with the actual input, archive, error, and output locations. This draft
does not provision AWS resources or enable a production source.

Each entry in `tables` is keyed by the complete event `type` and specifies:

| Field | Meaning |
| --- | --- |
| `schema` | Repository schema filename, relative to `schema_dir` |
| `destination` | S3 Delta URI with a dedicated table prefix |
| `event_time` | Event JSON Pointer used for partitioning; defaults to `/time` |
| `partition` | `day` (default) or `hour`, using UTC event time |

Multiple sources select from the same type-to-table definitions, so one event
type has one destination. Different types cannot share a destination.

## Repository schema is the table contract

Envelope fields and the immediate children of a schema-defined `data` struct
become top-level columns with their original names. For example, RailDS
`data.variable_states` becomes `variable_states`. Deeper objects remain structs
and arrays remain typed lists. If the schema declares `data` itself as an array
with typed items, it stays in one list-valued `data` column. Other non-struct
payloads retain their `data` column too. No arrays are unrolled: every supported
event produces one row, even when its lists are empty. Promoted names must not
collide with envelope columns (case-insensitively) or use the reserved `lamp_`
prefix. If the schema allows `data` to be null or absent, its promoted columns
are null in that row.

Existing Delta tables with a nested `data` struct are incompatible with the
promoted layout. Use a fresh destination and replay the archive to backfill, or
migrate the existing table before resuming ingestion.

The service validates JSON Schema Draft 2020-12 constraints and formats, then
rejects undeclared fields recursively, including inside array elements and fields
that will be JSON-encoded. This stricter check applies even when the upstream schema
omits `additionalProperties: false`. CloudEvent extension fields must therefore
be declared by the selected schema before they can be ingested. Unknown event
types are counted and ignored.

`$ref`, `allOf`, `oneOf`, and `anyOf` are resolved to derive a static table shape.
An umbrella schema such as `com.mbta.railds.json` is specialized using its event
`type` discriminator. This is important because the RailDS per-type files describe
the **data payload**, whereas its umbrella describes the complete CloudEvent.
Use the umbrella filename rather than treating a payload schema as an event schema.

Some upstream MBTA schemas use `file.json#/` to mean a document root. This is not
standard JSON Pointer root syntax (`file.json#`). The loader logs and normalizes
that legacy spelling in memory for MBTA schema documents only; the upstream files
are not modified. Ingestion uses the shared `lamp_py.utils.schema_tools` utilities
for schema loading and Arrow conversion. The `cloudevents` package defines
the CloudEvent row layout.

Primitive schema types map to Boolean, int64, float64, string, date, and UTC
microsecond timestamp columns. `const` and `enum` values also supply explicit
schema types. Optional fields are nullable; missing required fields still fail
validation. Schemas without explicit types fail at startup rather than inferring
types from incoming data. Recursive, conditional, pattern-property and tuple-array
schemas are not supported in this draft and fail explicitly.

### Mixed-type fields

Delta cannot represent a scalar union such as RailDS
`data.variable_states[].value` (`variable_states[].value` in the table), which
allows a number, string, boolean, or null.
**Only that field** is stored as a JSON-encoded string. Examples:

| Input value | Stored string contents |
| --- | --- |
| `12.5` | `12.5` |
| `"12.5"` | `"12.5"` (including JSON quotes) |
| `true` | `true` |
| `"true"` | `"true"` (including JSON quotes) |
| `null` or missing optional field | SQL null |

Consumers can decode these strings to recover the original JSON type. Other
fields remain typed; the surrounding event, struct, and list are not serialized.
Nullable single-type fields stay typed. Numeric integer/number unions use float64.
Object/scalar and list/scalar unions use the same field-local JSON encoding while
still checking nested declared fields. Empty object schemas use JSON strings
because Delta cannot store an empty struct; undeclared members are still rejected.

The service adds reserved `lamp_row_id`, `lamp_event_date`, and (for hourly
partitioning) `lamp_event_hour` columns. Schema fields with a top-level `lamp_`
prefix, case-insensitive duplicate names, or unsupported Delta field names fail.
Event partition time must be non-null and explicitly zoned; there is no fallback
to ingestion time.

## S3 discovery and archiving

Each source defines `name`, incoming `bucket` and `prefix`, required `archive`
and `error` S3 URIs, and an allowlist of `types`. The input prefix must end in `/`.
Input, archive, error, schema (when on S3), and table prefixes must not overlap.
The archive and error prefixes can be in the same bucket as the input or in
different buckets. Archived objects keep their input-relative keys.

Publish complete, immutable objects under unique keys. Keys need not be
monotonic or contain timestamps. Every poll streams the incoming listing page
by page, skipping only zero-byte S3 directory markers. An arrival missed during
pagination is eligible on the next poll. The incoming prefix is the work queue;
the service does not maintain a cursor or list archived objects.

NDJSON lines may contain a single CloudEvent or an RFC-19 array of CloudEvents.
Both plain files and `.gz` are supported. Test with dedicated S3 prefixes and
disposable inputs; a successful run removes them from the incoming prefix.
The schema bundle can still be local.

## Retry, replay and operations

`lamp_row_id` hashes `(source, id)` and is retained as an event identity, not
enforced as a unique key. The service appends one row per allowed event,
including repeat deliveries within or across input objects. This is an
immutable event log, not CDC/entity-state reconstruction.

Each source is processed in batches of up to `INPUT_FILES_PER_BATCH` input
objects. The last batch is written even if it is smaller. Up to `READ_WORKERS`
inputs in a batch are read and validated concurrently. If undeclared fields
are the only problem, the whole file stays in the incoming prefix and is
retried on the next poll. LAMP checks this by validating and projecting a
copy without the undeclared fields; it never writes that copy. Other valid
files in the batch still proceed.

If a supported event fails validation for another reason, even in a file
that also has undeclared fields, the entire file moves to `<error>/<filename>`
using the original basename. The invalid event's type is logged. No rows from
that file are written; valid files in the batch still proceed. Errors reading
S3, malformed NDJSON, and envelopes without a usable type are not routed as
schema failures and still stop the poll.

After all Delta writes in a batch succeed, up to `ARCHIVE_WORKERS` inputs
are archived concurrently. Each job conditionally copies one input, then
deletes it only if the archive copy is confirmed and its ETag still matches.
Archive and error copies preserve the event bytes, not original
metadata: the service records an input revision marker to recognize a completed
copy on retry. It never overwrites an unrelated destination object. Unknown-type-only
objects are also archived.

The ingestion S3 client sizes its reusable connection pool to the larger of
`READ_WORKERS` and `ARCHIVE_WORKERS`, since the two phases do not overlap.

S3 and Delta do not share a transaction. If a table write, copy, or delete fails,
the poll stops before starting another batch, but other archive jobs for the
committed batch may finish. Pending objects remain retryable. A retry can append
duplicates for any still-pending files whose rows were already committed,
including after a partial multi-table write. A copy can be visible in both prefixes until deletion
succeeds. Each append is committed before archiving; reusing the handle does not
buffer writes. Run one writer per Delta destination and stop ingestion before
externally modifying its tables. Conditional S3 requests are not a lock around
Delta writes. Keep archive and error prefixes reserved
for this service so that other writers cannot invalidate its retry checks.

For replay, stop the normal job and copy the required archived objects into a
dedicated replay input prefix with a separate archive prefix. Use Delta
operations to remove affected rows or rebuild into empty destinations before
replay. Reconstruct every removed row, including all sources sharing a table;
object keys need not align with event-time partitions. Schema changes require a
deliberate migration or rebuild. When migrating from the checkpoint-based draft,
remove checkpoint settings and `start_at` from the configuration. Files still
in the incoming prefix are reprocessed and archived, even if they were
previously ingested. This can append duplicate rows.

Delta readers must read the transaction log rather than glob Parquet files, which
may include obsolete or uncommitted files. Compaction, retention, monitoring,
infrastructure deployment and concrete production sources remain operational work.
S3 decoding and listing are streamed, but one batch's rows are held in memory.
Archive and error moves use S3 `CopyObject`, which supports objects up to 5 GB.

Use AWS credential chains/task roles, not credentials in configuration. Grant
input `s3:ListBucket`, `s3:GetObject`, and `s3:DeleteObject`; archive and error
`s3:PutObject` and `s3:GetObject` (for metadata checks); and Delta read/write
permissions, with appropriate KMS access. With S3 versioning, deleting the
incoming key creates a delete marker; manage older versions with bucket
lifecycle rules. Keep destinations private and encrypted: retaining the
complete schema includes any declared PII, with no field-selection/redaction layer.

```sh
poetry run pytest tests/cloudevents
```
