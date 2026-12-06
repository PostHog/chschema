# HCL schema reference

This document describes the HCL language used to declare ClickHouse schemas in
this project. It is a reference, not a tutorial — see [FAQ.md](./FAQ.md) for
worked examples.

## File and layer model

A schema is the result of merging an **ordered list of layers**. A layer is
either a **directory** — the loader reads every `*.hcl` file in it, lexically by
filename — or a **single `.hcl` file**, which is simply a layer of one file. The
loader walks the layers in order and merges them into one combined schema. It
has no built-in notion of "base," "env," or "node" — layers are generic. A
typical convention:

```
schema/
  base/        # always loaded
  envs/us/     # loaded only for the US deployment
  nodes/ingestion/
```

is just three layer directories passed to the loader in that order.

A stack may mix the two forms, so a fine-grained addition (one node's extra
table, one shared definition a role pulls in) needs no directory of its own:

```
hclexp validate -layer schema/base,schema/envs/us,schema/nodes/ingest/events.hcl
```

A file layer has the same merge semantics as a directory layer: patch blocks,
`extend`, and `override = true` behave identically, and its declarations are
applied at its position in the stack. The file must have the `.hcl` extension —
naming anything else is an error, as is naming a path that does not exist.
Listing the same file both directly and through its parent directory declares it
twice, which is the usual duplicate-declaration error.

## Top-level blocks

Most files declare one or more `database` blocks. Within a database, the
allowed children are `table`, `patch_table`, `materialized_view`,
`patch_materialized_view`, `view`, `patch_view`, `dictionary`,
`patch_dictionary`, and `raw` (the escape hatch; see [`raw`](#raw)).

```hcl
database "posthog" {
  table "events"        { ... }
  patch_table "events"  { ... }
}
```

Two other blocks live at the top level, as siblings of `database`:
`named_collection` (cluster-scoped config bags) and `node` (per-node
identity captured by `hclexp introspect`; see [`node`](#node)).

## `table`

```hcl
table "events" {
  extend   = "_event_base"   # optional; inherit from another table
  abstract = false           # optional; abstract tables are never emitted
  override = false           # optional; cross-layer full replacement

  order_by     = ["timestamp", "team_id"]
  partition_by = "toYYYYMM(timestamp)"
  sample_by    = "team_id"
  ttl          = "timestamp + INTERVAL 2 YEARS"
  settings     = { ttl_only_drop_parts = "1" }

  column "timestamp" { type = "DateTime" }
  column "team_id"   { type = "UInt64" }

  # Partial specialization of a column inherited through extend.
  patch_column "timestamp" { codec = "Delta(4), ZSTD(1)" }

  index "idx_team" {
    expr        = "team_id"
    type        = "minmax"
    granularity = 4
  }

  engine "replicated_merge_tree" {
    zoo_path     = "/clickhouse/tables/{shard}/events"
    replica_name = "{replica}"
  }
}
```

All non-block attributes are optional. `column`, `patch_column`, and `index`
are repeatable blocks. `engine` is a single labeled block — see *Engine kinds*
below. `patch_column` is valid only when the table sets `extend`.

### Control attributes

- `extend = "other_table"` — single-inheritance from another table in the same
  database. See *Inheritance*.
- `abstract = true` — declares this table as inheritable-only; it is not
  emitted as a real ClickHouse table.
- `override = true` — declares that this block replaces an earlier-layer
  object of the same identity. It is supported uniformly by `table`,
  `materialized_view`, `view`, `dictionary`, `raw`, and `named_collection`;
  without it, a cross-layer collision is an error. A raw object's identity is
  its `(kind, name)` label pair.

## `column`

```hcl
column "name" {
  type     = "DateTime"
  nullable = false
  default  = "now()"
  codec    = "Delta(4), ZSTD(1)"
  ttl      = "name + INTERVAL 30 DAY"
  comment  = "event time"
}
```

`type` is required. `nullable` defaults to false. A column may set at most one
of `default`, `materialized`, `ephemeral`, or `alias`; it may also carry
`codec`, `ttl`, `comment`, and `renamed_from`.

### Type canonicalization

`type` is parsed and re-rendered to one canonical form on both load and
introspection, so a hand-authored type compares cleanly with ClickHouse's
stored `create_table_query`. The visible case is an `Enum`: ClickHouse stores
`Enum8('a' = 1, 'b' = 2)` while the canonical form is the compact
`Enum8('a'=1, 'b'=2)`. Both input forms are accepted, and the compact one is
what the resolved schema, generated DDL, and `introspect` / `dump-cluster`
output carry. Other types are unaffected — nesting is canonicalized too, so
`Array(Enum8('x' = 1))` becomes `Array(Enum8('x'=1))`.

The same canonicalization applies everywhere a type can be authored: table
columns, `patch_column` and `patch_table` columns, a `materialized_view`'s
explicit column list, a `dictionary` attribute, and a `time_series` engine's
inner column list.

`type` must be **only** a type. Clauses that belong in their own attribute —
`String DEFAULT 'x'`, `String CODEC(ZSTD)`, `String COMMENT 'c'` — are rejected
by the canonicalizer, which logs a warning and keeps the text verbatim rather
than silently dropping the clause. A verbatim type still loads and still
generates DDL, but it compares as raw text, so it will most likely show up as
drift against a live cluster; move the clause to `default` / `codec` /
`comment`. The same warning covers a type the SQL parser cannot express yet.

## `patch_column`

Inside a table with `extend`, `patch_column` partially specializes one column
from the inherited shape:

```hcl
table "events_local" {
  extend = "_event_base"

  patch_column "timestamp" {
    codec = "Delta(8), ZSTD(1)"
  }

  engine "replicated_merge_tree" {
    zoo_path     = "/clickhouse/tables/{shard}/events_local"
    replica_name = "{replica}"
  }
}
```

Every attribute is optional. Supported attributes are `type`, `nullable`,
`default`, `materialized`, `ephemeral`, `alias`, `codec`, `ttl`, and `comment`.
Omitted attributes keep the inherited value, and the column stays in its
inherited position. Setting one default-kind attribute replaces the inherited
`DEFAULT` / `MATERIALIZED` / `EPHEMERAL` / `ALIAS` choice as a unit.

The target must exist on the resolved parent; `patch_column` without `extend`
or against a child-added/unknown column errors. The blocks are consumed during
resolution, leaving an ordinary flat column list for diff and SQL generation.
An ordinary `column` block remains an addition, so redeclaring an inherited
name with `column` still errors. Optional modifiers cannot currently be
removed; define the modifier-free shape on the abstract parent and add the
modifier only on the child that needs it.

## `index`

```hcl
index "idx_team" {
  expr        = "team_id"
  type        = "minmax"
  granularity = 4         # optional
}
```

Adding an index to an existing table generates the `ALTER TABLE … ADD INDEX`
plus a companion `ALTER TABLE … MATERIALIZE INDEX` that rebuilds the index for
existing parts. The materialize is a heavy, unpredictable mutation, so it is
**never executed automatically**: `diff -sql` prints it commented out as a
`-- MANUAL:` line, and the JSON/plan output marks it `"manual": true` so
executors skip it. An operator runs it deliberately.

## `projection`

```hcl
projection "by_user" {
  query = "SELECT * ORDER BY user_id"      # one-liner, heredoc, or file()
}

projection "daily_agg" {
  query    = <<-SQL
    SELECT user_id, toDate(ts) AS d, count()
    GROUP BY user_id, d
  SQL
  settings = { index_granularity = "4096" }  # optional; ClickHouse ≥ 26.5
}
```

The `query` is the projection's SELECT (implicit `FROM` the parent table,
optional `GROUP BY` / `ORDER BY`). Like view and MV queries it normalizes to
the parser's beautified canonical form on load, introspect, and dump, so
formatting never diffs as drift. The optional `settings` map renders as the
`WITH SETTINGS (…)` clause (projection-level MergeTree settings; servers
older than 26.5 reject it).

Changing a projection has no in-place ALTER: the diff emits
`DROP PROJECTION` + `ADD PROJECTION`. Adding one to an existing table also
generates a companion `ALTER TABLE … MATERIALIZE PROJECTION` which — exactly
like `MATERIALIZE INDEX` above — is a manual, operator-run statement
(`-- MANUAL:` / `"manual": true`), never executed automatically.

The newer index-form projection (`PROJECTION p INDEX expr TYPE basic`) is not
supported; introspecting a table that uses it fails loudly at parse
(capture it with `-allow-raw` if needed).

## `engine`

The engine is a labeled block; the label is the engine kind. The body's
attributes depend on the kind.

| Kind                                  | Required attributes                                | Optional               |
| ------------------------------------- | -------------------------------------------------- | ---------------------- |
| `merge_tree`                          | —                                                  | —                      |
| `replicated_merge_tree`               | `zoo_path`, `replica_name`                         | —                      |
| `shared_merge_tree`                   | `zoo_path`, `replica_name`                         | —                      |
| `replacing_merge_tree`                | —                                                  | `version_column`, `is_deleted_column` |
| `replicated_replacing_merge_tree`     | `zoo_path`, `replica_name`                         | `version_column`, `is_deleted_column` |
| `shared_replacing_merge_tree`         | `zoo_path`, `replica_name`                         | `version_column`, `is_deleted_column` |
| `summing_merge_tree`                  | —                                                  | `sum_columns = [...]`  |
| `replicated_summing_merge_tree`       | `zoo_path`, `replica_name`                         | `sum_columns = [...]`  |
| `shared_summing_merge_tree`           | `zoo_path`, `replica_name`                         | `sum_columns = [...]`  |
| `collapsing_merge_tree`               | `sign_column`                                      | —                      |
| `replicated_collapsing_merge_tree`    | `zoo_path`, `replica_name`, `sign_column`          | —                      |
| `shared_collapsing_merge_tree`        | `zoo_path`, `replica_name`, `sign_column`          | —                      |
| `aggregating_merge_tree`              | —                                                  | —                      |
| `replicated_aggregating_merge_tree`   | `zoo_path`, `replica_name`                         | —                      |
| `shared_aggregating_merge_tree`       | `zoo_path`, `replica_name`                         | —                      |
| `distributed`                         | `cluster_name`, `remote_database`, `remote_table`  | `sharding_key`, `policy_name` (requires `sharding_key`) |
| `log`                                 | —                                                  | —                      |
| `kafka`                               | `collection`, or `broker_list`, `topic_list`, `group_name`, `format` | Typed `kafka_*` fields and `extra`; all act as overrides with `collection` |
| `time_series` (experimental)          | —                                                  | `settings`, `tags_to_columns`, nested `samples`/`tags`/`metrics`/`recent_samples` blocks |
| `join`                                | `strictness` (`ANY`/`ALL`/`SEMI`/`ANTI`), `type` (`LEFT`/`INNER`/`RIGHT`/`FULL`), `keys = [...]` | — |
| `null`                                | —                                                  | —                      |
| `memory`                              | —                                                  | —                      |
| `merge`                               | `db_regex`, `table_regex`                          | —                      |
| `buffer`                              | `database`, `table`, `num_layers`, `min_time`, `max_time`, `min_rows`, `max_rows`, `min_bytes`, `max_bytes` | `flush_time`, `flush_rows`, `flush_bytes` |

Kafka's `autodetect_client_rack` attribute is a string on ClickHouse 26.5 and
newer. Supported values currently include `AWS_ZONE_ID`, `AWS_ZONE_NAME`,
`GCP_ZONE`, `CLICKHOUSE`, and `AWS_ZONE_NAME_THEN_GCP_ZONE`; `""` disables it.

`is_deleted_column` (ClickHouse's `is_deleted` ReplacingMergeTree parameter:
rows with a `1` in that column are delete markers) requires `version_column`,
matching ClickHouse's own rule that `is_deleted` can only be used with `ver`.

Buffer's optional flush fields are positional: `flush_rows` requires
`flush_time`, and `flush_bytes` requires both `flush_time` and `flush_rows`.
Non-contiguous combinations are rejected during resolution.

Dictionary layouts supported via `layout "<kind>"` inside a `dictionary` block: `flat`, `hashed`, `sparse_hashed`, `complex_key_hashed` (optional `preallocate`), `complex_key_sparse_hashed`, `range_hashed` / `complex_key_range_hashed` (optional `range_lookup_strategy`), `cache` (required `size_in_cells`), `complex_key_cache` (required `size_in_cells`), `hashed_array` / `complex_key_hashed_array` (optional `shards`), `direct`, `complex_key_direct`, `ip_trie` (optional `access_to_key_from_attributes`).

Unknown kinds and missing required attributes are rejected at parse time
with file/line positions.

### `time_series` engine

Models ClickHouse's [TimeSeries](https://clickhouse.com/docs/en/engines/table-engines/special/time_series) engine for Prometheus-style metrics. Its target tables (samples/tags/metrics, plus recent_samples on ClickHouse 26.8+) are declared via nested sub-blocks; each takes either an external `target = "db.table"` reference or an inline `inner {}` block with column list + nested engine.

```hcl
table "prom_metrics" {
  column "metric_name" { type = "LowCardinality(String)" }
  # ... outer columns ...

  engine "time_series" {
    settings = {
      id_generator = "sipHash64(metric_name, all_tags)"
    }
    tags_to_columns = {
      instance = "instance"
      job      = "job"
    }
    samples { target = "default.prom_metrics_data" }
    tags    { target = "default.prom_metrics_tags" }
    metrics { target = "default.prom_metrics_metrics" }
  }
}
```

- Each target sub-block is optional. Omitted = CH default inner targets (CH auto-generates them).
- Exactly one of `target` or `inner` per sub-block.
- Inner-form engines restricted to MergeTree-family kinds.
- ALTER-able settings: `id_generator`, `filter_by_min_time_and_max_time`. Every other setting and every target change requires recreating the table (flagged `-- UNSAFE`).
- HCL authors always write `samples`; the `DATA` alias CH supports is preserved on dump-side only via a `KeywordHint` round-trip.
- `recent_samples` is the `RECENT SAMPLES` target ClickHouse 26.8 added: a short-lived copy of the newest samples, on by default (`recent_samples_ttl_seconds = 345600`). Its inner table carries the `PARTITION BY` and `TTL` that expire it.
- ClickHouse 26.8 stores every default target explicitly in `SHOW CREATE`, so introspecting a table created without targets yields four `inner {}` blocks (26.3 wrote an engine-only shorthand that hclexp folds back to nil).

Inner form for a single target:

```hcl
samples {
  inner {
    column "id"        { type = "UUID" }
    column "timestamp" { type = "DateTime64(3)" }
    column "value"     { type = "Float64" }
    engine "merge_tree" {}
    order_by = ["id", "timestamp"]
  }
}
```

An `inner {}` block takes the storage clauses of the target table: `engine`,
`primary_key`, `order_by`, `partition_by`, `ttl` and `settings`. Inner columns
take the full column syntax (`codec`, `default`, …). `ttl` is canonicalized like
a table TTL, so `INTERVAL 4 DAY` and ClickHouse's stored `toIntervalDay(4)`
compare equal:

```hcl
recent_samples {
  inner {
    column "id"        { type = "Tuple(UInt64, UUID)" }
    column "timestamp" {
      type  = "DateTime64(3)"
      codec = "DoubleDelta, ZSTD(1)"
    }
    column "value"     { type = "Float64" }
    engine "merge_tree" {}
    order_by     = ["id", "timestamp"]
    partition_by = "toStartOfInterval(toDateTime(timestamp), toIntervalHour(5))"
    ttl          = "toDateTime(timestamp) + toIntervalSecond(345600)"
    settings     = { ttl_only_drop_parts = "1" }
  }
}
```

## Table TTL

The table-level `ttl` attribute contains the complete ClickHouse clause after
the `TTL` keyword. It may contain one rule or a comma-separated tiered policy,
including move, delete, recompress, `WHERE`, and `GROUP BY` forms:

```hcl
table "events" {
  column "timestamp" { type = "DateTime" }
  column "team_id"   { type = "UInt64" }

  ttl = "timestamp + INTERVAL 7 DAY TO VOLUME 'cold', timestamp + INTERVAL 90 DAY DELETE"

  engine "merge_tree" {}
  order_by = ["team_id", "timestamp"]
}
```

Table TTLs are parsed and rendered to one canonical form on both load and
introspection, so a hand-authored clause compares cleanly with ClickHouse's
stored `create_table_query`. In particular, numeric interval literals such as
`INTERVAL 7 DAY` become `toIntervalDay(7)` in the resolved schema and in
generated or dumped output. Both input forms are accepted. A `ttl` supplied by
`patch_table` receives the same normalization.

This canonicalization applies only to the table-level attribute. A `ttl`
inside a `column` block is a per-column TTL expression and keeps the normal
column-modifier behavior.

## `patch_table`

Cross-layer modification of an existing table: the table stays declared
once, and an env layer patches just its delta.

```hcl
database "posthog" {
  patch_table "events" {
    # columns: add (appended, or positioned) / modify in place / drop
    column "us_session_id" { type = "String" }
    column "region" {
      type  = "LowCardinality(String)"
      after = "team_id"          # or first = true
    }
    modify_column "amount" { type = "Decimal(18, 4)" }
    drop_columns = ["legacy_flag"]

    # indexes: drop applies before add, so drop+add redefines;
    # adds position like columns (after / first)
    index "idx_session" {
      expr        = "us_session_id"
      type        = "bloom_filter"
      granularity = 4
      after       = "idx_team"
    }
    drop_indexes = ["idx_old"]

    # projections: additive; an existing name errors
    projection "aggregate_counts" {
      query = "SELECT team_id, count() GROUP BY team_id"
    }

    # scalar clauses: replace the target's value when set
    order_by     = ["team_id", "timestamp"]
    partition_by = "toYYYYMM(timestamp)"
    ttl          = "timestamp + INTERVAL 6 MONTH"

    # engine: replaces the target's engine block wholesale
    engine "distributed" {
      cluster_name    = "posthog"
      remote_database = "posthog"
      remote_table    = "sharded_events"
    }

    # settings: merge into the target's map, patch wins per key
    settings = { default_compression_codec = "lz4" }
  }
}
```

Every field is optional; a patch carries exactly the delta. Semantics per
field:

- **`column`** — add; a name already on the target errors. By default the
  column appends; `after = "<name>"` inserts it immediately after the named
  column and `first = true` inserts it at the front (mutually exclusive),
  so an env's mid-table extras can interleave without redeclaring the
  table. Adds apply in patch order, each resolving against the
  post-previous-op state — `after` may name a column added earlier in the
  same patch; naming a dropped or unknown column errors.
  **`modify_column`** — replace an existing column **in place** (position
  kept); an unknown name errors, and `after`/`first` are rejected
  (repositioning an existing column is genuine drift — redeclare).
  **`drop_columns`** — remove; unknown errors. Applied modify → drop → add,
  so an add sees the post-drop state (a drop+add pair moves a column to the
  end with a new definition; `modify_column` is the way to change one where
  it stands).
- **`index`** / **`drop_indexes`** — drops apply first, so a drop+add pair
  in one patch **redefines** an index; adding an existing name without the
  drop errors. Index adds take the same `after = "<name>"` / `first = true`
  placement as columns (append by default, post-previous-op resolution,
  patch-only, cleared on application) — so per-env skip indexes can
  interleave mid-list, and a positioned drop+add redefines an index *at* a
  position.
- **`projection`** — add; a name already on the target errors. Projection
  queries receive the same canonical normalization as declared projections.
  Projection removal/redefinition is intentionally not part of the patch
  vocabulary; use `override = true` for those cases.
- **`order_by`, `partition_by`, `sample_by`, `ttl`** — replace the
  target's value when set; unset fields keep the target's.
- **`engine`** — replaces the target's engine block **wholesale** (merging
  engine sub-arguments is not meaningful). This is how a Distributed
  table whose target moves with the env's topology stays declared once —
  the env patch carries just the engine block.
- **`settings`** — merges into the target's map, **patch wins** on key
  collision; an env overlay that retunes a base setting is the point.
- Not patchable (rejected at parse time): `primary_key`, `comment`,
  `cluster`, `constraint` blocks, and the control attributes.
  A table that differs beyond the patchable fields is genuinely different
  — use `override = true`.

The target must exist somewhere in the merged config. Tables resolve
parent-first: a table inherits its parent's resolved shape, then its own
child-local `patch_column` blocks apply, followed by its `patch_table` deltas
in layer order. Consequently a patch can modify/drop inherited columns or
position new columns/indexes relative to inherited names. A child that extends
the patched table inherits that completed shape; siblings inherit only their
own parent path. This rule is identical for abstract and concrete tables.
The main README's
[parent-first composition model](../README.md#core-composition-model-parent-first-resolution)
contains the complete algorithm, propagation diagram, and multi-level worked
example.

`patch_table` lives at any layer.

## `patch_materialized_view` / `patch_view` / `patch_dictionary`

The same idea for the other patchable object kinds: the object stays
declared once, the env layer replaces just the fields it sets.

```hcl
database "posthog" {
  patch_materialized_view "events_mv" {
    to_table = "posthog.writable_events"
    query = file("sql/events_mv_dev.sql")
    modify_column "team_id" { type = "UInt64" }
    column "region" { type = "LowCardinality(String)" }
  }

  patch_view "user_sessions" {
    query = file("sql/user_sessions_dev.sql")   # replace; normalized like any view query
  }

  patch_dictionary "geoip" {
    source "clickhouse" { table = "geoip_dev" } # replace wholesale
    lifetime { min = 600 }                      # replace wholesale
    settings = { max_threads = "2" }            # merge, patch wins
  }
}
```

- `patch_materialized_view` fields: `to_table` and `query` (replace when set), plus `column`,
  `modify_column`, and `drop_columns` with the same semantics and placement
  options as `patch_table`. MV column patches apply after `extend`, so they
  may target columns inherited from an abstract table. The query is
  normalized like a declared MV query. A patch setting only `to_table` preserves
  the declared query and columns.
- `patch_view` fields: `query`, `comment` — each replaces the target's
  value when set. The patched query normalizes to the canonical beautified
  form, so a heredoc patch and a one-liner declaration of the same SQL
  diff clean.
- `patch_dictionary` fields: `source`, `layout`, `lifetime` (replace
  wholesale when set) and `settings` (merge, patch wins).
- Unknown targets error, like `patch_table`. A later-layer
  `materialized_view` may also set `override = true` for a full replacement.

## Inheritance — `extend = "Y"`

A `table` can declare `extend = "Y"`, where `Y` is another table (or an
abstract table) in the same database. The parent does **not** have to be
abstract: a concrete table can be extended, and then both are emitted.

The child inherits:

- All `column` blocks. The child may partially specialize them with
  `patch_column`; its ordinary columns then append, and collisions still error.
- All `index` blocks (appended; collisions error).
- `engine`, `order_by`, `partition_by`, `sample_by`, `ttl`, `settings`
  — if the child does **not** set its own; otherwise the child's value
  replaces the inherited one.

The child does **not** inherit:

- `primary_key`, `comment` — declare them on the child if it needs them.
- `constraint` and `projection` blocks.
- `cluster` — the table-level attribute never flows through `extend`;
  the database-level `cluster` default cascades into every emitted
  table separately, after resolution, which covers the common case.

> **Settings replace wholesale — they do not merge.** A child that sets
> `settings = { default_compression_codec = "lz4" }` loses every
> inherited key (`index_granularity`, …) and ends up with exactly that
> one setting. This is deliberate: an `extend` child is a *new table*
> and is authoritative about whatever it sets. If what you actually
> want is "the same table, with one setting adjusted", you want
> `patch_table` — its `settings` *merge* (see below).

Chains are allowed (`A extends B extends C`); cycles error.

### Abstract bases

`abstract = true` marks a table as inheritance-only. Abstract tables are
removed from the schema after resolution, so they never become real
ClickHouse tables. Use them to factor shared columns:

```hcl
table "_event_base" {
  abstract = true
  column "timestamp" { type = "DateTime" }
  column "team_id"   { type = "UInt64" }
}

table "events_local"       { extend = "_event_base"; engine "merge_tree" {}; ... }
table "events_distributed" { extend = "_event_base"; engine "distributed" { ... } }
```

When a physical modifier belongs only on one child, keep the abstract shape
neutral and patch that child rather than duplicating the column or pushing the
modifier into every sibling:

```hcl
table "events_local" {
  extend = "_event_base"
  patch_column "timestamp" { codec = "Delta(8), ZSTD(1)" }
  engine "merge_tree" {}
}
```

### Inheritance on `materialized_view`

A `materialized_view` may also `extend` an `abstract = true` table. The MV
inherits the parent's `column` list (and `cluster` / `comment` if it
hasn't set its own). Engine, `order_by`, etc. are table-only and not
inherited. Extending a concrete (non-abstract) table or another MV is an
error.

When to reach for it: an MV that **declares its own output shape** — most
commonly an aggregating MV whose `AggregateFunction(...)` columns must
agree with the destination table. The destination and the MV share one
base, the source table does not.

```hcl
table "team_metrics_base" {
  abstract = true
  column "hour"         { type = "DateTime" }
  column "team_id"      { type = "UInt32" }
  column "events"       { type = "AggregateFunction(count, UInt64)" }
}

table "team_metrics" {
  extend = "team_metrics_base"
  engine "aggregating_merge_tree" {}
  order_by = ["hour", "team_id"]
}

materialized_view "team_metrics_mv" {
  extend   = "team_metrics_base"
  to_table = "team_metrics"
  query    = "SELECT toStartOfHour(timestamp) AS hour, team_id, countState() AS events FROM events_kafka GROUP BY hour, team_id"
}
```

For a passthrough MV that just mirrors columns from source to destination,
omit both the column list and `extend` — ClickHouse derives the MV's
schema from the `SELECT`. See the FAQ for the full worked passthrough vs.
aggregating comparison.

### Long queries: heredoc and `file()`

A view/MV `query` can be written three ways — all equivalent:

```hcl
# one line
query = "SELECT a, b FROM t WHERE x = 1"

# heredoc (multi-line, readable)
query = <<-SQL
  SELECT a, b
  FROM t
  WHERE x = 1
SQL

# external .sql file, resolved relative to this HCL file
query = file("my_query.sql")
```

The loaded query is **normalized to a canonical (beautified) form** before any
comparison, so source formatting never shows as drift: a heredoc-formatted
query, a one-liner, and a `file()` reference to the same SQL all diff equal.
`introspect`/`dump` emit long queries as heredocs, so a captured schema is
readable out of the box. A query the SQL parser can't handle is kept verbatim
(with a warning) rather than blocking the load.

`file()` works for any string attribute (e.g. a long `default`/`materialized`
expression), not just `query`; the path resolves relative to the HCL file that
calls it.

An `abstract = true` materialized_view is accepted for symmetry (it is
dropped after resolution, like an abstract table), but has no common use
case — MVs are usually concrete glue.

A later layer may fully replace an MV by redeclaring it with
`override = true`. When only the query or output columns differ, prefer
`patch_materialized_view` so the common declaration stays defined once.

## Resolution pipeline

When the loader processes a layered set, this pipeline runs:

1. **Parse** every `.hcl` file in every layer (ordered).
2. **Merge** databases by name. Every managed object (`table`,
   `materialized_view`, `view`, `dictionary`, `raw`, and `named_collection`)
   collides on identity unless the later declaration sets `override = true`.
   Patch blocks accumulate.
3. **Apply view/dictionary patches.** Table patches remain attached to their
   named targets while the inheritance graph resolves.
4. **Resolve each table parent-first**: inherit the resolved parent, apply
   child-local `patch_column`, then apply every `patch_table` for that target.
   Descendants therefore inherit the completed result. Resolve MV inheritance
   next, then apply `patch_materialized_view`.
5. **Drop abstract tables and materialized views** from the emit set.
6. **Validate** the remaining objects — including the engine requirement for
   concrete tables and `to_table`/`query` requirements for MVs.

## Comparison: `extend` vs `patch_table` vs `override`

The three mechanisms answer different questions — the choice follows from
which question you are asking:

- **`extend`**: *"these are **different tables** that share a shape."*
  `events_local` and `events_distributed` both look like an abstract
  `_event_base`, but each is its own table with its own name and engine.
  `extend` always produces a **new declaration**.
- **`patch_table`**: *"this is the **same table**, and one layer wants to
  adjust it."* The table stays declared exactly **once**; the env layer
  contributes a modification, not a declaration.
- **`override = true`**: *"in this environment the object is genuinely
  different."* A full replacement declaration, sanctioned by the flag. It
  follows the same rule for every managed object kind.

The declaration count is not cosmetic: `hclexp locate -duplicates` (the
once-only CI guard) counts definition sites, while treating patch,
`override`, and `extend` sites as sanctioned refinements. This permits a
same-name extend child per disjoint environment stack: the shared column set
stays on the abstract parent, and each child carries only its local engine,
ordering, or additive columns. Two copied abstracts still count as two
definitions and are flagged.

The other asymmetry worth internalizing: **`extend`'s `settings` replace
wholesale, `patch_table`'s `settings` merge (patch wins per key)**. An
extend child is a new table and owns whatever it sets; a patch adjusts an
existing table, which stays authoritative except where patched.

| Need                                              | Use            |
| ------------------------------------------------- | -------------- |
| Two tables share most columns; different engines  | `extend` + `abstract` parent |
| One extend child needs different column modifiers | child-local `patch_column` |
| Add / modify / drop a column on the same table in one environment | `patch_table` |
| Change a setting, index, `order_by`/`partition_by`/`ttl`, or the engine on the same table in one environment | `patch_table` |
| A Distributed table whose target moves with the env's topology | `patch_table` with `engine` |
| An MV's `to_table`, `query`, or columns differing per environment | `patch_materialized_view` |
| A view's `query` or a dictionary's `source` differing per environment | `patch_view` / `patch_dictionary` |
| Add a projection to the same table in one environment | `patch_table` with `projection` |
| A table differing beyond the patchable fields (`primary_key`, constraints, …) | `override = true` |
| Replace a table entirely in one environment       | `override = true` |
| Replace a materialized view entirely in one environment | `override = true` |
| Replace a view or dictionary entirely in one environment | `override = true` |
| Replace a raw object or named collection entirely in one environment | `override = true` |

## Dependency validation — `hclexp validate`

Some objects can only be created after the objects they reference exist:

- A **`materialized_view`** reads from a source table (named in its `query`)
  and writes into its `to_table` destination. Both must exist first.
- A **`view`** (plain, non-materialized) reads from the source tables named
  in its `query`. All of them must exist first.
- A **`distributed`-engine table** forwards to the table named by
  `remote_database` / `remote_table`, which must exist first.

`hclexp validate -config <file>` (or `-layer <dirs>`) resolves the schema and
checks every such dependency. A missing reference — or a reference into a
database that wasn't loaded — fails with a non-zero exit code. The MV `query`
is parsed to discover its source tables; `WITH ... AS` CTE names are not
treated as table references.

To bypass the check for specific objects, pass `-skip-validation` a
comma-separated list of the **dependent** object names (the MV or Distributed
table), or `*` to skip everything:

```sh
hclexp validate -config schema.hcl -skip-validation=events_mv,events_dist
hclexp validate -config schema.hcl -skip-validation='*'
```

For a directory produced by `dump-cluster`, use topology mode instead of
loading the peers as a layer stack:

```sh
hclexp validate -dump prod-eu
hclexp validate -dump prod-eu -glob '*[fg].hcl,*-offline.hcl' -format json
```

Every dump is resolved independently. Nodes are grouped by `macros.cluster`,
and each cluster mapping is the union of object names across its members, so
peer redeclarations do not collide and heterogeneous members can contribute
different objects. The `_writable`, `_single_shard`, and `_primary_replica`
remote-server suffixes are inferred as aliases of a mapped base cluster.
Explicit `-cluster` flags override the derived map. Unknown cluster names are
reported once with all referencing nodes. `-skip-validation`,
`-strict-proxy-columns`, `-strict-clusters`, `-exclude`, and `-glob` apply;
`-format json` emits the derived map, per-node findings, and summary for CI.

`hclexp diff -sql` applies the same dependency knowledge to ordering: within
the generated DDL, a table is created before any Distributed table that
forwards to it, and dropped after it.

## CLI comparison defaults — `.hclexp.config`

`diff`, `drift`, `plan`, and dump-mode `web` load comparison defaults from two
HCL locations, in order: `$HOME/.hclexp.config`, then
`<working-directory>/.hclexp.config`. These are exact locations; hclexp does
not walk through parent directories. If home and the working directory are the
same directory, the file is loaded once.

Each file has an optional `global` block and optional `diff`, `drift`, `plan`,
and `web` blocks. A command block overrides `global` from the same file:

```hcl
global {
  ignore_column_order = true
}

diff {
  ignore_column_order = false
}

plan {
  ignore_column_order = true
}
```

The full precedence order is:

1. built-in default;
2. home `global`, then the home command block;
3. working-directory `global`, then the working-directory command block;
4. an explicit CLI value.

An explicit false is significant, so `-ignore-column-order=false` reverses a
configured `true`. Currently `ignore_column_order` is the only config setting.
Unknown settings or blocks and malformed HCL fail closed with the config path
in the error.

When stderr is an interactive terminal, every successfully read file is
reported as `hclexp: loaded config <path>`. The message is written to stderr,
so JSON and redirected stdout remain machine-clean. Dump-mode `web` uses the
resolved value as the initial browser-session comparison setting; its UI can
still change that setting for the session.

## Directional object scope — `hclexp diff -scope`

An ordinary two-way diff is exact: every object present on only one side is a
difference. Keep that default (`-scope all`) when generating a migration from
one repository revision to another.

When the HCL reference deliberately manages only a subset of a live node, use
one side as the object ownership set:

```bash
# Report drift only for objects owned by the reference.
hclexp diff -left ./reference -right ./dumps/node-01.hcl \
  -scope left -format json

# Generate the reverse correction, live -> reference, without dropping
# live-only objects owned elsewhere.
hclexp diff -left ./dumps/node-01.hcl -right ./reference \
  -scope right -sql
```

`-scope left` removes right-only objects before the ordinary diff;
left-only objects remain missing from the right. `-scope right` is symmetric.
Scope is an **object-level** boundary, not a partial-table comparison: when a
table identity is owned, its columns, indexes, projections, constraints,
engine, TTL, settings, and every other modeled field remain authoritative.
Database objects match by `(database, name)` even when one side is a `raw`
representation; named collections use their own top-level name namespace.
An `external = true` named collection retains its existing behavior: the
reference is in scope, but its cluster-side values are not compared or
mutated. `-exclude` filters both sides before the ownership set is collected.

## Cross-node drift — `hclexp drift`

`hclexp drift -dir <dir>` compares the per-node dumps in a directory and
reports where nodes that should share a schema diverge. Each dump is one
node (carrying its [`node`](#node) block); nodes are grouped, then every
node in a group is diffed — using the same engine as `hclexp diff` —
against the group's lexically-first **reference** node.

```sh
hclexp drift -dir prod/eu                              # group by hostClusterRole macro
hclexp drift -dir prod/eu -glob '*ingestion-small*'    # one pool only
hclexp drift -dir prod/eu -group-by role -details      # finer grouping + full diffs
```

| Flag | Default | Meaning |
|------|---------|---------|
| `-dir`      | —                 | directory of per-node `.hcl` dumps (required) |
| `-glob`     | `*`               | comma-separated filename globs selecting dumps within `-dir` (a file matching any pattern is included); e.g. `*-ch-*[fg].hcl,*-offline.hcl` to compare all DATA nodes together |
| `-group-by` | `hostClusterRole` | comma-separated grouping keys: macro names, or the pseudo-keys `role`/`shard`/`replica` parsed from the node name |
| `-zk-paths` | `mask-uuid`       | ReplicatedMergeTree `zoo_path` handling: `mask-uuid` (replace the literal table UUID with `{uuid}`), `keep` (verbatim), or `ignore` (blank path + replica) |
| `-details`  | off               | print each drifting node's full change set, not just a one-line summary |
| `-format`   | `text`            | `text` (prose report) or `json` (see [Structured comparison output](#structured-comparison-output)) |
| `-exclude`  | —                 | exclude config; matching objects are dropped from every node before comparing |

ClickHouse expands the `{uuid}` macro to the table's literal UUID at
`CREATE` time (while keeping `{shard}`/`{replica}` as macros), so the same
table on different shards gets a different `zoo_path` — pure noise for
drift. The default `-zk-paths=mask-uuid` collapses that back to `{uuid}`
so only genuine path differences register.

A drifting node is printed as `✗ <name>: <summary>` (e.g. `+16 table, -8
table, +8 mv`); a fully consistent group prints `OK (all identical)`. The
command exits non-zero when any drift is found, so it works as a CI guard.
`-format json` emits the same comparison as structured data (see
[Structured comparison output](#structured-comparison-output)).

Direction is descriptive, not prescriptive: a drifter's changes describe how it
differs **from its reference**, and the reference is merely the group's
lexically-first member — not a source of truth. For desired state, diff against
the HCL with `plan`/`diff`.

`hostClusterRole` is coarse and can merge distinct pools (`ingestion`
spans ingestion-events / -medium / -small; `data` spans online and offline
nodes). `-group-by role` uses the deployment role from the node name and
usually isolates genuine drift.

## Excluding transient objects — `-exclude`

A live cluster carries transient tables and dictionaries you don't want in a
committed dump: ClickHouse's atomic-replace temporaries (`_tmp_replace_*`),
migration/DAG scratch tables (`tmp_*`), backups, staging, and backfills. Their
DDL also often can't be parsed, which would otherwise abort introspection.

`introspect`, `dump-cluster`, `diff`, `plan`, `drift`, and `load` all take
`-exclude <file>`, an HCL config:

```hcl
exclude {
  patterns     = ["_tmp_replace_*", "tmp_*", "*_backup", "*_backup_*", "*_staging", "*_backfill"]
  object_types = ["named_collection"]   # optional: drop a whole class, whatever its name
}
```

```bash
hclexp introspect   -database posthog -exclude exclude.hcl -out posthog.hcl
hclexp dump-cluster -cluster ops -out-dir ./prod -exclude exclude.hcl
hclexp diff  -left ./schema -right clickhouse://... -exclude exclude.hcl
hclexp drift -dir ./prod -exclude exclude.hcl
```

Patterns are globs (`*` `?` `[..]`), matched against both the bare object name
and the `<database>.<name>` qualified form (so `posthog.*_staging` scopes to one
database). `object_types` excludes a whole class regardless of name — valid
values are `table`, `materialized_view`, `view`, `dictionary`, `raw`, and
`named_collection` (useful when, say, named collections hold secrets managed out
of band).

On `introspect`/`dump-cluster` a matching object is **skipped before its DDL is
parsed**, so it neither appears in the dump nor breaks introspection. On the
comparison commands (`diff`, `plan`, `drift`) **both sides** are filtered before
the diff runs, so an excluded object appears in no output, no operation, and no
count — no post-filtering of the JSON needed. A starter config is at
[`examples/exclude.hcl`](../examples/exclude.hcl).

### Layer surgery — `load -only` / `-exclude-objects`

`load` additionally takes the filter as ad-hoc globs, in both directions, so
a layer can be split without leaving hclexp (and without hand-parsing HCL,
which silently loses shapes like the two-label `raw "dictionary" "x" {}`):

```bash
# the shared layer: only the objects identical everywhere
hclexp load -layer overrides/data/dev -only "$LIST" -out overrides/data/cloud/tables.hcl

# each env layer: everything except those
hclexp load -layer overrides/data/dev -exclude-objects "$LIST" -out overrides/data/dev/tables.hcl
```

`-only <glob,...>` keeps only the matching objects; `-exclude-objects
<glob,...>` drops them; both use the same bare-or-qualified glob matching as
the exclude config and compose with `-exclude <file>` (an object survives iff
it matches `-only`, when given, and neither exclusion). Filtering applies to
the emitted resolved schema — in manifest mode to every composed role — and
removes objects only: the `database {}` wrapper survives even when emptied
(both halves of a split still need it), and `node {}` blocks are untouched.

## SQL → HCL edits — `hclexp sql2hcl`

You already know ClickHouse SQL; `sql2hcl` lets you change a schema with the
DDL you'd naturally write instead of hand-editing HCL. It loads your existing
HCL (the **left side**), applies one or more SQL statements to it, and emits the
updated HCL.

```sh
# Edit from stdin, preview on stdout
echo 'ALTER TABLE db.events ADD COLUMN name String AFTER id;' \
  | hclexp sql2hcl -left ./schema

# Edit from a file, write the updated schema, then preview the migration
hclexp sql2hcl -left ./schema -in change.sql -out /tmp/updated.hcl
hclexp diff -left ./schema -right /tmp/updated.hcl -sql
```

| Flag | Default | Meaning |
|------|---------|---------|
| `-left`       | —      | HCL schema to modify: a comma-separated layer stack of directories or `.hcl` files (required) |
| `-in`         | stdin  | SQL file to apply (`-` also means stdin) |
| `-out`        | stdout | empty → stdout; a directory → one `<db>.hcl` per database; else a single file |
| `-database`   | —      | default database for unqualified object names (e.g. `CREATE TABLE foo`, not `db.foo`) |
| `-allow-raw`  | off    | capture a `CREATE` the model can't express as a [`raw`](#raw) block instead of failing |

**Supported statements** (declarative schema changes):

- `CREATE TABLE | MATERIALIZED VIEW | VIEW | DICTIONARY` — adds the object, or
  replaces an existing object of the same name.
- `ALTER TABLE … ADD/DROP/MODIFY/RENAME COLUMN`, `ADD/DROP INDEX`,
  `MODIFY/REMOVE TTL`, `MODIFY/RESET SETTING` — edits the matching `table` block.
  `RENAME COLUMN` records [`renamed_from`](#column) so a later diff emits
  `RENAME COLUMN` rather than drop + add.
- `ALTER TABLE <mv> MODIFY QUERY …` — replaces a materialized view's `query`.
- `DROP TABLE | VIEW | DICTIONARY | DATABASE` — removes the object (`IF EXISTS`
  makes a missing target a no-op).
- `RENAME TABLE a TO b` — renames, moving across databases when they differ.

**Scope boundary.** `sql2hcl` works on schema *state*, not data: `TRUNCATE`,
`ALTER … DELETE`, partition operations (attach/detach/drop/freeze/replace), and
`MATERIALIZE INDEX/PROJECTION` are rejected with a clear error. The output is the
resolved (flat) schema — `sql2hcl` does **not** rewrite your layered source files
in place. Review the emitted HCL (or the `diff -sql` it implies) and integrate.
The default database for an unqualified name comes from `-database`, or, when the
left side has exactly one database, that database.

## Replayable DDL — `hclexp dump-sql`

`dump-sql` captures a database's `CREATE` statements (the server's own
`create_table_query` text) as one replayable `.sql` stream — the seed-file
counterpart of `introspect`'s HCL dump, for when the consumer is
`clickhouse client` rather than this tool.

```bash
hclexp dump-sql -database posthog -out seed.sql
clickhouse client --multiquery < seed.sql     # rebuild elsewhere
```

- Statements are emitted in **apply order** — storage engines before the
  Distributed proxies, views, MVs, and dictionaries that reference them —
  under a `-- database: <db>` header, each terminated by `;`.
- Long view / materialized-view `CREATE`s are beautified (multi-line,
  indented), so the seed is reviewable, not a wall of one-liners.
- `-out` empty or `-` writes to stdout; `-show-secrets` captures real
  secret values instead of `[HIDDEN]` (same server-side requirements as
  `introspect`); connection/TLS flags as everywhere else.

Because the stream is exactly what the server reports, replaying it into a
fresh instance and introspecting the result is the round-trip fidelity
check the test suite runs — see the top-level README's "Verify round-trip
fidelity".

## Cross-role planning — `hclexp plan`

A node's schema is composed along two axes — **environment** (dev/prod-us/…)
and **node role** (ops/data/logs/…). When an object on one role references an
object physically hosted on another — a per-role `writable_query_log_archive`
(Distributed) forwarding to the OPS `sharded_query_log_archive` — no
single-role diff sees both ends, so the migration order can't be reconstructed
by merging per-role diffs. `hclexp plan` diffs **every role in one run** and
emits a single, globally-ordered operation list with cross-role dependency
ordering. It can compare the desired manifest either with a live dump or
exactly with a previous manifest composition.

```bash
hclexp plan -manifest roles.hcl -env prod-us -layer-root ./schema \
  -dump ./topology -scope desired -format json
```

The **manifest** is HCL, role-first with one `env` block per environment a role
is deployed in (so all of a cluster's environments sit in one place):

```hcl
role "ops" {
  env "prod-us" { layers = ["base", "prod", "env/prod-us"] }
  env "prod-eu" { layers = ["base", "prod", "env/prod-eu"] }
}
role "data" {
  # not in every env; "shared/events.hcl" is a single-file layer
  env "prod-us" { layers = ["base", "env/prod-us", "shared/events.hcl"] }
}
```

- `-env` selects each role's matching `env` block; a role with no block for the
  env is not deployed there and is skipped. The composed stack is that role's
  **desired** schema. As everywhere a layer stack is accepted, a `layers` entry
  is a directory or a single `.hcl` file (see
  [File and layer model](#file-and-layer-model)).
- `-dump` is a directory of per-node current-state HCL (e.g. from
  [`dump-cluster`](#cross-node-drift--hclexp-drift)); nodes are matched to roles
  by their `hostClusterRole` macro, and replicas collapse to one representative
  per role. `role` must equal `hostClusterRole`.
- With a dump, `-scope desired` limits current to the desired role schema's
  object identities. Live-only objects appear in no comparison or operation;
  desired objects missing live still produce CREATE, and every field inside a
  shared object still compares normally. The default `-scope all` is exact and
  may emit `DROP` for every live-only object.
- `-layer-root` prefixes the manifest's layer paths (point it at a committed
  snapshot or the working tree).
- Output: `-format json` (default) or `text`. CREATE and widening ALTERs flow in
  dependency order (a referenced object before its referrers — storage → proxies
  → MV); DROP runs in reverse. Identical statements across roles dedupe to one
  operation carrying the union of contributing `roles`. Alongside the merged
  `operations`, the JSON carries a `roles` list: each role's own
  [object comparisons](#structured-comparison-output) with derived counts,
  deliberately **not** deduped (triage is per role, execution is global).
- `-ignore-column-order` compares table and materialized-view columns by name
  and definition rather than declaration position, with the same semantics as
  `diff`. The default remains order-sensitive.
- `-exclude` drops matching objects from both sides of every role's diff.

Desired-scoped dump planning is the safe live-convergence form for a managed
subset, and directly avoids the unmanaged-object DROPs from issue #75. It
cannot infer that removing an object from the reference is an intentional
deletion—the absent identity is outside its scope. Generate reviewed
migrations with an exact previous-to-proposed manifest plan instead:

```bash
git worktree add /tmp/chschema-reference "$DEPLOYED_SHA"

hclexp plan \
  -from-manifest /tmp/chschema-reference/schema/roles.hcl \
  -from-layer-root /tmp/chschema-reference/schema \
  -manifest schema/roles.hcl \
  -layer-root schema \
  -env prod-us \
  -format json
```

`-from-manifest` and `-dump` are mutually exclusive, and manifest-to-manifest
planning is always exact (`-scope desired` is rejected). Each revision's role
layer list is loaded from that revision's own root;
`-from-layer-root` defaults to the directory containing `-from-manifest`. A
role present only in the proposed manifest plans from an empty schema. A role
present only in the previous manifest is rejected instead of silently
dropping every object on a decommissioned role.

The operational contract has two gates:

1. Compare reference to live with `diff -scope left` (or use
   `plan -dump -scope desired`) and resolve every managed drift by correcting
   production or accepting it into the reference.
2. Generate the migration exactly from the committed reference to the
   proposal with `plan -from-manifest`, then require the managed live drift
   check to remain empty immediately before apply.

A proposed table name that already exists live as an unmanaged object is a
collision, not an implicit adoption: the exact CREATE should fail until the
ownership conflict is resolved explicitly.

## Locating declarations and resolved columns — `hclexp locate`

`locate` answers two questions the layer tree makes hard to grep for:
*where is object X declared?* and *is X declared more than once?* It is
query-only — no diffing, no DDL.

```bash
# Every declaration site of a table, and which (role, env) stacks place it
hclexp locate -manifest manifest.hcl -layer-root ./schema events

# Globs work like exclude patterns: bare name or db.name qualified.
# Several patterns are independent existence checks (exit 1 if any misses).
hclexp locate -manifest manifest.hcl -layer-root ./schema 'posthog.person_*' events

# Also search per-node dumps (introspect / dump-cluster output)
hclexp locate -manifest manifest.hcl -layer-root ./schema -dump ./dumps events

# Resolve every per-node snapshot, then search its final table columns
hclexp locate -dump ./prod-us \
  -tables 'flag_evaluations,sharded_flag_evaluations,writable_flag_evaluations,kafka_flag_evaluations' \
  -columns 'person_properties,group0_properties,group1_properties,group2_properties,group3_properties,group4_properties' \
  -format json

# Ad-hoc layer dirs or .hcl files, no manifest required (no placements)
hclexp locate -layer ./schema/shared,./schema/ingestion events

# CI guard: any object defined at more than one site exits 1
hclexp locate -manifest manifest.hcl -layer-root ./schema -duplicates
```

For each matching object (tables, MVs, views, dictionaries, named
collections, raw blocks), `locate` lists every declaration site as
`file:line` plus its control flags (`[abstract]`, `[override]`, an
object-specific `[patch_*]`, `extends <parent>`, `[raw <kind>]`), and derives the
**placements**: the (role, env) stacks whose manifest layer lists include
the declaring layer. Unlike `plan`/`load`, the manifest is read across
*all* envs. An object extended by others cross-links its children
(`extended by: ...`), computed over every authored declaration — the
children need not match the pattern themselves. `-layer` adds ad-hoc
layer dirs or files (searched after the manifest's layers, deduped
against them, no placements), so the same queries work before a manifest
exists. With `-dump DIR`, the per-node `.hcl` dump files declaring the
object are listed too, each attributed to its node (the dump's `node {}`
block, else the filename stem — the same identity `drift` uses).
`-format json` emits the same document structurally, with the queried
`patterns` echoed back.

Column lookup uses both `-tables` and `-columns`; each flag is a comma-separated
list of exact names or globs. Table selectors accept bare names and
`database.table`; column selectors accept bare names, `table.column`, and
`database.table.column`.

Selector mode is model-first. It loads and resolves each manifest `(role, env)`
stack, loads the entire comma-separated `-layer` list in declared order as one
model, and loads every `.hcl` file under `-dump` as an independent node model.
These independent models are loaded concurrently through a bounded pool of up
to 32 workers: a 30-node dump can start all 30 loads in parallel without making
larger clusters create an unbounded number of goroutines. Results retain stable
source order regardless of completion order.

Only after loading does locate search each resolved model's final tables and
columns. Inherited columns and the effects of `patch_table`, `patch_column`,
`modify_column`, `override`, and drop operations are therefore included in the
result instead of being reconstructed from syntax. Raw objects are not tables
in the resolved model. Results are grouped by database/table/column; each entry
lists the matching manifest model, ordered layer model, or dump file and node.

Selector mode cannot be combined with positional object patterns or
`-duplicates`, and both selector flags are required. A valid query with no
matches is not an error: text output is empty, JSON returns
`{"table_patterns":[...],"column_patterns":[...],"columns":[]}`, and the exit
status is `0`. Missing/unparseable inputs still exit `1`; invalid flag
combinations exit `2`.

Objects are grouped by `(database, name)` — the namespace ClickHouse
object types share — so a stray `view "events"` next to a `table
"events"` shows up as one entry with both types.

`-duplicates` (no name argument; requires `-manifest` or `-layer`) audits
the once-only discipline: `load`/compose only reject a redeclaration when
the two layers meet in one stack, so two layers that never co-compose can
silently hold divergent copies of the same object. A definition site is a
declaration that is not a patch or override and does not carry `extend`.
Objects with two or more definition sites are reported and the command exits
1; their output still includes every refinement site. Abstract declarations
count as definitions, because copying a template copies its schema even though
the abstract itself is dropped during resolution. An in-stack same-name
redeclaration remains a compose error regardless of this cross-stack audit.

Exit codes: 0 found / no duplicates; 1 any pattern without a match,
duplicates found, or a load error; 2 usage.

## Structured comparison output

`diff -format json`, `plan`, and `drift -format json` all describe a comparison
with the same per-object model, so an agent or CI gate never has to parse DDL
strings to learn what changed.

```bash
hclexp diff -left ./schema -right clickhouse://... -format json | jq '.summary'
```

```json
{
  "objects": [
    {
      "database": "posthog", "object": "events", "object_type": "table",
      "status": "altered",
      "changes": [
        {"field": "column:event",   "change": "add",    "new": "String"},
        {"field": "column:team_id", "change": "modify", "old": "UInt32", "new": "UInt64"}
      ],
      "operations": [
        {"order": 1, "kind": "ALTER", "object_type": "table",
         "database": "posthog", "object": "events", "engine": "MergeTree",
         "sql": "ALTER TABLE posthog.events ADD COLUMN event String, MODIFY COLUMN team_id UInt64",
         "manual": false, "unsafe": false}
      ],
      "unsafe": false
    }
  ],
  "operations": [ "… the same ops, flat and dependency-ordered — the execution view" ],
  "summary": {"tables_added": 1, "tables_altered": 1, "…": 0}
}
```

`objects` is the per-object view and `operations` the flat execution view of the
**same** diff; an object's nested `operations` carry their index into the global
list as `order`, so the two can never disagree about sequencing. `summary` counts
are derived from `objects` (keys: `tables_added`/`_dropped`/`_altered`, same for
`mvs_`, `views_`, `dicts_`, `raws_`, plus `named_collections_changed`).

**`status` is right-relative:** `added` means the right side of the comparison
has the object and the left does not. `diff` and `plan` put the *desired* schema
on the right (so `added` will be CREATEd), while `drift` puts the *drifter* on
the right — its output describes how that node differs from its group reference,
and is **not** a fix script.

An object with an unsafe change carries `unsafe: true` and `unsafe_reason`, and
may have **no** operations at all: an in-place-impossible change (ORDER BY,
engine, a raw table recreate) is reported, never auto-emitted. Raw blocks also
carry `raw_kind` (`table`/`view`/`dictionary`/…) — only a raw *table* holds rows,
so its DROP+CREATE is the destructive one (a proxy-engine table such as
`MySQL(…)` is instead replaced in place with `CREATE OR REPLACE TABLE` and is not
unsafe).

### `field` vocabulary

`changes` is only present on `altered` objects. Each entry has a `field`, a
`change` (`add` | `drop` | `modify` | `rename`), and the `old`/`new` values
(omitted when a side is unset).

| `field` | Applies to |
|---|---|
| `column:<name>` | table |
| `index:<name>`, `projection:<name>`, `constraint:<name>` | table |
| `setting:<name>` | table |
| `engine`, `order_by`, `primary_key`, `partition_by`, `sample_by`, `ttl` | table |
| `column_order` | table, materialized view |
| `comment` | table, view, named collection |
| `query` | view, materialized view |
| `to_table`, `columns` | materialized view (either forces a recreate; `columns` means names or definitions differ) |
| `column_aliases`, `sql_security`, `definer`, `cluster` | view (each forces a recreate) |
| `param:<name>`, `on_cluster` | named collection |
| `sql` | raw block |
| a dotted config path (`layout`, `source.clickhouse.table`, …) | dictionary |
| `source.<secret>` (`source.password`, `source.credentials_password`) | dictionary — a credential hclexp could not verify |

How values render: a column as a compact descriptor (`Nullable(String) MATERIALIZED
upper(s) CODEC(LZ4)`), an engine as its SQL clause, and `column_order`/
`order_by`/`primary_key` comma-joined. For an order-only difference, interactive
output from `diff` and `plan -format text` also suggests
`-ignore-column-order`; redirected and JSON output contain only the structured
comparison. A rename is reported on the **new** name (`column:<new>`, with `old`
= the previous name). Two cases carry no per-field values, because the diff holds
none: a dictionary reconciles via `CREATE OR REPLACE`, so it emits one `modify`
per changed config path; and a named-collection `param:` set is always `modify`
with `new` only (`ALTER … SET` overwrites, even for a param that is new). A param
that is redacted (`[HIDDEN]`) on one side while the other side holds a real value,
differs in flags, or lacks it entirely reports `[HIDDEN]` on **both** sides — hclexp
could not verify equality, and printing the known side would leak a real secret into
CI logs. Identically-redacted params (hidden on both sides, flags equal) are not a
difference at all, so identically-redacted dumps compare clean. A dictionary's
`source.<secret>` reports the same way, for the same reason. For dictionaries,
`[HIDDEN]` versus absent remains a visible source difference; when the hidden
value is on the live side, however, reconciliation is unsafe-only because the
replacement cannot preserve it.

### Secrets and the `[HIDDEN]` marker

ClickHouse replaces a secret with the literal `[HIDDEN]` when the introspecting
user lacks `displaySecretsInShowAndSelect` (or the server/query does not enable
`display_secrets_in_show_and_select`). This affects named-collection param
values and a dictionary's `SOURCE(...)` credentials.

hclexp keeps that marker rather than dropping it, so it round-trips through an
HCL dump: a dump with `password = "[HIDDEN]"` says *"this object has a secret I
cannot see"*, which a dump with no `password` at all cannot. Three rules follow,
and they are the same for both object kinds.

**It is never written back or silently omitted.** No generated statement may
contain `[HIDDEN]` — writing the literal would overwrite the real credential
with a placeholder. A whole-object dictionary rewrite is also refused when the
live/source spec has a redacted credential and the same target source omits it;
otherwise `CREATE OR REPLACE` would silently remove the credential even though
the generated SQL contains no marker. Refused rewrites produce no DDL and carry
an unsafe reason naming the field. A target `collection` reference is the safe
exception: ClickHouse resolves its credential from the named collection at DDL
execution, so hclexp does not need the old inline value.

**It compares as unknown, not as a value.** Both sides `[HIDDEN]` → equal, and
silently (the normal `drift` case, where every node was dumped by the same user;
two genuinely different hidden secrets do read as equal — no observer without
the grant can do better). One side `[HIDDEN]` and the other a real value → the
field is reported as unverifiable and excluded from the comparison, so an
visible value is not mistaken for a change on every run. `[HIDDEN]` versus
*absent* is a real difference: present-vs-absent is visible even when the value
is not.

**Do not put dictionary credentials in authored HCL.** `[HIDDEN]` may appear in
an introspected dump, but the production authored form declares an external
named collection and sets `collection = "..."` on the dictionary source. The
cluster deployment supplies the collection before plan execution; generated SQL
contains `NAME <collection>`, never `PASSWORD`.

What a blocked emission costs you differs by kind, because the two reconcile
differently:

- A **dictionary** is rewritten whole (`CREATE OR REPLACE DICTIONARY` — how
  *every* dictionary change is applied). An unknown inline secret blocks a
  rewrite because it cannot be preserved. A `collection`-backed source remains
  executable: the rewrite contains `NAME`, and ClickHouse resolves the secret
  on the target node.
- A **named collection** has surgical DDL (`ALTER … SET` / `DELETE`), so a
  normal param change still applies while a secret stays unknown. Only the
  statements that write every param — `CREATE NAMED COLLECTION`, and the
  DROP+CREATE pair an `ON CLUSTER` change forces — are blocked. The recreate is
  blocked as a *pair*: dropping a collection hclexp cannot then recreate would
  destroy it.

If an object reports an unverifiable secret on every run, pick one:

1. **For a dictionary, migrate it to an external named collection** (the
   production pattern documented in the main README): provision the collection
   on every target node, declare it with `external = true`, and set the source's
   `collection` attribute.
2. Grant `displaySecretsInShowAndSelect` and set
   `display_secrets_in_show_and_select=1` for the introspecting user — the
   secret becomes visible, comparisons are exact, and rotating a credential
   through hclexp works. Note that dumps then contain real secrets in
   plaintext; treat the artifacts accordingly.
3. `-exclude` the object entirely — the bluntest option.

A passworded dictionary whose authored HCL simply *omits* the password is a
genuine difference, not a runtime binding. If introspection returned
`[HIDDEN]`, hclexp refuses the rewrite as unsafe and emits no DDL: automatic
reconciliation must not strip a credential it cannot see. Add a `collection`
reference to make the credential resolvable at execution; to intentionally
remove it, introspect with secrets visible or apply the change manually.

### `drift -format json`

Same objects, wrapped per node:

```json
{
  "groups": [{
    "key": "ops", "reference": "node-a", "nodes": 2,
    "drifters": [{
      "node": "node-b", "file": "prod/node-b.hcl", "macros": {"…": "…"},
      "objects": [ "… ObjectComparison, reference -> this node …" ],
      "summary": {"raws_altered": 1, "…": 0}
    }]
  }],
  "summary": {"nodes": 2, "groups": 1, "groups_with_drift": 1, "drifting_nodes": 1}
}
```

The text report's one-liner (`✗ node-b: ~1 raw`) is rendered from the same
`summary`, so every object kind counts — a node drifting only in a `raw` block or
a named collection is reported as such.

## Browsing a schema — `hclexp web`

`hclexp web -config <file>` (or `-layer <dirs>`) loads and resolves an HCL
schema and serves a read-only web UI (default `-addr :8080`) to browse
databases, objects, their columns/engine/settings, and dependency cross-links.
No cluster connection.

The server **auto-reloads** when you edit the source: on each request it
re-stats the source files at most once per `-reload-interval` (default `2s`;
set `0` to disable) and reloads the schema when a file's mod time changes — so
you can edit HCL and refresh the browser. A syntactically broken edit is logged
and the last good schema keeps serving.

To browse a whole fleet at once, pass a **`-manifest`** (the same role/env/layers
format as [`hclexp plan`](#cross-role-planning--hclexp-plan)):

```bash
hclexp web -manifest roles.hcl -layer-root . [-env prod-us]
```

Every `(env, role)` the manifest declares is composed and served in one process:
a schema list at `/`, each schema under `/s/<env>/<role>/`. `-env` filters to a
single environment; `-layer-root` prefixes the manifest's layer paths. Each
composed schema auto-reloads from its own layers like the single-schema mode.

Manifest compositions and per-node dump models are loaded concurrently through
a bounded pool of up to 32 workers. Startup progress is written to stderr, and
the final browser ordering remains deterministic regardless of completion
order.

## `view`

A `view` block declares a ClickHouse **plain** (non-materialized) view — a
saved `SELECT` that's evaluated on every read of the view.

```hcl
database "posthog" {
  view "team_event_counts" {
    query = "SELECT team_id, count() AS n FROM posthog.events GROUP BY team_id"

    column_aliases = ["team_id", "n"]   // optional CREATE VIEW v (a, b) AS ...

    sql_security = "definer"            // optional: definer | invoker | none
    definer      = "alice"              // required iff sql_security == "definer" with a named user

    cluster = "posthog"                 // optional ON CLUSTER
    comment = "team-level event counter"
  }
}
```

| Attribute        | Required | Meaning |
|------------------|----------|---------|
| `override`       | no       | Set `true` to replace the same view from an earlier layer. |
| `query`          | yes      | the `AS SELECT ...` body (verbatim text) |
| `column_aliases` | no       | `CREATE VIEW v (a, b, ...) AS ...` |
| `sql_security`   | no       | `SQL SECURITY` clause: `definer`, `invoker`, or `none` (canonical lowercase; case-insensitive on parse) |
| `definer`        | no       | `DEFINER = <user>` or `DEFINER = current_user`; only valid alongside `sql_security = "definer"` |
| `cluster`        | no       | `ON CLUSTER` target |
| `comment`        | no       | view comment |

`hclexp diff` reports a body change as in-place `ALTER TABLE ... MODIFY
QUERY`; a comment-only change becomes `ALTER TABLE ... MODIFY COMMENT`;
any change to `column_aliases` / `sql_security` / `definer` / `cluster`
requires drop-and-recreate and is flagged unsafe.

**Not supported.** Live views, refreshable materialized views, and window
views fail introspection with a clear error.

## `raw`

The escape hatch for objects whose `CREATE` DDL the parser cannot handle, or
that use an engine/form this schema language does not express. The whole
statement is stored verbatim and round-tripped unchanged. The two labels
mirror Terraform's `resource "<type>" "<name>"`: the first is the object
`kind`, the second its name.

```hcl
database "posthog" {
  raw "dictionary" "city_postal_ip_trie" {
    sql = <<SQL
CREATE DICTIONARY posthog.city_postal_ip_trie (`prefix` String, `city_name` String DEFAULT '')
PRIMARY KEY prefix
SOURCE(CLICKHOUSE(USER 'reader' QUERY 'SELECT prefix, city_name FROM s3(...)'))
LIFETIME(MIN 0 MAX 3600)
LAYOUT(IP_TRIE)
SQL
  }
}
```

| Field  | Meaning |
|--------|---------|
| `kind` (1st label) | `table`, `materialized_view`, `view`, or `dictionary`. Drives the `DROP` form on a recreate. |
| `name` (2nd label) | The object name. |
| `override` | Set `true` to replace an earlier raw block with the same `(kind, name)`. |
| `sql`  | The original `CREATE` statement, emitted verbatim on apply. |

**Semantics.** Raw objects are opaque:

- **Diff** compares the stored `sql` as text (trailing newlines ignored;
  all other whitespace is significant). There is no structural diff.
- **Apply** emits the `sql` verbatim to create. A changed `sql` is a
  **recreate** (`DROP` + `CREATE`). Recreating a `view`, `dictionary`, or
  `materialized_view` is lossless; recreating a **`table` is flagged
  `-- UNSAFE`** (it destroys on-disk data) and the destructive DDL is *not*
  auto-generated — you must apply it by hand.
  - **Exception — proxy tables.** When the old *and* new engine both hold no
    local data (`MySQL`, `MongoDB`, `PostgreSQL`, `ODBC`, `JDBC`, `Redis`,
    `URL`, `S3`, `AzureBlobStorage`, `HDFS`, `Merge`, `Dictionary`), the change
    is safe and emitted as one atomic `CREATE OR REPLACE TABLE` (any
    `IF NOT EXISTS` is dropped). Unlike `DROP` + `CREATE`, this is not blocked
    by dependents such as a dictionary reading from the table. A change into or
    out of a data-holding engine stays `-- UNSAFE`. `CREATE OR REPLACE TABLE`
    requires an `Atomic` database (the default).
  - **Known gap — secrets.** ClickHouse redacts an inline engine credential
    in a live table's DDL to `[HIDDEN]` (`MySQL(…, 'user', '[HIDDEN]')`, the
    S3 secret key, …). Raw blocks compare as plain text, with none of the
    redaction-aware rules dictionaries and named collections get, so an
    authored proxy table with a real password differs from the live one on
    every run and re-emits its `CREATE OR REPLACE TABLE`; and the diff output
    prints the authored raw SQL, password included. A statement carrying
    `[HIDDEN]` is never emitted. Until this is addressed, keep credentials out
    of the DDL with the named-collection form —
    `ENGINE = MySQL(my_collection, table = 't')` — which ClickHouse shows
    unredacted and which carries no secret.
- **Validation** runs no outgoing dependency checks on raw objects (their SQL
  is opaque), but a declared `raw` block *does* satisfy references to it — a
  real materialized view's `to_table` or a Distributed table's `remote_table`
  pointing at a raw object resolves cleanly.

**Capturing.** `hclexp introspect` is **strict by default**: an object it
cannot parse or express aborts the dump with an error that names the flag.
Pass `-allow-raw` to capture such objects as `raw` blocks (with a warning)
and continue. `hclexp dump-cluster` takes the same flag. The diff live side
stays strict regardless — materialize raw blocks into HCL with
`introspect -allow-raw` first.

## `node`

A `node` block is metadata, not a managed object. `hclexp introspect`
emits one at the top of each per-node dump to record that node's identity:
the hostname (the block label) and its ClickHouse macros, read from
`SELECT * FROM system.macros`.

```hcl
node "prod-eu-fra-ch-1d-ops" {
  macros = {
    hostClusterRole = "ops"
    hostClusterType = "online"
    replica         = "d"
    shard           = "1"
  }
}
```

| Attribute | Required | Meaning |
|-----------|----------|---------|
| label     | yes      | node hostname (defaults to the server's `hostName()` on introspect; override with `-node`) |
| `macros`  | no       | key/value bag from `system.macros` (`shard`, `replica`, `hostClusterRole`, `hostClusterType`, …) |

`node` blocks are ignored by `hclexp diff` — they're identity, not schema.
Their purpose is to let [`hclexp drift`](#cross-node-drift--hclexp-drift)
group nodes by their authoritative macros.

## Virtual columns

ClickHouse exposes implicit columns on tables of certain engines — names
like `_part` on MergeTree, `_offset`/`_timestamp` on Kafka, `_shard_num`
on Distributed. `hclexp` knows about them per engine:

| Engine                | Virtual columns                                                                                       |
| --------------------- | ----------------------------------------------------------------------------------------------------- |
| MergeTree family      | `_part`, `_part_index`, `_part_uuid`, `_partition_id`, `_partition_value`, `_sample_factor`, `_part_offset` |
| Kafka                 | `_topic`, `_key`, `_offset`, `_partition`, `_timestamp`, `_timestamp_ms`, `_headers.name`, `_headers.value` (+`_raw_message`, `_error` when `handle_error_mode = "stream"`) |
| Distributed           | `_shard_num`, **plus the virtuals of its remote table** (transitive; chains and cycles handled)        |
| Log, all others       | none                                                                                                  |

This awareness shows up in three places:

1. **MV source-column validation** (`hclexp validate`). When a materialized
   view's `query` has a single resolvable source (no JOIN/UNION/CTE/
   subquery/`SELECT *`), the validator walks identifier references whose
   names begin with `_` and flags any that aren't provided by the source —
   declared columns plus the engine's virtual set. A bare `_offsett` on a
   Kafka source is flagged; a legitimate `_offset`/`_timestamp` /
   `_headers.name` passes. Skip per-MV with `-skip-validation=<mv-name>`.

2. **Diff guard** (`hclexp diff`). A column name recognised as virtual on
   one side is suppressed from ADD/DROP DDL only when the other side has
   not declared it — preventing CH-illegal `DROP COLUMN _offset` from a
   stray introspector leak, while still surfacing `MODIFY COLUMN` when
   both sides explicitly declared the column (the `_key FixedString(8)`
   case from `kafka_map_virtual_columns_on_write`).

3. **Schema-as-source-of-truth**. A user can declare a column whose name
   matches a virtual (e.g. `column "_key" { type = "FixedString(8)" }` on
   a Kafka table) — the declared definition wins over the virtual at
   every consumer site.

## System-table proxies in the diff

A `Distributed` proxy whose `remote_database` is `system` compares columns
**subset-tolerantly** in the comparison engine (`diff`, `plan`, `drift`).
System tables are server-defined and gain columns with version bumps, so a
live proxy created from a fuller column set (e.g. `AS system.processes` on a
newer server) routinely carries columns the layer intentionally omits — that
is not drift, and reporting it would block convergence forever. Column
*presence* differences on such proxies are suppressed in either direction;
columns declared on **both** sides still compare fully, so a real type change
surfaces as `MODIFY COLUMN`, and an engine change still yields the full
column diff.

Non-system proxies keep exact column semantics: their remotes are
layer-managed, so an extra column there is genuine drift. (This mirrors
`validate`'s proxy-column check, which is subset-tolerant by default —
see the validate docs.)

Out of scope in v1: MergeTree's version-gated virtuals (`_block_number`,
`_block_offset`, `_row_exists`) — these depend on ClickHouse version /
table settings (lightweight deletes) and would risk false positives on
older deployments. Declare them explicitly in HCL when you need them.

## ClickHouse Cloud — the `Shared*MergeTree` engines

ClickHouse Cloud commonly rewrites MergeTree-family DDL as it is created and
reports the resulting `Shared<X>MergeTree` engine in `system.tables`:

```
SharedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')
SharedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', version)
```

`hclexp` represents that engine exactly. The engine name and every constructor
argument survive introspection, HCL dump/load, `sql2hcl`, diff, and SQL
generation; no additional Cloud setting or permission is required.

```hcl
table "events" {
  engine "shared_replacing_merge_tree" {
    zoo_path          = "/clickhouse/tables/{uuid}/{shard}"
    replica_name      = "{replica}"
    version_column    = "version"
    is_deleted_column = "is_deleted"
  }
  order_by = ["stage"]
}
```

That emits the same `SharedReplacingMergeTree` constructor. Unknown extra
arguments fail rather than being silently discarded.

This exact representation means a reference containing `merge_tree` and a
Cloud table reported as `shared_merge_tree` differ. Reflect the live engine in
the Cloud reference, or put the engine in an environment layer and use
`patch_table` when one logical schema targets both Cloud and self-hosted
ClickHouse. The difference is visible instead of being hidden behind
environment-dependent equivalence.

## TLS / secure connections

`hclexp` connects to ClickHouse in plaintext by default. To reach a
TLS-only cluster (e.g. production on port 9440), enable TLS via flags,
environment variables, or query parameters on the `clickhouse://` URL
used by `hclexp diff`.

| Form                          | Enable TLS              | Skip cert verification              |
| ----------------------------- | ----------------------- | ----------------------------------- |
| `hclexp introspect` flag      | `-secure`               | `-tls-skip-verify`                  |
| Environment variable          | `CLICKHOUSE_SECURE=true`| `CLICKHOUSE_TLS_SKIP_VERIFY=true`   |
| `clickhouse://` URL query     | `?secure=true`          | `?skip-verify=true`                 |

`-tls-skip-verify` / `?skip-verify=true` is only valid together with
`-secure` / `?secure=true`; passing it alone is rejected. Skip
verification is intended for internal-CA clusters — for public CAs the
default verification path uses the system trust store.

### Examples

Introspect a TLS cluster with a private CA:

```sh
hclexp introspect \
  -host ch.prod.internal -port 9440 -user readonly \
  -secure -tls-skip-verify \
  -database posthog,system \
  -out ./dump
```

Diff a local schema tree against a TLS cluster:

```sh
hclexp diff \
  -left ./schema \
  -right 'clickhouse://ro:secret@ch.prod.internal:9440/posthog?secure=true&skip-verify=true'
```
