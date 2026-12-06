# Removing column properties emits MODIFY … REMOVE (#254)

## Problem

Removing a column property generates `MODIFY COLUMN name T`. ClickHouse keeps
every property the clause omits, so the change never applies and the plan never
converges. The issue reports CODEC; verified live on 26.8 that the same holds
for **DEFAULT, COMMENT and TTL**:

```
c String DEFAULT 'x' COMMENT 'hi' CODEC(ZSTD(3)) TTL ts + INTERVAL 1 DAY
ALTER … MODIFY COLUMN c String      -- all four survive
ALTER … MODIFY COLUMN c REMOVE CODEC / REMOVE DEFAULT / REMOVE COMMENT / REMOVE TTL
                                    -- each removes its property
```

Also verified:

- `REMOVE x` is validated against the pre-ALTER state: it errors when the
  column does not have the property (`Column `a` doesn't have CODEC, cannot
  remove it`). So it must only be emitted when the old side has it.
- `MODIFY COLUMN c <new def>` and several `MODIFY COLUMN c REMOVE …` combine in
  one ALTER, in any order.

MATERIALIZED / ALIAS / EPHEMERAL removal is a storage-class switch and stays
unsafe (unchanged).

## Design

`sqlgen.columnModifyOps(ColumnChange) []string`, used by `alterTableSQL` for
each safe modify:

1. For each property present on `Old` and absent on `New` — `CODEC`, `COMMENT`,
   `TTL`, and `DEFAULT` when the new column is plain — emit
   `MODIFY COLUMN <name> REMOVE <PROP>`.
2. Strip those properties from a copy of `Old`; if it still differs from `New`
   (type, nullable, a changed value), also emit `MODIFY COLUMN <new def>`
   first. A pure removal is REMOVE-only.

Column name is `New.Name` (after any RENAME COLUMN earlier in the same ALTER).

## sql2hcl (same PR)

`sql2hcl` modelled `MODIFY COLUMN x T` as a wholesale column replacement —
the mirror of the sqlgen bug: it dropped properties ClickHouse keeps, so the
emitted HCL diverged from the cluster. Verified live which properties survive:
type, the default-kind slot (DEFAULT/MATERIALIZED/EPHEMERAL/ALIAS — one slot,
`MODIFY … DEFAULT` replaces a MATERIALIZED), COMMENT, CODEC, TTL are each
replaced when specified and kept otherwise.

- `mergeModifiedColumn`: apply that rule (explicit type also clears
  `nullable`).
- `MODIFY COLUMN x REMOVE <prop>`: clear the field instead of erroring;
  error when absent (ClickHouse does too); `REMOVE SETTINGS` unsupported.
- The SQL parser cannot read a type-less `MODIFY COLUMN x CODEC(…)` (valid
  ClickHouse): `DEFAULT`/`COMMENT` forms fail to parse, and `CODEC(…)` /
  `EPHEMERAL` are silently read as the *type*. Rejected with a clear error.
  Upstream parser issue.
- Round-trip test: sqlgen DDL replayed through sql2hcl reproduces the target.

## Introspection drops EPHEMERAL (same PR, own commit)

Found while doing the above: `columnFromAST` ignored
`ColumnDef.IsEphemeral`/`EphemeralExpr`, so introspection recorded an
`EPHEMERAL` column as a plain one. A regression from the parser bump to
v1.1.1 (#251): the parser used to reject bare `EPHEMERAL` (introspection
failed loudly, and the `Column_Ephemeral` round-trip case was
`skipIntrospect`); it now parses it into fields nobody read, so the loss
became silent. Fix: map both fields (bare ⇒ `""`), un-skip the live case,
add a parser-level unit test.

## Status

Implemented.

## Tests

- unit: each property removed alone ⇒ REMOVE-only; removal + type change ⇒
  MODIFY + REMOVE; DEFAULT → plain ⇒ REMOVE DEFAULT; changed (not removed)
  codec ⇒ MODIFY only; MATERIALIZED → plain stays unsafe; renamed column uses
  the new name.
- unit (sql2hcl): keep-omitted, replace-specified, slot replacement, nullable,
  type-less rejection, each REMOVE + absent-property error, IF EXISTS;
  sqlgen → sql2hcl round trip.
- live: column with all four properties, desired schema without them, apply the
  generated ALTER, re-introspect ⇒ no diff (converges).
