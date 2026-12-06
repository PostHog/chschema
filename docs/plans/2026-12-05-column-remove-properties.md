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

## Out of scope

`sql2hcl` still rejects `MODIFY COLUMN … REMOVE …` as "not a representable
declarative change"; it now is (clear the field). Separate follow-up.

## Status

Implemented.

## Tests

- unit: each property removed alone ⇒ REMOVE-only; removal + type change ⇒
  MODIFY + REMOVE; DEFAULT → plain ⇒ REMOVE DEFAULT; changed (not removed)
  codec ⇒ MODIFY only; MATERIALIZED → plain stays unsafe; renamed column uses
  the new name.
- live: column with all four properties, desired schema without them, apply the
  generated ALTER, re-introspect ⇒ no diff (converges).
