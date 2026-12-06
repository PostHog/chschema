# Raw proxy tables: replace in place (#255)

## Problem

A changed `raw "table"` is always `UNSAFE: raw table change requires DROP +
CREATE` and emits no SQL (`RawChange.IsUnsafe` = `Kind == "table"`). For
tables whose engine is a proxy onto an external system (`MySQL(…)`,
`MongoDB(…)`, …) there is no local data to lose. Plain DROP + CREATE is also
wrong for them: a dictionary reading from the proxy blocks the DROP
(`Cannot drop or rename … some tables depend on it`).
`CREATE OR REPLACE TABLE … ENGINE = MySQL(…)` is atomic and keeps dependents.

## Design

1. **Engine detection** (`raw_engine.go`, new): `rawTableEngine(sql) string`
   parses the stored DDL with clickhouse-sql-parser and returns the engine
   name; on parse failure fall back to a regex on `ENGINE\s*=\s*(\w+)`; empty
   when unknown. Unknown ⇒ treated as data-holding (current behaviour).
2. **Proxy set** — conservative allow-list of engines that hold no local data:
   `MySQL`, `MongoDB`, `PostgreSQL`, `ODBC`, `JDBC`, `Redis`, `URL`, `S3`,
   `AzureBlobStorage`, `HDFS`, `Merge`, `Dictionary`.
   Excluded on purpose: `MaterializedMySQL`/`MaterializedPostgreSQL`,
   `File`, `Memory`, `Set`, `Join`, `Buffer`, `EmbeddedRocksDB`, Kafka-like
   queues (offset state), anything MergeTree.
3. **`RawChange.ReplaceInPlace()`** — a method computed from `OldSQL`/`NewSQL`
   (not a field set in the diff, so hand-built `RawChange`s in sqlgen/compare
   behave the same): true when `Kind == "table"`, *both* old and new engine are
   in the proxy set (MySQL → MergeTree stays unsafe), and the new DDL is a
   rewritable `CREATE TABLE`. `IsUnsafe()` becomes
   `Kind == "table" && !ReplaceInPlace()`.
4. **sqlgen**: for `Replace`, emit one `OpCreate` with
   `createOrReplaceRawTableSQL` — rewrite the leading `CREATE TABLE`
   (dropping `IF NOT EXISTS`, which is incompatible with OR REPLACE) to
   `CREATE OR REPLACE TABLE`. No DROP. The existing `[HIDDEN]` emit guard still
   applies.
5. **compare.go**: no unsafe flag for `Replace`; ops list shows the single
   CREATE OR REPLACE.
6. **No flag**. Today the change emits nothing; the new output is strictly
   safer than the operator's manual alternative. (Revisit if review disagrees.)

## Caveats to document

- `CREATE OR REPLACE TABLE` needs an Atomic database (default). Ordinary DBs
  reject it — note in README, don't special-case.
- Secrets: ClickHouse redacts the MySQL/Mongo password in
  `create_table_query` to `[HIDDEN]`. Raw blocks compare as text, so
  HCL(real password) ↔ live(`[HIDDEN]`) is permanent drift and every diff
  would re-emit the replace. Follow-up (separate issue): HIDDEN-aware raw text
  comparison (mask engine credential args on both sides before `rawSQLEqual`,
  same unknown-compare rules as dictionaries).

## Tests

- unit: `rawTableEngine` (parsed, regex fallback, unknown).
- diff/sqlgen: MySQL→MySQL arg change ⇒ one `CREATE OR REPLACE TABLE`, not
  unsafe; MongoDB same; MySQL→MergeTree ⇒ unsafe, no SQL; MergeTree raw ⇒
  unsafe (unchanged); `IF NOT EXISTS` stripped; `[HIDDEN]` in new SQL ⇒ refused.
- compare/JSON: object not flagged unsafe, single op.
- live: `raw_proxy_replace_live_test.go` — `ENGINE = URL` proxy with a
  dependent dictionary: DROP refused, generated CREATE OR REPLACE applies,
  dictionary survives.

## Status

Parts 1–6 implemented. Part 7 (secrets) is a **known gap, deferred** —
documented in `docs/README.hcl.md` and CLAUDE.md; the design below is kept
for when it is picked up.

## 7. Secrets in raw proxy tables (known gap — deferred)

Observed on ClickHouse 26.8: redaction always replaces exactly one string
literal with `'[HIDDEN]'` — `MySQL(…, 'u', '[HIDDEN]')`, same for MongoDB /
PostgreSQL, `S3(url, 'AKID', '[HIDDEN]', 'CSV')`, and the override form
`MySQL(nc, table = 't', password = '[HIDDEN]')`. The named-collection form
`MySQL(nc, table = 't')` carries no secret at all.

Today raw blocks compare as text, so HCL (real password) ↔ live (`[HIDDEN]`)
is a permanent diff that re-emits CREATE OR REPLACE every run, and
`fieldChangesForRaw` prints the authored password into CI output.

Proposal — parity with dictionaries / named collections:

a. **Redaction-aware raw compare.** Scan both DDLs into a skeleton
   (everything outside single-quoted literals; backtick/double-quoted
   identifiers are skeleton) plus the ordered list of string literals. The
   skeletons must match exactly and have the same literal count, otherwise it
   is an ordinary text difference. Per literal: equal → equal;
   `[HIDDEN]` vs `[HIDDEN]` → equal; `[HIDDEN]` vs a real value → unverifiable
   (masked out). Any other literal difference → real change.
b. **Only unverifiable differences** → `RawChange` with
   `SkippedRedactedSecrets > 0` and no DDL (reported, never certified equal —
   same as `DictionaryDiff.IsEmpty`).
c. **Real change + unverifiable secret** → CREATE OR REPLACE from the target
   DDL. A real target value is written (credential rotation); a `[HIDDEN]`
   target is refused by the existing emit guard (authored `[HIDDEN]` = secret
   managed outside hclexp).
d. **Never print secrets.** `fieldChangesForRaw` masks every literal whose
   position is `[HIDDEN]` on either side, so old/new both show `[HIDDEN]`.
e. **Docs:** recommend the named-collection form for proxy tables
   (`ENGINE = MySQL(my_nc, table = 't')`) — no secret in the DDL, the
   collection is managed (or declared `external`) with its own secret rules.

Not doing: `env()` interpolation in HCL (the secret would still land in the
emitted statement, plan JSON and logs); recovering the live value (impossible
without `displaySecretsInShowAndSelect`).
