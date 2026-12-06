package hcl

import (
	"regexp"
	"strings"

	chparser "github.com/orian/clickhouse-sql-parser/parser"
)

// proxyTableEngines are table engines that hold no data of their own: every
// row lives in an external system the engine reads through (another database,
// an object store, a URL, or other local tables). Recreating such a table
// loses nothing, so a changed raw table whose old and new engine are both in
// this set is replaced in place rather than flagged unsafe (#255).
//
// The list is deliberately conservative. Excluded on purpose: the
// Materialized* replication engines (they store a local copy), File, Memory,
// Set, Join, Buffer, EmbeddedRocksDB, queue engines like Kafka (consumer
// offsets are state), and anything in the MergeTree family.
var proxyTableEngines = map[string]bool{
	"MySQL":            true,
	"MongoDB":          true,
	"PostgreSQL":       true,
	"ODBC":             true,
	"JDBC":             true,
	"Redis":            true,
	"URL":              true,
	"S3":               true,
	"AzureBlobStorage": true,
	"HDFS":             true,
	"Merge":            true,
	"Dictionary":       true,
}

var rawEngineRE = regexp.MustCompile(`(?i)\bENGINE\s*=\s*([A-Za-z_][A-Za-z0-9_]*)`)

// rawTableEngine returns the engine name of a raw CREATE TABLE statement, or
// "" when it cannot be determined. A raw block often exists precisely because
// the HCL model cannot express the table, but the SQL parser may still read
// it; when the parser fails, a regex on the first ENGINE = clause is the
// fallback.
func rawTableEngine(sql string) string {
	if stmts, err := safeParseStmts(sql); err == nil && len(stmts) > 0 {
		if ct, ok := stmts[0].(*chparser.CreateTable); ok && ct.Engine != nil && ct.Engine.Name != "" {
			return ct.Engine.Name
		}
	}
	if m := rawEngineRE.FindStringSubmatch(sql); m != nil {
		return m[1]
	}
	return ""
}

// isProxyTableEngine reports whether a raw table's engine holds no local data.
// The match is case-sensitive, like ClickHouse engine names.
func isProxyTableEngine(sql string) bool {
	return proxyTableEngines[rawTableEngine(sql)]
}

var (
	rawCreateTableRE          = regexp.MustCompile(`(?is)^\s*CREATE\s+TABLE\s+(IF\s+NOT\s+EXISTS\s+)?`)
	rawCreateOrReplaceTableRE = regexp.MustCompile(`(?is)^\s*CREATE\s+OR\s+REPLACE\s+TABLE\s+`)
)

// createOrReplaceRawTableSQL rewrites a raw CREATE TABLE into CREATE OR
// REPLACE TABLE. IF NOT EXISTS is dropped: ClickHouse rejects it combined with
// OR REPLACE. ok is false when the statement has neither form (e.g. ATTACH).
func createOrReplaceRawTableSQL(sql string) (string, bool) {
	sql = strings.TrimRight(sql, "\n")
	if loc := rawCreateOrReplaceTableRE.FindStringIndex(sql); loc != nil {
		return "CREATE OR REPLACE TABLE " + sql[loc[1]:], true
	}
	if loc := rawCreateTableRE.FindStringIndex(sql); loc != nil {
		return "CREATE OR REPLACE TABLE " + sql[loc[1]:], true
	}
	return "", false
}
