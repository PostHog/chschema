package hcl

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/posthog/chschema/test/testhelpers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCHLive_RawProxyTable_ReplacedInPlaceKeepsDependents covers #255 end to
// end: a raw proxy table (URL engine — no external server needed, it is never
// read) with a dictionary depending on it cannot be DROPped, but the generated
// CREATE OR REPLACE TABLE applies and leaves the dictionary intact.
func TestCHLive_RawProxyTable_ReplacedInPlaceKeepsDependents(t *testing.T) {
	if !*clickhouseLive {
		t.Skip("pass -clickhouse to run against a live ClickHouse")
	}
	conn := testhelpers.RequireClickHouse(t)
	dbName := testhelpers.CreateTestDatabase(t, conn)
	ctx := context.Background()

	require.NoError(t, conn.Exec(ctx, fmt.Sprintf(
		"CREATE TABLE %s.src (id UInt64, v String) ENGINE = URL('http://127.0.0.1:1/a.csv', CSV)", dbName)))
	require.NoError(t, conn.Exec(ctx, fmt.Sprintf(
		"CREATE DICTIONARY %s.d (id UInt64, v String) PRIMARY KEY id "+
			"SOURCE(CLICKHOUSE(DB '%s' TABLE 'src')) LIFETIME(0) LAYOUT(FLAT())", dbName, dbName)))

	// The motivation: a plain DROP is refused while the dictionary depends on it.
	err := conn.Exec(ctx, fmt.Sprintf("DROP TABLE %s.src", dbName))
	require.Error(t, err, "DROP of a table a dictionary depends on should be refused")

	live, err := Introspect(ctx, conn, dbName, true)
	require.NoError(t, err)
	var oldSQL string
	for _, r := range live.Raws {
		if r.Kind == "table" && r.Name == "src" {
			oldSQL = r.SQL
		}
	}
	require.NotEmpty(t, oldSQL, "URL table should be captured as a raw table")
	newSQL := strings.Replace(oldSQL, "127.0.0.1:1/a.csv", "127.0.0.1:2/b.csv", 1)
	require.NotEqual(t, oldSQL, newSQL)

	cs := ChangeSet{Databases: []DatabaseChange{{
		Database:  dbName,
		AlterRaws: []RawChange{{Kind: "table", Name: "src", OldSQL: oldSQL, NewSQL: newSQL}},
	}}}
	gen := GenerateSQL(cs)
	require.Empty(t, gen.Unsafe)
	require.Len(t, gen.Statements, 1)
	require.True(t, strings.HasPrefix(gen.Statements[0], "CREATE OR REPLACE TABLE"), gen.Statements[0])
	require.NoError(t, conn.Exec(ctx, gen.Statements[0]), "replace failed:\n%s", gen.Statements[0])

	var got string
	row := conn.QueryRow(ctx, "SELECT create_table_query FROM system.tables WHERE database = ? AND name = 'src'", dbName)
	require.NoError(t, row.Scan(&got))
	assert.Contains(t, got, "127.0.0.1:2/b.csv")

	var dicts uint64
	row = conn.QueryRow(ctx, "SELECT count() FROM system.dictionaries WHERE database = ? AND name = 'd'", dbName)
	require.NoError(t, row.Scan(&dicts))
	assert.Equal(t, uint64(1), dicts, "the dependent dictionary must survive the replace")
}
