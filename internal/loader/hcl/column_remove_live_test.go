package hcl

import (
	"context"
	"fmt"
	"testing"

	"github.com/posthog/chschema/test/testhelpers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCHLive_ColumnPropertyRemoval_Converges covers #254 end to end: removing
// DEFAULT/COMMENT/CODEC/TTL from columns must apply, so a re-diff after
// executing the generated ALTER is empty (previously `MODIFY COLUMN x T` kept
// the property and the plan never converged).
func TestCHLive_ColumnPropertyRemoval_Converges(t *testing.T) {
	if !*clickhouseLive {
		t.Skip("pass -clickhouse to run against a live ClickHouse")
	}
	conn := testhelpers.RequireClickHouse(t)
	dbName := testhelpers.CreateTestDatabase(t, conn)
	ctx := context.Background()

	require.NoError(t, conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s.t (
		ts DateTime,
		a String CODEC(ZSTD(3)),
		b String DEFAULT 'x',
		c String COMMENT 'hi',
		d String TTL ts + INTERVAL 1 DAY,
		e String DEFAULT 'y' COMMENT 'all' CODEC(ZSTD(1)) TTL ts + INTERVAL 2 DAY,
		f String CODEC(ZSTD(3))
	) ENGINE = MergeTree ORDER BY ts`, dbName)))

	introspect := func() *Schema {
		db, err := Introspect(ctx, conn, dbName, false)
		require.NoError(t, err)
		return &Schema{Databases: []DatabaseSpec{*db}}
	}
	live := introspect()

	desired := introspect()
	cols := desired.Databases[0].Tables[0].Columns
	for i := range cols {
		switch cols[i].Name {
		case "a", "b", "c", "d", "e":
			cols[i].Default, cols[i].Comment, cols[i].Codec, cols[i].TTL = nil, nil, nil, nil
		case "f": // removal combined with a type change
			cols[i].Codec = nil
			cols[i].Type = "LowCardinality(String)"
		}
	}

	gen := GenerateSQL(Diff(live, desired))
	require.Empty(t, gen.Unsafe)
	require.NotEmpty(t, gen.Statements)
	for _, stmt := range gen.Statements {
		require.NoError(t, conn.Exec(ctx, stmt), "generated SQL failed:\n%s", stmt)
	}

	after := Diff(introspect(), desired)
	assert.True(t, after.IsEmpty(), "plan did not converge; remaining SQL: %v", GenerateSQL(after).Statements)
}
