package hcl

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBuildTableFromCreateSQL_Ephemeral: since the parser bump that taught it
// EPHEMERAL, introspection silently recorded ephemeral columns as plain ones.
// The DDL here is exactly what ClickHouse 26.8 stores in create_table_query.
func TestBuildTableFromCreateSQL_Ephemeral(t *testing.T) {
	tbl, err := buildTableFromCreateSQL("CREATE TABLE db.t (`id` UInt64, `e` String EPHEMERAL, " +
		"`f` String EPHEMERAL 'x', `g` UInt64 EPHEMERAL 1 + 2 COMMENT 'c', `h` String DEFAULT upper(f)) " +
		"ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8192")
	require.NoError(t, err)

	byName := map[string]ColumnSpec{}
	for _, c := range tbl.Columns {
		byName[c.Name] = c
	}
	assert.Nil(t, byName["id"].Ephemeral)
	if assert.NotNil(t, byName["e"].Ephemeral) {
		assert.Equal(t, "", *byName["e"].Ephemeral, "bare EPHEMERAL is the empty string")
	}
	if assert.NotNil(t, byName["f"].Ephemeral) {
		assert.Equal(t, "'x'", *byName["f"].Ephemeral)
	}
	if assert.NotNil(t, byName["g"].Ephemeral) {
		assert.Equal(t, "1 + 2", *byName["g"].Ephemeral)
		assert.Equal(t, "c", *byName["g"].Comment)
	}
	assert.Nil(t, byName["h"].Ephemeral)
	assert.Equal(t, "upper(f)", *byName["h"].Default)
}
