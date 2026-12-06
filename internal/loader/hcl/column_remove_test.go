package hcl

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSQLGen_ColumnPropertyRemoval covers #254: ClickHouse's
// `MODIFY COLUMN name T` keeps DEFAULT/COMMENT/CODEC/TTL, so a removed
// property must be dropped with an explicit `MODIFY COLUMN name REMOVE <prop>`.
func TestSQLGen_ColumnPropertyRemoval(t *testing.T) {
	alter := func(mc ColumnChange) GeneratedSQL {
		return GenerateSQL(ChangeSet{Databases: []DatabaseChange{{
			Database: "db", AlterTables: []TableDiff{{Table: "t", ModifyColumns: []ColumnChange{mc}}},
		}}})
	}
	col := func(mut func(*ColumnSpec)) ColumnSpec {
		c := ColumnSpec{Name: "name", Type: "String"}
		if mut != nil {
			mut(&c)
		}
		return c
	}

	cases := []struct {
		name     string
		old, new ColumnSpec
		want     string
	}{
		{"codec removed", col(func(c *ColumnSpec) { c.Codec = ptr("ZSTD(3)") }), col(nil),
			"ALTER TABLE db.t MODIFY COLUMN name REMOVE CODEC"},
		{"comment removed", col(func(c *ColumnSpec) { c.Comment = ptr("hi") }), col(nil),
			"ALTER TABLE db.t MODIFY COLUMN name REMOVE COMMENT"},
		{"ttl removed", col(func(c *ColumnSpec) { c.TTL = ptr("ts + toIntervalDay(1)") }), col(nil),
			"ALTER TABLE db.t MODIFY COLUMN name REMOVE TTL"},
		{"default removed", col(func(c *ColumnSpec) { c.Default = ptr("'x'") }), col(nil),
			"ALTER TABLE db.t MODIFY COLUMN name REMOVE DEFAULT"},
		{"several removed",
			col(func(c *ColumnSpec) {
				c.Codec = ptr("ZSTD(3)")
				c.Comment = ptr("hi")
				c.TTL = ptr("ts + toIntervalDay(1)")
			}),
			col(nil),
			"ALTER TABLE db.t MODIFY COLUMN name REMOVE COMMENT, MODIFY COLUMN name REMOVE CODEC, MODIFY COLUMN name REMOVE TTL"},
		{"removal plus type change",
			col(func(c *ColumnSpec) { c.Codec = ptr("ZSTD(3)") }),
			col(func(c *ColumnSpec) { c.Type = "LowCardinality(String)" }),
			"ALTER TABLE db.t MODIFY COLUMN name LowCardinality(String), MODIFY COLUMN name REMOVE CODEC"},
		{"removal plus kept property change",
			col(func(c *ColumnSpec) { c.Codec = ptr("ZSTD(3)"); c.Comment = ptr("old") }),
			col(func(c *ColumnSpec) { c.Comment = ptr("new") }),
			"ALTER TABLE db.t MODIFY COLUMN name String COMMENT 'new', MODIFY COLUMN name REMOVE CODEC"},
		{"changed codec is a plain modify",
			col(func(c *ColumnSpec) { c.Codec = ptr("ZSTD(3)") }),
			col(func(c *ColumnSpec) { c.Codec = ptr("LZ4") }),
			"ALTER TABLE db.t MODIFY COLUMN name String CODEC(LZ4)"},
		{"added codec is a plain modify", col(nil),
			col(func(c *ColumnSpec) { c.Codec = ptr("LZ4") }),
			"ALTER TABLE db.t MODIFY COLUMN name String CODEC(LZ4)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := alter(ColumnChange{Name: "name", Old: tc.old, New: tc.new})
			assert.Empty(t, out.Unsafe)
			assert.Equal(t, []string{tc.want}, out.Statements)
		})
	}

	t.Run("materialized removal stays unsafe", func(t *testing.T) {
		out := alter(ColumnChange{Name: "name",
			Old: col(func(c *ColumnSpec) { c.Materialized = ptr("'m'") }), New: col(nil)})
		require.Len(t, out.Unsafe, 1)
		assert.Empty(t, out.Statements)
	})

	t.Run("renamed column removes under its new name", func(t *testing.T) {
		out := GenerateSQL(ChangeSet{Databases: []DatabaseChange{{
			Database: "db", AlterTables: []TableDiff{{
				Table:         "t",
				RenameColumns: []RenameColumn{{Old: "old_name", New: "name"}},
				ModifyColumns: []ColumnChange{{Name: "name",
					Old: ColumnSpec{Name: "old_name", Type: "String", Codec: ptr("ZSTD(3)")},
					New: col(nil)}},
			}},
		}}})
		assert.Equal(t, []string{"ALTER TABLE db.t RENAME COLUMN old_name TO name, MODIFY COLUMN name REMOVE CODEC"}, out.Statements)
	})
}
