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

// richSchema is baseSchema with one column carrying every keepable property.
func richSchema() *Schema {
	s := baseSchema()
	s.Databases[0].Tables[0].Columns = append(s.Databases[0].Tables[0].Columns, ColumnSpec{
		Name: "name", Type: "String",
		Default: ptr("'x'"), Comment: ptr("hi"), Codec: ptr("ZSTD(3)"), TTL: ptr("ts + toIntervalDay(1)"),
	})
	return s
}

func nameColumn(t *testing.T, s *Schema) ColumnSpec {
	t.Helper()
	cols := s.Databases[0].Tables[0].Columns
	idx := findColumn(&s.Databases[0].Tables[0], "name")
	require.GreaterOrEqual(t, idx, 0)
	return cols[idx]
}

// TestApplySQL_ModifyColumnKeepsOmittedProperties: sql2hcl must model
// `MODIFY COLUMN x T` as ClickHouse does — omitted properties are kept.
func TestApplySQL_ModifyColumnKeepsOmittedProperties(t *testing.T) {
	t.Run("type only keeps everything else", func(t *testing.T) {
		s := richSchema()
		_, err := ApplySQL(s, `ALTER TABLE db.events MODIFY COLUMN name LowCardinality(String)`, "", false)
		require.NoError(t, err)
		assert.Equal(t, ColumnSpec{Name: "name", Type: "LowCardinality(String)",
			Default: ptr("'x'"), Comment: ptr("hi"), Codec: ptr("ZSTD(3)"), TTL: ptr("ts + toIntervalDay(1)")},
			nameColumn(t, s))
	})
	t.Run("specified properties replace, others kept", func(t *testing.T) {
		s := richSchema()
		_, err := ApplySQL(s, `ALTER TABLE db.events MODIFY COLUMN name String COMMENT 'new' CODEC(LZ4)`, "", false)
		require.NoError(t, err)
		c := nameColumn(t, s)
		assert.Equal(t, "new", *c.Comment)
		assert.Equal(t, "LZ4", *c.Codec)
		assert.Equal(t, "'x'", *c.Default)
		assert.Equal(t, "ts + toIntervalDay(1)", *c.TTL)
	})
	t.Run("default-kind slot is replaced as a whole", func(t *testing.T) {
		s := richSchema()
		_, err := ApplySQL(s, `ALTER TABLE db.events MODIFY COLUMN name String MATERIALIZED 'm'`, "", false)
		require.NoError(t, err)
		c := nameColumn(t, s)
		assert.Nil(t, c.Default)
		assert.Equal(t, "'m'", *c.Materialized)
	})
	t.Run("ephemeral replaces the default-kind slot", func(t *testing.T) {
		s := richSchema()
		_, err := ApplySQL(s, `ALTER TABLE db.events MODIFY COLUMN name String EPHEMERAL 'e'`, "", false)
		require.NoError(t, err)
		c := nameColumn(t, s)
		assert.Nil(t, c.Default)
		require.NotNil(t, c.Ephemeral)
		assert.Equal(t, "'e'", *c.Ephemeral)
		assert.Equal(t, "hi", *c.Comment)
	})
	t.Run("explicit type clears nullable wrapping", func(t *testing.T) {
		s := baseSchema()
		s.Databases[0].Tables[0].Columns[1].Nullable = true
		_, err := ApplySQL(s, `ALTER TABLE db.events MODIFY COLUMN ts DateTime64(3)`, "", false)
		require.NoError(t, err)
		c := s.Databases[0].Tables[0].Columns[1]
		assert.Equal(t, "DateTime64(3)", c.Type)
		assert.False(t, c.Nullable)
	})
	t.Run("type-less form is rejected, not recorded as a type", func(t *testing.T) {
		for _, q := range []string{
			`ALTER TABLE db.events MODIFY COLUMN name CODEC(LZ4)`,
			`ALTER TABLE db.events MODIFY COLUMN name EPHEMERAL`,
		} {
			s := richSchema()
			_, err := ApplySQL(s, q, "", false)
			require.Error(t, err, q)
			assert.Contains(t, err.Error(), "a column type is required")
			assert.Equal(t, "String", nameColumn(t, s).Type, "schema must be untouched")
		}
	})
}

func TestApplySQL_ModifyColumnRemoveProperty(t *testing.T) {
	for _, tc := range []struct {
		prop  string
		field func(ColumnSpec) *string
	}{
		{"DEFAULT", func(c ColumnSpec) *string { return c.Default }},
		{"COMMENT", func(c ColumnSpec) *string { return c.Comment }},
		{"CODEC", func(c ColumnSpec) *string { return c.Codec }},
		{"TTL", func(c ColumnSpec) *string { return c.TTL }},
	} {
		t.Run(tc.prop, func(t *testing.T) {
			s := richSchema()
			_, err := ApplySQL(s, `ALTER TABLE db.events MODIFY COLUMN name REMOVE `+tc.prop, "", false)
			require.NoError(t, err)
			c := nameColumn(t, s)
			assert.Nil(t, tc.field(c))
			assert.Equal(t, "String", c.Type)

			_, err = ApplySQL(s, `ALTER TABLE db.events MODIFY COLUMN name REMOVE `+tc.prop, "", false)
			require.Error(t, err, "removing an absent property errors, as in ClickHouse")
			assert.Contains(t, err.Error(), "column has no "+tc.prop)
		})
	}
	t.Run("materialized", func(t *testing.T) {
		s := baseSchema()
		s.Databases[0].Tables[0].Columns[1].Materialized = ptr("now()")
		_, err := ApplySQL(s, `ALTER TABLE db.events MODIFY COLUMN ts REMOVE MATERIALIZED`, "", false)
		require.NoError(t, err)
		assert.Nil(t, s.Databases[0].Tables[0].Columns[1].Materialized)
	})
	t.Run("settings unsupported", func(t *testing.T) {
		_, err := ApplySQL(richSchema(), `ALTER TABLE db.events MODIFY COLUMN name REMOVE SETTINGS`, "", false)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not supported")
	})
	t.Run("if exists on a missing column is a no-op", func(t *testing.T) {
		_, err := ApplySQL(richSchema(), `ALTER TABLE db.events MODIFY COLUMN IF EXISTS nope REMOVE CODEC`, "", false)
		require.NoError(t, err)
	})
}

// TestSQLGen_SQL2HCL_RoundTrip: the DDL sqlgen emits for a column change,
// replayed through sql2hcl onto the old schema, must reproduce the desired
// column — both sides share one model of MODIFY COLUMN.
func TestSQLGen_SQL2HCL_RoundTrip(t *testing.T) {
	from := richSchema()
	to := richSchema()
	tbl := &to.Databases[0].Tables[0]
	c := &tbl.Columns[findColumn(tbl, "name")]
	c.Type, c.Codec, c.TTL, c.Comment = "LowCardinality(String)", nil, nil, ptr("new")

	gen := GenerateSQL(Diff(from, to))
	require.Empty(t, gen.Unsafe)
	require.Len(t, gen.Statements, 1)

	replayed := richSchema()
	_, err := ApplySQL(replayed, gen.Statements[0], "", false)
	require.NoError(t, err, gen.Statements[0])
	assert.True(t, Diff(replayed, to).IsEmpty(), "sql2hcl replay of %q diverged", gen.Statements[0])
}
