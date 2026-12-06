package hcl

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	rawMySQLOld = "CREATE TABLE db.t (`id` UInt64) ENGINE = MySQL('host:3306', 'src', 't', 'u', 'p')\n"
	rawMySQLNew = "CREATE TABLE db.t (`id` UInt64, `name` String) ENGINE = MySQL('host:3306', 'src', 't', 'u', 'p')\n"
)

func TestRawTableEngine(t *testing.T) {
	cases := []struct {
		name, sql, want string
	}{
		{"parsed MySQL", rawMySQLOld, "MySQL"},
		{"parsed MergeTree", "CREATE TABLE db.t (a UInt64) ENGINE = MergeTree ORDER BY a", "MergeTree"},
		{"regex fallback on unparseable DDL", "CREATE TABLE db.t (a ???) ENGINE = MongoDB('h:27017', 'd', 'c', 'u', 'p')", "MongoDB"},
		{"no engine", "CREATE VIEW db.v AS SELECT 1", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, rawTableEngine(tc.sql))
		})
	}
}

func TestCreateOrReplaceRawTableSQL(t *testing.T) {
	cases := []struct {
		name, in, want string
		ok             bool
	}{
		{"plain", "CREATE TABLE db.t (a UInt64) ENGINE = MySQL('h', 'd', 't', 'u', 'p')\n",
			"CREATE OR REPLACE TABLE db.t (a UInt64) ENGINE = MySQL('h', 'd', 't', 'u', 'p')", true},
		{"if not exists dropped", "create table if not exists db.t (a UInt64) ENGINE = URL('http://x', CSV)",
			"CREATE OR REPLACE TABLE db.t (a UInt64) ENGINE = URL('http://x', CSV)", true},
		{"already or replace", "CREATE OR REPLACE TABLE db.t (a UInt64) ENGINE = S3('http://x')",
			"CREATE OR REPLACE TABLE db.t (a UInt64) ENGINE = S3('http://x')", true},
		{"attach is not rewritten", "ATTACH TABLE db.t (a UInt64) ENGINE = MySQL('h', 'd', 't', 'u', 'p')", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := createOrReplaceRawTableSQL(tc.in)
			assert.Equal(t, tc.ok, ok)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestRawChange_ReplaceInPlace(t *testing.T) {
	mergeTree := "CREATE TABLE db.t (`id` UInt64) ENGINE = MergeTree ORDER BY id\n"
	mongo := "CREATE TABLE db.t (`id` UInt64) ENGINE = MongoDB('h:27017', 'd', 'c', 'u', 'p')\n"
	cases := []struct {
		name            string
		rc              RawChange
		replace, unsafe bool
	}{
		{"mysql to mysql", RawChange{Kind: "table", Name: "t", OldSQL: rawMySQLOld, NewSQL: rawMySQLNew}, true, false},
		{"mysql to mongodb", RawChange{Kind: "table", Name: "t", OldSQL: rawMySQLOld, NewSQL: mongo}, true, false},
		{"mysql to mergetree", RawChange{Kind: "table", Name: "t", OldSQL: rawMySQLOld, NewSQL: mergeTree}, false, true},
		{"mergetree to mysql", RawChange{Kind: "table", Name: "t", OldSQL: mergeTree, NewSQL: rawMySQLNew}, false, true},
		{"log table", RawChange{Kind: "table", Name: "t",
			OldSQL: "CREATE TABLE db.t (a UInt64) ENGINE = Log", NewSQL: "CREATE TABLE db.t (a UInt64, b UInt64) ENGINE = Log"}, false, true},
		{"non-table kind never replaces", RawChange{Kind: "dictionary", Name: "t", OldSQL: rawMySQLOld, NewSQL: rawMySQLNew}, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.replace, tc.rc.ReplaceInPlace())
			assert.Equal(t, tc.unsafe, tc.rc.IsUnsafe())
		})
	}
}

func TestGenerateSQL_Raw_ProxyTableReplacedInPlace(t *testing.T) {
	cs := ChangeSet{Databases: []DatabaseChange{{
		Database:  "db",
		AlterRaws: []RawChange{{Kind: "table", Name: "t", OldSQL: rawMySQLOld, NewSQL: rawMySQLNew}},
	}}}
	out := GenerateSQL(cs)
	assert.Empty(t, out.Unsafe)
	require.Len(t, out.Statements, 1, "a single atomic statement, no DROP")
	assert.Equal(t, "CREATE OR REPLACE TABLE "+strings.TrimPrefix(strings.TrimRight(rawMySQLNew, "\n"), "CREATE TABLE "), out.Statements[0])
	require.Len(t, out.Ops, 1)
	assert.Equal(t, OpCreate, out.Ops[0].Kind)
	assert.Equal(t, KindRaw, out.Ops[0].ObjectType)
	assert.False(t, out.Ops[0].Manual)
}

func TestGenerateSQL_Raw_ProxyTableToMergeTreeStaysUnsafe(t *testing.T) {
	cs := ChangeSet{Databases: []DatabaseChange{{
		Database: "db",
		AlterRaws: []RawChange{{Kind: "table", Name: "t", OldSQL: rawMySQLOld,
			NewSQL: "CREATE TABLE db.t (`id` UInt64) ENGINE = MergeTree ORDER BY id\n"}},
	}}}
	out := GenerateSQL(cs)
	require.Len(t, out.Unsafe, 1)
	assert.Empty(t, out.Statements)
}

func TestGenerateSQL_Raw_ProxyTableHiddenSecretRefused(t *testing.T) {
	hidden := "CREATE TABLE db.t (`id` UInt64, `x` String) ENGINE = MySQL('host:3306', 'src', 't', 'u', '" + RedactedValue + "')\n"
	cs := ChangeSet{Databases: []DatabaseChange{{
		Database:  "db",
		AlterRaws: []RawChange{{Kind: "table", Name: "t", OldSQL: rawMySQLOld, NewSQL: hidden}},
	}}}
	out := GenerateSQL(cs)
	require.Len(t, out.Unsafe, 1)
	assert.Contains(t, out.Unsafe[0].Reason, RedactedValue)
	assert.Empty(t, out.Statements)
}

func TestBuildObjectComparisons_Raw_ProxyTableNotUnsafe(t *testing.T) {
	from := &Schema{Databases: []DatabaseSpec{{Name: "db", Raws: []RawSpec{
		{Kind: "table", Name: "t", SQL: rawMySQLOld},
	}}}}
	to := &Schema{Databases: []DatabaseSpec{{Name: "db", Raws: []RawSpec{
		{Kind: "table", Name: "t", SQL: rawMySQLNew},
	}}}}
	cs := Diff(from, to)
	gen := GenerateSQL(cs)
	objs := BuildObjectComparisons(cs, gen, from, to)
	require.Len(t, objs, 1)
	assert.False(t, objs[0].Unsafe)
	assert.Equal(t, "table", objs[0].RawKind)
	require.Len(t, objs[0].Operations, 1)
	assert.Contains(t, objs[0].Operations[0].SQL, "CREATE OR REPLACE TABLE db.t")
}
