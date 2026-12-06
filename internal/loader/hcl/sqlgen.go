package hcl

import (
	"fmt"
	"regexp"
	"sort"
	"strings"

	chparser "github.com/orian/clickhouse-sql-parser/parser"
)

// GeneratedSQL holds the result of GenerateSQL: the DDL statements for the
// migration, plus a list of unsafe changes (engine, order_by, partition_by,
// sample_by) that ClickHouse cannot apply in place and require manual table
// recreation.
//
// Ops is a structured, parallel view of Statements: Ops[i] describes
// Statements[i] (same order, same length), carrying the operation kind and the
// target object's identity so consumers don't have to re-parse the SQL text or
// re-derive the dependency order.
//
// A statement whose Ops[i].Manual is true (e.g. MATERIALIZE INDEX) is generated
// for the operator, never for automatic execution: anything that executes
// Statements must skip it, and text rendering comments it out.
type GeneratedSQL struct {
	Statements []string
	Ops        []Operation
	Unsafe     []UnsafeChange
}

// Operation kinds.
const (
	OpCreate = "CREATE"
	OpAlter  = "ALTER"
	OpDrop   = "DROP"
	OpRename = "RENAME"
)

// KindNamedCollection is the object_type for named collections; the other
// object_type values reuse the Kind* constants in render.go (table,
// materialized_view, view, dictionary, raw).
const KindNamedCollection = "named_collection"

// Operation is the typed description of one generated DDL statement.
type Operation struct {
	Kind       string // OpCreate | OpAlter | OpDrop | OpRename
	ObjectType string // table | materialized_view | view | dictionary | named_collection | raw
	Database   string // empty for named collections (cluster-scoped)
	Object     string
	SQL        string // the statement, without a trailing ';'
	Manual     bool   // operator-run only (heavy mutation, e.g. MATERIALIZE INDEX); never execute automatically
}

// UnsafeChange describes a diff entry that can't be expressed as an ALTER.
// Database and Table identify the target; Reason is a human-readable
// explanation of what would need to change.
type UnsafeChange struct {
	Database string
	Table    string
	Reason   string
}

// GenerateSQL turns a ChangeSet into ClickHouse DDL. Statements are ordered:
// CREATE TABLE, CREATE MATERIALIZED VIEW, ALTER TABLE, ALTER ... MODIFY QUERY,
// DROP VIEW, DROP TABLE — so materialized views are created after their
// destination table and dropped before it. Within the CREATE TABLE phase,
// tables are ordered by dependency so a Distributed table comes after the
// local table it forwards to; the DROP TABLE phase uses the reverse order.
// Unsafe or explicitly operator-reviewed changes (engine swap, existing-column
// reorder, ORDER BY change, materialized view recreation, etc.) are collected
// into Unsafe; the generator does not synthesize a recreate-and-swap procedure.
func GenerateSQL(cs ChangeSet) GeneratedSQL {
	var out GeneratedSQL
	// emit records one statement and its structured Operation in lockstep, so
	// Ops[i] always describes Statements[i].
	//
	// A statement carrying the RedactedValue marker is dropped, not emitted:
	// hclexp does not know that secret, and writing the literal "[HIDDEN]" to a
	// cluster would overwrite the real credential with a placeholder. The
	// dictionary paths already refuse this upstream (redactedSecretBlock), with
	// a reason that names the field; this is the last line of defence for every
	// object kind — notably named collections, whose per-param handling still
	// lets the marker reach an ADD or a one-sided SET (#141).
	emit := func(kind, objType, db, object, sql string) {
		if strings.Contains(sql, RedactedValue) {
			out.Unsafe = append(out.Unsafe, UnsafeChange{
				Database: db, Table: object,
				Reason: "statement contains the " + RedactedValue + " redaction placeholder; refusing to write it to a cluster",
			})
			return
		}
		out.Statements = append(out.Statements, sql)
		out.Ops = append(out.Ops, Operation{Kind: kind, ObjectType: objType, Database: db, Object: object, SQL: sql})
	}
	// emitManual records an operator-run statement: kept in the same ordered
	// stream, but flagged so executors skip it and text output comments it out.
	emitManual := func(kind, objType, db, object, sql string) {
		out.Statements = append(out.Statements, sql)
		out.Ops = append(out.Ops, Operation{Kind: kind, ObjectType: objType, Database: db, Object: object, SQL: sql, Manual: true})
	}

	// 1. Named-collection recreates (DROP+CREATE adjacent, at the FRONT
	// before any other create — dependent tables can rely on the new NC).
	for _, ncc := range cs.NamedCollections {
		if ncc.Recreate && ncc.Add != nil {
			if reason := redactedNCBlock(*ncc.Add); reason != "" {
				// Block the whole pair: dropping without being able to
				// recreate would destroy the collection.
				out.Unsafe = append(out.Unsafe, UnsafeChange{Database: "", Table: ncc.Name, Reason: reason})
			} else {
				emit(OpDrop, KindNamedCollection, "", ncc.Name, dropNamedCollectionSQL(ncc.Name))
				emit(OpCreate, KindNamedCollection, "", ncc.Name, createNamedCollectionSQL(*ncc.Add))
			}
		}
		if ncc.Error != "" {
			out.Unsafe = append(out.Unsafe, UnsafeChange{
				Database: "",
				Table:    ncc.Name,
				Reason:   "named collection: " + ncc.Error,
			})
		}
	}

	// 2. Fresh NC adds.
	for _, ncc := range cs.NamedCollections {
		if ncc.Add != nil && !ncc.Recreate {
			if reason := redactedNCBlock(*ncc.Add); reason != "" {
				out.Unsafe = append(out.Unsafe, UnsafeChange{Database: "", Table: ncc.Name, Reason: reason})
				continue
			}
			emit(OpCreate, KindNamedCollection, "", ncc.Name, createNamedCollectionSQL(*ncc.Add))
		}
	}

	// Tables, materialized views, views, and dictionaries are emitted in one
	// dependency-respecting order so a referenced object is always created
	// before the object that references it (Distributed→remote, MV→source/
	// to_table, view→source view, Buffer→destination, dictionary→source table,
	// etc.). Objects without a dependency relationship keep their historical
	// relative order.
	// An added dictionary whose source secret is unknown cannot be created: the
	// CREATE would silently install it without the credential. orderedCreates
	// has no channel to record an UnsafeChange, so the guard runs here and the
	// blocked op is skipped below; dependency ordering is unaffected.
	blocked := map[ObjectRef]bool{}
	for _, dc := range cs.Databases {
		for _, d := range dictionariesByName(dc.AddDictionaries) {
			if reason := redactedSecretBlock(d); reason != "" {
				out.Unsafe = append(out.Unsafe, UnsafeChange{Database: dc.Database, Table: d.Name, Reason: reason})
				blocked[ObjectRef{Database: dc.Database, Name: d.Name}] = true
			}
		}
	}
	for _, op := range orderedCreates(cs) {
		if op.ObjectType == KindDictionary && blocked[ObjectRef{Database: op.Database, Name: op.Object}] {
			continue
		}
		emit(op.Kind, op.ObjectType, op.Database, op.Object, op.SQL)
	}
	// Raw adds last among creates: a raw object (typically a leaf dictionary
	// or view) may reference tables created above. Its dependencies cannot be
	// analysed, so no finer ordering is attempted.
	for _, dc := range cs.Databases {
		for _, r := range dc.AddRaws {
			emit(OpCreate, KindRaw, dc.Database, r.Name, createRawSQL(r))
		}
	}
	for _, dc := range cs.Databases {
		for _, td := range dc.AlterTables {
			if td.IsUnsafe() {
				out.Unsafe = append(out.Unsafe, unsafeReasons(dc.Database, td)...)
			}
			if stmt := alterTableSQL(dc.Database, td); stmt != "" {
				emit(OpAlter, KindTable, dc.Database, td.Table, stmt)
			}
			// A newly added skip index only covers parts written after the
			// ALTER; MATERIALIZE INDEX rebuilds it for existing parts. That
			// mutation is heavy and unpredictable, so it is emitted as a
			// manual statement for the operator, never executed automatically.
			for _, idx := range td.AddIndexes {
				emitManual(OpAlter, KindTable, dc.Database, td.Table, materializeIndexSQL(dc.Database, td.Table, idx.Name))
			}
			// Same policy for projections: ADD PROJECTION covers only parts
			// written afterwards; the MATERIALIZE rebuild is operator-run.
			for _, p := range td.AddProjections {
				emitManual(OpAlter, KindTable, dc.Database, td.Table, materializeProjectionSQL(dc.Database, td.Table, p.Name))
			}
		}
	}
	for _, dc := range cs.Databases {
		for _, mvd := range dc.AlterMaterializedViews {
			if mvd.Recreate {
				reason := "materialized view to_table or incompatible column list change requires recreating the view"
				if mvd.ToTableChange == nil && mvd.ColumnOrderChange != nil {
					reason = "materialized view column order changed; recreating the view is required"
				}
				out.Unsafe = append(out.Unsafe, UnsafeChange{
					Database: dc.Database, Table: mvd.Name,
					Reason: reason,
				})
				continue
			}
			if mvd.QueryChange != nil && mvd.QueryChange.New != nil {
				emit(OpAlter, KindMaterializedView, dc.Database, mvd.Name, modifyQuerySQL(dc.Database, mvd.Name, *mvd.QueryChange.New))
			}
		}
	}
	for _, dc := range cs.Databases {
		for _, vd := range dc.AlterViews {
			if vd.Recreate {
				out.Unsafe = append(out.Unsafe, UnsafeChange{
					Database: dc.Database, Table: vd.Name,
					Reason: "view column_aliases / sql_security / definer / cluster change requires recreating the view",
				})
				continue
			}
			if vd.QueryChange != nil && vd.QueryChange.New != nil {
				emit(OpAlter, KindView, dc.Database, vd.Name, modifyQuerySQL(dc.Database, vd.Name, *vd.QueryChange.New))
			}
			if vd.Comment != nil && vd.Comment.New != nil {
				emit(OpAlter, KindView, dc.Database, vd.Name, modifyCommentSQL(dc.Database, vd.Name, *vd.Comment.New))
			}
		}
	}
	// A dictionary holds no persistent data — it reloads from its source — so
	// there is nothing to lose by replacing it, and CREATE OR REPLACE is atomic
	// (no drop window for concurrent readers). The op kind is OpCreate because
	// that is the verb of the statement; "altered vs added" lives on
	// ObjectComparison.Status, not here.
	for _, dc := range cs.Databases {
		for _, dd := range dc.AlterDictionaries {
			// A skipped-secret-only diff is non-empty (so the object is
			// reported) but has nothing to reconcile.
			if len(dd.Changed) == 0 {
				continue
			}
			if reason := redactedSecretRewriteBlock(dd.Old, dd.New); reason != "" {
				out.Unsafe = append(out.Unsafe, UnsafeChange{Database: dc.Database, Table: dd.Name, Reason: reason})
				continue
			}
			emit(OpCreate, KindDictionary, dc.Database, dd.Name, createDictionarySQL(dc.Database, dd.New))
		}
	}
	// Raw recreates: a raw object is opaque, so the only reconciliation is
	// DROP + CREATE. For a table this destroys on-disk data, so it is flagged
	// unsafe and the destructive DDL is NOT auto-emitted (manual review). For
	// a view/dictionary/materialized_view the recreate is lossless and emitted
	// as adjacent DROP + CREATE statements.
	for _, dc := range cs.Databases {
		for _, rc := range dc.AlterRaws {
			if rc.IsUnsafe() {
				out.Unsafe = append(out.Unsafe, UnsafeChange{
					Database: dc.Database, Table: rc.Name,
					Reason: "raw table change requires DROP + CREATE, which destroys the table's data",
				})
				continue
			}
			emit(OpDrop, KindRaw, dc.Database, rc.Name, dropRawSQL(rc.Kind, dc.Database, rc.Name))
			emit(OpCreate, KindRaw, dc.Database, rc.Name, createRawSQL(RawSpec{Kind: rc.Kind, Name: rc.Name, SQL: rc.NewSQL}))
		}
	}

	// 8. ALTER NAMED COLLECTION (SET then DELETE, only for non-recreate diffs).
	for _, ncc := range cs.NamedCollections {
		if ncc.Recreate || ncc.Add != nil || ncc.Drop {
			continue
		}
		if stmt := alterNamedCollectionSetSQL(ncc.Name, ncc.SetParams); stmt != "" {
			emit(OpAlter, KindNamedCollection, "", ncc.Name, stmt)
		}
		if stmt := alterNamedCollectionDeleteSQL(ncc.Name, ncc.DeleteParams); stmt != "" {
			emit(OpAlter, KindNamedCollection, "", ncc.Name, stmt)
		}
	}

	for _, dc := range cs.Databases {
		for _, name := range dc.DropMaterializedViews {
			emit(OpDrop, KindMaterializedView, dc.Database, name, dropViewSQL(dc.Database, name))
		}
	}
	for _, dc := range cs.Databases {
		names := append([]string(nil), dc.DropViews...)
		sort.Strings(names)
		for _, name := range names {
			emit(OpDrop, KindView, dc.Database, name, dropViewSQL(dc.Database, name))
		}
	}
	for _, dc := range cs.Databases {
		names := append([]string(nil), dc.DropDictionaries...)
		sort.Strings(names)
		for _, name := range names {
			emit(OpDrop, KindDictionary, dc.Database, name, dropDictionarySQL(dc.Database, name))
		}
	}
	// Raw drops before table drops: a raw object may read from a table (e.g. a
	// raw materialized view), so it must be removed first.
	for _, dc := range cs.Databases {
		for _, r := range dc.DropRaws {
			emit(OpDrop, KindRaw, dc.Database, r.Name, dropRawSQL(r.Kind, dc.Database, r.Name))
		}
	}
	for _, dt := range orderTablesByDependency(gatherTables(cs, dropTablesOf), true) {
		emit(OpDrop, KindTable, dt.Database, dt.Table.Name, dropTableSQL(dt.Database, dt.Table.Name))
	}

	// 12. NC pure drops (not recreate). After tables — anything referencing them is gone.
	for _, ncc := range cs.NamedCollections {
		if ncc.Drop && !ncc.Recreate {
			emit(OpDrop, KindNamedCollection, "", ncc.Name, dropNamedCollectionSQL(ncc.Name))
		}
	}
	return out
}

// dbTable pairs a table with its database, so a flat slice can carry tables
// drawn from every database in a ChangeSet.
type dbTable struct {
	Database string
	Table    TableSpec
}

func dropTablesOf(dc DatabaseChange) []TableSpec { return dc.DropTables }

// createNode is one object to be created, carrying its dependency identity, its
// object type, and the DDL that creates it.
type createNode struct {
	ref        ObjectRef
	objectType string
	sql        string
}

// orderedCreates returns the CREATE statements for every added table,
// materialized view, view, and dictionary in a single dependency-respecting
// order: an object is emitted only after every object it references that is also
// being created in this change set. Objects without a dependency relationship
// keep their historical relative order (tables, then materialized views, then
// views, then dictionaries by name). Raw objects are handled by the caller.
func orderedCreates(cs ChangeSet) []Operation {
	var nodes []createNode
	add := func(objType, db, name, sql string) {
		nodes = append(nodes, createNode{ref: ObjectRef{Database: db, Name: name}, objectType: objType, sql: sql})
	}
	for _, dc := range cs.Databases {
		for _, t := range dc.AddTables {
			add(KindTable, dc.Database, t.Name, createTableSQL(dc.Database, t))
		}
	}
	for _, dc := range cs.Databases {
		for _, mv := range dc.AddMaterializedViews {
			add(KindMaterializedView, dc.Database, mv.Name, createMaterializedViewSQL(dc.Database, mv))
		}
	}
	for _, dc := range cs.Databases {
		for _, v := range dc.AddViews {
			add(KindView, dc.Database, v.Name, createViewSQL(dc.Database, v))
		}
	}
	for _, dc := range cs.Databases {
		for _, d := range dictionariesByName(dc.AddDictionaries) {
			add(KindDictionary, dc.Database, d.Name, createDictionarySQL(dc.Database, d))
		}
	}

	order := topoSortNodes(nodes, createDependencyEdges(cs))
	out := make([]Operation, 0, len(order))
	for _, n := range order {
		out = append(out, Operation{
			Kind:       OpCreate,
			ObjectType: n.objectType,
			Database:   n.ref.Database,
			Object:     n.ref.Name,
			SQL:        n.sql,
		})
	}
	return out
}

// createDependencyEdges returns {from, to} edges among the added objects: from
// references to (so to must be created first). It reuses CollectDependencies for
// tables/materialized views/views and derives dictionary→source edges from the
// typed dictionary spec, which CollectDependencies does not cover.
func createDependencyEdges(cs ChangeSet) [][2]ObjectRef {
	var edges [][2]ObjectRef
	if deps, err := CollectDependencies(addedSchema(cs)); err == nil {
		for _, d := range deps {
			edges = append(edges, [2]ObjectRef{d.From, d.To})
		}
	}
	for _, dc := range cs.Databases {
		for _, d := range dc.AddDictionaries {
			from := ObjectRef{Database: dc.Database, Name: d.Name}
			for _, to := range dictionarySourceRefs(dc.Database, d) {
				edges = append(edges, [2]ObjectRef{from, to})
			}
		}
	}
	return edges
}

// addedSchema projects the change set's added objects into a []DatabaseSpec so
// the shared dependency collector can analyse them.
func addedSchema(cs ChangeSet) []DatabaseSpec {
	dbs := make([]DatabaseSpec, 0, len(cs.Databases))
	for _, dc := range cs.Databases {
		dbs = append(dbs, DatabaseSpec{
			Name:              dc.Database,
			Tables:            dc.AddTables,
			MaterializedViews: dc.AddMaterializedViews,
			Views:             dc.AddViews,
			Dictionaries:      dc.AddDictionaries,
		})
	}
	return dbs
}

// dictionarySourceRefs returns the table(s) a dictionary reads from via a
// ClickHouse source (TABLE or QUERY). Other source kinds (HTTP, file, ...) have
// no in-schema dependency. An unqualified name defaults to the dictionary's
// database.
func dictionarySourceRefs(db string, d DictionarySpec) []ObjectRef {
	if d.Source == nil {
		return nil
	}
	ch, ok := d.Source.Decoded.(SourceClickHouse)
	if !ok {
		return nil
	}
	if ch.Table != nil && *ch.Table != "" {
		ref := ObjectRef{Database: db, Name: *ch.Table}
		if ch.DB != nil && *ch.DB != "" {
			ref.Database = *ch.DB
		}
		return []ObjectRef{ref}
	}
	if ch.Query != nil && *ch.Query != "" {
		refs, err := extractSourceTables(*ch.Query)
		if err != nil {
			return nil
		}
		for i := range refs {
			if refs[i].Database == "" {
				refs[i].Database = db
			}
		}
		return refs
	}
	return nil
}

// topoSortNodes returns nodes in dependency order: for every edge {from, to}
// where both endpoints are nodes, to is emitted before from. Independent nodes
// keep their input order; a dependency cycle is broken by emitting the remaining
// nodes in input order. Mirrors orderTablesByDependency's Kahn's algorithm,
// generalised across object kinds.
func topoSortNodes(nodes []createNode, edges [][2]ObjectRef) []createNode {
	if len(nodes) < 2 {
		return nodes
	}
	index := make(map[ObjectRef]int, len(nodes))
	for i, n := range nodes {
		index[n.ref] = i
	}
	indegree := make([]int, len(nodes))
	dependents := make([][]int, len(nodes))
	seen := make(map[[2]int]bool)
	for _, e := range edges {
		from, okF := index[e[0]]
		to, okT := index[e[1]]
		if !okF || !okT || from == to || seen[[2]int{from, to}] {
			continue
		}
		seen[[2]int{from, to}] = true
		indegree[from]++
		dependents[to] = append(dependents[to], from)
	}

	done := make([]bool, len(nodes))
	order := make([]createNode, 0, len(nodes))
	for len(order) < len(nodes) {
		progressed := false
		for i := range nodes {
			if done[i] || indegree[i] != 0 {
				continue
			}
			order = append(order, nodes[i])
			done[i] = true
			progressed = true
			for _, d := range dependents[i] {
				indegree[d]--
			}
		}
		if !progressed { // dependency cycle: emit the rest in input order
			for i := range nodes {
				if !done[i] {
					order = append(order, nodes[i])
					done[i] = true
				}
			}
		}
	}
	return order
}

// gatherTables flattens one table collection (adds or drops) across every
// database in the ChangeSet into a single ordered slice.
func gatherTables(cs ChangeSet, pick func(DatabaseChange) []TableSpec) []dbTable {
	var out []dbTable
	for _, dc := range cs.Databases {
		for _, t := range pick(dc) {
			out = append(out, dbTable{Database: dc.Database, Table: t})
		}
	}
	return out
}

// orderTablesByDependency orders tables so a Distributed table comes after the
// local table it forwards to, when that table is part of the same set.
// Dependencies on tables outside the set impose no constraint. When reverse is
// true the order is flipped, so dependents come before their dependencies —
// used for DROP statements. Tables in a dependency cycle keep their input
// order. The sort is otherwise stable.
func orderTablesByDependency(tables []dbTable, reverse bool) []dbTable {
	index := make(map[ObjectRef]int, len(tables))
	for i, dt := range tables {
		index[ObjectRef{Database: dt.Database, Name: dt.Table.Name}] = i
	}

	indegree := make([]int, len(tables))     // count of unresolved dependencies
	dependents := make([][]int, len(tables)) // dependents[j] = tables that depend on j
	for i, dt := range tables {
		if dt.Table.Engine == nil {
			continue
		}
		dist, ok := dt.Table.Engine.Decoded.(EngineDistributed)
		if !ok {
			continue
		}
		remote := ObjectRef{Database: dist.RemoteDatabase, Name: dist.RemoteTable}
		if j, ok := index[remote]; ok && j != i {
			indegree[i]++
			dependents[j] = append(dependents[j], i)
		}
	}

	// Kahn's algorithm; ready nodes are emitted in input order for stability.
	done := make([]bool, len(tables))
	order := make([]int, 0, len(tables))
	for len(order) < len(tables) {
		progressed := false
		for i := range tables {
			if done[i] || indegree[i] != 0 {
				continue
			}
			order = append(order, i)
			done[i] = true
			progressed = true
			for _, d := range dependents[i] {
				indegree[d]--
			}
		}
		if !progressed { // dependency cycle: emit the rest in input order
			for i := range tables {
				if !done[i] {
					order = append(order, i)
					done[i] = true
				}
			}
		}
	}

	out := make([]dbTable, len(tables))
	for pos, i := range order {
		if reverse {
			out[len(out)-1-pos] = tables[i]
		} else {
			out[pos] = tables[i]
		}
	}
	return out
}

// createMaterializedViewSQL renders a CREATE MATERIALIZED VIEW in its
// `TO <table>` form. The column list, when present, is emitted between the
// destination table and AS — matching ClickHouse's accepted syntax.
func createMaterializedViewSQL(database string, mv MaterializedViewSpec) string {
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE MATERIALIZED VIEW %s.%s", database, mv.Name)
	if mv.Cluster != nil {
		fmt.Fprintf(&b, " ON CLUSTER %s", *mv.Cluster)
	}
	fmt.Fprintf(&b, " TO %s", mv.ToTable)
	if len(mv.Columns) > 0 {
		parts := make([]string, len(mv.Columns))
		for i, c := range mv.Columns {
			parts[i] = columnDefSQL(c)
		}
		fmt.Fprintf(&b, " (%s)", strings.Join(parts, ", "))
	}
	fmt.Fprintf(&b, " AS %s", mv.Query)
	// COMMENT comes last, after AS SELECT, per the CREATE MATERIALIZED VIEW grammar.
	if mv.Comment != nil {
		fmt.Fprintf(&b, " COMMENT %s", quoteString(*mv.Comment))
	}
	return b.String()
}

// modifyQuerySQL renders an in-place query update for a materialized view
// or plain view (the syntax is identical: ALTER TABLE ... MODIFY QUERY).
func modifyQuerySQL(database, name, query string) string {
	return fmt.Sprintf("ALTER TABLE %s.%s MODIFY QUERY %s", database, name, query)
}

// modifyCommentSQL renders an in-place comment update via ALTER TABLE.
// ClickHouse accepts this form on plain views.
func modifyCommentSQL(database, name, comment string) string {
	return fmt.Sprintf("ALTER TABLE %s.%s MODIFY COMMENT %s", database, name, quoteString(comment))
}

func dropViewSQL(database, name string) string {
	return fmt.Sprintf("DROP VIEW %s.%s", database, name)
}

// createViewSQL renders the full CREATE VIEW statement for a ViewSpec.
// Field order follows the ClickHouse grammar:
//
//	CREATE VIEW [ON CLUSTER c] db.name [(aliases)] [DEFINER = u]
//	  [SQL SECURITY ...] AS <query> [COMMENT '...']
//
// viewQueryProjectsStar reports whether the view's top-level output projection
// (the outer SELECT and any UNION/EXCEPT branch) includes a star (`*` or a
// qualified `x.*`). It deliberately does not descend into FROM subqueries or
// expression subqueries — stars there do not determine the view's own output
// columns. When the query can't be parsed it returns false, leaving alias
// emission unchanged.
func viewQueryProjectsStar(query string) bool {
	stmts, err := safeParseStmts(query)
	if err != nil || len(stmts) == 0 {
		return false
	}
	head, ok := stmts[0].(*chparser.SelectQuery)
	if !ok {
		// Fall back to the outermost SelectQuery the walker reports first.
		for _, n := range chparser.FindAll(stmts[0], isSelectQuery) {
			head = n.(*chparser.SelectQuery)
			break
		}
	}
	for sq := head; sq != nil; sq = nextUnionBranch(sq) {
		for _, item := range sq.SelectItems {
			if item == nil || item.Expr == nil {
				continue
			}
			expr := strings.TrimSpace(formatNode(item.Expr))
			if expr == "*" || strings.HasSuffix(expr, ".*") {
				return true
			}
		}
	}
	return false
}

// nextUnionBranch returns the next branch in a UNION ALL / UNION DISTINCT /
// EXCEPT chain, or nil at the end.
func nextUnionBranch(sq *chparser.SelectQuery) *chparser.SelectQuery {
	switch {
	case sq.UnionAll != nil:
		return sq.UnionAll
	case sq.UnionDistinct != nil:
		return sq.UnionDistinct
	case sq.Except != nil:
		return sq.Except
	}
	return nil
}

func createViewSQL(database string, v ViewSpec) string {
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE VIEW %s.%s", database, v.Name)
	if v.Cluster != nil {
		fmt.Fprintf(&b, " ON CLUSTER %s", *v.Cluster)
	}
	// A view whose output projection includes a star can't carry an explicit
	// column-alias list — ClickHouse rejects `CREATE VIEW v (a, b) AS SELECT *`
	// because the column count isn't statically known. The list captured at
	// introspection is ClickHouse-inferred, so omit it and let ClickHouse
	// re-infer the columns (issue #41).
	if len(v.ColumnAliases) > 0 && !viewQueryProjectsStar(v.Query) {
		fmt.Fprintf(&b, " (%s)", strings.Join(v.ColumnAliases, ", "))
	}
	if v.Definer != nil {
		fmt.Fprintf(&b, " DEFINER = %s", *v.Definer)
	}
	if v.SQLSecurity != nil {
		fmt.Fprintf(&b, " SQL SECURITY %s", strings.ToUpper(*v.SQLSecurity))
	}
	fmt.Fprintf(&b, " AS %s", v.Query)
	if v.Comment != nil {
		fmt.Fprintf(&b, " COMMENT %s", quoteString(*v.Comment))
	}
	return b.String()
}

func createTableSQL(database string, t TableSpec) string {
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE %s.%s", database, t.Name)
	if t.Cluster != nil {
		fmt.Fprintf(&b, " ON CLUSTER %s", *t.Cluster)
	}

	var parts []string
	for _, c := range t.Columns {
		parts = append(parts, "  "+columnDefSQL(c))
	}
	for _, con := range t.Constraints {
		parts = append(parts, "  "+constraintClause(con))
	}
	for _, idx := range t.Indexes {
		parts = append(parts, fmt.Sprintf("  INDEX %s", indexClause(idx)))
	}
	for _, p := range t.Projections {
		parts = append(parts, fmt.Sprintf("  PROJECTION %s", projectionClause(p)))
	}

	engine := engineOf(t)
	_, isTimeSeries := engine.(EngineTimeSeries)
	// A bare TimeSeries table asks ClickHouse to synthesize its standard
	// columns. Unlike ordinary tables, it rejects an explicit empty `()`.
	if len(parts) > 0 || !isTimeSeries {
		b.WriteString(" (\n")
		b.WriteString(strings.Join(parts, ",\n"))
		b.WriteString("\n)")
	}

	clause, extraSettings := engineSQL(engine)
	fmt.Fprintf(&b, " ENGINE = %s", clause)

	settings := mergeSettings(t.Settings, extraSettings)

	// TimeSeries: emit the SETTINGS and then the SAMPLES/TAGS/METRICS/RECENT
	// SAMPLES tail clauses between the ENGINE clause and the storage clauses
	// (which are mostly inapplicable to TimeSeries anyway — the outer table
	// has no ORDER BY etc.). SETTINGS must precede the targets, as in SHOW
	// CREATE: a SETTINGS clause after them is query-level, and ClickHouse
	// rejects engine settings such as recent_samples_ttl_seconds there.
	if ts, ok := engine.(EngineTimeSeries); ok {
		if len(settings) > 0 {
			fmt.Fprintf(&b, " SETTINGS %s", formatSettingsList(settings))
			settings = nil
		}
		b.WriteString(timeSeriesTailSQL(ts))
	}

	if len(t.PrimaryKey) > 0 {
		fmt.Fprintf(&b, " PRIMARY KEY %s", keyExprSQL(t.PrimaryKey))
	}
	if len(t.OrderBy) > 0 {
		fmt.Fprintf(&b, " ORDER BY %s", keyExprSQL(t.OrderBy))
	}
	if t.PartitionBy != nil {
		fmt.Fprintf(&b, " PARTITION BY %s", *t.PartitionBy)
	}
	if t.SampleBy != nil {
		fmt.Fprintf(&b, " SAMPLE BY %s", *t.SampleBy)
	}
	if t.TTL != nil {
		fmt.Fprintf(&b, " TTL %s", *t.TTL)
	}

	if len(settings) > 0 {
		fmt.Fprintf(&b, " SETTINGS %s", formatSettingsList(settings))
	}

	// COMMENT must come after all storage clauses (per docs).
	if t.Comment != nil {
		fmt.Fprintf(&b, " COMMENT %s", quoteString(*t.Comment))
	}
	return b.String()
}

func constraintClause(c ConstraintSpec) string {
	if c.Check != nil {
		return fmt.Sprintf("CONSTRAINT %s CHECK %s", c.Name, *c.Check)
	}
	if c.Assume != nil {
		return fmt.Sprintf("CONSTRAINT %s ASSUME %s", c.Name, *c.Assume)
	}
	return fmt.Sprintf("CONSTRAINT %s", c.Name) // shouldn't happen post-validation
}

func dropTableSQL(database, table string) string {
	return fmt.Sprintf("DROP TABLE %s.%s", database, table)
}

// createRawSQL emits a raw object's stored CREATE DDL verbatim, trimming the
// canonical trailing newline so it matches the formatting of other generated
// statements.
func createRawSQL(r RawSpec) string {
	return strings.TrimRight(r.SQL, "\n")
}

// dropRawSQL renders the DROP for a raw object, choosing the statement form
// from its kind. Dictionaries need DROP DICTIONARY and plain views DROP VIEW;
// tables and (TO-form) materialized views are dropped with DROP TABLE.
func dropRawSQL(kind, database, name string) string {
	form := "TABLE"
	switch kind {
	case "dictionary":
		form = "DICTIONARY"
	case "view":
		form = "VIEW"
	}
	return fmt.Sprintf("DROP %s IF EXISTS %s.%s", form, database, name)
}

// projectionClause renders the keyword-less body of one projection (the
// caller prefixes PROJECTION / ADD PROJECTION, matching indexClause). The
// query embeds verbatim (canonical form); settings render as the newer
// WITH SETTINGS clause, keys sorted for determinism.
func projectionClause(p ProjectionSpec) string {
	s := fmt.Sprintf("%s (%s)", p.Name, p.Query)
	if len(p.Settings) > 0 {
		keys := make([]string, 0, len(p.Settings))
		for k := range p.Settings {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		pairs := make([]string, 0, len(keys))
		for _, k := range keys {
			pairs = append(pairs, fmt.Sprintf("%s = %s", k, p.Settings[k]))
		}
		s += fmt.Sprintf(" WITH SETTINGS (%s)", strings.Join(pairs, ", "))
	}
	return s
}

// materializeProjectionSQL renders the MATERIALIZE PROJECTION statement that
// rebuilds a newly added projection for existing parts. Always emitted as a
// manual (operator-run) operation, like MATERIALIZE INDEX.
func materializeProjectionSQL(database, table, projection string) string {
	return fmt.Sprintf("ALTER TABLE %s.%s MATERIALIZE PROJECTION %s", database, table, projection)
}

// materializeIndexSQL renders the MATERIALIZE INDEX statement that rebuilds a
// newly added skip index for existing parts. Always emitted as a manual
// (operator-run) operation.
func materializeIndexSQL(database, table, index string) string {
	return fmt.Sprintf("ALTER TABLE %s.%s MATERIALIZE INDEX %s", database, table, index)
}

func alterTableSQL(database string, td TableDiff) string {
	var ops []string
	for _, r := range td.RenameColumns {
		ops = append(ops, fmt.Sprintf("RENAME COLUMN %s TO %s", r.Old, r.New))
	}
	for _, c := range td.AddColumns {
		op := "ADD COLUMN " + columnDefSQL(c)
		switch {
		case c.First:
			op += " FIRST"
		case c.After != nil:
			op += " AFTER " + *c.After
		}
		ops = append(ops, op)
	}
	for _, n := range td.DropColumns {
		ops = append(ops, fmt.Sprintf("DROP COLUMN %s", n))
	}
	for _, c := range td.ModifyColumns {
		// A storage-class switch (to/from ALIAS/MATERIALIZED/EPHEMERAL) is
		// data-affecting and not auto-emitted; it surfaces via unsafeReasons.
		if c.IsUnsafe() {
			continue
		}
		ops = append(ops, columnModifyOps(c)...)
	}
	for _, n := range td.DropIndexes {
		ops = append(ops, fmt.Sprintf("DROP INDEX %s", n))
	}
	for _, idx := range td.AddIndexes {
		ops = append(ops, fmt.Sprintf("ADD INDEX %s", indexClause(idx)))
	}
	for _, n := range td.DropProjections {
		ops = append(ops, fmt.Sprintf("DROP PROJECTION %s", n))
	}
	for _, p := range td.AddProjections {
		ops = append(ops, fmt.Sprintf("ADD PROJECTION %s", projectionClause(p)))
	}
	for _, k := range sortedKeys(td.SettingsAdded) {
		ops = append(ops, fmt.Sprintf("MODIFY SETTING %s = %s", k, formatSettingValue(td.SettingsAdded[k])))
	}
	for _, c := range td.SettingsChanged {
		ops = append(ops, fmt.Sprintf("MODIFY SETTING %s = %s", c.Key, formatSettingValue(c.NewValue)))
	}
	for _, k := range td.SettingsRemoved {
		ops = append(ops, fmt.Sprintf("RESET SETTING %s", k))
	}
	if td.TTLChange != nil {
		if td.TTLChange.New != nil {
			ops = append(ops, fmt.Sprintf("MODIFY TTL %s", *td.TTLChange.New))
		} else {
			ops = append(ops, "REMOVE TTL")
		}
	}
	for _, n := range td.DropConstraints {
		ops = append(ops, fmt.Sprintf("DROP CONSTRAINT %s", n))
	}
	for _, c := range td.AddConstraints {
		ops = append(ops, "ADD "+constraintClause(c))
	}
	for _, c := range td.ModifyConstraints {
		// ClickHouse has no MODIFY CONSTRAINT; drop then re-add.
		ops = append(ops, fmt.Sprintf("DROP CONSTRAINT %s", c.Name))
		ops = append(ops, "ADD "+constraintClause(c.New))
	}
	if td.CommentChange != nil {
		comment := ""
		if td.CommentChange.New != nil {
			comment = *td.CommentChange.New
		}
		ops = append(ops, fmt.Sprintf("MODIFY COMMENT %s", quoteString(comment)))
	}
	if len(ops) == 0 {
		return ""
	}
	return fmt.Sprintf("ALTER TABLE %s.%s %s", database, td.Table, strings.Join(ops, ", "))
}

// columnDefSQL renders one column definition in the order ClickHouse
// documents:
//
//	name type [NULL|NOT NULL] [DEFAULT|MATERIALIZED|EPHEMERAL|ALIAS expr]
//	  [COMMENT 'text'] [CODEC(...)] [TTL expr]
//
// Nullable expansion happens here: `nullable = true` wraps the type in
// Nullable(...), unless the type is already a Nullable(...).
// columnModifyOps renders the ALTER clauses for one in-place column change.
//
// ClickHouse's `MODIFY COLUMN name T` keeps every property the clause omits —
// DEFAULT, COMMENT, CODEC and TTL all survive it — so dropping one of them
// needs an explicit `MODIFY COLUMN name REMOVE <prop>` (#254). REMOVE is
// validated against the pre-ALTER column and errors when the property is
// absent, so it is only emitted when the old side has it. The full
// `MODIFY COLUMN <def>` is emitted only when something besides those
// removals changed; both forms combine in one ALTER.
//
// MATERIALIZED / ALIAS / EPHEMERAL removal is a storage-class switch, filtered
// out as unsafe before this is called.
func columnModifyOps(c ColumnChange) []string {
	var removes []string
	rest := c.Old
	if c.Old.Default != nil && columnKind(c.New) == "plain" {
		removes = append(removes, "DEFAULT")
		rest.Default = nil
	}
	if c.Old.Comment != nil && c.New.Comment == nil {
		removes = append(removes, "COMMENT")
		rest.Comment = nil
	}
	if c.Old.Codec != nil && c.New.Codec == nil {
		removes = append(removes, "CODEC")
		rest.Codec = nil
	}
	if c.Old.TTL != nil && c.New.TTL == nil {
		removes = append(removes, "TTL")
		rest.TTL = nil
	}

	var ops []string
	if !columnsEqual(rest, c.New) {
		ops = append(ops, "MODIFY COLUMN "+columnDefSQL(c.New))
	}
	for _, prop := range removes {
		ops = append(ops, fmt.Sprintf("MODIFY COLUMN %s REMOVE %s", c.New.Name, prop))
	}
	return ops
}

func columnDefSQL(c ColumnSpec) string {
	var sb strings.Builder
	sb.WriteString(c.Name)
	sb.WriteByte(' ')
	sb.WriteString(effectiveType(c))

	switch {
	case c.Default != nil:
		fmt.Fprintf(&sb, " DEFAULT %s", *c.Default)
	case c.Materialized != nil:
		fmt.Fprintf(&sb, " MATERIALIZED %s", *c.Materialized)
	case c.Ephemeral != nil:
		if *c.Ephemeral == "" {
			sb.WriteString(" EPHEMERAL")
		} else {
			fmt.Fprintf(&sb, " EPHEMERAL %s", *c.Ephemeral)
		}
	case c.Alias != nil:
		fmt.Fprintf(&sb, " ALIAS %s", *c.Alias)
	}

	if c.Comment != nil {
		fmt.Fprintf(&sb, " COMMENT %s", quoteString(*c.Comment))
	}
	if c.Codec != nil {
		fmt.Fprintf(&sb, " CODEC(%s)", *c.Codec)
	}
	if c.TTL != nil {
		fmt.Fprintf(&sb, " TTL %s", *c.TTL)
	}
	return sb.String()
}

// effectiveType returns Type wrapped in Nullable(...) when c.Nullable is set
// and Type isn't already Nullable. The conflict case (nullable = true with a
// pre-wrapped Type) is rejected by the resolver, not here.
func effectiveType(c ColumnSpec) string {
	if c.Nullable && !strings.HasPrefix(c.Type, "Nullable(") {
		return "Nullable(" + c.Type + ")"
	}
	return c.Type
}

func quoteString(s string) string {
	s = strings.ReplaceAll(s, "\\", "\\\\")
	s = strings.ReplaceAll(s, "'", "\\'")
	return "'" + s + "'"
}

func indexClause(idx IndexSpec) string {
	if idx.Granularity > 0 {
		return fmt.Sprintf("%s %s TYPE %s GRANULARITY %d", idx.Name, idx.Expr, idx.Type, idx.Granularity)
	}
	return fmt.Sprintf("%s %s TYPE %s", idx.Name, idx.Expr, idx.Type)
}

// engineOf returns the decoded Engine value from a TableSpec, or nil if the
// table has no engine (only abstract tables should ever satisfy that, and
// they don't reach SQL generation).
func engineOf(t TableSpec) Engine {
	if t.Engine == nil {
		return nil
	}
	return t.Engine.Decoded
}

// engineSQL renders an Engine as a ClickHouse engine clause. The second
// return is any extra SETTINGS that should be folded into the CREATE TABLE
// SETTINGS clause (used by Kafka, which expresses its arguments via SETTINGS
// rather than constructor args).
func engineSQL(e Engine) (clause string, extraSettings map[string]string) {
	switch v := e.(type) {
	case EngineMergeTree:
		return "MergeTree()", nil
	case EngineReplicatedMergeTree:
		return fmt.Sprintf("ReplicatedMergeTree(%s, %s)", quoteString(v.ZooPath), quoteString(v.ReplicaName)), nil
	case EngineSharedMergeTree:
		return fmt.Sprintf("SharedMergeTree(%s, %s)", quoteString(v.ZooPath), quoteString(v.ReplicaName)), nil
	case EngineReplacingMergeTree:
		if v.VersionColumn != nil && v.IsDeletedColumn != nil {
			return fmt.Sprintf("ReplacingMergeTree(%s, %s)", *v.VersionColumn, *v.IsDeletedColumn), nil
		}
		if v.VersionColumn != nil {
			return fmt.Sprintf("ReplacingMergeTree(%s)", *v.VersionColumn), nil
		}
		return "ReplacingMergeTree()", nil
	case EngineReplicatedReplacingMergeTree:
		if v.VersionColumn != nil && v.IsDeletedColumn != nil {
			return fmt.Sprintf("ReplicatedReplacingMergeTree(%s, %s, %s, %s)", quoteString(v.ZooPath), quoteString(v.ReplicaName), *v.VersionColumn, *v.IsDeletedColumn), nil
		}
		if v.VersionColumn != nil {
			return fmt.Sprintf("ReplicatedReplacingMergeTree(%s, %s, %s)", quoteString(v.ZooPath), quoteString(v.ReplicaName), *v.VersionColumn), nil
		}
		return fmt.Sprintf("ReplicatedReplacingMergeTree(%s, %s)", quoteString(v.ZooPath), quoteString(v.ReplicaName)), nil
	case EngineSharedReplacingMergeTree:
		if v.VersionColumn != nil && v.IsDeletedColumn != nil {
			return fmt.Sprintf("SharedReplacingMergeTree(%s, %s, %s, %s)", quoteString(v.ZooPath), quoteString(v.ReplicaName), *v.VersionColumn, *v.IsDeletedColumn), nil
		}
		if v.VersionColumn != nil {
			return fmt.Sprintf("SharedReplacingMergeTree(%s, %s, %s)", quoteString(v.ZooPath), quoteString(v.ReplicaName), *v.VersionColumn), nil
		}
		return fmt.Sprintf("SharedReplacingMergeTree(%s, %s)", quoteString(v.ZooPath), quoteString(v.ReplicaName)), nil
	case EngineSummingMergeTree:
		if len(v.SumColumns) > 0 {
			return fmt.Sprintf("SummingMergeTree((%s))", strings.Join(v.SumColumns, ", ")), nil
		}
		return "SummingMergeTree()", nil
	case EngineReplicatedSummingMergeTree:
		if len(v.SumColumns) > 0 {
			return fmt.Sprintf("ReplicatedSummingMergeTree(%s, %s, (%s))", quoteString(v.ZooPath), quoteString(v.ReplicaName), strings.Join(v.SumColumns, ", ")), nil
		}
		return fmt.Sprintf("ReplicatedSummingMergeTree(%s, %s)", quoteString(v.ZooPath), quoteString(v.ReplicaName)), nil
	case EngineSharedSummingMergeTree:
		if len(v.SumColumns) > 0 {
			return fmt.Sprintf("SharedSummingMergeTree(%s, %s, (%s))", quoteString(v.ZooPath), quoteString(v.ReplicaName), strings.Join(v.SumColumns, ", ")), nil
		}
		return fmt.Sprintf("SharedSummingMergeTree(%s, %s)", quoteString(v.ZooPath), quoteString(v.ReplicaName)), nil
	case EngineCollapsingMergeTree:
		return fmt.Sprintf("CollapsingMergeTree(%s)", v.SignColumn), nil
	case EngineReplicatedCollapsingMergeTree:
		return fmt.Sprintf("ReplicatedCollapsingMergeTree(%s, %s, %s)", quoteString(v.ZooPath), quoteString(v.ReplicaName), v.SignColumn), nil
	case EngineSharedCollapsingMergeTree:
		return fmt.Sprintf("SharedCollapsingMergeTree(%s, %s, %s)", quoteString(v.ZooPath), quoteString(v.ReplicaName), v.SignColumn), nil
	case EngineAggregatingMergeTree:
		return "AggregatingMergeTree()", nil
	case EngineReplicatedAggregatingMergeTree:
		return fmt.Sprintf("ReplicatedAggregatingMergeTree(%s, %s)", quoteString(v.ZooPath), quoteString(v.ReplicaName)), nil
	case EngineSharedAggregatingMergeTree:
		return fmt.Sprintf("SharedAggregatingMergeTree(%s, %s)", quoteString(v.ZooPath), quoteString(v.ReplicaName)), nil
	case EngineDistributed:
		cluster := quoteString(v.ClusterName)
		database := quoteString(v.RemoteDatabase)
		table := quoteString(v.RemoteTable)
		if v.ShardingKey != nil {
			if v.PolicyName != nil {
				// policy_name is a string literal in DDL; sharding_key stays a
				// bare expression. PolicyName without ShardingKey cannot reach
				// here — the resolver rejects it (positional signature).
				return fmt.Sprintf("Distributed(%s, %s, %s, %s, %s)", cluster, database, table, *v.ShardingKey, quoteString(*v.PolicyName)), nil
			}
			return fmt.Sprintf("Distributed(%s, %s, %s, %s)", cluster, database, table, *v.ShardingKey), nil
		}
		return fmt.Sprintf("Distributed(%s, %s, %s)", cluster, database, table), nil
	case EngineLog:
		return "Log()", nil
	case EngineJoin:
		// CH expects bare (unquoted) strictness, type, and key columns:
		// Join(ANY, LEFT, k1, k2, ...).
		parts := append([]string{v.Strictness, v.JoinType}, v.Keys...)
		return fmt.Sprintf("Join(%s)", strings.Join(parts, ", ")), nil
	case EngineNull:
		return "Null()", nil
	case EngineMemory:
		return "Memory()", nil
	case EngineMerge:
		return fmt.Sprintf("Merge(%s, %s)", quoteString(v.DBRegex), quoteString(v.TableRegex)), nil
	case EngineBuffer:
		// Buffer(db, table, num_layers, min_time, max_time, min_rows,
		//        max_rows, min_bytes, max_bytes [, flush_time [, flush_rows [, flush_bytes]]]).
		// The database arg uses currentDatabase() when empty (CH convention).
		args := []string{
			quoteString(v.Database),
			quoteString(v.Table),
			fmt.Sprintf("%d", v.NumLayers),
			fmt.Sprintf("%d", v.MinTime),
			fmt.Sprintf("%d", v.MaxTime),
			fmt.Sprintf("%d", v.MinRows),
			fmt.Sprintf("%d", v.MaxRows),
			fmt.Sprintf("%d", v.MinBytes),
			fmt.Sprintf("%d", v.MaxBytes),
		}
		if v.FlushTime != nil {
			args = append(args, fmt.Sprintf("%d", *v.FlushTime))
			if v.FlushRows != nil {
				args = append(args, fmt.Sprintf("%d", *v.FlushRows))
				if v.FlushBytes != nil {
					args = append(args, fmt.Sprintf("%d", *v.FlushBytes))
				}
			}
		}
		return fmt.Sprintf("Buffer(%s)", strings.Join(args, ", ")), nil
	case EngineKafka:
		settings := map[string]string{}
		setStr := func(name string, p *string) {
			if p != nil {
				settings[name] = *p
			}
		}
		setInt := func(name string, p *int64) {
			if p != nil {
				settings[name] = fmt.Sprintf("%d", *p)
			}
		}
		setBool := func(name string, p *bool) {
			if p != nil {
				if *p {
					settings[name] = "1"
				} else {
					settings[name] = "0"
				}
			}
		}
		setStr("kafka_broker_list", v.BrokerList)
		setStr("kafka_topic_list", v.TopicList)
		setStr("kafka_group_name", v.GroupName)
		setStr("kafka_format", v.Format)
		setStr("kafka_security_protocol", v.SecurityProtocol)
		setStr("kafka_sasl_mechanism", v.SaslMechanism)
		setStr("kafka_sasl_username", v.SaslUsername)
		setStr("kafka_sasl_password", v.SaslPassword)
		setStr("kafka_client_id", v.ClientID)
		setStr("kafka_schema", v.Schema)
		setStr("kafka_handle_error_mode", v.HandleErrorMode)
		setStr("kafka_compression_codec", v.CompressionCodec)
		setStr("kafka_autodetect_client_rack", v.AutodetectClientRack)
		setInt("kafka_num_consumers", v.NumConsumers)
		setInt("kafka_max_block_size", v.MaxBlockSize)
		setInt("kafka_skip_broken_messages", v.SkipBrokenMessages)
		setInt("kafka_poll_timeout_ms", v.PollTimeoutMs)
		setInt("kafka_poll_max_batch_size", v.PollMaxBatchSize)
		setInt("kafka_flush_interval_ms", v.FlushIntervalMs)
		setInt("kafka_consumer_reschedule_ms", v.ConsumerRescheduleMs)
		setInt("kafka_max_rows_per_message", v.MaxRowsPerMessage)
		setInt("kafka_compression_level", v.CompressionLevel)
		setBool("kafka_commit_every_batch", v.CommitEveryBatch)
		setBool("kafka_thread_per_consumer", v.ThreadPerConsumer)
		setBool("kafka_commit_on_select", v.CommitOnSelect)
		for k, val := range v.Extra {
			settings[k] = val
		}
		if v.Collection != nil {
			// ClickHouse's canonical mixed form keeps the collection in the
			// constructor and emits per-table overrides through SETTINGS.
			return fmt.Sprintf("Kafka(%s)", *v.Collection), settings
		}
		return "Kafka()", settings
	case EngineTimeSeries:
		// TimeSeries takes no constructor args. Its tail clauses
		// (SAMPLES/TAGS/METRICS) are emitted separately by
		// createTableSQL via timeSeriesTailSQL. SETTINGS flow through the
		// extraSettings map, with TagsToColumns folded back to its
		// CH map-literal form.
		settings := map[string]string{}
		for k, val := range v.Settings {
			settings[k] = val
		}
		if len(v.TagsToColumns) > 0 {
			settings["tags_to_columns"] = renderTagsToColumnsMap(v.TagsToColumns)
		}
		return "TimeSeries", settings
	}
	return "", nil
}

// renderTagsToColumnsMap renders the typed TagsToColumns map back to the
// `{'tag1':'col1', 'tag2':'col2'}` literal CH expects in SETTINGS. Keys
// sorted for deterministic output.
func renderTagsToColumnsMap(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = quoteString(k) + ":" + quoteString(m[k])
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

// timeSeriesTailSQL renders the SAMPLES/TAGS/METRICS/RECENT SAMPLES tail clauses that
// follow `ENGINE = TimeSeries` on a CREATE TABLE statement. Empty string
// when no target sub-blocks are set.
func timeSeriesTailSQL(e EngineTimeSeries) string {
	var b strings.Builder
	emitTimeSeriesTarget(&b, e.Samples, samplesKeyword(e.KeywordHint))
	emitTimeSeriesTarget(&b, e.Tags, "TAGS")
	emitTimeSeriesTarget(&b, e.Metrics, "METRICS")
	emitTimeSeriesTarget(&b, e.RecentSamples, "RECENT SAMPLES")
	return b.String()
}

func samplesKeyword(hint string) string {
	if hint == "DATA" {
		return "DATA"
	}
	return "SAMPLES"
}

func emitTimeSeriesTarget(b *strings.Builder, t *TimeSeriesTarget, keyword string) {
	if t == nil {
		return
	}
	if t.Target != nil {
		fmt.Fprintf(b, " %s %s", keyword, *t.Target)
		return
	}
	if t.Inner == nil {
		return
	}
	if len(t.Inner.Columns) > 0 {
		parts := make([]string, len(t.Inner.Columns))
		for i, c := range t.Inner.Columns {
			parts[i] = columnDefSQL(c)
		}
		fmt.Fprintf(b, " %s INNER COLUMNS (%s)", keyword, strings.Join(parts, ", "))
	}
	if t.Inner.Engine != nil && t.Inner.Engine.Decoded != nil {
		innerClause, innerSettings := engineSQL(t.Inner.Engine.Decoded)
		fmt.Fprintf(b, " %s INNER ENGINE = %s", keyword, innerClause)
		// engineSQL returns settings only for inline Kafka, which is never a
		// valid TimeSeries inner engine; fold any in rather than silently
		// dropping them (issue #91).
		if len(innerSettings) > 0 {
			fmt.Fprintf(b, " SETTINGS %s", formatSettingsList(innerSettings))
		}
	}
	if len(t.Inner.PrimaryKey) > 0 {
		fmt.Fprintf(b, " PRIMARY KEY %s", keyExprSQL(t.Inner.PrimaryKey))
	}
	if len(t.Inner.OrderBy) > 0 {
		fmt.Fprintf(b, " ORDER BY %s", keyExprSQL(t.Inner.OrderBy))
	}
	if t.Inner.PartitionBy != nil {
		fmt.Fprintf(b, " PARTITION BY %s", *t.Inner.PartitionBy)
	}
	if t.Inner.TTL != nil {
		fmt.Fprintf(b, " TTL %s", *t.Inner.TTL)
	}
	if len(t.Inner.Settings) > 0 {
		fmt.Fprintf(b, " SETTINGS %s", formatSettingsList(t.Inner.Settings))
	}
}

func mergeSettings(user, extra map[string]string) map[string]string {
	if len(user) == 0 && len(extra) == 0 {
		return nil
	}
	out := make(map[string]string, len(user)+len(extra))
	for k, v := range extra {
		out[k] = v
	}
	for k, v := range user {
		out[k] = v
	}
	return out
}

func formatSettingsList(settings map[string]string) string {
	keys := make([]string, 0, len(settings))
	for k := range settings {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s = %s", k, formatSettingValue(settings[k]))
	}
	return strings.Join(parts, ", ")
}

var numericRe = regexp.MustCompile(`^-?\d+(\.\d+)?$`)

func formatSettingValue(v string) string {
	if numericRe.MatchString(v) {
		return v
	}
	// Map and array literals (e.g. tags_to_columns = {'k':'v'}) are emitted
	// bare. CH parses them as compound literals, not as quoted strings.
	if len(v) >= 2 && ((v[0] == '{' && v[len(v)-1] == '}') || (v[0] == '[' && v[len(v)-1] == ']')) {
		return v
	}
	return quoteString(v)
}

func unsafeReasons(database string, td TableDiff) []UnsafeChange {
	var out []UnsafeChange
	if td.EngineChange != nil {
		fromKind, toKind := "(none)", "(none)"
		if td.EngineChange.Old != nil {
			fromKind = td.EngineChange.Old.Kind()
		}
		if td.EngineChange.New != nil {
			toKind = td.EngineChange.New.Kind()
		}
		out = append(out, UnsafeChange{
			Database: database, Table: td.Table,
			Reason: fmt.Sprintf("engine change from %s to %s requires recreating the table", fromKind, toKind),
		})
	}
	if td.ColumnOrderChange != nil {
		out = append(out, UnsafeChange{
			Database: database, Table: td.Table,
			Reason: "existing column order changed; review and apply explicit MODIFY COLUMN ... FIRST/AFTER statements",
		})
	}
	if td.OrderByChange != nil {
		out = append(out, UnsafeChange{
			Database: database, Table: td.Table,
			Reason: "ORDER BY change requires recreating the table",
		})
	}
	if td.PartitionByChange != nil {
		out = append(out, UnsafeChange{
			Database: database, Table: td.Table,
			Reason: "PARTITION BY change requires recreating the table",
		})
	}
	if td.SampleByChange != nil {
		out = append(out, UnsafeChange{
			Database: database, Table: td.Table,
			Reason: "SAMPLE BY change requires recreating the table",
		})
	}
	if td.PrimaryKeyChange != nil {
		out = append(out, UnsafeChange{
			Database: database, Table: td.Table,
			Reason: "PRIMARY KEY change requires recreating the table",
		})
	}
	for _, c := range td.ModifyColumns {
		if c.IsUnsafe() {
			out = append(out, UnsafeChange{
				Database: database, Table: td.Table,
				Reason: fmt.Sprintf("column %q change from %s to %s switches its storage class and is data-affecting; not auto-applied",
					c.Name, columnKind(c.Old), columnKind(c.New)),
			})
		}
	}
	return out
}

// keyExprSQL renders an ORDER BY / PRIMARY KEY expression list. A single
// expression is emitted bare: since 26.8 ClickHouse stores `ORDER BY (id)`
// verbatim (26.3 normalised it to `ORDER BY id`), so wrapping it would make
// the stored DDL differ from the bare form a user writes by hand.
func keyExprSQL(exprs []string) string {
	if len(exprs) == 1 {
		return exprs[0]
	}
	return "(" + strings.Join(exprs, ", ") + ")"
}
