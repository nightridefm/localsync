package engine

import (
	"context"
	"crypto/rand"
	"fmt"
	"testing"

	"github.com/nightridefm/localsync/internal/catalog"
	"github.com/nightridefm/localsync/internal/repl"
	"github.com/nightridefm/localsync/internal/rules"
	"github.com/nightridefm/localsync/internal/testdb"
)

// Routing cost per transaction against the number of units of one rule:
// each routed row visits every unit of every rule on its table, so this is
// the number that says when an index from parameter values to units (a
// cache over that scan) is worth building. One row changes per transaction
// and it concerns one unit; the other units are bystanders.
//
//	go test ./internal/engine -run '^$' -bench Route -benchmem
func BenchmarkRoute(b *testing.B) {
	cat, err := catalog.Load(context.Background(), testdb.Pool(b))
	if err != nil {
		b.Fatal(err)
	}
	if _, ok := cat.Table("task"); !ok {
		b.Skip("harness fixture not created yet (run the harness once)")
	}
	const visible = `SELECT id FROM project WHERE org_id IN (SELECT org_id FROM member WHERE user_id = $sub)`
	for _, sh := range []struct {
		name, sql string
		params    []string
		table     string // the table whose row changes
		noOld     bool   // DEFAULT identity: updates carry no old row
	}{
		// Row-local: every unit evaluates the predicate on the row.
		{"fast", `SELECT * FROM task WHERE project_id = $project`, []string{"project"}, "task", false},
		// Restricted queries, narrowed per unit by the own-table condition.
		{"narrow", `SELECT * FROM task WHERE project_id = $project AND project_id IN (` + visible + `)`, []string{"project"}, "task", false},
		// The same without the old row: membership tells settled units
		// apart, so still one restriction per row, not one per unit.
		{"narrow-default", `SELECT * FROM task WHERE project_id = $project AND project_id IN (` + visible + `)`, []string{"project"}, "task", true},
		// A change inside the subqueries, narrowed per unit by user_id = $sub.
		{"dep", `SELECT * FROM task WHERE project_id IN (` + visible + `)`, nil, "member", false},
	} {
		for _, n := range []int{10, 100, 1000, 10000} {
			b.Run(fmt.Sprintf("%s/units=%d", sh.name, n), func(b *testing.B) {
				a, err := rules.Analyze(rules.Rule{Name: "r", SQL: sh.sql, ClientParams: sh.params, Public: len(sh.params) > 0 && sh.table != "member"}, cat)
				if err != nil {
					b.Fatal(err)
				}
				e, keys := routeEngine(b, cat, a, n)
				tbl, _ := cat.Table(sh.table)
				rel := &repl.Relation{ID: 1, Namespace: "public", Name: tbl.Name}
				for _, c := range tbl.Columns {
					rel.Columns = append(rel.Columns, c.Name)
				}
				// The changed row belongs to the first unit's parameter value.
				row := make([][]byte, len(tbl.Columns))
				for i, c := range tbl.Columns {
					switch c.Name {
					case "id":
						row[i] = []byte(uuid())
					case "project_id":
						row[i] = []byte(keys[0])
					case "user_id":
						row[i] = []byte(keys[0])
					case "org_id":
						row[i] = []byte(uuid())
					case "title":
						row[i] = []byte("t")
					case "done":
						row[i] = []byte("f")
					}
				}
				// The old row differs in a column the rule reads (column pruning
				// would skip it otherwise): the task moves from the second
				// unit's project, the member from another org.
				old := append([][]byte(nil), row...)
				for i, c := range tbl.Columns {
					switch c.Name {
					case "project_id":
						old[i] = []byte(keys[1%n])
					case "org_id":
						old[i] = []byte(uuid())
					}
				}
				if sh.noOld {
					old = nil
				}
				restrictions := 0
				count := func() {
					for _, u := range e.units {
						restrictions += len(u.pending)
					}
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					lsn := uint64(1000 + i)
					txn := &repl.Txn{Xid: uint32(i), Commit: lsn, End: lsn, Changes: []repl.Change{{Rel: rel, Kind: 'U', Old: old, New: row}}}
					e.route(txn)
					if i%1024 == 1023 {
						b.StopTimer()
						count()
						resetRouted(e)
						b.StartTimer()
					}
				}
				b.StopTimer()
				count()
				// Each restriction is a Postgres query to come.
				b.ReportMetric(float64(restrictions)/float64(b.N), "restrictions/op")
			})
		}
	}
}

// routeEngine is an engine holding n ready units of a, one per parameter
// value (or principal), with no Postgres behind it.
func routeEngine(b *testing.B, cat *catalog.Catalog, a *rules.Analysis, n int) (*Engine, []string) {
	b.Helper()
	e := &Engine{epochState: epochState{
		cat:     cat,
		units:   map[string]*Unit{},
		byRule:  map[*rules.Analysis]map[*Unit]struct{}{},
		byTable: map[string][]*rules.Analysis{a.Table.Name: {a}},
		byDep:   map[string][]depRef{},
		relMap:  map[uint32]relCols{},
		ringXid: map[uint32]uint64{},
	}}
	for i := range a.Occurrences {
		o := &a.Occurrences[i]
		e.byDep[o.Table] = append(e.byDep[o.Table], depRef{a: a, occ: o})
	}
	e.byRule[a] = map[*Unit]struct{}{}
	keys := make([]string, n)
	for i := range keys {
		keys[i] = uuid()
		// Each unit's one parameter is its key; canonical uuids are their
		// own output text, so the slots are the parameter itself.
		params := []string{keys[i]}
		vals := make([]string, len(a.Slots))
		for j := range vals {
			vals[j] = keys[i]
		}
		u := &Unit{key: keys[i], a: a, params: params, vals: vals, members: map[string][]uint64{}, state: ready}
		u.proj = newProjection(a.Table, a.Columns)
		u.qproj = queryProjection(u.proj)
		e.units[u.key] = u
		e.byRule[a][u] = struct{}{}
		e.indexAdd(u)
	}
	return e, keys
}

// resetRouted drops what routing accumulates (history, restrictions, the
// transaction ring), which the loop would prune or resolve.
func resetRouted(e *Engine) {
	for _, u := range e.units {
		u.hist, u.histBytes, u.pending, u.buffered = nil, 0, nil, nil
	}
	e.ring = e.ring[:0]
	clear(e.ringXid)
}

func uuid() string {
	var u [16]byte
	_, _ = rand.Read(u[:])
	return fmt.Sprintf("%x-%x-%x-%x-%x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:])
}
