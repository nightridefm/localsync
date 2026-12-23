package engine

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/nightridefm/localsync/internal/catalog"
	"github.com/nightridefm/localsync/internal/repl"
	"github.com/nightridefm/localsync/internal/rules"
	"github.com/nightridefm/localsync/internal/testdb"
)

// The index and the shrinking lists of large transactions are shortcuts
// over visiting every unit with every row: the same random transactions,
// routed both ways, must leave every unit in the same state.
func TestRouteIndexMatchesScan(t *testing.T) {
	cat, err := catalog.Load(context.Background(), testdb.Pool(t))
	if err != nil {
		t.Fatal(err)
	}
	tbl, ok := cat.Table("task")
	if !ok {
		t.Skip("harness fixture not created yet (run the harness once)")
	}
	const visible = `SELECT id FROM project WHERE org_id IN (SELECT org_id FROM member WHERE user_id = $sub)`
	for _, sh := range []struct{ name, sql string }{
		{"fast", `SELECT * FROM task WHERE project_id = $project`},
		{"narrow", `SELECT * FROM task WHERE project_id = $project AND project_id IN (` + visible + `)`},
	} {
		for seed := uint64(1); seed <= 8; seed++ {
			t.Run(fmt.Sprintf("%s/seed=%d", sh.name, seed), func(t *testing.T) {
				a, err := rules.Analyze(rules.Rule{Name: "r", SQL: sh.sql, ClientParams: []string{"project"}, Public: true}, cat)
				if err != nil {
					t.Fatal(err)
				}
				if _, _, ok := routeKey(a); !ok {
					t.Fatal("the rule has no conjunct to index by")
				}
				rng := rand.New(rand.NewPCG(seed, 11))
				id := func() string {
					return fmt.Sprintf("%08x-0000-4000-8000-%012x", rng.Uint32(), rng.Uint64()&0xffffffffffff)
				}
				keys := make([]string, 12)
				for i := range keys {
					keys[i] = id()
				}
				foreign := []string{id(), id()}
				// Every fourth unit is still being created: no operands yet.
				build := func(noIndex bool) *Engine {
					e := &Engine{cfg: Config{NoRouteIndex: noIndex}, epochState: epochState{
						cat:     cat,
						units:   map[string]*Unit{},
						byRule:  map[*rules.Analysis]map[*Unit]struct{}{a: {}},
						byTable: map[string][]*rules.Analysis{a.Table.Name: {a}},
						byDep:   map[string][]depRef{},
						relMap:  map[uint32]relCols{},
						ringXid: map[uint32]uint64{},
					}}
					for i, k := range keys {
						u := &Unit{key: k, a: a, params: []string{k}, members: map[string][]uint64{}, inflight: true}
						if i%4 != 3 {
							u.vals = slices.Repeat([]string{k}, len(a.Slots))
							u.state, u.inflight = ready, false
						}
						u.proj = newProjection(a.Table, a.Columns)
						u.qproj = queryProjection(u.proj)
						e.units[k] = u
						e.byRule[a][u] = struct{}{}
						e.indexAdd(u)
					}
					return e
				}
				indexed, scanned := build(false), build(true)
				if indexed.indexOf(a) == nil || scanned.indexOf(a) != nil {
					t.Fatal("the switch does not select the index")
				}

				rel := &repl.Relation{ID: 1, Namespace: "public", Name: tbl.Name}
				col := map[string]int{}
				for i, c := range tbl.Columns {
					rel.Columns = append(rel.Columns, c.Name)
					col[c.Name] = i
				}
				project := func() []byte {
					switch n := rng.IntN(10); {
					case n < 7:
						return []byte(keys[rng.IntN(len(keys))])
					case n < 9:
						return []byte(foreign[rng.IntN(len(foreign))])
					}
					return nil
				}
				rows := map[string][][]byte{}
				var ids []string
				change := func() repl.Change {
					if len(ids) < 5 || rng.IntN(3) == 0 {
						row := make([][]byte, len(tbl.Columns))
						k := id()
						row[col["id"]], row[col["project_id"]] = []byte(k), project()
						row[col["title"]], row[col["done"]] = []byte("t"), []byte("f")
						rows[k] = row
						ids = append(ids, k)
						return repl.Change{Rel: rel, Kind: 'I', New: row}
					}
					at := rng.IntN(len(ids))
					k := ids[at]
					old := rows[k]
					// The old row as the table's replica identity would send it:
					// whole, its key only, or (an update that kept its key) not at all.
					c := repl.Change{Rel: rel, Old: old}
					switch rng.IntN(5) {
					case 0:
						c.Old = make([][]byte, len(old))
						c.Old[col["id"]] = old[col["id"]]
						c.OldKeyOnly = true
					case 1:
						c.Old = nil
					}
					if rng.IntN(4) == 0 {
						c.Kind = 'D'
						if c.Old == nil {
							c.Old = old
						}
						delete(rows, k)
						ids[at] = ids[len(ids)-1]
						ids = ids[:len(ids)-1]
						return c
					}
					row := slices.Clone(old)
					if rng.IntN(2) == 0 {
						row[col["project_id"]] = project()
					} else {
						row[col["title"]] = []byte(fmt.Sprint("t", rng.IntN(100)))
					}
					rows[k] = row
					c.Kind, c.New = 'U', row
					return c
				}
				state := func(e *Engine) []string {
					var out []string
					for _, k := range keys {
						u := e.units[k]
						var members []string
						for key, hs := range u.members {
							members = append(members, fmt.Sprintf("%x:%d", key, rowSum(hs)))
						}
						slices.Sort(members)
						var pending []string
						for _, r := range u.pending {
							pending = append(pending, fmt.Sprintf("%d-%d full=%v %s", r.lsn, r.end(), r.full, r.sql))
						}
						out = append(out, fmt.Sprintf("%s pending=%q buffered=%d hist=%d/%d cur=%d members=%v",
							k[:8], pending, len(u.buffered), len(u.hist), u.histBytes, len(u.cur), members))
					}
					return out
				}
				for i := 0; i < 600; i++ {
					n := 1 + rng.IntN(3)
					if i%25 == 24 {
						n = 4 * bigTxn
					}
					changes := make([]repl.Change, n)
					for j := range changes {
						changes[j] = change()
					}
					lsn := uint64(1000 + i)
					for _, e := range []*Engine{indexed, scanned} {
						e.route(&repl.Txn{Xid: uint32(i), Commit: lsn, End: lsn, Changes: slices.Clone(changes)})
					}
					if i == 300 {
						// A unit's first query answers: its operands are known.
						for _, e := range []*Engine{indexed, scanned} {
							u := e.units[keys[3]]
							e.indexDrop(u)
							u.vals = slices.Repeat([]string{u.key}, len(a.Slots))
							e.indexAdd(u)
							u.state, u.inflight, u.pending, u.buffered = ready, false, nil, nil
						}
					}
					if i%10 != 9 {
						continue
					}
					got, want := state(indexed), state(scanned)
					for j := range got {
						if got[j] != want[j] {
							t.Fatalf("unit %d after transaction %d (%d changes):\nindexed: %s\nscanned: %s", j, i, n, got[j], want[j])
						}
					}
				}
				indexed.cfg.Verify = true
				indexed.verifyIndex(a, indexed.indexOf(a))
				members := 0
				for _, u := range indexed.units {
					members += len(u.members)
				}
				if sh.name == "fast" && members == 0 {
					t.Fatal("no unit ever held a row: the test routed nothing")
				}
			})
		}
	}
}

func TestIndexDrop(t *testing.T) {
	a := &rules.Analysis{}
	e := &Engine{}
	e.index = map[*rules.Analysis]*routeIndex{a: {slot: 0, by: map[string][]*Unit{}, rest: map[*Unit]struct{}{}}}
	ix := e.index[a]
	x, y, z := &Unit{a: a, vals: []string{"p"}}, &Unit{a: a, vals: []string{"p"}}, &Unit{a: a}
	for _, u := range []*Unit{x, y, z} {
		e.indexAdd(u)
	}
	if len(ix.by["p"]) != 2 || len(ix.rest) != 1 {
		t.Fatalf("by %v, rest %v", ix.by, ix.rest)
	}
	e.indexDrop(x)
	if len(ix.by["p"]) != 1 || ix.by["p"][0] != y {
		t.Fatalf("after dropping one of two: %v", ix.by)
	}
	e.indexDrop(y)
	e.indexDrop(z)
	if len(ix.by) != 0 || len(ix.rest) != 0 {
		t.Fatalf("after dropping all: by %v, rest %v", ix.by, ix.rest)
	}
}
