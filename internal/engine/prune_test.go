package engine

import (
	"fmt"
	"testing"
	"time"

	"github.com/nightridefm/localsync/internal/catalog"
	"github.com/nightridefm/localsync/internal/rules"
	"github.com/nightridefm/localsync/internal/wire"
)

// pruneEngine has clients that are caught up, each holding units of its own.
func pruneEngine(clients, holds int) *Engine {
	tbl := &catalog.Table{Name: "t", PK: []string{"id"}, Columns: []catalog.Column{{Name: "id", Kind: catalog.Int}}}
	a := &rules.Analysis{Rule: rules.Rule{Name: "r"}, Table: tbl, Columns: []int{0}, Fast: true}
	e := &Engine{cfg: Config{Window: time.Minute}, clients: map[*Client]struct{}{}, budgets: map[string]*unitBudget{}, stats: &stats{}}
	e.units, e.byRule, e.ringXid = map[string]*Unit{}, map[*rules.Analysis]map[*Unit]struct{}{}, map[uint32]uint64{}
	e.head, e.start = 100, 100
	for i := range clients {
		c := &Client{e: e, holds: map[uint32]*Hold{}, cursor: 100}
		for j := range holds {
			u := e.createUnit(a, nil, fmt.Sprintf("%d/%d", i, j), "sub")
			u.state, u.inflight, u.histFrom, u.holds = ready, false, 100, 1
			c.holds[uint32(j)] = &Hold{c: c, u: u, id: uint32(j), phase: holdLive}
		}
		e.clients[c] = struct{}{}
	}
	e.next = nil
	return e
}

// age commits a transaction that is past the resume window already, which
// moves the start of every unit's history; every client has it.
func (e *Engine) age() {
	e.head++
	for c := range e.clients {
		c.cursor = e.head
	}
	e.ring = append(e.ring, txnRec{xid: 1, lsn: e.head, at: time.Now().Add(-time.Hour)})
}

// Once the window has filled, every tick under steady writes prunes every
// unit, on the loop that also routes and delivers. It must stay far below
// the tick (100 ms).
func TestPruneFitsInATick(t *testing.T) {
	e := pruneEngine(100, 100)
	best := time.Hour
	for range 5 {
		e.age()
		at := time.Now()
		e.prune()
		best = min(best, time.Since(at))
	}
	for _, u := range e.units {
		if u.histFrom != e.head {
			t.Fatalf("history starts at %d, want %d", u.histFrom, e.head)
		}
	}
	if best > 60*time.Millisecond {
		t.Errorf("one prune of 100 clients with 100 units each took %v", best)
	}
}

// A client whose history was dropped for its size gets a new snapshot of
// that unit alone; one that is past it is left alone.
func TestPruneResnapshotsLaggingClient(t *testing.T) {
	e := pruneEngine(2, 2)
	var lagging, current *Client
	for c := range e.clients {
		if lagging == nil {
			lagging = c
		} else {
			current = c
		}
	}
	u := lagging.holds[0].u
	h := &Hold{c: current, u: u, id: 9, phase: holdLive}
	current.holds[9] = h
	u.cur = []opRec{{key: "k", op: wire.Op{Kind: wire.OpPut, Bytes: make([]byte, maxHistBytes+1)}}}
	e.head = 200
	u.commit(150)
	current.cursor = 200
	e.prune()
	if lagging.holds[0].phase != holdWaiting || len(e.next) != 1 || e.next[0].u != u {
		t.Errorf("lagging hold: phase %d, %d queries", lagging.holds[0].phase, len(e.next))
	}
	if lagging.holds[1].phase != holdLive || h.phase != holdLive {
		t.Error("a hold that lost nothing was given a new snapshot")
	}
}

func BenchmarkPrune(b *testing.B) {
	for _, n := range []int{10, 100, 500} {
		b.Run(fmt.Sprintf("clients=%d/holds=100", n), func(b *testing.B) {
			e := pruneEngine(n, 100)
			for b.Loop() {
				e.age()
				e.prune()
			}
		})
	}
}
