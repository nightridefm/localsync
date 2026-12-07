package engine

import (
	"bytes"
	"log/slog"
	"strings"

	"github.com/nightridefm/localsync/internal/rules"
)

// routeIndex finds the units of one rule that a changed row of the rule's
// table can concern, without visiting them all. It is a cache over that
// scan (Config.NoRouteIndex turns it off): the rule's row-local predicate
// has a conjunct `col = operand` (rules.EqConjunct), so a unit whose
// operand is neither the old row's col nor the new one's would evaluate
// the conjunct not TRUE on both rows and do nothing.
//
// It needs both rows' values: a change that carries only the old row's key,
// or lacks a value the predicate reads, still visits every unit, because
// then what tells a unit apart is its own state (whether the key is a
// member), not the row.
type routeIndex struct {
	col, slot int
	// by: units by their value for the operand.
	by map[string][]*Unit
	// rest: units whose operands are not known yet (their first query has
	// not answered), which every row visits.
	rest map[*Unit]struct{}
}

// routeKey picks the conjunct a rule's units are indexed by, if it has
// one. Only an operand that is a parameter tells units apart: a constant
// is the same for all of them.
func routeKey(a *rules.Analysis) (col, slot int, ok bool) {
	param := func(slot int) bool { return slot < len(a.Slots) && strings.Contains(a.Slots[slot], "$") }
	if a.Fast {
		if a.Pred == nil {
			return 0, 0, false
		}
		return rules.EqConjunct(a.Pred, param)
	}
	for _, e := range a.OwnNarrow {
		if col, slot, ok = rules.EqConjunct(e, param); ok {
			return col, slot, true
		}
	}
	return 0, 0, false
}

// indexOf is a's index, made on first use; nil when a has no key or the
// index is off.
func (e *Engine) indexOf(a *rules.Analysis) *routeIndex {
	ix, seen := e.index[a]
	if seen {
		return ix
	}
	if e.index == nil {
		e.index = map[*rules.Analysis]*routeIndex{}
	}
	if col, slot, ok := routeKey(a); ok && !e.cfg.NoRouteIndex {
		ix = &routeIndex{col: col, slot: slot, by: map[string][]*Unit{}, rest: map[*Unit]struct{}{}}
	}
	e.index[a] = ix
	return ix
}

// indexAdd enters u where its operands put it. Called when the unit is
// created and again when its operands become known (indexDrop between).
func (e *Engine) indexAdd(u *Unit) {
	ix := e.indexOf(u.a)
	if ix == nil {
		return
	}
	if ix.slot >= len(u.vals) {
		ix.rest[u] = struct{}{}
		return
	}
	v := u.vals[ix.slot]
	ix.by[v] = append(ix.by[v], u)
}

func (e *Engine) indexDrop(u *Unit) {
	ix := e.indexOf(u.a)
	if ix == nil {
		return
	}
	if ix.slot >= len(u.vals) {
		delete(ix.rest, u)
		return
	}
	v := u.vals[ix.slot]
	us := ix.by[v]
	for i, x := range us {
		if x == u {
			us[i] = us[len(us)-1]
			us[len(us)-1] = nil
			us = us[:len(us)-1]
			break
		}
	}
	if len(us) == 0 {
		delete(ix.by, v)
	} else {
		ix.by[v] = us
	}
}

// bigTxn is the number of changes from which a transaction is routed from
// lists that shrink (ownRoute.scan). Below it, building the lists costs
// more than they save.
const bigTxn = 32

// scanKey names one list of a large transaction: the units of a rule that
// every row visits (rest: only those the index does not hold by value).
type scanKey struct {
	a    *rules.Analysis
	rest bool
}

// ownRoute routes one changed row to units of one rule on its table.
type ownRoute struct {
	c       change
	keyed   bool
	content bool
	touched map[*Unit]struct{}
	// big: the lists of a large transaction, nil in a small one.
	big map[scanKey][]*Unit
}

func (r *ownRoute) unit(u *Unit) {
	if !r.keyed {
		r.c.keyed(u)
		r.keyed = true
	}
	if r.content {
		u.contentChange(r.c)
	} else {
		u.ownChange(r.c)
	}
	// Only a unit this transaction gave ops has an entry to close.
	if len(u.cur) > 0 {
		r.touched[u] = struct{}{}
	}
}

// scan visits every unit of set. In a large transaction it works from a
// list of them and drops a unit once it is to be queried whole for this
// transaction (wholeAt), after which no row of it can change what the unit
// does: units that cannot narrow yet would otherwise each look at every
// row, which is rows times units on the engine loop.
func (r *ownRoute) scan(set map[*Unit]struct{}, k scanKey) {
	if r.big == nil {
		for u := range set {
			r.unit(u)
		}
		return
	}
	list, ok := r.big[k]
	if !ok {
		list = make([]*Unit, 0, len(set))
		for u := range set {
			list = append(list, u)
		}
	}
	for i := 0; i < len(list); {
		u := list[i]
		r.unit(u)
		if u.wholeAt(r.c.lsn) {
			list[i] = list[len(list)-1]
			list = list[:len(list)-1]
			continue
		}
		i++
	}
	r.big[k] = list
}

// own routes the row to the units of a it can concern.
func (e *Engine) own(r *ownRoute, a *rules.Analysis) {
	ix := e.indexOf(a)
	if ix == nil || r.c.oldKeyOnly || unknownIn(r.c.unknown, a.RefCols[a.Table.Name]) {
		r.scan(e.byRule[a], scanKey{a: a})
		return
	}
	if e.cfg.Verify {
		e.verifyIndex(a, ix)
	}
	r.scan(ix.rest, scanKey{a: a, rest: true})
	var old []byte
	if r.c.old != nil {
		old = r.c.old[ix.col]
	}
	if old != nil {
		for _, u := range ix.by[string(old)] {
			r.unit(u)
		}
	}
	if r.c.new == nil {
		return
	}
	if v := r.c.new[ix.col]; v != nil && (old == nil || !bytes.Equal(v, old)) {
		for _, u := range ix.by[string(v)] {
			r.unit(u)
		}
	}
}

// verifyIndex (Config.Verify) recomputes where every unit of a belongs and
// logs any that the index holds elsewhere, or not at all.
func (e *Engine) verifyIndex(a *rules.Analysis, ix *routeIndex) {
	held := len(ix.rest)
	for _, us := range ix.by {
		held += len(us)
	}
	if held != len(e.byRule[a]) {
		slog.Error("ROUTE INDEX MISMATCH", "rule", a.Rule.Name, "indexed", held, "units", len(e.byRule[a]))
	}
	for u := range e.byRule[a] {
		ok := false
		if ix.slot >= len(u.vals) {
			_, ok = ix.rest[u]
		} else {
			for _, x := range ix.by[u.vals[ix.slot]] {
				ok = ok || x == u
			}
		}
		if !ok {
			slog.Error("ROUTE INDEX MISMATCH", "rule", a.Rule.Name, "unit", u.key)
		}
	}
}
