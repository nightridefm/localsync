package rules

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	pg "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/nightridefm/localsync/internal/catalog"
)

// Analysis is everything the engine derives from one rule. It never decides
// membership itself: it says how to evaluate it cheaply (Fast) and, for
// every table the rule reads, which rows a change can affect (restrictions,
// docs/design.md section 4). Anything it does not understand becomes the
// restriction TRUE, which is always correct.
type Analysis struct {
	Rule Rule
	// SQL with positional parameters; Params[i] names $i+1.
	SQL    string
	Params []string
	Table  *catalog.Table
	// Columns are indexes into Table.Columns: the projection, PK included.
	Columns []int
	// Fast: membership is a row-local predicate the engine evaluates on
	// the WAL row itself (Pred nil means TRUE).
	Fast bool
	Pred Expr
	// Slots are the operands row-local predicates compare with, each as a
	// SQL expression giving Postgres's output text for a parameter or
	// constant as the compared column's type. A unit has Postgres evaluate
	// them once (CanonSQL), so the engine never parses a value itself and
	// cannot disagree with Postgres about one.
	Slots []string
	// OwnNarrow are top-level AND conjuncts of the rule's own table that
	// the engine can evaluate: a change for which one is not TRUE on either
	// the old or the new row cannot affect the unit.
	OwnNarrow []Expr
	// AllFull: every change to any dependency re-evaluates the whole unit
	// (LIMIT, top-level constructs the analysis does not decompose).
	AllFull     bool
	Occurrences []Occurrence
	Deps        []string
	Tier        int
	Notes       []string
	// RefCols, per table, are the columns that decide the rule's rows (an
	// over-approximation: every name it mentions that is a column of that
	// table, see refCols). An update that changes none of them cannot change any
	// unit's membership.
	RefCols map[string][]int
	// subRows: $sub is in a condition on the rule's own columns (only the
	// principal's rows); subGate: in any other condition, which shows
	// every row once it holds. Conservative for review: a condition is
	// "rows" only when it provably reads the row (Access).
	subRows, subGate bool
	// Split, when set, proposes serving the rule as a body unit plus one
	// unit per gate (split.go).
	Split *Split

	pgVersion int32
	sl        slots
}

// Hop is one table above a changed level: `Table.Col IN (SELECT <child's
// column> ...)`. Up is Table's own select column toward its parent, or ""
// when Table is the rule's table (the last hop).
type Hop struct {
	Table string
	Col   string
	Up    string
	// NotIn: the test is NOT IN. A row whose Col is NULL is then affected
	// by every change below: NULL NOT IN (nothing) is TRUE, and NULL as
	// soon as there is something.
	NotIn bool
}

// Occurrence is one place a table appears inside the rule's subqueries.
type Occurrence struct {
	Table string
	// ValueCol: the changed table's column whose values flow up the chain.
	ValueCol string
	// Hops from the changed level up to the rule's table.
	Hops []Hop
	// Full: changes here re-evaluate the whole unit (uncorrelated gate,
	// or a construct the analysis does not decompose).
	Full bool
	// Narrow is this level's own row-local predicate, if evaluable.
	Narrow Expr
	// NullSensitive: under NOT IN, a NULL in ValueCol affects every row.
	NullSensitive bool
}

// ErrRejected marks rules that cannot be synced correctly at all.
var ErrRejected = errors.New("rule rejected")

func reject(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrRejected}, args...)...)
}

// Analyze parses and analyses one rule against the catalog.
func Analyze(rule Rule, cat *catalog.Catalog) (*Analysis, error) {
	sql, names := Positional(rule.SQL)
	a := &Analysis{Rule: rule, SQL: sql, Params: names, sl: slots{params: len(names)}}
	for _, n := range names {
		if n != "sub" && !slices.Contains(rule.ClientParams, n) {
			return nil, reject("parameter $%s is neither $sub nor a declared client parameter", n)
		}
	}
	tree, err := pg.Parse(sql)
	if err != nil {
		return nil, reject("parse: %v", err)
	}
	if len(tree.Stmts) != 1 {
		return nil, reject("must be exactly one statement")
	}
	a.pgVersion = tree.Version
	sel := tree.Stmts[0].Stmt.GetSelectStmt()
	if sel == nil {
		return nil, reject("must be a SELECT")
	}
	if len(sel.FromClause) == 1 {
		if rv := sel.FromClause[0].GetRangeVar(); rv != nil {
			if _, ok := cat.Views[rv.Relname]; ok {
				return nil, reject("%s is a view: a rule's rows must come from a table (views are fine inside its filters)", rv.Relname)
			}
		}
	}
	expanded, err := expandViews(sel, cat)
	if err != nil {
		return nil, err
	}
	if expanded {
		// Queries run the expanded SQL too, so they read exactly what was
		// analysed.
		if a.SQL, err = pg.Deparse(tree); err != nil {
			return nil, reject("deparse: %v", err)
		}
	}
	if err := checkFunctions(sel, cat); err != nil {
		return nil, err
	}
	if sel.Op != pg.SetOperation_SETOP_NONE || sel.WithClause != nil || len(sel.ValuesLists) > 0 {
		return nil, reject("set operations, WITH and VALUES are not supported at the top level")
	}
	if len(sel.FromClause) != 1 || sel.FromClause[0].GetRangeVar() == nil {
		return nil, reject("FROM must name exactly one table (use IN / EXISTS for related tables)")
	}
	if len(sel.GroupClause) > 0 || sel.HavingClause != nil || len(sel.WindowClause) > 0 || len(sel.DistinctClause) > 0 {
		return nil, reject("GROUP BY, HAVING, DISTINCT and window functions are not supported at the top level")
	}
	rv := sel.FromClause[0].GetRangeVar()
	t, ok := cat.Table(rv.Relname)
	if !ok || (rv.Schemaname != "" && rv.Schemaname != "public") {
		return nil, reject("unknown table %s", rv.Relname)
	}
	if len(t.PK) == 0 {
		return nil, reject("table %s has no primary key", t.Name)
	}
	if err := checkRelations(sel, cat); err != nil {
		return nil, err
	}
	a.Table = t
	if err := a.projection(sel.TargetList); err != nil {
		return nil, err
	}
	a.Deps = tablesIn(sel)
	if err := a.refCols(sel, cat); err != nil {
		return nil, err
	}
	if sel.LimitCount != nil || sel.LimitOffset != nil {
		a.AllFull = true
		a.Notes = append(a.Notes, "LIMIT/OFFSET: every change re-evaluates the whole unit")
	}
	scope := level{table: t, alias: aliasOf(rv)}
	if sel.WhereClause == nil {
		// Every row, unless a LIMIT chooses among them.
		a.Fast = !a.AllFull
	} else if !a.AllFull {
		if e, ok := compile(sel.WhereClause, scope, &a.sl); ok {
			a.Fast, a.Pred = true, e
		} else {
			for _, c := range conjuncts(sel.WhereClause) {
				if hasSubLink(c) {
					continue
				}
				if e, ok := compile(c, scope, &a.sl); ok {
					a.OwnNarrow = append(a.OwnNarrow, e)
				}
			}
			a.walk(sel.WhereClause, scope, nil, "", false, cat)
		}
	}
	if a.AllFull {
		for _, d := range a.Deps {
			a.Occurrences = append(a.Occurrences, Occurrence{Table: d, Full: true})
		}
	}
	a.Slots = a.sl.exprs
	a.tier()
	a.split(sel, scope)
	// Access last, so a malformed rule reports what is wrong with it.
	sub := slices.Contains(names, "sub")
	a.subRows, a.subGate = subPlacement(sel.WhereClause, int32(slices.Index(names, "sub")+1))
	if rule.Public && len(rule.Claims) > 0 {
		return nil, reject("public and claims together: public means any valid token")
	}
	if len(rule.ClientParams) > 0 && !rule.Public && len(rule.Claims) == 0 && !sub {
		return nil, reject("client parameters %v are not constrained by $sub or claims (mark the rule public if intended)", rule.ClientParams)
	}
	if !rule.Public && len(rule.Claims) == 0 && !sub {
		// Default deny: a rule nobody declared access for would
		// otherwise be readable by every valid token.
		return nil, reject("no access declared: reference $sub, require claims, or mark the rule public")
	}
	return a, nil
}

// refCols fills RefCols from every place a rule can name a column: column
// references, and the column lists of JOIN ... USING, which are not
// references. What reads columns without naming them (NATURAL JOIN, a star,
// a whole row, columns renamed by an alias list) counts as all of them. It
// rejects a rule that reads a virtual generated column.
func (a *Analysis) refCols(sel *pg.SelectStmt, cat *catalog.Catalog) error {
	names := map[string]bool{}
	outputs := map[string]bool{}
	relations := map[string][]*catalog.Table{}
	stars := map[*pg.ColumnRef]bool{} // of EXISTS (SELECT * ...), which read nothing
	all := false
	alias := func(x *pg.Alias) {
		if x == nil {
			return
		}
		if _, ok := relations[x.Aliasname]; !ok {
			relations[x.Aliasname] = nil
		}
		all = all || len(x.Colnames) > 0
	}
	visit(sel, func(m protoreflect.Message) {
		switch x := m.Interface().(type) {
		case *pg.RangeVar:
			alias(x.Alias)
			if t, ok := cat.Table(x.Relname); ok {
				relations[aliasOf(x)] = append(relations[aliasOf(x)], t)
			}
		case *pg.RangeSubselect:
			alias(x.Alias)
		case *pg.RangeFunction:
			alias(x.Alias)
		case *pg.JoinExpr:
			alias(x.Alias)
			alias(x.JoinUsingAlias)
			all = all || x.IsNatural
			for _, n := range x.UsingClause {
				names[n.GetString_().GetSval()] = true
			}
		case *pg.ResTarget:
			outputs[x.Name] = true
		case *pg.SubLink:
			if s := x.Subselect.GetSelectStmt(); x.SubLinkType == pg.SubLinkType_EXISTS_SUBLINK && s != nil {
				for _, t := range s.TargetList {
					if cr := t.GetResTarget().GetVal().GetColumnRef(); cr != nil && isStar(cr) {
						stars[cr] = true
					}
				}
			}
		}
	})
	column := func(name string) bool {
		return slices.ContainsFunc(a.Deps, func(d string) bool {
			t, ok := cat.Table(d)
			return ok && t.ColumnIndex(name) >= 0
		})
	}
	virtual := ""
	read := func(m protoreflect.Message) {
		cr, ok := m.Interface().(*pg.ColumnRef)
		if !ok || stars[cr] {
			return
		}
		if isStar(cr) {
			all = true
			return
		}
		name := lastField(cr)
		names[name] = true
		from := make([]*catalog.Table, 0, 1)
		if len(cr.Fields) == 1 {
			if _, row := relations[name]; row {
				all = true
			}
			for _, d := range a.Deps {
				if t, ok := cat.Table(d); ok {
					from = append(from, t)
				}
			}
		} else {
			from = relations[cr.Fields[len(cr.Fields)-2].GetString_().GetSval()]
		}
		if !column(name) && !outputs[name] {
			all = true // a function of the row, written as a column
		}
		for _, t := range from {
			if c, ok := t.Column(name); ok && c.Virtual {
				virtual = t.Name + "." + name
			}
		}
	}
	if sel.WhereClause != nil {
		visit(sel.WhereClause, read)
	}
	if sel.LimitCount != nil || sel.LimitOffset != nil {
		// What the rows are sorted by decides which are within the limit.
		for _, n := range sel.SortClause {
			if n.GetSortBy().GetNode().GetAConst() != nil {
				all = true // ORDER BY 2: a column by its position
			}
			visit(n, read)
		}
	}
	a.RefCols = map[string][]int{a.Table.Name: {}}
	for _, d := range a.Deps {
		t, ok := cat.Table(d)
		if !ok {
			continue
		}
		cols := []int{}
		for i, c := range t.Columns {
			if c.Virtual {
				if all {
					virtual = t.Name + "." + c.Name
				}
				continue
			}
			if all || names[c.Name] {
				cols = append(cols, i)
			}
		}
		a.RefCols[d] = cols
	}
	for _, i := range a.Columns {
		if a.Table.Columns[i].Virtual {
			virtual = a.Table.Name + "." + a.Table.Columns[i].Name
		}
	}
	if virtual != "" {
		return reject("%s is a virtual generated column, which Postgres does not replicate: make it STORED, or do not read it (list the columns instead of *; qualify a name that means another table's)", virtual)
	}
	return nil
}

// isGate: EXISTS / NOT EXISTS over a subquery that never references scope.
func isGate(n *pg.Node, scope level) bool {
	if b := n.GetBoolExpr(); b != nil && b.Boolop == pg.BoolExprType_NOT_EXPR && len(b.Args) == 1 {
		n = b.Args[0]
	}
	sl := n.GetSubLink()
	if sl == nil || sl.SubLinkType != pg.SubLinkType_EXISTS_SUBLINK {
		return false
	}
	outer := false
	visit(sl.Subselect, func(m protoreflect.Message) {
		if cr, ok := m.Interface().(*pg.ColumnRef); ok && len(cr.Fields) == 2 {
			q := cr.Fields[0].GetString_().GetSval()
			if q == scope.alias || q == scope.table.Name {
				outer = true
			}
		}
	})
	return !outer
}

func (a *Analysis) projection(targets []*pg.Node) error {
	t := a.Table
	if len(targets) == 1 {
		if cr := targets[0].GetResTarget().GetVal().GetColumnRef(); cr != nil && isStar(cr) {
			for i := range t.Columns {
				a.Columns = append(a.Columns, i)
			}
			return nil
		}
	}
	for _, n := range targets {
		rt := n.GetResTarget()
		cr := rt.GetVal().GetColumnRef()
		if cr == nil || rt.Name != "" || isStar(cr) {
			return reject("output must be plain columns of %s (no expressions or aliases)", t.Name)
		}
		name := lastField(cr)
		i := t.ColumnIndex(name)
		if i < 0 {
			return reject("unknown column %s.%s", t.Name, name)
		}
		a.Columns = append(a.Columns, i)
	}
	for _, pk := range t.PK {
		if !slices.Contains(a.Columns, t.ColumnIndex(pk)) {
			return reject("output must include primary key column %s", pk)
		}
	}
	return nil
}

func (a *Analysis) tier() {
	switch {
	case a.Fast:
		a.Tier = 1
	case a.AllFull:
		a.Tier = 3
	default:
		a.Tier = 2
		for _, o := range a.Occurrences {
			if o.Full && o.Narrow == nil {
				a.Tier = 3
			}
		}
	}
}

type level struct {
	table *catalog.Table
	alias string
}

// owns reports whether cr, written at this level, names a column of its
// table. An alias hides the table's name: that then means an outer level's.
func (l level) owns(cr *pg.ColumnRef) bool {
	fs := cr.Fields
	switch len(fs) {
	case 1:
		return l.table.ColumnIndex(lastField(cr)) >= 0
	case 2:
		q := fs[0].GetString_().GetSval()
		return q == l.alias
	}
	return false
}

// walk records an Occurrence for every table inside subqueries of n, an
// expression evaluated at scope. hops lead from scope's parent up to the
// rule's table; scopeUp is scope's own select column toward its parent (""
// for the rule's table). neg tracks NOT for NOT IN's NULL sensitivity.
func (a *Analysis) walk(n *pg.Node, scope level, hops []Hop, scopeUp string, neg bool, cat *catalog.Catalog) {
	if n == nil {
		return
	}
	if b := n.GetBoolExpr(); b != nil {
		for _, x := range b.Args {
			a.walk(x, scope, hops, scopeUp, neg != (b.Boolop == pg.BoolExprType_NOT_EXPR), cat)
		}
		return
	}
	sl := n.GetSubLink()
	if sl == nil {
		if hasSubLink(n) {
			a.opaque(n, "subquery inside an expression")
		}
		return
	}
	sub := sl.Subselect.GetSelectStmt()
	inner, innerAlias, ok := simpleSubselect(sub, cat)
	if !ok {
		a.opaque(n, "subquery shape not decomposed")
		return
	}
	innerScope := level{table: inner, alias: innerAlias}
	switch sl.SubLinkType {
	case pg.SubLinkType_ANY_SUBLINK:
		cr := sl.Testexpr.GetColumnRef()
		if cr == nil || !scope.owns(cr) || !(len(sl.OperName) == 0 || operName(sl.OperName) == "=") || len(sub.TargetList) != 1 {
			a.opaque(n, "IN with a non-column left side or non-equality operator")
			return
		}
		sc := sub.TargetList[0].GetResTarget().GetVal().GetColumnRef()
		if sc == nil || !innerScope.owns(sc) {
			a.opaque(n, "IN subquery must select one column")
			return
		}
		a.level(sub.WhereClause, innerScope, lastField(sc), Hop{Table: scope.table.Name, Col: lastField(cr), Up: scopeUp, NotIn: neg}, hops, neg, nil, cat)
	case pg.SubLinkType_EXISTS_SUBLINK:
		var rest []*pg.Node
		var innerCol, outerCol string
		for _, c := range conjuncts(sub.WhereClause) {
			if innerCol == "" {
				if ic, oc, ok := correlation(c, innerScope, scope); ok {
					innerCol, outerCol = ic, oc
					continue
				}
			}
			rest = append(rest, c)
		}
		if innerCol == "" {
			// Uncorrelated: a gate. Any relevant change re-evaluates the
			// unit, narrowed by the gate's own predicate.
			a.gate(sub.WhereClause, innerScope, cat)
			return
		}
		a.level(nil, innerScope, innerCol, Hop{Table: scope.table.Name, Col: outerCol, Up: scopeUp}, hops, neg, rest, cat)
	default:
		a.opaque(n, "scalar or ALL subquery")
	}
}

// level records the occurrence for a subquery level and recurses into its
// nested subqueries. where is the level's WHERE; extra are already-split
// conjuncts (EXISTS after removing the correlation).
func (a *Analysis) level(where *pg.Node, scope level, valueCol string, up Hop, hops []Hop, neg bool, extra []*pg.Node, cat *catalog.Catalog) {
	// This level's hops: its parent first, then the parent's own hops.
	chain := make([]Hop, 0, len(hops)+1)
	chain = append(chain, up)
	chain = append(chain, hops...)
	cs := conjuncts(where)
	cs = append(cs, extra...)
	var local []Expr
	for _, c := range cs {
		if hasSubLink(c) {
			continue
		}
		// What does not compile (a condition on an outer row, say) only fails
		// to narrow: a change still reaches no rows but those of its value.
		if e, ok := compile(c, scope, &a.sl); ok {
			local = append(local, e)
		}
	}
	// Below a NOT IN, a change can put a NULL into its list or take the last
	// one out, and that affects every row, not just those matching a value.
	below := slices.ContainsFunc(hops, func(h Hop) bool { return h.NotIn })
	o := Occurrence{Table: scope.table.Name, ValueCol: valueCol, Hops: chain, NullSensitive: neg, Full: below}
	if len(local) > 0 {
		o.Narrow = andExpr(local)
	}
	a.Occurrences = append(a.Occurrences, o)
	for _, c := range cs {
		if hasSubLink(c) {
			// A subquery's WHERE keeps only what is TRUE, so an outer NOT
			// does not make its conditions sensitive to NULL.
			a.walk(c, scope, chain, valueCol, false, cat)
		}
	}
}

// gate records Full occurrences for an uncorrelated subquery and
// everything inside it, keeping each level's narrowing predicate.
func (a *Analysis) gate(where *pg.Node, scope level, cat *catalog.Catalog) {
	var local []Expr
	for _, c := range conjuncts(where) {
		if hasSubLink(c) {
			a.opaque(c, "subquery inside a gate")
			continue
		}
		if e, ok := compile(c, scope, &a.sl); ok {
			local = append(local, e)
		}
	}
	o := Occurrence{Table: scope.table.Name, Full: true}
	if len(local) > 0 {
		o.Narrow = andExpr(local)
	}
	a.Occurrences = append(a.Occurrences, o)
}

func (a *Analysis) opaque(n *pg.Node, why string) {
	for _, t := range tablesIn(n) {
		a.Occurrences = append(a.Occurrences, Occurrence{Table: t, Full: true})
	}
	a.Notes = append(a.Notes, why)
}

// Restriction returns SQL (over alias r of the rule's table) selecting the
// rows a change with these ValueCol values can affect. Values are Postgres
// text; NULLs must already be removed.
func (o *Occurrence) Restriction(values []string) string {
	cur := "IN (" + literals(values) + ")"
	for _, h := range o.Hops {
		if h.Up == "" {
			if h.NotIn {
				return "r." + Ident(h.Col) + " " + cur + " OR r." + Ident(h.Col) + " IS NULL"
			}
			return "r." + Ident(h.Col) + " " + cur
		}
		if h.NotIn {
			cur += " OR " + Ident(h.Col) + " IS NULL"
		}
		cur = "IN (SELECT " + Ident(h.Up) + " FROM " + Ident(h.Table) + " WHERE " + Ident(h.Col) + " " + cur + ")"
	}
	return "TRUE"
}

// PKRestriction selects rows by primary key values (one []string per row).
func PKRestriction(t *catalog.Table, pks [][]string) string {
	if len(t.PK) == 1 {
		vals := make([]string, len(pks))
		for i, p := range pks {
			vals[i] = p[0]
		}
		return "r." + Ident(t.PK[0]) + " IN (" + literals(vals) + ")"
	}
	cols := make([]string, len(t.PK))
	for i, c := range t.PK {
		cols[i] = "r." + Ident(c)
	}
	rows := make([]string, len(pks))
	for i, p := range pks {
		rows[i] = "(" + literals(p) + ")"
	}
	return "(" + strings.Join(cols, ", ") + ") IN (" + strings.Join(rows, ", ") + ")"
}

func literals(vals []string) string {
	var b strings.Builder
	for i, v := range vals {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(Literal(v))
	}
	return b.String()
}

// Literal quotes a value as a SQL string literal (standard_conforming_strings).
func Literal(v string) string {
	return "'" + strings.ReplaceAll(v, "'", "''") + "'"
}

func Ident(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

// ---- AST helpers ----

func conjuncts(n *pg.Node) []*pg.Node {
	if n == nil {
		return nil
	}
	if b := n.GetBoolExpr(); b != nil && b.Boolop == pg.BoolExprType_AND_EXPR {
		var out []*pg.Node
		for _, x := range b.Args {
			out = append(out, conjuncts(x)...)
		}
		return out
	}
	return []*pg.Node{n}
}

func simpleSubselect(s *pg.SelectStmt, cat *catalog.Catalog) (*catalog.Table, string, bool) {
	if s == nil || s.Op != pg.SetOperation_SETOP_NONE || s.WithClause != nil || len(s.FromClause) != 1 ||
		len(s.GroupClause) > 0 || s.HavingClause != nil || s.LimitCount != nil || s.LimitOffset != nil ||
		len(s.DistinctClause) > 0 || len(s.WindowClause) > 0 {
		return nil, "", false
	}
	rv := s.FromClause[0].GetRangeVar()
	if rv == nil {
		return nil, "", false
	}
	t, ok := cat.Table(rv.Relname)
	if !ok {
		return nil, "", false
	}
	for _, tn := range s.TargetList {
		if hasAggregate(tn) {
			return nil, "", false
		}
	}
	return t, aliasOf(rv), true
}

// correlation recognises `inner.col = outer.col` (either order).
func correlation(n *pg.Node, inner, outer level) (string, string, bool) {
	e := n.GetAExpr()
	if e == nil || e.Kind != pg.A_Expr_Kind_AEXPR_OP || operName(e.Name) != "=" {
		return "", "", false
	}
	l, r := e.Lexpr.GetColumnRef(), e.Rexpr.GetColumnRef()
	// With one name for both, the name means the inner one.
	if l == nil || r == nil || inner.alias == outer.alias {
		return "", "", false
	}
	qualifiedTo := func(cr *pg.ColumnRef, lv level) bool {
		return len(cr.Fields) == 2 && lv.owns(cr)
	}
	switch {
	case qualifiedTo(r, outer) && inner.owns(l) && !qualifiedTo(l, outer):
		return lastField(l), lastField(r), true
	case qualifiedTo(l, outer) && inner.owns(r) && !qualifiedTo(r, outer):
		return lastField(r), lastField(l), true
	}
	return "", "", false
}

// subPlacement classifies the top-level conjuncts that use parameter k
// ($sub): rows when the conjunct reads the rule's own columns outside any
// subquery (`user_id = $sub`, `id IN (... $sub ...)`), otherwise gate.
func subPlacement(where *pg.Node, k int32) (rows, gate bool) {
	if k == 0 {
		return false, false
	}
	for _, c := range conjuncts(where) {
		uses := false
		visit(c, func(m protoreflect.Message) {
			if p, ok := m.Interface().(*pg.ParamRef); ok && p.Number == k {
				uses = true
			}
		})
		if !uses {
			continue
		}
		if rowColumn(c) {
			rows = true
		} else {
			gate = true
		}
	}
	return rows, gate
}

// rowColumn reports a column reference outside subqueries: with one table
// in FROM, a column of the rule's own row. For `x IN (subquery)` only x.
func rowColumn(n proto.Message) bool {
	if n == nil {
		return false
	}
	switch x := n.(type) {
	case *pg.ColumnRef:
		return true
	case *pg.SubLink:
		return rowColumn(x.Testexpr)
	}
	m := n.ProtoReflect()
	if !m.IsValid() {
		return false
	}
	found := false
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList() && fd.Message() != nil:
			l := v.List()
			for i := 0; i < l.Len() && !found; i++ {
				found = rowColumn(l.Get(i).Message().Interface())
			}
		case fd.Message() != nil && !fd.IsMap():
			found = rowColumn(v.Message().Interface())
		}
		return !found
	})
	return found
}

func hasSubLink(n *pg.Node) bool {
	found := false
	visit(n, func(m protoreflect.Message) {
		if _, ok := m.Interface().(*pg.SubLink); ok {
			found = true
		}
	})
	return found
}

func hasAggregate(n *pg.Node) bool {
	found := false
	visit(n, func(m protoreflect.Message) {
		if fc, ok := m.Interface().(*pg.FuncCall); ok {
			switch funcName(fc) {
			case "count", "sum", "min", "max", "avg", "array_agg", "string_agg", "bool_and", "bool_or", "every", "json_agg", "jsonb_agg":
				found = true
			}
		}
	})
	return found
}

func tablesIn(n proto.Message) []string {
	seen := map[string]bool{}
	visit(n, func(m protoreflect.Message) {
		if rv, ok := m.Interface().(*pg.RangeVar); ok {
			seen[rv.Relname] = true
		}
	})
	out := make([]string, 0, len(seen))
	for t := range seen {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

// checkFunctions rejects functions whose result can change without a WAL
// event (anything not IMMUTABLE) and SQL value functions like
// CURRENT_TIMESTAMP.
func checkFunctions(n proto.Message, cat *catalog.Catalog) error {
	var err error
	visit(n, func(m protoreflect.Message) {
		if err != nil {
			return
		}
		switch x := m.Interface().(type) {
		case *pg.SQLValueFunction:
			err = reject("%s changes without writes; not allowed in a rule", x.Op.String())
		case *pg.FuncCall:
			name := funcName(x)
			vol, ok := cat.Volatility[name]
			switch {
			case !ok:
				err = reject("unknown function %s", name)
			case vol != 'i' && !hasAggregate(&pg.Node{Node: &pg.Node_FuncCall{FuncCall: x}}):
				err = reject("function %s is not IMMUTABLE: its result can change without writes", name)
			}
		}
	})
	return err
}

func visit(n proto.Message, fn func(protoreflect.Message)) {
	if n == nil {
		return
	}
	m := n.ProtoReflect()
	if !m.IsValid() {
		return
	}
	fn(m)
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList() && fd.Message() != nil:
			l := v.List()
			for i := 0; i < l.Len(); i++ {
				visit(l.Get(i).Message().Interface(), fn)
			}
		case fd.Message() != nil && !fd.IsMap():
			visit(v.Message().Interface(), fn)
		}
		return true
	})
}

func funcName(fc *pg.FuncCall) string {
	if len(fc.Funcname) == 0 {
		return ""
	}
	return fc.Funcname[len(fc.Funcname)-1].GetString_().GetSval()
}

func operName(ns []*pg.Node) string {
	if len(ns) == 0 {
		return ""
	}
	return ns[len(ns)-1].GetString_().GetSval()
}

func lastField(cr *pg.ColumnRef) string {
	if len(cr.Fields) == 0 {
		return ""
	}
	return cr.Fields[len(cr.Fields)-1].GetString_().GetSval()
}

func isStar(cr *pg.ColumnRef) bool {
	return len(cr.Fields) > 0 && cr.Fields[len(cr.Fields)-1].GetAStar() != nil
}

func aliasOf(rv *pg.RangeVar) string {
	if rv.Alias != nil {
		return rv.Alias.Aliasname
	}
	return rv.Relname
}

// ---- row-local compilation ----

// compile turns a predicate over one table into an Expr, or reports false
// if any part is outside what the engine evaluates exactly.
func compile(n *pg.Node, scope level, sl *slots) (Expr, bool) {
	switch {
	case n.GetBoolExpr() != nil:
		b := n.GetBoolExpr()
		var xs []Expr
		for _, x := range b.Args {
			e, ok := compile(x, scope, sl)
			if !ok {
				return nil, false
			}
			xs = append(xs, e)
		}
		switch b.Boolop {
		case pg.BoolExprType_AND_EXPR:
			return andExpr(xs), true
		case pg.BoolExprType_OR_EXPR:
			return orExpr(xs), true
		case pg.BoolExprType_NOT_EXPR:
			return notExpr{xs[0]}, true
		}
	case n.GetNullTest() != nil:
		nt := n.GetNullTest()
		col, ok := scopeColumn(nt.Arg, scope)
		if !ok {
			return nil, false
		}
		return nullTest{col: col, isNull: nt.Nulltesttype == pg.NullTestType_IS_NULL}, true
	case n.GetBooleanTest() != nil:
		bt := n.GetBooleanTest()
		x, ok := compile(bt.Arg, scope, sl)
		if !ok {
			return nil, false
		}
		switch bt.Booltesttype {
		case pg.BoolTestType_IS_TRUE:
			return boolTest{x: x, want: True}, true
		case pg.BoolTestType_IS_NOT_TRUE:
			return boolTest{x: x, want: True, neg: true}, true
		case pg.BoolTestType_IS_FALSE:
			return boolTest{x: x, want: False}, true
		case pg.BoolTestType_IS_NOT_FALSE:
			return boolTest{x: x, want: False, neg: true}, true
		case pg.BoolTestType_IS_UNKNOWN:
			return boolTest{x: x, want: Null}, true
		case pg.BoolTestType_IS_NOT_UNKNOWN:
			return boolTest{x: x, want: Null, neg: true}, true
		}
	case n.GetColumnRef() != nil:
		col, ok := scopeColumn(n, scope)
		if !ok || scope.table.Columns[col].Kind != catalog.Bool {
			return nil, false
		}
		return boolCol{col: col}, true
	case n.GetAConst() != nil:
		c := n.GetAConst()
		if bv := c.GetBoolval(); bv != nil {
			if bv.Boolval {
				return constExpr(True), true
			}
			return constExpr(False), true
		}
	case n.GetAExpr() != nil:
		return compileAExpr(n.GetAExpr(), scope, sl)
	}
	return nil, false
}

func compileAExpr(e *pg.A_Expr, scope level, sl *slots) (Expr, bool) {
	op := operName(e.Name)
	switch e.Kind {
	case pg.A_Expr_Kind_AEXPR_OP:
		if op != "=" && op != "<>" && op != "!=" {
			return nil, false
		}
		eq := op == "="
		lc, lok := scopeColumn(e.Lexpr, scope)
		rc, rok := scopeColumn(e.Rexpr, scope)
		cols := scope.table.Columns
		switch {
		case lok && rok:
			if !cols[lc].Comparable || !cols[rc].Comparable || cols[lc].Kind != cols[rc].Kind {
				return nil, false
			}
			return colCmpExpr{a: lc, b: rc, eq: eq}, true
		case lok || rok:
			col, other := lc, e.Rexpr
			if rok {
				col, other = rc, e.Lexpr
			}
			c := cols[col]
			if !c.Comparable && c.Kind != catalog.Bool {
				return nil, false
			}
			o, ok := operandOf(other, c, sl)
			if !ok {
				return nil, false
			}
			return cmpExpr{col: col, eq: eq, rhs: o}, true
		}
	case pg.A_Expr_Kind_AEXPR_IN:
		col, ok := scopeColumn(e.Lexpr, scope)
		if !ok {
			return nil, false
		}
		c := scope.table.Columns[col]
		if !c.Comparable {
			return nil, false
		}
		list := e.Rexpr.GetList()
		if list == nil {
			return nil, false
		}
		var items []operand
		for _, it := range list.Items {
			o, ok := operandOf(it, c, sl)
			if !ok {
				return nil, false
			}
			items = append(items, o)
		}
		return inExpr{col: col, items: items, neg: op == "<>"}, true
	}
	return nil, false
}

func scopeColumn(n *pg.Node, scope level) (int, bool) {
	if n == nil {
		return 0, false
	}
	if tc := n.GetTypeCast(); tc != nil {
		return 0, false
	}
	cr := n.GetColumnRef()
	if cr == nil || isStar(cr) || !scope.owns(cr) {
		return 0, false
	}
	i := scope.table.ColumnIndex(lastField(cr))
	return i, i >= 0
}

// CanonSQL evaluates Slots for a unit's parameters. It names every
// parameter, since pgx's simple protocol refuses arguments the SQL does
// not use; an unused one is just a text value.
func (a *Analysis) CanonSQL() string {
	from := make([]string, len(a.Params))
	for i := range a.Params {
		from[i] = "$" + strconv.Itoa(i+1)
	}
	sql := "SELECT " + strings.Join(a.Slots, ", ")
	if len(from) > 0 {
		sql += " FROM (SELECT " + strings.Join(from, ", ") + ") p"
	}
	return sql
}

// slots collects a rule's operands (Analysis.Slots).
type slots struct {
	params int
	exprs  []string
}

func (s *slots) add(expr string) operand {
	if i := slices.Index(s.exprs, expr); i >= 0 {
		return operand(i)
	}
	s.exprs = append(s.exprs, expr)
	return operand(len(s.exprs) - 1)
}

// operandOf takes a parameter or constant compared with col. Postgres
// coerces it to col's type from context, so its slot casts it to exactly
// that type and takes the type's output text, the form the WAL carries.
// An explicit cast is accepted only to that same type: one with a type
// modifier (varchar(2) cuts the value) or to another type (compared in
// that type's semantics) leaves the predicate to Postgres.
func operandOf(n *pg.Node, col catalog.Column, sl *slots) (operand, bool) {
	if tc := n.GetTypeCast(); tc != nil {
		if !castIsType(tc.TypeName, col.Type) {
			return 0, false
		}
		n = tc.Arg
	}
	var lit string
	switch c := n.GetAConst(); {
	case n.GetParamRef() != nil:
		p := int(n.GetParamRef().Number)
		if p < 1 || p > sl.params {
			return 0, false
		}
		lit = "$" + strconv.Itoa(p)
	case c == nil || c.Isnull:
		return 0, false
	case c.GetSval() != nil:
		lit = Literal(c.GetSval().Sval)
	case c.GetIval() != nil:
		lit = strconv.Itoa(int(c.GetIval().Ival))
	case c.GetBoolval() != nil:
		lit = strconv.FormatBool(c.GetBoolval().Boolval)
	default:
		return 0, false
	}
	return sl.add("format('%s', " + lit + "::pg_catalog." + Ident(col.Type) + ")"), true
}

// castIsType reports whether a cast's target is the type named typname,
// with no modifier and no array bounds.
func castIsType(t *pg.TypeName, typname string) bool {
	if t == nil || len(t.Typmods) > 0 || len(t.ArrayBounds) > 0 || t.Setof || t.PctType {
		return false
	}
	var names []string
	for _, n := range t.Names {
		if s := n.GetString_(); s != nil {
			names = append(names, s.Sval)
		}
	}
	switch len(names) {
	case 1:
		return names[0] == typname
	case 2:
		return names[0] == "pg_catalog" && names[1] == typname
	}
	return false
}

// Access says who may want the rule: "public", the claims a token
// must grant, "$sub" (row-scoped or gated per principal), or both.
func (a *Analysis) Access() string {
	if a.Rule.Public {
		return "public"
	}
	var parts []string
	if len(a.Rule.Claims) > 0 {
		parts = append(parts, "claims: "+strings.Join(a.Rule.Claims, " or "))
	}
	switch {
	case a.subRows && a.subGate:
		parts = append(parts, "$sub rows + gate")
	case a.subRows:
		parts = append(parts, "$sub rows")
	case a.subGate:
		parts = append(parts, "$sub gate")
	}
	return strings.Join(parts, " + ")
}
