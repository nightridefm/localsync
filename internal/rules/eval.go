package rules

// Tri is SQL three-valued logic.
type Tri int8

const (
	False Tri = iota
	True
	Null
)

func and(a, b Tri) Tri {
	if a == False || b == False {
		return False
	}
	if a == Null || b == Null {
		return Null
	}
	return True
}

func or(a, b Tri) Tri {
	if a == True || b == True {
		return True
	}
	if a == Null || b == Null {
		return Null
	}
	return False
}

func not(a Tri) Tri {
	switch a {
	case True:
		return False
	case False:
		return True
	}
	return Null
}

// Row is one tuple in Postgres text output form; nil is NULL.
type Row [][]byte

// Expr is a compiled row-local predicate. vals are the unit's canonical
// operand values (Analysis.Slots), evaluated by Postgres once per unit.
type Expr interface {
	Eval(row Row, vals []string) Tri
}

// operand is the non-column side of a comparison: an index into vals,
// which hold Postgres's output text for that parameter or constant as the
// compared column's type, so it compares with WAL values bytewise.
type operand int

func (o operand) resolve(vals []string) (string, bool) {
	if int(o) >= len(vals) {
		return "", false
	}
	return vals[o], true
}

type andExpr []Expr

func (e andExpr) Eval(r Row, p []string) Tri {
	out := True
	for _, x := range e {
		out = and(out, x.Eval(r, p))
		if out == False {
			return False
		}
	}
	return out
}

// EqConjunct finds `col = operand` in e or among its top-level AND
// conjuncts, for an operand ok accepts: e is TRUE on a row only when the
// row's col is, bytewise, the unit's value for that operand. That is what
// lets units be looked up by the value instead of each evaluating e.
func EqConjunct(e Expr, ok func(operand int) bool) (col, op int, found bool) {
	switch x := e.(type) {
	case cmpExpr:
		if x.eq && ok(int(x.rhs)) {
			return x.col, int(x.rhs), true
		}
	case andExpr:
		for _, c := range x {
			if col, op, found = EqConjunct(c, ok); found {
				return col, op, true
			}
		}
	}
	return 0, 0, false
}

type orExpr []Expr

func (e orExpr) Eval(r Row, p []string) Tri {
	out := False
	for _, x := range e {
		out = or(out, x.Eval(r, p))
		if out == True {
			return True
		}
	}
	return out
}

type notExpr struct{ x Expr }

func (e notExpr) Eval(r Row, p []string) Tri { return not(e.x.Eval(r, p)) }

type constExpr Tri

func (e constExpr) Eval(Row, []string) Tri { return Tri(e) }

// cmpExpr is `col = operand` or `col <> operand` on a comparable column.
type cmpExpr struct {
	col int
	eq  bool
	rhs operand
}

func (e cmpExpr) Eval(r Row, p []string) Tri {
	v := r[e.col]
	if v == nil {
		return Null
	}
	rhs, ok := e.rhs.resolve(p)
	if !ok {
		return Null
	}
	if (string(v) == rhs) == e.eq {
		return True
	}
	return False
}

// colCmpExpr is `a = b` between two comparable columns of the same kind.
type colCmpExpr struct {
	a, b int
	eq   bool
}

func (e colCmpExpr) Eval(r Row, _ []string) Tri {
	if r[e.a] == nil || r[e.b] == nil {
		return Null
	}
	if (string(r[e.a]) == string(r[e.b])) == e.eq {
		return True
	}
	return False
}

// inExpr is `col [NOT] IN (operands)` with SQL NULL semantics.
type inExpr struct {
	col   int
	items []operand
	neg   bool
}

func (e inExpr) Eval(r Row, p []string) Tri {
	v := r[e.col]
	if v == nil {
		return Null
	}
	out := False
	for _, it := range e.items {
		rhs, ok := it.resolve(p)
		if !ok {
			out = Null
			continue
		}
		if string(v) == rhs {
			out = True
			break
		}
	}
	if e.neg {
		return not(out)
	}
	return out
}

type nullTest struct {
	col    int
	isNull bool
}

func (e nullTest) Eval(r Row, _ []string) Tri {
	if (r[e.col] == nil) == e.isNull {
		return True
	}
	return False
}

// boolCol is a bare boolean column used as a predicate.
type boolCol struct{ col int }

func (e boolCol) Eval(r Row, _ []string) Tri {
	v := r[e.col]
	if v == nil {
		return Null
	}
	if len(v) == 1 && v[0] == 't' {
		return True
	}
	return False
}

// boolTest is `x IS [NOT] TRUE / FALSE / UNKNOWN`: never NULL.
type boolTest struct {
	x    Expr
	want Tri
	neg  bool
}

func (e boolTest) Eval(r Row, p []string) Tri {
	got := e.x.Eval(r, p) == e.want
	if got != e.neg {
		return True
	}
	return False
}
