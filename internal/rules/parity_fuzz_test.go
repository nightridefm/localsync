package rules

import (
	"context"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"github.com/nightridefm/localsync/internal/testdb"
)

// The row-local evaluator decides membership on WAL rows, Postgres on
// snapshots: wherever they disagree, a live change shows a row Postgres
// hides or drops one it shows. For any column, predicate, row value and
// parameter, the evaluator's verdict on the row as the WAL carries it,
// with operands canonicalised as a unit does (Analysis.Slots), must equal
// Postgres's, three-valued.
func FuzzRowEvalParity(f *testing.F) {
	values := []string{
		"", " ", "0", "-0", "+5", " 7 ", "007", "1_000", "0x10", "0o17", "0b101", "1.0", "1e3",
		"32767", "32768", "2147483648", "9223372036854775808", "NaN",
		"t", "f", "tru", "yes", "Y", "on", "of", "1", "TRUE ",
		"2024-02-29", "2024-2-29", "20240229", "epoch", "infinity", "2024-02-30", "0044-03-15 BC",
		"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "{A0EEBC99-9C0B4EF8-BB6D6BB9-BD380A11}", "a0eebc999c0b4ef8bb6d6bb9bd380a11",
		"ab", "ab  ", "AB", "x", "'", "\\", "é", "é",
	}
	for c := range parityCols {
		for o := range parityOps {
			for _, v := range values {
				f.Add(uint8(c), uint8(o), v, v)
			}
			f.Add(uint8(c), uint8(o), "ab", "ab  ")
			f.Add(uint8(c), uint8(o), "1000", "1_000")
			f.Add(uint8(c), uint8(o), "2024-02-29", "2024-2-29")
			f.Add(uint8(c), uint8(o), "t", "tru")
		}
	}
	c := fixtureCatalog(f)
	pool := testdb.Pool(f)
	f.Fuzz(func(t *testing.T, ci, oi uint8, rowVal, param string) {
		if !utf8.ValidString(rowVal) || !utf8.ValidString(param) || hasNUL(rowVal) || hasNUL(param) {
			return // Postgres text holds neither
		}
		col := parityCols[int(ci)%len(parityCols)]
		op := parityOps[int(oi)%len(parityOps)]
		where := strings.ReplaceAll(op, "%c", col)
		// The operand both as a client parameter and as a constant.
		for _, form := range []string{"$v", Literal(param)} {
			w := strings.ReplaceAll(where, "%v", form)
			a, err := Analyze(Rule{Name: "r", SQL: "SELECT * FROM kitchen_sink WHERE " + w, Public: true, ClientParams: []string{"v"}}, c)
			if err != nil || !a.Fast || a.Pred == nil {
				continue // Postgres decides every change: nothing to compare
			}
			checkParity(t, pool, a, col, w, rowVal, param)
		}
	})
}

// The comparable columns of the harness fixture, one per kind, and char(n).
var parityCols = []string{"owner", "code", "i2", "i4", "i8", "b", "d", "id"}

var parityOps = []string{
	"%c = %v",
	"%c <> %v",
	"%c IN (%v)",
	"%c NOT IN (%v)",
	"NOT (%c = %v)",
	"(%c = %v) IS NOT TRUE",
	"%c = %v OR %c IS NULL",
}

func checkParity(t *testing.T, pool interface {
	Begin(context.Context) (pgx.Tx, error)
}, a *Analysis, col, where, rowVal, param string) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	simple := pgx.QueryExecModeSimpleProtocol
	// The engine's session settings: they decide the WAL's text.
	if _, err := tx.Exec(ctx, `SET LOCAL TimeZone = 'UTC'; SET LOCAL DateStyle = 'ISO, YMD';
		CREATE TEMP TABLE kitchen_sink (LIKE public.kitchen_sink) ON COMMIT DROP`); err != nil {
		t.Fatal(err)
	}
	cols := map[string]string{"id": "gen_random_uuid()", "owner": "'o'"}
	cols[col] = "$1"
	var names, vals []string
	for n, v := range cols {
		names = append(names, n)
		vals = append(vals, v)
	}
	if _, err := tx.Exec(ctx, "SAVEPOINT s"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO kitchen_sink ("+strings.Join(names, ", ")+") VALUES ("+strings.Join(vals, ", ")+")", simple, rowVal); err != nil {
		return // not a value of the column's type
	}
	tbl := a.Table
	row := make(Row, len(tbl.Columns))
	var text *string
	if err := tx.QueryRow(ctx, "SELECT CASE WHEN "+Ident(col)+" IS NOT NULL THEN format('%s', "+Ident(col)+") END FROM kitchen_sink", simple).Scan(&text); err != nil {
		t.Fatal(err)
	}
	if text != nil {
		row[tbl.ColumnIndex(col)] = []byte(*text)
	}
	var verdict *bool
	pos := strings.ReplaceAll(where, "$v", "$1")
	if err := tx.QueryRow(ctx, "SELECT ("+pos+") FROM kitchen_sink", simple, param).Scan(&verdict); err != nil {
		return // Postgres rejects the operand: the unit fails as its query does
	}
	slotVals := make([]string, len(a.Slots))
	dst := make([]any, len(slotVals))
	for i := range slotVals {
		dst[i] = &slotVals[i]
	}
	if err := tx.QueryRow(ctx, a.CanonSQL(), simple, param).Scan(dst...); err != nil {
		t.Fatalf("%s with row %q, $v %q: Postgres evaluates it, but the slots fail: %v", where, rowVal, param, err)
	}
	want := Null
	if verdict != nil {
		want = False
		if *verdict {
			want = True
		}
	}
	if got := a.Pred.Eval(row, slotVals); got != want {
		t.Fatalf("%s with row %q (WAL %q), $v %q (slots %q): engine %v, Postgres %v", where, rowVal, row[tbl.ColumnIndex(col)], param, slotVals, got, want)
	}
}
