package rules

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/nightridefm/localsync/internal/catalog"
	"github.com/nightridefm/localsync/internal/testdb"
)

// The harness fixture (ts/harness/src/fixture.ts) is the schema under test.
func fixtureCatalog(t testing.TB) *catalog.Catalog {
	t.Helper()
	p := testdb.Pool(t)
	c, err := catalog.Load(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := c.Table("task"); !ok {
		t.Skip("harness fixture not created yet (run the harness once)")
	}
	return c
}

const visibleProjects = `SELECT id FROM project WHERE org_id IN (SELECT org_id FROM member WHERE user_id = $sub)`

func analyze(t *testing.T, c *catalog.Catalog, sql string, clientParams ...string) *Analysis {
	t.Helper()
	// Rules here test analysis; those with no principal are open on purpose.
	public := !strings.Contains(sql, "$sub") && len(clientParams) == 0
	a, err := Analyze(Rule{Name: "r", SQL: sql, Public: public, ClientParams: clientParams}, c)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return a
}

func TestAccess(t *testing.T) {
	c := fixtureCatalog(t)
	for _, tc := range []struct {
		rule   Rule
		access string // "" = rejected, with err containing why
		why    string
	}{
		{Rule{SQL: `SELECT * FROM tag`}, "", "no access declared"},
		{Rule{SQL: `SELECT * FROM tag`, Public: true}, "public", ""},
		{Rule{SQL: `SELECT * FROM tag`, Claims: []string{"admin", "curator"}}, "claims: admin or curator", ""},
		{Rule{SQL: `SELECT * FROM tag`, Public: true, Claims: []string{"admin"}}, "", "public and claims"},
		{Rule{SQL: `SELECT * FROM member WHERE user_id = $sub`}, "$sub rows", ""},
		{Rule{SQL: `SELECT * FROM tag WHERE EXISTS (SELECT 1 FROM member WHERE user_id = $sub)`}, "$sub gate", ""},
		// Not on the fast path (NOT IN): the gate must still read as one,
		// never as row scoping.
		{Rule{SQL: `SELECT * FROM task WHERE id NOT IN (SELECT task_id FROM comment WHERE body = 'x') AND EXISTS (SELECT 1 FROM member WHERE user_id = $sub)`}, "$sub gate", ""},
		{Rule{SQL: `SELECT * FROM task WHERE project_id IN (SELECT id FROM project WHERE org_id IN (SELECT org_id FROM member WHERE user_id = $sub)) OR title = $sub`}, "$sub rows", ""},
		{Rule{SQL: `SELECT * FROM member WHERE user_id = $sub AND EXISTS (SELECT 1 FROM member m WHERE m.user_id = $sub AND m.role = 'admin')`}, "$sub rows + gate", ""},
		{Rule{SQL: `SELECT * FROM member WHERE user_id = $sub`, Claims: []string{"staff"}}, "claims: staff + $sub rows", ""},
		// An admin may want any project: claims constrain the parameter.
		{Rule{SQL: `SELECT * FROM task WHERE project_id = $project`, Claims: []string{"admin"}, ClientParams: []string{"project"}}, "claims: admin", ""},
		{Rule{SQL: `SELECT * FROM task WHERE project_id = $project`, ClientParams: []string{"project"}}, "", "not constrained"},
	} {
		tc.rule.Name = "r"
		a, err := Analyze(tc.rule, c)
		if tc.access == "" {
			if !errors.Is(err, ErrRejected) || !strings.Contains(err.Error(), tc.why) {
				t.Errorf("%+v: %v (want %q)", tc.rule, err, tc.why)
			}
			continue
		}
		if err != nil {
			t.Errorf("%+v: %v", tc.rule, err)
			continue
		}
		if a.Access() != tc.access {
			t.Errorf("%+v: access %q, want %q", tc.rule, a.Access(), tc.access)
		}
	}
}

func TestClaimsYAML(t *testing.T) {
	rs, err := Parse([]byte(`
rules:
  one: {sql: SELECT * FROM tag, claims: admin}
  many: {sql: SELECT * FROM tag, claims: [admin, curator]}
groups:
  g:
    claims: staff
    rules:
      grouped: SELECT * FROM tag
`))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string][]string{}
	for _, r := range rs {
		got[r.Name] = r.Claims
	}
	if !slices.Equal(got["one"], []string{"admin"}) || !slices.Equal(got["many"], []string{"admin", "curator"}) || !slices.Equal(got["grouped"], []string{"staff"}) {
		t.Fatalf("claims %v", got)
	}
}

func occ(a *Analysis, table string) *Occurrence {
	for i := range a.Occurrences {
		if a.Occurrences[i].Table == table {
			return &a.Occurrences[i]
		}
	}
	return nil
}

func TestFastRules(t *testing.T) {
	c := fixtureCatalog(t)
	for _, sql := range []string{
		`SELECT * FROM tag`,
		`SELECT * FROM member WHERE user_id = $sub`,
		`SELECT * FROM kitchen_sink WHERE owner = $sub AND (b IS NULL OR b) AND i4 IN (1, 2)`,
		`SELECT id, title FROM task WHERE done = true AND txn_tag IS NOT NULL`,
	} {
		a := analyze(t, c, sql)
		if !a.Fast || a.Tier != 1 {
			t.Errorf("%s: fast=%v tier=%d notes=%v", sql, a.Fast, a.Tier, a.Notes)
		}
	}
}

func TestEvalThreeValued(t *testing.T) {
	c := fixtureCatalog(t)
	a := analyze(t, c, `SELECT * FROM kitchen_sink WHERE owner = $sub AND (b IS NULL OR b)`)
	tbl := a.Table
	row := make(Row, len(tbl.Columns))
	set := func(col, v string) { row[tbl.ColumnIndex(col)] = []byte(v) }
	set("owner", "alice")
	if got := a.Pred.Eval(row, []string{"alice"}); got != True {
		t.Errorf("b NULL: %v", got)
	}
	set("b", "f")
	if got := a.Pred.Eval(row, []string{"alice"}); got != False {
		t.Errorf("b false: %v", got)
	}
	set("b", "t")
	if got := a.Pred.Eval(row, []string{"bob"}); got != False {
		t.Errorf("other owner: %v", got)
	}
}

func TestChainRestrictions(t *testing.T) {
	c := fixtureCatalog(t)
	a := analyze(t, c, `SELECT * FROM task WHERE project_id IN (`+visibleProjects+`)`)
	if a.Fast || a.Tier != 2 {
		t.Fatalf("fast=%v tier=%d", a.Fast, a.Tier)
	}
	m := occ(a, "member")
	if m == nil || m.Full || m.ValueCol != "org_id" || m.Narrow == nil {
		t.Fatalf("member occurrence: %+v", m)
	}
	if got, want := m.Restriction([]string{"o1"}), `r."project_id" IN (SELECT "id" FROM "project" WHERE "org_id" IN ('o1'))`; got != want {
		t.Errorf("member restriction:\n got %s\nwant %s", got, want)
	}
	p := occ(a, "project")
	if got, want := p.Restriction([]string{"p1", "p'2"}), `r."project_id" IN ('p1', 'p''2')`; got != want {
		t.Errorf("project restriction: %s", got)
	}
	// Narrowing: the member level predicate is user_id = $sub.
	mt, _ := c.Table("member")
	row := make(Row, len(mt.Columns))
	row[mt.ColumnIndex("user_id")] = []byte("alice")
	if m.Narrow.Eval(row, []string{"alice"}) != True || m.Narrow.Eval(row, []string{"bob"}) != False {
		t.Error("member narrowing")
	}
}

func TestThreeLevelsAndExists(t *testing.T) {
	c := fixtureCatalog(t)
	a := analyze(t, c, `SELECT * FROM comment WHERE task_id IN (SELECT id FROM task WHERE project_id IN (`+visibleProjects+`))`)
	m := occ(a, "member")
	want := `r."task_id" IN (SELECT "id" FROM "task" WHERE "project_id" IN (SELECT "id" FROM "project" WHERE "org_id" IN ('o1')))`
	if got := m.Restriction([]string{"o1"}); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	e := analyze(t, c, `SELECT * FROM task t WHERE EXISTS (SELECT 1 FROM project p WHERE p.id = t.project_id AND p.archived = false)`)
	po := occ(e, "project")
	if po == nil || po.Full || po.ValueCol != "id" || po.Narrow == nil {
		t.Fatalf("exists occurrence: %+v", po)
	}
	if got := po.Restriction([]string{"x"}); got != `r."project_id" IN ('x')` {
		t.Errorf("exists restriction %s", got)
	}
}

func TestGateAndNotIn(t *testing.T) {
	c := fixtureCatalog(t)
	a := analyze(t, c, `SELECT * FROM task WHERE project_id = $project AND EXISTS (SELECT 1 FROM member WHERE user_id = $sub AND role = 'admin')`, "project")
	m := occ(a, "member")
	if m == nil || !m.Full || m.Narrow == nil {
		t.Fatalf("gate occurrence %+v", m)
	}
	// Unsplit, the gate is an ordinary subquery; split, the body is a fast
	// rule and the gate a rule of its own that reads $sub alone (pgx
	// refuses unused arguments).
	if a.Split == nil || len(a.Split.Gates) != 1 {
		t.Fatalf("gated rule not split: %+v", a.Split)
	}
	if b, err := Analyze(a.Split.Body, c); err != nil || !b.Fast {
		t.Errorf("body %q: fast=%v err=%v", a.Split.Body.SQL, b != nil && b.Fast, err)
	}
	if g, err := Analyze(a.Split.Gates[0].Rule, c); err != nil || !slices.Equal(g.Params, []string{"sub"}) {
		t.Errorf("gate %q: params %v err=%v", a.Split.Gates[0].Rule.SQL, g.Params, err)
	}
	n := analyze(t, c, `SELECT * FROM task WHERE id NOT IN (SELECT task_id FROM comment WHERE body = 'hide')`)
	if o := occ(n, "comment"); o == nil || !o.NullSensitive || o.Full {
		t.Errorf("not in occurrence %+v", o)
	}
}

func TestRejected(t *testing.T) {
	c := fixtureCatalog(t)
	for sql, why := range map[string]string{
		`SELECT * FROM task WHERE title = now()::text`:                    "not IMMUTABLE",
		`SELECT * FROM task WHERE done AND current_user = 'x'`:            "changes without writes",
		`SELECT id, upper(title) FROM task`:                               "plain columns",
		`SELECT title FROM task`:                                          "primary key",
		`SELECT * FROM task JOIN project ON project.id = task.project_id`: "exactly one table",
		`SELECT * FROM task WHERE project_id = $project`:                  "not constrained",
	} {
		var cp []string
		if strings.Contains(sql, "$project") {
			cp = []string{"project"}
		}
		_, err := Analyze(Rule{Name: "r", SQL: sql, ClientParams: cp}, c)
		if !errors.Is(err, ErrRejected) || !strings.Contains(err.Error(), why) {
			t.Errorf("%s: %v (want %q)", sql, err, why)
		}
	}
}

func TestRefCols(t *testing.T) {
	c := fixtureCatalog(t)
	a := analyze(t, c, `SELECT * FROM task WHERE project_id IN (`+visibleProjects+`)`)
	names := func(table string) []string {
		tbl, _ := c.Table(table)
		var out []string
		for _, i := range a.RefCols[table] {
			out = append(out, tbl.Columns[i].Name)
		}
		return out
	}
	// title, done, txn_tag on task, name/archived on project and role on
	// member can never change membership, so updates to them are pruned.
	// Matching is by name, so member.id is included because project.id is
	// referenced: an over-approximation, which is always safe.
	for table, want := range map[string]string{"task": "id,project_id", "project": "id,org_id", "member": "id,org_id,user_id"} {
		if got := strings.Join(names(table), ","); got != want {
			t.Errorf("%s: %s, want %s", table, got, want)
		}
	}
}

// An operand's cast is evaluated on the row only when it is the compared
// column's own type: a modifier changes the value, another type changes the
// comparison, and char(n) compares ignoring the padding the WAL carries.
func TestOperandCasts(t *testing.T) {
	c := fixtureCatalog(t)
	for _, tc := range []struct {
		where string
		fast  bool
	}{
		{"i8 = $v", true},
		{"i8 = $v::int8", true},
		{"i8 = $v::bigint", true},
		{"i8 = $v::pg_catalog.int8", true},
		{"i8 = $v::numeric", false},
		{"i4 = $v::int8", false},
		{"owner = $v::text", true},
		{"owner = $v::varchar", false},
		{"note = $v::varchar(2)", false},
		{"owner = 'x'::text", true},
		{"code = $v", false},
		{"id = $v::uuid[]", false},
	} {
		a := analyze(t, c, "SELECT * FROM kitchen_sink WHERE owner = $sub AND "+tc.where, "v")
		if a.Fast != tc.fast {
			t.Errorf("%s: fast=%v, want %v (slots %q)", tc.where, a.Fast, tc.fast, a.Slots)
		}
	}
}

// Columns read without a column reference count too: pruning an update of
// one would leave a revoked row with the client.
func TestRefColsUnnamed(t *testing.T) {
	c := fixtureCatalog(t)
	for _, tc := range []struct {
		sql, table, col string
		read            bool
	}{
		{`SELECT * FROM project WHERE id IN (SELECT p.id FROM project p JOIN member m USING (org_id) WHERE m.user_id = $sub)`, "member", "org_id", true},
		{`SELECT * FROM project WHERE id IN (SELECT p.id FROM project p JOIN member m USING (org_id) WHERE m.user_id = $sub)`, "member", "role", false},
		{`SELECT * FROM task WHERE id IN (SELECT c.task_id FROM comment c NATURAL JOIN project_tag WHERE body = $sub)`, "project_tag", "tag_id", true},
		{`SELECT * FROM task WHERE title IN (SELECT m.z FROM member AS m(w, x, y, z) WHERE m.y = $sub)`, "member", "role", true},
		{`SELECT * FROM task WHERE title = $sub AND EXISTS (SELECT 1 FROM member m WHERE m.org_id = task.project_id AND m IS NOT NULL)`, "member", "role", true},
		{`SELECT * FROM task WHERE title = $sub AND EXISTS (SELECT * FROM member m WHERE m.org_id = task.project_id)`, "member", "role", false},
		{`SELECT * FROM task ORDER BY title LIMIT 3`, "task", "title", true},
		{`SELECT * FROM task ORDER BY title LIMIT 3`, "task", "done", false},
		{`SELECT * FROM task ORDER BY 3 LIMIT 3`, "task", "title", true},
	} {
		a := analyze(t, c, tc.sql)
		tbl, _ := c.Table(tc.table)
		if got := slices.Contains(a.RefCols[tc.table], tbl.ColumnIndex(tc.col)); got != tc.read {
			t.Errorf("%s: %s.%s read = %v, want %v", tc.sql, tc.table, tc.col, got, tc.read)
		}
	}
}

func TestNotInNulls(t *testing.T) {
	c := fixtureCatalog(t)
	a := analyze(t, c, `SELECT * FROM kitchen_sink WHERE note NOT IN (SELECT label FROM tag)`)
	if got, want := occ(a, "tag").Restriction([]string{"x"}), `r."note" IN ('x') OR r."note" IS NULL`; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
	a = analyze(t, c, `SELECT * FROM task WHERE id IN (SELECT task_id FROM comment WHERE txn_tag NOT IN (SELECT label FROM tag))`)
	if got, want := occ(a, "tag").Restriction([]string{"x"}), `r."id" IN (SELECT "task_id" FROM "comment" WHERE "txn_tag" IN ('x') OR "txn_tag" IS NULL)`; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
	// NOT IN inside NOT IN: both lists are sensitive to a NULL.
	a = analyze(t, c, `SELECT * FROM task WHERE title NOT IN (SELECT body FROM comment WHERE txn_tag NOT IN (SELECT label FROM tag))`)
	if o := occ(a, "comment"); o.Full || !o.NullSensitive {
		t.Errorf("outer list %+v", o)
	}
	if o := occ(a, "tag"); !o.Full {
		t.Errorf("below a NOT IN %+v", o)
	}
}

// Rows and values Postgres does not replicate as the rule sees them.
func TestNotReplicated(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Pool(t)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `
		CREATE TABLE nr_part (id int PRIMARY KEY) PARTITION BY RANGE (id);
		CREATE TABLE nr_leaf PARTITION OF nr_part DEFAULT;
		CREATE TABLE nr_parent (id int PRIMARY KEY);
		CREATE TABLE nr_child () INHERITS (nr_parent);
		CREATE TABLE nr_gen (id int PRIMARY KEY, a int, s int GENERATED ALWAYS AS (a) STORED, v int GENERATED ALWAYS AS (a) VIRTUAL);
		CREATE TABLE nr_other (id int PRIMARY KEY, v int)`); err != nil {
		t.Fatal(err)
	}
	c, err := catalog.Load(ctx, tx)
	if err != nil {
		t.Fatal(err)
	}
	if g, _ := c.Table("nr_gen"); g.Columns[2].Virtual || !g.Columns[3].Virtual {
		t.Fatalf("generated columns %+v", g.Columns)
	}
	for sql, why := range map[string]string{
		`SELECT * FROM nr_part`:   "partitioned",
		`SELECT * FROM nr_parent`: "child tables",
		`SELECT * FROM nr_other WHERE id IN (SELECT id FROM nr_part)`: "partitioned",
		`SELECT * FROM nr_leaf`:                   "",
		`SELECT * FROM nr_gen`:                    "virtual",
		`SELECT id, v FROM nr_gen`:                "virtual",
		`SELECT id FROM nr_gen WHERE v = 1`:       "virtual",
		`SELECT id, a, s FROM nr_gen WHERE s = 1`: "",
		`SELECT * FROM nr_other WHERE id IN (SELECT id FROM nr_gen WHERE v = 1)`:        "virtual",
		`SELECT id FROM nr_gen WHERE id IN (SELECT o.id FROM nr_other o WHERE o.v = 1)`: "",
	} {
		_, err := Analyze(Rule{Name: "r", SQL: sql, Public: true}, c)
		if (why == "") != (err == nil) || err != nil && !strings.Contains(err.Error(), why) {
			t.Errorf("%s: %v (want %q)", sql, err, why)
		}
	}
}

// Whether a row is within a LIMIT is never decided on the row alone.
func TestLimitIsNotFast(t *testing.T) {
	c := fixtureCatalog(t)
	for _, sql := range []string{
		`SELECT * FROM task ORDER BY title LIMIT 3`,
		`SELECT * FROM task WHERE title = 'x' ORDER BY title LIMIT 3`,
		`SELECT * FROM task WHERE EXISTS (SELECT 1 FROM member WHERE user_id = $sub) ORDER BY title LIMIT 3`,
	} {
		a := analyze(t, c, sql)
		if a.Fast || a.Tier != 3 {
			t.Errorf("%s: fast=%v tier %d", sql, a.Fast, a.Tier)
		}
		if a.Split != nil {
			if b, err := Analyze(a.Split.Body, c); err != nil || b.Fast {
				t.Errorf("body %s: %v, fast", a.Split.Body.SQL, err)
			}
		}
	}
}

// A change to a table inside a subquery must reach the rule, whatever else
// the subquery says about the outer row.
func TestCorrelatedConditionsKeepTheirTable(t *testing.T) {
	c := fixtureCatalog(t)
	for _, sql := range []string{
		`SELECT * FROM task WHERE project_id IN (SELECT m.org_id FROM member m WHERE m.role = 'x' OR m.user_id = task.title)`,
		`SELECT * FROM task WHERE EXISTS (SELECT 1 FROM member m WHERE m.org_id = task.project_id AND m.user_id = task.title)`,
		`SELECT * FROM task WHERE NOT EXISTS (SELECT 1 FROM member m WHERE m.org_id = task.project_id AND m.role <> task.title)`,
		`SELECT * FROM task WHERE project_id IN (SELECT p.id FROM project p WHERE EXISTS (SELECT 1 FROM member m WHERE m.org_id = p.org_id AND m.user_id = task.title))`,
	} {
		a, err := Analyze(Rule{Name: "r", SQL: sql, Public: true}, c)
		if err != nil {
			t.Errorf("%s: %v", sql, err)
			continue
		}
		for _, d := range a.Deps {
			if d != a.Table.Name && !slices.ContainsFunc(a.Occurrences, func(o Occurrence) bool { return o.Table == d }) {
				t.Errorf("%s: changes to %s reach nothing", sql, d)
			}
		}
	}
}

// Whose column a name means decides what a change is tested on. An alias
// hides its table's name; an inner table hides an outer one of its name.
func TestSelfJoinNames(t *testing.T) {
	c := fixtureCatalog(t)
	for sql, want := range map[string]struct{ full, narrow bool }{
		// Linked by project_id; the second condition is on the outer row.
		`SELECT * FROM task WHERE EXISTS (SELECT 1 FROM task o WHERE o.project_id = task.project_id AND o.title = task.title)`: {false, false},
		// The outer row only: nothing links, nothing narrows.
		`SELECT * FROM task WHERE EXISTS (SELECT 1 FROM task o WHERE o.title <> task.title)`: {true, false},
		// Both sides are the inner table's.
		`SELECT * FROM task WHERE EXISTS (SELECT 1 FROM task WHERE title = task.id::text)`:        {true, false},
		`SELECT * FROM task WHERE EXISTS (SELECT 1 FROM task WHERE project_id = task.project_id)`: {true, true},
		`SELECT * FROM task WHERE EXISTS (SELECT 1 FROM task WHERE task.title = 'x')`:             {true, true},
	} {
		a, err := Analyze(Rule{Name: "r", SQL: sql, Public: true}, c)
		if err != nil {
			t.Errorf("%s: %v", sql, err)
			continue
		}
		if len(a.Occurrences) != 1 || a.Occurrences[0].Full != want.full || (a.Occurrences[0].Narrow != nil) != want.narrow {
			t.Errorf("%s: %+v", sql, a.Occurrences)
		}
	}
}
