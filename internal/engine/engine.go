// Package engine is the localsync hub: it routes committed transactions to
// units, resolves restricted queries against spliced snapshots, and sends
// each client atomic frames up to its frontier (docs/design.md sections
// 2, 5, 6, 7). All state lives in one goroutine (Engine.loop).
package engine

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nightridefm/localsync/internal/catalog"
	"github.com/nightridefm/localsync/internal/repl"
	"github.com/nightridefm/localsync/internal/rules"
	"github.com/nightridefm/localsync/internal/wire"
)

type Config struct {
	PG        string
	Rules     []rules.Rule
	JWTSecret []byte
	// Audience the tokens must carry (default "localsync"). Distinct per
	// deployment when several share a secret (one engine per tenant
	// database), so a token for one is refused by the others.
	Audience    string
	Window      time.Duration
	Workers     int
	Publication string

	// Switches for optimisations. Each is a cache or shortcut over the core
	// (docs/design.md section 8): with it off the engine computes the same
	// result the slow way. `engine serve` sets them from LOCALSYNC_<NAME>=0.
	NoSplit       bool // LOCALSYNC_SPLIT: gates evaluated as subqueries, not units
	NoSnapCache   bool // LOCALSYNC_SNAP_CACHE: every join runs a snapshot query
	NoEqualSkip   bool // LOCALSYNC_EQUAL_SKIP: resend units whose checksum matches
	NoCompression bool // LOCALSYNC_WS_COMPRESSION: no permessage-deflate
	NoRouteIndex  bool // LOCALSYNC_ROUTE_INDEX: every changed row visits every unit of the rules on its table
	// Verify (LOCALSYNC_VERIFY=1): after every resolution, re-evaluate the
	// unit and log any difference from its incremental state.
	Verify bool
}

type metrics struct {
	txns, changes   int64
	wants, refused  int64
	snapshotQueries int64
	cacheHits       int64
	// commitLag: seconds from a transaction's commit in Postgres to the
	// engine routing it, for the last one routed.
	commitLag           float64
	sentBytes, sentMsgs atomic.Int64
}

type stats struct {
	snapshotQueries int // queries run to give a client a unit's snapshot
	cacheHits       int // snapshots served from the cache instead
}

type splitRule struct {
	body  *rules.Analysis
	gates []splitGate
}

type splitGate struct {
	a   *rules.Analysis
	neg bool
}

type depRef struct {
	a   *rules.Analysis
	occ *rules.Occurrence
}

// relCols maps a relation's columns to the catalog's (-1: not in it).
type relCols struct {
	// rel is the description this was made for. Postgres sends a new one
	// after any change to the table, even one that keeps the column count.
	rel *repl.Relation
	idx []int
	// gone marks catalog columns the relation no longer has (nil: none).
	// Their values are unknown, not NULL: a rule that filters on one must
	// ask Postgres, which refuses, rather than read `gone IS NULL` as TRUE.
	gone []bool
}

type txnRec struct {
	xid uint32
	lsn uint64
	at  time.Time
}

type Engine struct {
	cfg     Config
	pool    *pgxpool.Pool
	clients map[*Client]struct{}
	nextRef uint32
	budgets map[string]*unitBudget // by principal (spend)

	// epochState is everything tied to one replication slot. All of it is
	// a cache (docs/design.md section 2): setup replaces it whole.
	epochState

	results   chan *query
	work      chan job
	requests  chan func()
	roundBusy bool
	stats     *stats
	restarts  int // in-process restarts after a lost replication stream
	// watching: a table check is running; watchedAt: when the last ended.
	watching  bool
	watchedAt time.Time
	// m is for /metrics: monotonic across in-process restarts (stats is
	// per epoch). Loop-owned, except the atomics the writers add to.
	m       metrics
	fencing bool
	fenceAt time.Time
}

type epochState struct {
	// tables are the tables the rules read, as they were at the start.
	tables map[string]uint32
	// unloaded are the rules that did not load after an in-process restart,
	// and why (watchTables tries them again).
	unloaded map[string]string
	epoch    string // random id per slot; clients' haves name it
	stream   *repl.Stream
	cat      *catalog.Catalog

	analyses map[string]*rules.Analysis
	// splits: wantable rules served as a body unit plus gate units
	// (rules.Split). The derived analyses route like any other but are
	// never wantable themselves.
	splits  map[*rules.Analysis]*splitRule
	byTable map[string][]*rules.Analysis
	byDep   map[string][]depRef
	units   map[string]*Unit
	byRule  map[*rules.Analysis]map[*Unit]struct{}
	// index: per rule, its units by parameter value (routeIndex); derived
	// from byRule and the units' operands.
	index map[*rules.Analysis]*routeIndex

	start, head uint64
	// headEnd is the end of the last routed commit record. A query whose
	// snapshot LSN is at or before it cannot have missed a commit: every
	// WAL record before that point has been streamed (no fence needed).
	headEnd uint64
	ring    []txnRec
	// ringXid indexes ring commits by (32-bit) xid, for boundary().
	ringXid map[uint32]uint64
	// lastXid is the newest xid among them (xids wrap around).
	lastXid uint32
	// relMap caches, per relation, its column order -> catalog column index.
	relMap map[uint32]relCols

	// next collects queries for the next snapshot round; one round runs at
	// a time and every query in it shares one exported snapshot, so units
	// resolved together share their boundary B.
	next    []*query
	waiting []*query // results waiting for the stream to pass lsnS
	// delayed are retries of failed queries, run at their unit's retryAt.
	delayed []*query
}

func New(ctx context.Context, cfg Config) (*Engine, error) {
	if cfg.Window == 0 {
		cfg.Window = 5 * time.Minute
	}
	if cfg.Workers == 0 {
		cfg.Workers = 4
	}
	if cfg.Audience == "" {
		cfg.Audience = "localsync"
	}
	if cfg.Publication == "" {
		cfg.Publication = "localsync"
	}
	pcfg, err := pgxpool.ParseConfig(cfg.PG)
	if err != nil {
		return nil, err
	}
	pcfg.ConnConfig.RuntimeParams["TimeZone"] = "UTC"
	pcfg.ConnConfig.RuntimeParams["DateStyle"] = "ISO, YMD"
	// Restriction SQL quotes values as standard strings (rules.Literal),
	// and pgx's simple protocol relies on it too: never let the server or
	// a URL option turn it off.
	pcfg.ConnConfig.RuntimeParams["standard_conforming_strings"] = "on"
	pcfg.MaxConns = int32(cfg.Workers + 3)
	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		return nil, err
	}
	e := &Engine{
		cfg: cfg, pool: pool, clients: map[*Client]struct{}{}, budgets: map[string]*unitBudget{},
		results: make(chan *query, 1024), work: make(chan job), requests: make(chan func(), 1024),
	}
	if err := e.setup(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return e, nil
}

// setup starts an epoch: it loads the catalog and rules, installs the sync
// schema, manages the publication and replica identity, and opens a new
// replication slot. The previous epoch's state, if any, is dropped whole.
func (e *Engine) setup(ctx context.Context) error {
	var b [8]byte
	_, _ = rand.Read(b[:])
	e.epochState = epochState{
		epoch: hex.EncodeToString(b[:]),
		units: map[string]*Unit{}, byRule: map[*rules.Analysis]map[*Unit]struct{}{},
		relMap: map[uint32]relCols{}, ringXid: map[uint32]uint64{},
	}
	if _, err := e.pool.Exec(ctx, `
		CREATE SCHEMA IF NOT EXISTS sync;
		CREATE TABLE IF NOT EXISTS sync.fence (id int PRIMARY KEY, n bigint NOT NULL);
		INSERT INTO sync.fence VALUES (1, 0) ON CONFLICT DO NOTHING`); err != nil {
		return fmt.Errorf("sync schema: %w", err)
	}
	cat, err := catalog.Load(ctx, e.pool)
	if err != nil {
		return err
	}
	e.cat = cat
	e.analyses = map[string]*rules.Analysis{}
	e.unloaded = map[string]string{}
	e.byTable = map[string][]*rules.Analysis{}
	e.byDep = map[string][]depRef{}
	e.splits = map[*rules.Analysis]*splitRule{}
	tables := map[string]bool{}
	register := func(a *rules.Analysis) {
		e.byTable[a.Table.Name] = append(e.byTable[a.Table.Name], a)
		for i := range a.Occurrences {
			o := &a.Occurrences[i]
			e.byDep[o.Table] = append(e.byDep[o.Table], depRef{a: a, occ: o})
		}
		for _, d := range a.Deps {
			tables[d] = true
		}
	}
	for _, r := range e.cfg.Rules {
		a, err := rules.Analyze(r, cat)
		if err != nil && e.restarts == 0 {
			return fmt.Errorf("rule %s: %w", r.Name, err)
		}
		if err != nil {
			// Under a running engine the database changed (a table dropped):
			// that is no reason to stop serving the other rules.
			slog.Error("rule does not load any more; its wants are refused", "rule", r.Name, "err", err)
			e.unloaded[r.Name] = err.Error()
			continue
		}
		e.analyses[r.Name] = a
		// A split rule is served by its body and gate units only; its own
		// analysis is for access checks.
		sr := e.splitOf(ctx, a, cat)
		if sr == nil {
			register(a)
			slog.Info("rule", "name", r.Name, "table", a.Table.Name, "tier", a.Tier, "fast", a.Fast, "deps", a.Deps)
			continue
		}
		e.splits[a] = sr
		register(sr.body)
		for _, g := range sr.gates {
			register(g.a)
		}
		slog.Info("rule", "name", r.Name, "table", a.Table.Name, "tier", sr.body.Tier, "fast", sr.body.Fast, "deps", a.Deps, "gates", len(sr.gates))
	}
	// REPLICA IDENTITY FULL only where old values are read: tables inside
	// some rule's subqueries (restriction values, column pruning). A rule's
	// own table does not need it (units keep per-column hashes), and FULL
	// logs the whole detoasted old row on every update. Never
	// downgrade: another consumer of the table may need FULL.
	for t := range e.byDep {
		var ident string
		if err := e.pool.QueryRow(ctx, "SELECT relreplident::text FROM pg_class WHERE oid = $1::regclass", rules.Ident(t)).Scan(&ident); err != nil {
			return fmt.Errorf("replica identity %s: %w", t, err)
		}
		if ident == "f" {
			continue
		}
		if _, err := e.pool.Exec(ctx, "ALTER TABLE "+rules.Ident(t)+" REPLICA IDENTITY FULL"); err != nil {
			return fmt.Errorf("replica identity %s: %w", t, err)
		}
	}
	e.tables = map[string]uint32{}
	for t := range tables {
		if tbl, ok := cat.Table(t); ok {
			e.tables[t] = tbl.OID
		}
	}
	if err := e.openStream(ctx, tables); err != nil {
		return err
	}
	e.start = e.stream.Start
	e.head = e.stream.Start
	e.headEnd = e.stream.Start
	return nil
}

// openStream publishes tables and opens the replication slot. Engines on one
// database share the publication, and two run at once during a rolling
// deploy: while another one streams, tables are only added, or its clients
// would silently stop getting changes to those this one does not read. The
// lock is held until this engine's slot exists, so of two that start
// together the second sees the first. A session lock on its own connection:
// a transaction would hold up the creation of the slot.
func (e *Engine) openStream(ctx context.Context, tables map[string]bool) error {
	conn, err := e.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	const lock = "(hashtextextended('localsync publication', 0))"
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock"+lock); err != nil {
		return fmt.Errorf("publication lock: %w", err)
	}
	defer func() {
		uctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := conn.Exec(uctx, "SELECT pg_advisory_unlock"+lock); err != nil {
			_ = conn.Conn().Close(uctx) // closing the session releases it
		}
	}()
	var exists, others bool
	var published []string
	if err := conn.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1),
		       EXISTS (SELECT 1 FROM pg_replication_slots
		               WHERE database = current_database() AND active AND slot_name LIKE 'localsync\_%'),
		       ARRAY(SELECT c.relname::text FROM pg_publication p JOIN pg_publication_rel r ON r.prpubid = p.oid
		             JOIN pg_class c ON c.oid = r.prrelid JOIN pg_namespace n ON n.oid = c.relnamespace
		             WHERE p.pubname = $1 AND n.nspname = 'public')`, e.cfg.Publication).Scan(&exists, &others, &published); err != nil {
		return fmt.Errorf("publication: %w", err)
	}
	var names []string
	for t := range tables {
		if !others || !slices.Contains(published, t) {
			names = append(names, "public."+rules.Ident(t))
		}
	}
	slices.Sort(names)
	pub := " PUBLICATION " + rules.Ident(e.cfg.Publication)
	// Stored generated columns are left out by default.
	const generated = "(publish_generated_columns = stored)"
	var ddl []string
	switch {
	case !exists:
		ddl = []string{"CREATE" + pub + " FOR TABLE " + strings.Join(append(names, "sync.fence"), ", ") + " WITH " + generated}
	case !others:
		ddl = []string{"ALTER" + pub + " SET TABLE " + strings.Join(append(names, "sync.fence"), ", "), "ALTER" + pub + " SET " + generated}
	default:
		if len(names) > 0 {
			ddl = []string{"ALTER" + pub + " ADD TABLE " + strings.Join(names, ", ")}
		}
		ddl = append(ddl, "ALTER"+pub+" SET "+generated)
	}
	for _, q := range ddl {
		if _, err := conn.Exec(ctx, q); err != nil {
			return fmt.Errorf("publication: %w", err)
		}
	}
	e.stream, err = repl.Open(ctx, e.cfg.PG, "localsync_"+e.epoch, e.cfg.Publication)
	return err
}

// splitOf turns a rule's sharing proposal into analyses, or returns nil
// (the rule stays per principal) when any derived rule fails analysis or
// Postgres refuses it (an unqualified name in a gate that resolves to the
// outer table would change meaning once the gate stands alone).
func (e *Engine) splitOf(ctx context.Context, a *rules.Analysis, cat *catalog.Catalog) *splitRule {
	if a.Split == nil || e.cfg.NoSplit {
		return nil
	}
	check := func(r rules.Rule) *rules.Analysis {
		d, err := rules.Analyze(r, cat)
		if err != nil {
			slog.Info("rule not split", "rule", a.Rule.Name, "derived", r.Name, "err", err)
			return nil
		}
		conn, err := e.pool.Acquire(ctx)
		if err != nil {
			return nil
		}
		defer conn.Release()
		if _, err := conn.Conn().Prepare(ctx, "", d.SQL); err != nil {
			slog.Info("rule not split", "rule", a.Rule.Name, "derived", r.Name, "err", err)
			return nil
		}
		return d
	}
	sr := &splitRule{body: check(a.Split.Body)}
	if sr.body == nil {
		return nil
	}
	for _, g := range a.Split.Gates {
		d := check(g.Rule)
		if d == nil {
			return nil
		}
		sr.gates = append(sr.gates, splitGate{a: d, neg: g.Negated})
	}
	return sr
}

// Run drives the engine until ctx ends. A lost replication stream does not
// end it: the engine reconnects and starts a new epoch (restart).
func (e *Engine) Run(ctx context.Context) error {
	e.stats = &stats{}
	for range e.cfg.Workers {
		go func() {
			for j := range e.work {
				j.q.run(ctx, e.pool, j.snapID)
				j.done()
			}
		}()
	}
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case t, ok := <-e.stream.Txns:
			if !ok {
				err := e.stream.Err()
				if err == nil {
					err = errors.New("replication stream ended")
				}
				if err := e.restart(ctx, err); err != nil {
					return err
				}
				continue
			}
			e.route(t)
			e.afterChange()
		case q := <-e.results:
			e.waiting = append(e.waiting, q)
			e.afterChange()
		case fn := <-e.requests:
			fn()
			e.afterChange()
		case <-tick.C:
			e.watchTables(ctx)
			e.retryDue()
			e.prune()
			e.pruneSnapCache()
			e.afterChange()
			e.heartbeat()
		}
	}
}

// restart recovers from a lost replication stream inside the process, the
// same way a process restart would: engine state is a cache, so it is
// thrown away, a new slot is opened under a new epoch, and every client
// connection is closed cleanly, so clients reconnect at once. Retries with
// backoff until ctx ends.
func (e *Engine) restart(ctx context.Context, cause error) error {
	slog.Warn("replication stream lost; restarting in process", "err", cause)
	e.restarts++
	backoff := 250 * time.Millisecond
	for {
		err := e.setup(ctx)
		if err == nil {
			break
		}
		slog.Warn("restart: setup failed; retrying", "err", err, "in", backoff)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 10*time.Second)
	}
	// Queries still running belong to the old units; their results are
	// dropped (resolveWaiting and apply check that the unit is current).
	// roundBusy and fencing clear themselves when those finish. Clients
	// reconnect, and their WANTs carry the old epoch, so they reconcile by
	// checksum like any reconnect.
	for c := range e.clients {
		c.end()
	}
	slog.Info("restarted", "epoch", e.epoch, "clients", len(e.clients))
	return nil
}

// watchEvery is how often the engine checks that it still streams the
// tables its rules read.
const watchEvery = time.Second

// watchTables notices a table that was replaced (dropped and created again,
// or swapped by renaming) or taken out of the publication. The stream goes
// by the table's identity, not its name, so its changes would stop arriving
// with nothing to say so. The engine then starts over, as after a lost
// stream, and does the same when a rule that did not load (unloaded) would.
func (e *Engine) watchTables(ctx context.Context) {
	if e.watching || time.Since(e.watchedAt) < watchEvery {
		return
	}
	e.watching = true
	epoch, tables, unloaded := e.epoch, e.tables, e.unloaded
	go func() {
		moved, err := e.movedTables(ctx, tables)
		var back []string
		if err == nil && len(unloaded) > 0 {
			back, err = e.loadable(ctx, unloaded)
		}
		e.Do(func() {
			e.watching, e.watchedAt = false, time.Now()
			switch {
			case err != nil:
				slog.Debug("table check failed", "err", err)
			case e.epoch == epoch && len(moved)+len(back) > 0:
				slog.Warn("starting over", "tables_replaced_or_unpublished", moved, "rules_that_load_again", back)
				e.stream.Stop()
			}
		})
	}()
}

// movedTables lists the tables that are no longer the relation of that name,
// or not in the publication.
func (e *Engine) movedTables(ctx context.Context, tables map[string]uint32) ([]string, error) {
	names, oids := make([]string, 0, len(tables)), make([]uint32, 0, len(tables))
	for t, oid := range tables {
		names, oids = append(names, t), append(oids, oid)
	}
	rows, err := e.pool.Query(ctx, `
		SELECT w.name FROM unnest($1::text[], $2::oid[]) AS w(name, oid)
		WHERE NOT EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = w.oid AND c.relname = w.name
		                  AND c.relnamespace = 'public'::regnamespace)
		   OR NOT EXISTS (SELECT 1 FROM pg_publication_rel r JOIN pg_publication p ON p.oid = r.prpubid
		                  WHERE p.pubname = $3 AND r.prrelid = w.oid)
		ORDER BY 1`, names, oids, e.cfg.Publication)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// loadable lists the unloaded rules that would load now.
func (e *Engine) loadable(ctx context.Context, unloaded map[string]string) ([]string, error) {
	cat, err := catalog.Load(ctx, e.pool)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, r := range e.cfg.Rules {
		if unloaded[r.Name] == "" {
			continue
		}
		if _, err := rules.Analyze(r, cat); err == nil {
			names = append(names, r.Name)
		}
	}
	return names, nil
}

// Do runs fn on the engine goroutine.
func (e *Engine) Do(fn func()) { e.requests <- fn }

func (e *Engine) afterChange() {
	e.resolveWaiting()
	e.schedule()
	e.deliver()
	e.fenceIfNeeded()
}

// ---- routing ----

func (e *Engine) colsOf(rel *repl.Relation, t *catalog.Table) relCols {
	m, ok := e.relMap[rel.ID]
	if ok && m.rel == rel {
		return m
	}
	m = relCols{rel: rel, idx: make([]int, len(rel.Columns))}
	gone := make([]bool, len(t.Columns))
	for i, c := range t.Columns {
		gone[i] = !c.Virtual // never sent, and no rule reads one
	}
	for i, c := range rel.Columns {
		m.idx[i] = t.ColumnIndex(c)
		if m.idx[i] >= 0 {
			gone[m.idx[i]] = false
		}
	}
	if slices.Contains(gone, true) {
		m.gone = gone
	}
	e.relMap[rel.ID] = m
	return m
}

func rowOf(m relCols, t *catalog.Table, vals [][]byte) rules.Row {
	if vals == nil {
		return nil
	}
	row := make(rules.Row, len(t.Columns))
	for i, ci := range m.idx {
		if ci >= 0 && i < len(vals) {
			row[ci] = vals[i]
		}
	}
	return row
}

func (e *Engine) route(t *repl.Txn) {
	e.m.txns++
	e.m.changes += int64(len(t.Changes))
	if !t.Time.IsZero() {
		e.m.commitLag = time.Since(t.Time).Seconds()
	}
	touched := map[*Unit]struct{}{}
	var big map[scanKey][]*Unit
	if len(t.Changes) >= bigTxn && !e.cfg.NoRouteIndex {
		big = map[scanKey][]*Unit{}
	}
	for _, c := range t.Changes {
		if c.Rel == nil || c.Rel.Namespace != "public" {
			continue
		}
		tbl, ok := e.cat.Table(c.Rel.Name)
		if !ok {
			continue
		}
		if c.Kind == 'T' {
			e.truncated(tbl.Name, t.Commit, touched)
			continue
		}
		// An update with no old tuple (DEFAULT identity, key unchanged) says
		// nothing about the old values either: it is key-only too, so
		// nothing narrows it as if the row had not been there before.
		m := e.colsOf(c.Rel, tbl)
		ch := change{lsn: t.Commit, old: rowOf(m, tbl, c.Old), new: rowOf(m, tbl, c.New), unknown: m.gone, oldKeyOnly: c.OldKeyOnly || c.Kind == 'U' && c.Old == nil}
		if ch.new != nil && c.Unchanged != nil {
			// Unchanged TOAST values are not sent. A FULL old row has them;
			// otherwise (DEFAULT identity) they are unknown, and units keep a
			// member's stored column or fetch the row by key.
			ch.unknown = slices.Clone(m.gone)
			for i, unch := range c.Unchanged {
				if !unch || m.idx[i] < 0 {
					continue
				}
				if ch.old != nil && !ch.oldKeyOnly {
					ch.new[m.idx[i]] = ch.old[m.idx[i]]
					continue
				}
				if ch.unknown == nil {
					ch.unknown = make([]bool, len(tbl.Columns))
				}
				ch.unknown[m.idx[i]] = true
			}
		}
		// An update that leaves every column a rule reads unchanged cannot
		// change membership (Analysis.RefCols): content-only on the rule's
		// table, irrelevant on the tables inside its subqueries. It needs a
		// complete old row to tell.
		update := c.Kind == 'U' && ch.old != nil && !ch.oldKeyOnly && ch.new != nil
		for _, a := range e.byTable[tbl.Name] {
			r := ownRoute{c: ch, touched: touched, big: big}
			r.content = update && sameCols(ch.old, ch.new, a.RefCols[tbl.Name]) && !unknownIn(ch.unknown, a.RefCols[tbl.Name])
			e.own(&r, a)
		}
		for _, d := range e.byDep[tbl.Name] {
			if update && sameCols(ch.old, ch.new, d.a.RefCols[tbl.Name]) && !unknownIn(ch.unknown, d.a.RefCols[tbl.Name]) {
				continue
			}
			whole := ch.oldKeyOnly || unknownIn(ch.unknown, d.a.RefCols[tbl.Name])
			for u := range e.byRule[d.a] {
				if whole {
					// Tables inside subqueries are kept REPLICA IDENTITY FULL;
					// if one is not, the old values are missing, so re-evaluate.
					u.addRestriction(restriction{lsn: t.Commit, full: true})
					continue
				}
				u.depChange(t.Commit, d.occ, tbl, ch.old, ch.new)
			}
		}
	}
	for u := range touched {
		u.commit(t.Commit)
	}
	e.head = t.Commit
	e.headEnd = t.End
	e.ring = append(e.ring, txnRec{xid: t.Xid, lsn: t.Commit, at: time.Now()})
	if len(e.ringXid) == 0 || int32(t.Xid-e.lastXid) > 0 {
		e.lastXid = t.Xid
	}
	e.ringXid[t.Xid] = t.Commit
}

// truncated routes a TRUNCATE of a table.
func (e *Engine) truncated(table string, lsn uint64, touched map[*Unit]struct{}) {
	for _, a := range e.byTable[table] {
		for u := range e.byRule[a] {
			u.truncate(lsn)
			touched[u] = struct{}{}
		}
	}
	for _, d := range e.byDep[table] {
		for u := range e.byRule[d.a] {
			u.addRestriction(restriction{lsn: lsn, full: true})
		}
	}
}

func unknownIn(unknown []bool, cols []int) bool {
	if unknown == nil {
		return false
	}
	for _, i := range cols {
		if unknown[i] {
			return true
		}
	}
	return false
}

func sameCols(a, b rules.Row, cols []int) bool {
	for _, i := range cols {
		if string(a[i]) != string(b[i]) || (a[i] == nil) != (b[i] == nil) {
			return false
		}
	}
	return true
}

// ---- queries ----

func (e *Engine) schedule() {
	if e.roundBusy {
		return
	}
	// What could run: the queries asked for (new units, snapshots for
	// holds, retries), then every unit with restrictions pending.
	var ready []*Unit
	for _, u := range e.units {
		if u.inflight || u.state == creating || len(u.pending) == 0 {
			continue
		}
		ready = append(ready, u)
	}
	if len(e.next)+len(ready) == 0 {
		return
	}
	by := make([]string, 0, len(e.next)+len(ready))
	for _, q := range e.next {
		by = append(by, q.u.by)
	}
	for _, u := range ready {
		by = append(by, u.by)
	}
	qs := make([]*query, 0, len(by))
	for _, i := range roundOrder(by) {
		if i < len(e.next) {
			qs = append(qs, e.next[i])
		} else {
			qs = append(qs, e.pendingQuery(ready[i-len(e.next)]))
		}
	}
	e.next = nil
	for _, q := range qs {
		q.canon = !q.u.evaluable()
	}
	e.roundBusy = true
	go e.runRound(context.Background(), qs)
}

// pendingQuery is the query that resolves u's pending restrictions.
func (e *Engine) pendingQuery(u *Unit) *query {
	q := &query{u: u}
	for _, r := range u.pending {
		if r.end() > e.head {
			break
		}
		q.restr = append(q.restr, r)
		q.maxLSN = r.end()
		if r.full {
			q.full = true
		}
	}
	if q.full || !u.a.Fast && len(q.restr) > 64 {
		q.full = true
	}
	if u.a.Fast {
		// Fast units go pending on TRUNCATE and on fetches (a row entering with an unsent TOAST value). They buffer
		// their own changes meanwhile, which only a whole-unit evaluation
		// covers, so their queries are always full.
		q.full = true
	}
	u.inflight = true
	q.pend = true
	return q
}

// roundTime is how long a round goes on starting queries; what it has not
// started by then waits for the next round. Everything waits for a round
// to end (its results, and the next round with whatever was asked
// meanwhile), so a round must not last as long as one principal can make
// it by queueing thousands of queries. Long enough that one client's units
// still resolve together (docs/design.md section 6): hundreds of ordinary
// queries.
const roundTime = time.Second

// roundOrder is the order a round starts its candidates in; by names the
// principal each one's unit was created for. Principals take turns, those
// with the least queued first, each with its earlier candidates first: a
// round that runs out of time has started the same number for everyone
// who had that many, and has finished those who asked for little.
func roundOrder(by []string) []int {
	groups := map[string][]int{}
	var subs []string
	for i, sub := range by {
		if groups[sub] == nil {
			subs = append(subs, sub)
		}
		groups[sub] = append(groups[sub], i)
	}
	sort.SliceStable(subs, func(i, j int) bool { return len(groups[subs[i]]) < len(groups[subs[j]]) })
	order := make([]int, 0, len(by))
	for k := 0; len(subs) > 0; k++ {
		// Sorted by length: those with nothing left are at the front.
		for len(subs) > 0 && k >= len(groups[subs[0]]) {
			subs = subs[1:]
		}
		for _, sub := range subs {
			order = append(order, groups[sub][k])
		}
	}
	return order
}

// requeue takes back a query its round did not start.
func (e *Engine) requeue(q *query) {
	if e.units[q.u.key] != q.u {
		return // dropped meanwhile
	}
	if q.pend {
		// Made again from what is pending by then.
		q.u.inflight = false
		return
	}
	e.next = append(e.next, q)
}

type job struct {
	q      *query
	snapID string
	done   func()
}

// runRound runs queries in one snapshot: a leader transaction exports it
// and every worker imports it, so all results share S, lsnS and B. It
// starts them in order for roundTime; the rest go back (requeue).
func (e *Engine) runRound(ctx context.Context, qs []*query) {
	var unrun []*query
	defer e.Do(func() {
		for _, q := range unrun {
			e.requeue(q)
		}
		e.roundBusy = false
	})
	finish := func() {
		for _, q := range qs {
			e.results <- q
		}
	}
	if len(qs) == 1 {
		done := make(chan struct{})
		e.work <- job{q: qs[0], done: func() { close(done) }}
		<-done
		finish()
		return
	}
	err := pgx.BeginTxFunc(ctx, e.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var id, snap, lsn string
		if err := tx.QueryRow(ctx, "SELECT pg_export_snapshot(), pg_current_snapshot()::text, pg_current_wal_insert_lsn()::text").Scan(&id, &snap, &lsn); err != nil {
			return err
		}
		sn, err := parseSnapshot(snap)
		if err != nil {
			return err
		}
		l, err := parseLSN(lsn)
		if err != nil {
			return err
		}
		var wg sync.WaitGroup
		until := time.Now().Add(roundTime)
		for i, q := range qs {
			// Sending waits for a free worker, so this is where time passes.
			if i > 0 && time.Now().After(until) {
				qs, unrun = qs[:i], qs[i:]
				break
			}
			q.snap, q.lsnS = sn, l
			wg.Add(1)
			e.work <- job{q: q, snapID: id, done: wg.Done}
		}
		wg.Wait()
		return nil
	})
	if err != nil {
		for _, q := range qs {
			if q.err == nil {
				q.err = err
			}
		}
	}
	finish()
}

func (e *Engine) createUnit(a *rules.Analysis, params []string, key, by string) *Unit {
	e.nextRef++
	u := &Unit{key: key, ref: e.nextRef, a: a, params: params, by: by, members: map[string][]uint64{}, regHead: e.head}
	u.proj = newProjection(a.Table, a.Columns)
	u.qproj = queryProjection(u.proj)
	e.units[key] = u
	if e.byRule[a] == nil {
		e.byRule[a] = map[*Unit]struct{}{}
	}
	e.byRule[a][u] = struct{}{}
	e.indexAdd(u)
	u.inflight = true
	e.next = append(e.next, &query{u: u, full: true})
	return u
}

func (e *Engine) dropUnit(u *Unit) {
	delete(e.units, u.key)
	delete(e.byRule[u.a], u)
	e.indexDrop(u)
}

// boundary computes B for a query whose snapshot was taken at lsnS, once
// the stream has passed it. ok is false for an irregular snapshot.
func (e *Engine) boundary(q *query) (uint64, bool) {
	// The ring is in commit order. B is the newest visible commit below
	// lsnS: scan back from lsnS (only in-progress or later transactions sit
	// on top of it, so this stops quickly).
	b := e.start
	i := sort.Search(len(e.ring), func(i int) bool { return e.ring[i].lsn >= q.lsnS })
	for i--; i >= 0; i-- {
		if q.snap.visible(e.ring[i].xid) {
			b = e.ring[i].lsn
			break
		}
	}
	// Irregular: an invisible commit below B. A transaction is decoded once
	// its commit record is written, and visible only later (long after, when
	// it waits for a synchronous standby). It is then in the snapshot's
	// in-progress list, or, with no later one finished yet, past its xmax.
	below := func(xid uint32) bool {
		lsn, ok := e.ringXid[xid]
		return ok && lsn < b
	}
	for xid := range q.snap.xip {
		if below(uint32(xid)) {
			return 0, false
		}
	}
	for xid := uint32(q.snap.xmax); int32(e.lastXid-xid) >= 0; xid++ {
		if below(xid) {
			return 0, false
		}
	}
	return b, true
}

func (e *Engine) resolveWaiting() {
	keep := e.waiting[:0]
	for _, q := range e.waiting {
		if q.err == nil && !e.passed(q.lsnS) {
			keep = append(keep, q)
			continue
		}
		e.resolve(q)
	}
	e.waiting = keep
}

func (e *Engine) retry(q *query, full bool) {
	n := &query{u: q.u, full: full || q.full, use: q.use, restr: q.restr, maxLSN: q.maxLSN}
	e.next = append(e.next, n)
}

func (e *Engine) resolve(q *query) {
	u := q.u
	if e.units[u.key] != u {
		return // dropped meanwhile
	}
	if q.use == forVerify {
		e.verifyResult(q)
		return
	}
	if q.err != nil {
		e.failed(q)
		return
	}
	if u.vals == nil && q.vals != nil {
		e.indexDrop(u)
		u.vals = q.vals
		e.indexAdd(u)
	}
	u.failures, u.err = 0, ""
	b, regular := e.boundary(q)
	slog.Debug("resolve", "unit", u.key[:min(len(u.key), 40)], "full", q.full, "use", q.use, "b", b, "regular", regular,
		"lsnS", q.lsnS, "head", e.head, "headEnd", e.headEnd, "maxLSN", q.maxLSN, "rows", len(q.res), "xmin", q.snap.xmin, "xmax", q.snap.xmax, "xip", len(q.snap.xip))
	if !regular || b < q.maxLSN || (u.state == creating && q.use != forHolds && b < u.regHead) {
		e.retry(q, false)
		return
	}
	if q.use == forHolds {
		e.resolveSnapshot(q, b)
		return
	}
	if !q.full {
		for _, r := range u.pending {
			if r.lsn > b {
				break
			}
			if r.end() > q.maxLSN {
				// Committed before B but not included in the restriction:
				// re-evaluate the whole unit, which covers everything up to
				// its own boundary and therefore always resolves.
				e.retry(q, true)
				return
			}
		}
	}
	e.apply(q, b)
	if e.cfg.Verify {
		e.next = append(e.next, &query{u: u, full: true, use: forVerify})
	}
}

// failAfter: consecutive failures after which a unit's holds stop waiting
// for it. The first failure is retried before anyone is told: a dropped
// connection is not worth emptying a client's data for.
const failAfter = 2

// failed records a failed query and schedules its retry. The unit stays
// inflight (or its snapshot query in flight) meanwhile, so nothing else
// queries it; from failAfter on its holds leave their clients' frontiers
// and are reported (checkFailures), so one bad unit stalls no one else.
func (e *Engine) failed(q *query) {
	u := q.u
	u.failures++
	u.err = q.err.Error()
	backoff := min(250*time.Millisecond<<min(u.failures-1, 8), 30*time.Second)
	u.retryAt = time.Now().Add(backoff)
	slog.Error("query failed", "unit", u.key, "failures", u.failures, "retry_in", backoff, "err", q.err)
	// The retry is a whole-unit evaluation: it covers every restriction
	// pending by then, however many arrived meanwhile.
	e.delayed = append(e.delayed, &query{u: u, full: true, use: q.use})
}

// retryDue moves failed queries whose time has come to the next round.
func (e *Engine) retryDue() {
	now := time.Now()
	keep := e.delayed[:0]
	for _, q := range e.delayed {
		switch {
		case e.units[q.u.key] != q.u:
		case now.Before(q.u.retryAt):
			keep = append(keep, q)
		default:
			e.next = append(e.next, q)
		}
	}
	e.delayed = keep
}

// verifyResult compares a whole-unit evaluation with the unit's own state
// (Config.Verify): a differential check of the incremental paths against
// the definition.
func (e *Engine) verifyResult(q *query) {
	u := q.u
	if e.units[u.key] != u || q.err != nil || u.state != ready {
		return
	}
	b, regular := e.boundary(q)
	// Comparable only if the unit's state is its state at b: nothing
	// pending, and no history after b.
	if !regular || len(u.pending) > 0 || u.inflight || (len(u.hist) > 0 && u.hist[len(u.hist)-1].lsn > b) || len(u.buffered) > 0 {
		return
	}
	want := map[string]uint64{}
	for _, r := range q.res {
		want[r.key] = rowSum(r.hashes)
	}
	var bad []string
	for key, hs := range u.members {
		var h uint64
		for _, x := range hs {
			h += x
		}
		if w, ok := want[key]; !ok {
			bad = append(bad, "extra "+hex.EncodeToString([]byte(key)))
		} else if w != h {
			bad = append(bad, "stale "+hex.EncodeToString([]byte(key)))
		}
	}
	for key := range want {
		if _, ok := u.members[key]; !ok {
			bad = append(bad, "missing "+hex.EncodeToString([]byte(key)))
		}
	}
	if len(bad) > 0 {
		slog.Error("VERIFY MISMATCH", "unit", u.key, "b", b, "head", e.head, "rows", bad)
	}
}

// apply installs a query result as the unit's state at b.
func (e *Engine) apply(q *query, b uint64) {
	u := q.u
	creatingNow := u.state == creating
	// The unit was last known just before its first pending restriction.
	gapFrom := u.known(e.head)
	if len(u.pending) > 0 {
		gapFrom = u.pending[0].lsn - 1
	}
	if q.full {
		seen := make(map[string]bool, len(q.res))
		for _, r := range q.res {
			seen[r.key] = true
			u.putRow(r.key, r.row, r.hashes)
		}
		for key := range u.members {
			if !seen[key] {
				u.remove(key)
			}
		}
	} else {
		covered := map[string]bool{}
		for _, r := range q.res {
			covered[r.key] = true
			if r.member {
				u.putRow(r.key, r.row, r.hashes)
			} else {
				u.remove(r.key)
			}
		}
		for _, r := range q.restr {
			for _, key := range r.pks {
				if !covered[key] {
					u.remove(key)
				}
			}
		}
	}
	if creatingNow {
		// The creation result is the unit's starting point, not a change.
		u.cur = nil
		u.state = ready
		u.created = b
		u.histFrom = b
		u.histCount = len(u.members)
		e.snapshotWaiters(u, b, q)
	} else {
		u.commitResolution(gapFrom, b)
	}
	u.resolved(b)
	u.inflight = false
	if len(u.pending) == 0 {
		buf := u.buffered
		u.buffered = nil
		for _, c := range buf {
			if c.lsn > b {
				// ownChange, not fastChange: a replayed change may need a
				// fetch, after which the rest must buffer again.
				u.ownChange(c)
				u.commit(c.lsn)
			}
		}
	}
}

// ---- holds and snapshots ----

// snapshotWaiters hands a fresh full result at b to holds waiting on u.
// Creation results are cached even when no client waits.
func (e *Engine) snapshotWaiters(u *Unit, b uint64, q *query) {
	ops, sum := snapshotOps(u, q)
	e.cacheSnapshot(u, b, ops, sum)
	for _, h := range u.waiters {
		if b < h.c.cursor {
			// The client moved past this snapshot; take a newer one.
			e.requestSnapshot(h)
			continue
		}
		h.setSnapshot(b, ops, sum)
	}
	u.waiters = slices.DeleteFunc(u.waiters, func(h *Hold) bool { return h.phase != holdWaiting })
}

// snapshotOps turns a full result into PUT ops sharing its encoded rows.
func snapshotOps(u *Unit, q *query) ([]opRec, uint64) {
	ops := make([]opRec, len(q.res))
	var sum uint64
	for i, r := range q.res {
		sum += wire.MemberHash(rowSum(r.hashes))
		ops[i] = opRec{key: r.key, op: wire.Op{Kind: wire.OpPut, Bytes: r.row}}
	}
	return ops, sum
}

func (e *Engine) resolveSnapshot(q *query, b uint64) {
	u := q.u
	u.snapIn = false
	if b < u.created {
		e.retry(q, true)
		u.snapIn = true
		return
	}
	e.snapshotWaiters(u, b, q)
	if len(u.waiters) > 0 && !u.snapIn {
		u.snapIn = true
		e.next = append(e.next, &query{u: u, full: true, use: forHolds})
	}
}

func (e *Engine) requestSnapshot(h *Hold) {
	u := h.u
	if s := u.snap; s != nil && u.state == ready && s.b >= h.c.cursor && u.histFrom <= s.b && u.valid(s.b) == s.b {
		// Warm unit: hand over the cached snapshot; the unit's history after
		// s.b brings the client to the present. No query.
		e.stats.cacheHits++
		e.m.cacheHits++
		h.setSnapshot(s.b, s.ops, s.sum)
		u.waiters = slices.DeleteFunc(u.waiters, func(x *Hold) bool { return x == h })
		return
	}
	h.phase = holdWaiting
	if !slices.Contains(u.waiters, h) {
		u.waiters = append(u.waiters, h)
	}
	if u.state == creating || u.snapIn {
		return
	}
	u.snapIn = true
	e.stats.snapshotQueries++
	e.m.snapshotQueries++
	e.next = append(e.next, &query{u: u, full: true, use: forHolds})
}

// cachedSnap is a unit's most recent full snapshot, kept briefly so clients
// joining a warm unit (reconnects after a deploy, a team opening the same
// project) need no query. Rows share the query result's encoded bytes.
type cachedSnap struct {
	b     uint64
	ops   []opRec
	sum   uint64
	at    time.Time
	bytes int
}

const (
	snapCacheTTL    = time.Minute
	snapCacheBudget = 256 << 20
)

func (e *Engine) cacheSnapshot(u *Unit, b uint64, ops []opRec, sum uint64) {
	if e.cfg.NoSnapCache || u.snap != nil && u.snap.b >= b {
		return
	}
	u.snap = &cachedSnap{b: b, ops: ops, sum: sum, at: time.Now(), bytes: opBytes(ops)}
}

// pruneSnapCache drops expired or uncovered snapshots, then the oldest
// until the cache fits its budget.
func (e *Engine) pruneSnapCache() {
	var live []*Unit
	total := 0
	for _, u := range e.units {
		s := u.snap
		if s == nil {
			continue
		}
		if time.Since(s.at) > snapCacheTTL || u.histFrom > s.b {
			u.snap = nil
			continue
		}
		live = append(live, u)
		total += s.bytes
	}
	if total <= snapCacheBudget {
		return
	}
	sort.Slice(live, func(i, j int) bool { return live[i].snap.at.Before(live[j].snap.at) })
	for _, u := range live {
		if total <= snapCacheBudget {
			break
		}
		total -= u.snap.bytes
		u.snap = nil
	}
}

// ---- fences and pruning ----

// passed reports whether every commit before lsn has been routed.
func (e *Engine) passed(lsn uint64) bool {
	return e.head >= lsn || lsn <= e.headEnd
}

// fenceIfNeeded writes to sync.fence when a result waits for the stream to
// pass its snapshot LSN and nothing else is moving the stream.
func (e *Engine) fenceIfNeeded() {
	need := false
	for _, q := range e.waiting {
		if !e.passed(q.lsnS) {
			need = true
		}
	}
	if !need || (e.fencing && time.Since(e.fenceAt) < time.Second) {
		return
	}
	e.fencing, e.fenceAt = true, time.Now()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := e.pool.Exec(ctx, "UPDATE sync.fence SET n = n + 1 WHERE id = 1"); err != nil {
			slog.Warn("fence", "err", err)
		}
		e.Do(func() { e.fencing = false })
	}()
}

// maxHistBytes bounds the history one unit keeps for catch-up.
const maxHistBytes = 32 << 20

// prune drops history no client needs, old ring entries, and budgets that
// have refilled.
func (e *Engine) prune() {
	now := time.Now()
	for sub, b := range e.budgets {
		if b.left+now.Sub(b.at).Seconds()*newUnitRate >= newUnitBurst {
			delete(e.budgets, sub)
		}
	}
	cutoff := now.Add(-e.cfg.Window)
	i := 0
	for i < len(e.ring) && e.ring[i].at.Before(cutoff) {
		i++
	}
	if i > 0 {
		e.start = max(e.start, e.ring[i-1].lsn)
		for _, t := range e.ring[:i] {
			if e.ringXid[t.xid] == t.lsn {
				delete(e.ringXid, t.xid)
			}
		}
		e.ring = slices.Clone(e.ring[i:])
	}
	minCursor := map[*Unit]uint64{}
	for c := range e.clients {
		for _, h := range c.holds {
			for _, u := range h.units() {
				cur, ok := minCursor[u]
				if !ok || c.cursor < cur {
					minCursor[u] = c.cursor
				}
			}
		}
	}
	var idle []*Unit
	cut := map[*Unit]bool{} // history dropped that a client still needs
	for _, u := range e.units {
		// A failing unit waits for its retry, not a result: it may go.
		droppable := u.holds <= 0 && !u.idleSince.IsZero() && (!u.inflight || u.failures > 0)
		if droppable && u.idleSince.Before(cutoff) {
			e.dropUnit(u)
			continue
		}
		if droppable {
			idle = append(idle, u)
		}
		keepFrom := e.start
		if cur, ok := minCursor[u]; ok && cur < keepFrom {
			keepFrom = cur
		}
		j := 0
		for j < len(u.hist) && u.hist[j].lsn <= keepFrom {
			j++
		}
		// Bounded in bytes too: past the cap the oldest entries go even if a
		// lagging client still needs them; that client gets a fresh snapshot
		// of the unit instead (below).
		bytes := u.histBytes
		for k := 0; k < j; k++ {
			bytes -= opBytes(u.hist[k].ops)
		}
		for j < len(u.hist) && bytes > maxHistBytes {
			bytes -= opBytes(u.hist[j].ops)
			j++
		}
		if j > 0 {
			keepFrom = max(keepFrom, u.hist[j-1].lsn)
			u.histCount = u.hist[j-1].count
		}
		u.histBytes = bytes
		if j > 0 {
			u.hist = slices.Clone(u.hist[j:])
		}
		if keepFrom <= u.histFrom {
			continue
		}
		u.histFrom = keepFrom
		if cur, ok := minCursor[u]; ok && cur < keepFrom {
			cut[u] = true
		}
	}
	if len(cut) > 0 {
		for c := range e.clients {
			for _, h := range c.holds {
				if cut[h.u] && h.delivered() && c.cursor < h.u.histFrom {
					h.phase = holdWaiting
					e.requestSnapshot(h)
				}
			}
		}
	}
	// Lingering units are a cache for reconnects: past maxIdleUnits the
	// oldest go early.
	if len(idle) > maxIdleUnits {
		slices.SortFunc(idle, func(a, b *Unit) int { return a.idleSince.Compare(b.idleSince) })
		for _, u := range idle[:len(idle)-maxIdleUnits] {
			e.dropUnit(u)
		}
	}
}

// maxIdleUnits bounds the units kept in memory that no client holds.
const maxIdleUnits = 10_000
