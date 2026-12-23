// Random rules against random writes: rules drawn from a grammar of what the
// engine accepts (nested IN, NOT IN, EXISTS, joins, aggregates, a view), each
// synced to clients of its own, and after every step every client compared
// with its rule run in Postgres. The tables are tiny and full of NULLs, so
// that conditions meet. Steps are one transaction or several at once, with
// savepoints and rollbacks; a table is replaced now and then.
//
//   pnpm sim rules [--seed N] [--rules 60] [--steps 400]
//
// A seed gives the same rules and the same writes; how concurrent
// transactions interleave is up to the run.
import { spawn } from 'node:child_process'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { parseArgs } from 'node:util'

import { introspect } from '@nightride/localsync-harness/catalog.ts'
import {
	buildEngine,
	HARNESS_SECRET,
	LocalsyncClient,
	PORT,
	yamlRules,
} from '@nightride/localsync-harness/localsync.ts'
import { Db, PG_URL } from '@nightride/localsync-harness/pg.ts'
import { Replica } from '@nightride/localsync-harness/replica.ts'
import { bind } from '@nightride/localsync-harness/rules.ts'

const { values } = parseArgs({
	options: {
		seed: { type: 'string' },
		rules: { type: 'string', default: '60' },
		steps: { type: 'string', default: '400' },
	},
})
const seed = values.seed ? Number(values.seed) : Math.floor(Math.random() * 2 ** 31)
const steps = Number(values.steps)
// Generous: only a mismatch waits this long.
const convergeMs = 8000

// mulberry32: small, fast, seedable.
let state = seed >>> 0
function rand(): number {
	state = (state + 0x6d2b79f5) >>> 0
	let t = state
	t = Math.imul(t ^ (t >>> 15), t | 1)
	t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
	return ((t ^ (t >>> 14)) >>> 0) / 4294967296
}
const int = (n: number) => Math.floor(rand() * n)
const pick = <T>(xs: readonly T[]): T => xs[int(xs.length)]!
const chance = (p: number) => rand() < p
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

// ---- rules ----

// Integer columns of each relation; all also have u, a user.
const COLS: Record<string, string[]> = {
	fz_item: ['id', 'a', 'b'],
	fz_link: ['id', 'a', 'b'],
	fz_grp: ['id', 'a', 'b'],
	fz_view: ['id', 'a', 'b'],
}
let aliases = 0
/** A relation in scope: its name there, its table, and whether it is alone. */
type Rel = { q: string; t: string; alone?: boolean }
const col = (r: Rel) => `${r.q}.${pick(COLS[r.t]!)}`
/** A column for use at the relation's own level: there its name can go. */
const own = (r: Rel) => (r.alone && chance(0.2) ? pick(COLS[r.t]!) : col(r))

function leaf(r: Rel, outer?: string): string {
	const options = [
		() => `${own(r)} = ${int(5)}`,
		() => `${own(r)} <> ${int(5)}`,
		() => `${own(r)} IS NULL`,
		() => `${own(r)} IS NOT NULL`,
		() => `${r.q}.u = $sub`,
		() => `${r.q}.u = $sub`,
		() => `${r.q}.u <> $sub`,
		() => `${own(r)} < ${own(r)}`,
		() => `coalesce(${own(r)}, 0) > ${int(4)}`,
		() => `${own(r)} IS DISTINCT FROM ${int(4)}`,
		() => (r.t === 'fz_grp' ? `${r.q}.f` : `${own(r)} IN (1, 3)`),
		() => (r.t === 'fz_grp' ? `NOT ${r.q}.f` : `${own(r)} NOT IN (1, NULL)`),
	]
	if (outer) options.push(() => `${own(r)} = ${outer}`)
	return pick(options)()
}

function cond(r: Rel, depth: number, outer?: string): string {
	if (depth <= 0) return leaf(r, outer)
	const next = () => cond(r, depth - 1, outer)
	return pick([
		() => leaf(r, outer),
		() => `(${next()} AND ${next()})`,
		() => `(${next()} OR ${next()})`,
		() => `NOT (${next()})`,
		() => inSub(col(r), depth - 1),
		() => inSub(col(r), depth - 1),
		() => inSub(col(r), depth - 1),
		() => exists(r, depth - 1),
		() => exists(r, depth - 1),
	])()
}

/** A FROM list, and the relation its subquery goes on with. */
function from(): { sql: string; r: Rel; joined: boolean } {
	const t = pick(Object.keys(COLS))
	if (chance(0.1)) return { sql: t, r: { q: t, t, alone: true }, joined: false }
	const r: Rel = { q: `t${++aliases}`, t }
	const o: Rel = { q: `t${++aliases}`, t: pick(['fz_item', 'fz_link', 'fz_grp']) }
	const a = `${r.t} ${r.q}`
	const b = `${o.t} ${o.q}`
	const [sql, joined] = pick<() => [string, boolean]>([
		() => [a, false],
		() => [a, false],
		() => [a, false],
		() => [a, false],
		() => [`${a} JOIN ${b} ON ${col(o)} = ${col(r)} AND ${leaf(o)}`, true],
		() => [`${a} JOIN ${b} USING (${pick(['a', 'b', 'u'])})`, true],
		() => [`${a} LEFT JOIN ${b} ON ${col(o)} = ${col(r)}`, true],
		() => [`${a}, ${b}`, true],
	])()
	r.alone = !joined
	return { sql, r, joined }
}

function inSub(c: string, depth: number): string {
	const { sql, r, joined } = from()
	const v = col(r)
	const where = chance(0.9) ? ` WHERE ${cond(r, depth, chance(0.15) ? c : undefined)}` : ''
	const sel = `SELECT ${v} FROM ${sql}${where}`
	return pick([
		() => `${c} IN (${sel})`,
		() => `${c} IN (${sel})`,
		() => `${c} NOT IN (${sel})`,
		() => `NOT (${c} IN (${sel}))`,
		() => `${c} = ANY (${sel})`,
		() => `${c} > ALL (${sel})`,
		() => `${c} = (SELECT max(${v}) FROM ${sql}${where})`,
		() => `(SELECT count(*) FROM ${sql}${where}) > 2`,
		() => `${c} IN (${sel} GROUP BY ${v} HAVING count(*) > 1)`,
		() => `${c} IN (${sel} UNION SELECT a FROM fz_grp WHERE u = $sub)`,
		// Ordered by all it depends on, so that every run picks the same.
		() => `${c} IN (${sel} ORDER BY ${r.q}.b, ${r.q}.id${joined ? `, ${v}` : ''} LIMIT 2)`,
	])()
}

function exists(outer: Rel, depth: number): string {
	const { sql, r } = from()
	const on = chance(0.8) ? `${col(r)} = ${col(outer)} AND ` : ''
	// Sometimes with a second condition on the outer row.
	const more = chance(0.3) ? `${col(r)} ${pick(['=', '=', '<>', '<'])} ${col(outer)} AND ` : ''
	return `${chance(0.4) ? 'NOT ' : ''}EXISTS (SELECT ${pick(['1', '*'])} FROM ${sql} WHERE ${on}${more}${cond(r, depth, chance(0.15) ? col(outer) : undefined)})`
}

function randomRule(): { sql: string; columns: string } {
	const columns = pick(['id, a, b, u, s', 'id, a, b, u, s', 'id, a', 'id, s'])
	const item: Rel = { q: 'fz_item', t: 'fz_item', alone: true }
	const where = chance(0.2)
		? // The usual shape of an access rule, two tables deep.
			`${col(item)} IN (SELECT l.${pick(COLS.fz_link!)} FROM fz_link l WHERE l.${pick(COLS.fz_link!)} IN (SELECT g.${pick(COLS.fz_grp!)} FROM fz_grp g WHERE g.u = $sub))`
		: cond(item, 2)
	const limit = chance(0.08) ? ' ORDER BY b NULLS FIRST, id LIMIT 3' : ''
	const list = columns.length > 5 ? '*' : columns
	return { sql: `SELECT ${list} FROM fz_item WHERE ${where}${limit}`, columns }
}

// ---- writes ----

const num = () => (chance(0.25) ? 'NULL' : String(int(5)))
const user = () => pick([`'u1'`, `'u1'`, `'u2'`, 'NULL'])
const key = () => int(9)

/** The statements of one change (more than one belong in one transaction). */
function change(): string[] {
	const t = pick(['fz_item', 'fz_link', 'fz_link', 'fz_grp', 'fz_grp'])
	const [last, value] =
		t === 'fz_grp' ? ['f', pick(['true', 'false', 'NULL'])] : ['s', pick([`'x'`, `'y'`, 'NULL'])]
	const id = key()
	const k = rand()
	if (k < 0.3)
		return [
			`INSERT INTO ${t} VALUES (${id}, ${num()}, ${num()}, ${user()}, ${value}) ON CONFLICT (id) DO NOTHING`,
		]
	if (k < 0.72) {
		const set = pick([`a = ${num()}`, `b = ${num()}`, `u = ${user()}`, `${last} = ${value}`])
		return [`UPDATE ${t} SET ${set} WHERE id = ${id}`]
	}
	if (k < 0.77)
		return [
			`UPDATE ${t} SET id = ${id} WHERE id = ${key()} AND NOT EXISTS (SELECT 1 FROM ${t} WHERE id = ${id})`,
		]
	if (k < 0.9) return [`DELETE FROM ${t} WHERE id = ${id}`]
	if (k < 0.97) {
		// What refers to a row, then the row; or the other way round.
		const both = [
			`DELETE FROM fz_link WHERE ${pick(['a', 'b'])} = ${id}`,
			`DELETE FROM fz_item WHERE id = ${id}`,
		]
		return chance(0.7) ? both : both.reverse()
	}
	return pick([
		() => [
			`TRUNCATE ${t}`,
			`INSERT INTO ${t} VALUES (${id}, ${num()}, ${num()}, ${user()}, ${value})`,
		],
		() => [`TRUNCATE ${t}`],
		() => [`UPDATE ${t} SET a = ${num()}`],
		() => [`DELETE FROM ${t}`],
	])()
}

type Txn = { sql: string[]; waits: number[] }
function transaction(concurrent: boolean): Txn {
	const sql = [`BEGIN${concurrent && chance(0.3) ? ' ISOLATION LEVEL REPEATABLE READ' : ''}`]
	for (let i = pick([1, 1, 1, 2, 4]); i > 0; i--) {
		if (chance(0.15)) sql.push('SAVEPOINT s', ...change(), 'ROLLBACK TO s')
		else sql.push(...change())
	}
	sql.push(chance(0.08) ? 'ROLLBACK' : 'COMMIT')
	return { sql, waits: sql.map(() => (concurrent && chance(0.3) ? int(10) : 0)) }
}

/** The item table again under its name, as a migration that rebuilds it does. */
const REPLACE = [
	'BEGIN',
	'CREATE TABLE fz_item_new (LIKE fz_item INCLUDING ALL)',
	'INSERT INTO fz_item_new SELECT * FROM fz_item WHERE id <> 3',
	'DROP TABLE fz_item',
	'ALTER TABLE fz_item_new RENAME TO fz_item',
	'COMMIT',
]

// ---- run ----

const db = new Db()
await db.query('DROP VIEW IF EXISTS fz_view')
await db.query('DROP TABLE IF EXISTS fz_item, fz_link, fz_grp')
await db.query('CREATE TABLE fz_item (id int PRIMARY KEY, a int, b int, u text, s text)')
await db.query('CREATE TABLE fz_link (id int PRIMARY KEY, a int, b int, u text, s text)')
await db.query('CREATE TABLE fz_grp (id int PRIMARY KEY, a int, b int, u text, f bool)')
await db.query(
	'CREATE VIEW fz_view AS SELECT l.id, l.a, g.b, g.u FROM fz_link l JOIN fz_grp g ON g.id = l.b WHERE g.f'
)

const rules = Array.from({ length: Number(values.rules) }, (_, i) => {
	const r = randomRule()
	const name = `r${i}`
	return { ...r, name, public: !r.sql.includes('$sub'), want: { rule: name } }
})
buildEngine()
const dir = mkdtempSync(path.join(tmpdir(), 'localsync-rules-'))
const rulesFile = path.join(dir, 'rules.yaml')
writeFileSync(rulesFile, yamlRules(rules))
const engine = spawn(
	path.resolve(import.meta.dirname, '../../bin/engine'),
	['serve', '--pg', PG_URL, '--rules', rulesFile, '--listen', `127.0.0.1:${PORT}`],
	{
		env: { ...process.env, LOCALSYNC_JWT_SECRET: HARNESS_SECRET },
		stdio: ['ignore', 'ignore', 'pipe'],
	}
)
let engineLog = ''
engine.stderr.on('data', (d: Buffer) => (engineLog = (engineLog + d.toString()).slice(-20_000)))
process.once('exit', () => {
	engine.kill('SIGKILL')
	rmSync(dir, { recursive: true, force: true })
})
for (const sig of ['SIGINT', 'SIGTERM'] as const) process.once(sig, () => process.exit(130))
while (!engineLog.includes('listening')) {
	if (engine.exitCode !== null)
		throw new Error(`the engine did not start: ${engineLog.slice(-2000)}`)
	await sleep(20)
}

const catalog = await introspect(db)
const clients = await Promise.all(
	rules.flatMap((rule) =>
		(rule.public ? ['u1'] : ['u1', 'u2']).map(async (sub) => {
			const replica = await Replica.open(catalog)
			const principal = { name: sub, sub }
			const sync = new LocalsyncClient(replica, principal, [bind(rule, principal, rule.want)], {})
			return {
				rule,
				sub,
				sync,
				held: () =>
					JSON.stringify(
						replica.db
							.selectArrays(`SELECT ${rule.columns} FROM fz_item ORDER BY id`)
							.map((r) => r.map((v) => (v === null ? null : String(v))))
					),
				oracle: `SELECT ${rule.columns} FROM (${rule.sql.replaceAll('$sub', `'${sub}'`)}) x ORDER BY id`,
			}
		})
	)
)

const recent: string[] = []
let compared = 0
/** Every client against Postgres; nothing writes meanwhile. */
async function check(): Promise<void> {
	const want = await Promise.all(
		clients.map(async (c) =>
			JSON.stringify((await db.query(c.oracle)).map((r) => Object.values(r)))
		)
	)
	compared += clients.length
	let left = clients.map((c, i) => ({ c, want: want[i]! }))
	const end = Date.now() + convergeMs
	for (;;) {
		left = left.filter((x) => x.c.held() !== x.want)
		if (!left.length) return
		if (Date.now() > end) break
		await sleep(4)
	}
	const { c, want: expected } = left[0]!
	console.log(`FAIL seed=${seed} ${left.length} of ${clients.length} clients differ from Postgres`)
	console.log(`  rule ${c.rule.name} for ${c.sub}: ${c.rule.sql}`)
	console.log(`  client   ${c.held()}`)
	console.log(`  postgres ${expected}`)
	console.log(`  reported ${JSON.stringify(c.sync.failedWants())}`)
	console.log(`  after    ${recent.slice(-3).join('\n           ')}`)
	process.exit(1)
}

async function run(t: Txn): Promise<void> {
	await db
		.tx(async (q) => {
			// db.tx has begun already.
			for (const [i, s] of t.sql.entries()) {
				if (s === 'COMMIT') return
				if (s === 'ROLLBACK') throw new Error('rolled back')
				if (s.startsWith('BEGIN')) {
					if (s !== 'BEGIN') await q('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
					await q(`SET LOCAL lock_timeout = '300ms'`)
				} else await q(s)
				if (t.waits[i]) await sleep(t.waits[i]!)
			}
		})
		// Deadlocks, serialisation failures and lock timeouts are expected.
		.catch((err: { code?: string; message: string }) => {
			const expected = ['40P01', '40001', '55P03', '23505'].includes(err.code ?? '')
			if (!expected && err.message !== 'rolled back') throw err
		})
}

await run({ sql: ['BEGIN', ...Array.from({ length: 30 }, change).flat(), 'COMMIT'], waits: [] })
await check()
for (let i = 1; i <= steps; i++) {
	const txns: Txn[] = i % 150 === 0 ? [{ sql: REPLACE, waits: [] }] : []
	if (!txns.length) {
		const n = chance(0.4) ? pick([2, 4, 6]) : 1
		for (let k = 0; k < n; k++) txns.push(transaction(n > 1))
	}
	recent.push(txns.map((t) => t.sql.join('; ')).join('  ||  '))
	await Promise.all(txns.map(run))
	await check()
}
console.log(
	`PASS seed=${seed} rules=${rules.length} clients=${clients.length} steps=${steps} comparisons=${compared}`
)
process.exit(0)
