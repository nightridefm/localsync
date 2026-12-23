// The capability catalogue (docs/design.md section 13), one
// scenario per capability. Each returns a short note for the matrix
// (timings, bytes) or throws Fail.
import { randomUUID } from 'node:crypto'

import { seedSink, seedWorld } from '../fixture.ts'
import { diff, formatDiff } from '../oracle.ts'
import { Ctx, Fail, type Scenario } from '../scenario.ts'
import type { Query } from '../pg.ts'

const ALL = ['members', 'projects', 'tasks', 'comments', 'project_tags', 'tags', 'sink']

async function tags(q: Query, projects: string[]): Promise<void> {
	const ids = [randomUUID(), randomUUID(), randomUUID()]
	for (const [i, id] of ids.entries()) await q('INSERT INTO tag VALUES ($1, $2)', [id, `tag ${i}`])
	for (const p of projects)
		await q('INSERT INTO project_tag VALUES ($1, $2, $3)', [randomUUID(), p, ids[0]])
}

/** Inserts a task+comment pair in one transaction, tagged identically. */
async function insertPair(ctx: Ctx, project: string): Promise<{ task: string; comment: string }> {
	const task = randomUUID()
	const comment = randomUUID()
	const tag = `pair:${randomUUID()}`
	await ctx.write(async (q) => {
		await q(`INSERT INTO task (id, project_id, title, txn_tag) VALUES ($1, $2, 'pair', $3)`, [
			task,
			project,
			tag,
		])
		await q(`INSERT INTO comment VALUES ($1, $2, 'pair', $3)`, [comment, task, tag])
	})
	return { task, comment }
}

async function retagPair(ctx: Ctx, pair: { task: string; comment: string }): Promise<void> {
	const tag = `pair:${randomUUID()}`
	await ctx.write(async (q) => {
		await q('UPDATE task SET txn_tag = $2 WHERE id = $1', [pair.task, tag])
		await q('UPDATE comment SET txn_tag = $2 WHERE id = $1', [pair.comment, tag])
	})
}

/** Counts replica states where a task/comment pair disagrees (torn transaction). */
function pairViolations(conn: {
	client: { replica: { db: { selectValue(sql: string): unknown } } }
}): number {
	const db = conn.client.replica.db
	return Number(
		db.selectValue(`SELECT
			(SELECT count(*) FROM task t LEFT JOIN comment c ON c.task_id = t.id AND c.txn_tag LIKE 'pair:%'
			 WHERE t.txn_tag LIKE 'pair:%' AND c.txn_tag IS NOT t.txn_tag) +
			(SELECT count(*) FROM comment c LEFT JOIN task t ON t.id = c.task_id
			 WHERE c.txn_tag LIKE 'pair:%' AND t.txn_tag IS NOT c.txn_tag)`)
	)
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

/** A table of the scenario's own (it drops it), known to client and oracle. */
async function probeTable(ctx: Ctx, columns: string): Promise<string> {
	const t = `ddl_probe_${randomUUID().slice(0, 8)}`
	await ctx.db.query(`CREATE TABLE ${t} (${columns})`)
	await ctx.refreshCatalog()
	return t
}

export const catalogue: Scenario[] = [
	{
		id: '1',
		title: 'initial snapshot == oracle, all types',
		async run(ctx) {
			const p = ctx.principal()
			await ctx.write(async (q) => {
				const w = await seedWorld(q, {
					orgs: 2,
					projects: 2,
					tasks: 20,
					comments: 2,
					memberOf: [[p.sub], []],
				})
				await tags(q, w.projects)
				await seedSink(q, p.sub)
				await seedSink(q, 'someone-else')
			})
			const c = await ctx.connect(p, ALL)
			return `${await ctx.converge(c)}ms`
		},
	},
	{
		id: '2',
		title: 'live insert / update / delete',
		async run(ctx) {
			const p = ctx.principal()
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, { orgs: 1, projects: 1, tasks: 5, comments: 1, memberOf: [[p.sub]] })
			})
			const c = await ctx.connect(p, ['tasks', 'comments'])
			await ctx.converge(c)
			const id = randomUUID()
			const times: number[] = []
			await ctx.write(`INSERT INTO task (id, project_id, title) VALUES ($1, $2, 'new')`, [
				id,
				w.projects[0],
			])
			times.push(await ctx.converge(c))
			await ctx.write(`UPDATE task SET title = 'renamed', done = true WHERE id = $1`, [id])
			times.push(await ctx.converge(c))
			await ctx.write(`UPDATE comment SET body = 'edited' WHERE task_id = $1`, [w.tasks[0]])
			times.push(await ctx.converge(c))
			await ctx.write('DELETE FROM task WHERE id = $1', [id])
			times.push(await ctx.converge(c))
			return `converge ms: ${times.join(', ')}`
		},
	},
	{
		id: '3',
		title: 'snapshot under concurrent writes: no dupes / gaps',
		async run(ctx) {
			const p = ctx.principal()
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, {
					orgs: 1,
					projects: 2,
					tasks: 1000,
					comments: 0,
					memberOf: [[p.sub]],
				})
			})
			let stop = false
			let n = 0
			const writer = (async () => {
				while (!stop) {
					const project = w.projects[n % 2]
					await ctx.db.tx(async (q) => {
						await q(
							`INSERT INTO task (id, project_id, title) VALUES (gen_random_uuid(), $1, 'concurrent')`,
							[project]
						)
						await q(`UPDATE task SET title = 'touched ' || $2 WHERE id = $1`, [
							w.tasks[n % w.tasks.length],
							n,
						])
					})
					n++
				}
			})()
			await sleep(100)
			const c = await ctx.connect(p, ['tasks'])
			await sleep(1500)
			stop = true
			await writer
			return `${n} concurrent txns, converged in ${await ctx.converge(c)}ms`
		},
	},
	{
		id: '4',
		title: 'row enters / leaves scope via its own column',
		async run(ctx) {
			const p = ctx.principal()
			let ids: string[] = []
			await ctx.write(async (q) => {
				ids = await seedSink(q, 'someone-else', false)
			})
			const c = await ctx.connect(p, ['sink'])
			await ctx.converge(c)
			await ctx.write('UPDATE kitchen_sink SET owner = $2 WHERE id = $1', [ids[0], p.sub])
			const inMs = await ctx.converge(c)
			await ctx.write(`UPDATE kitchen_sink SET owner = 'someone-else' WHERE id = $1`, [ids[0]])
			const outMs = await ctx.converge(c)
			return `in ${inMs}ms, out ${outMs}ms`
		},
	},
	{
		id: '5',
		title: 'visibility gained / revoked via related-table write (multi-hop)',
		async run(ctx) {
			const p = ctx.principal()
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, {
					orgs: 2,
					projects: 2,
					tasks: 30,
					comments: 2,
					memberOf: [[p.sub], []],
				})
			})
			const c = await ctx.connect(p, ['projects', 'tasks', 'comments'])
			await ctx.converge(c)
			const member = randomUUID()
			await ctx.write(`INSERT INTO member VALUES ($1, $2, $3, 'member')`, [
				member,
				w.orgs[1],
				p.sub,
			])
			const gain = await ctx.converge(c)
			await ctx.write('DELETE FROM member WHERE id = $1', [member])
			const lose = await ctx.converge(c)
			return `gain ${gain}ms, revoke ${lose}ms`
		},
	},
	{
		id: '6',
		title: 'never observe a partial transaction',
		async run(ctx) {
			const p = ctx.principal()
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, { orgs: 1, projects: 1, tasks: 0, comments: 0, memberOf: [[p.sub]] })
			})
			const c = await ctx.connect(p, ['tasks', 'comments'])
			await ctx.converge(c)
			let bad = 0
			let commits = 0
			c.client.onCommit(() => {
				commits++
				if (pairViolations(c) > 0) bad++
			})
			const pairs = []
			for (let i = 0; i < 40; i++) pairs.push(await insertPair(ctx, w.projects[0]!))
			for (let i = 0; i < 120; i++) await retagPair(ctx, pairs[i % pairs.length]!)
			await ctx.converge(c)
			if (bad) throw new Fail(`${bad} of ${commits} local commits showed a torn task/comment pair`)
			return `${commits} local commits, none torn`
		},
	},
	{
		id: '7',
		title: 'resume after disconnect without full re-snapshot',
		async run(ctx) {
			const p = ctx.principal()
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, {
					orgs: 1,
					projects: 1,
					tasks: 2000,
					comments: 0,
					memberOf: [[p.sub]],
				})
			})
			const c = await ctx.connect(p, ['tasks'])
			await ctx.converge(c)
			const initial = c.client.bytes()
			await c.client.disconnect()
			await ctx.write(`UPDATE task SET title = 'while away' WHERE id = $1`, [w.tasks[0]])
			const before = c.client.bytes()
			await c.client.reconnect()
			await ctx.converge(c)
			const resumed = c.client.bytes() - before
			const note = `initial ${initial} B, resume ${resumed} B`
			if (resumed > initial * 0.1) throw new Fail(`resume re-sent too much: ${note}`)
			return note
		},
	},
	{
		id: '7b',
		title: 'another user signs in on the same local database',
		async run(ctx) {
			const a = ctx.principal('a')
			const b = ctx.principal('b')
			await ctx.write(async (q) => {
				await seedWorld(q, {
					orgs: 2,
					projects: 1,
					tasks: 50,
					comments: 1,
					memberOf: [[a.sub], [b.sub]],
				})
			})
			const wants = ['projects', 'tasks', 'comments', 'members']
			// B's units are warm on the engine (B is signed in elsewhere).
			const elsewhere = await ctx.connect(b, wants)
			await ctx.converge(elsewhere)
			const c = await ctx.connect(a, wants)
			await ctx.converge(c)
			// Sign out A, sign in B on the same replica: it must hold exactly
			// B's rows, none of A's (resuming A's state as B's was a leak).
			await c.client.disconnect()
			a.sub = b.sub
			await c.client.reconnect()
			await c.want(wants.map((rule) => ({ rule })))
			const ms = await ctx.converge(c)
			return `replica switched to the other user in ${ms}ms, none of the first user's rows left`
		},
	},
	{
		id: '8',
		title: 'server restart: converge, no loss',
		async run(ctx) {
			const p = ctx.principal()
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, {
					orgs: 1,
					projects: 1,
					tasks: 200,
					comments: 1,
					memberOf: [[p.sub]],
				})
			})
			const c = await ctx.connect(p, ['tasks', 'comments'])
			await ctx.converge(c)
			const before = c.client.bytes()
			await ctx.write(`UPDATE task SET title = 'before restart' WHERE id = $1`, [w.tasks[0]])
			const restart = ctx.adapter.restartServer()
			for (let i = 1; i < 20; i++)
				await ctx.write(`UPDATE task SET title = 'during' WHERE id = $1`, [w.tasks[i]])
			await restart
			await ctx.write(`UPDATE task SET title = 'after restart' WHERE id = $1`, [w.tasks[20]])
			const ms = await ctx.converge(c, 90_000)
			return `converged ${ms}ms after restart, ${c.client.bytes() - before} B re-sent`
		},
	},
	{
		id: '8b',
		title: 'replication connection lost: converge, no loss',
		async run(ctx) {
			const slots = ctx.adapter.replicationSlots
			const p = ctx.principal()
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, {
					orgs: 1,
					projects: 1,
					tasks: 200,
					comments: 1,
					memberOf: [[p.sub]],
				})
			})
			const c = await ctx.connect(p, ['tasks', 'comments'])
			await c.trackVisibility()
			await ctx.converge(c)
			const before = c.client.bytes()
			// What a Postgres failover, a network blip or an operator does to
			// the walsender: the engine process itself keeps running.
			const killed = await ctx.db.query(
				`SELECT pg_terminate_backend(active_pid) AS ok FROM pg_replication_slots
				 WHERE slot_name LIKE $1 AND database = current_database() AND active_pid IS NOT NULL`,
				[slots]
			)
			if (!killed.length) throw new Fail(`no active slot matching ${slots}`)
			for (let i = 0; i < 20; i++)
				await ctx.write(`UPDATE task SET title = 'during' WHERE id = $1`, [w.tasks[i]])
			await ctx.write(`DELETE FROM comment WHERE task_id = $1`, [w.tasks[30]])
			await ctx.write(`UPDATE task SET title = 'after' WHERE id = $1`, [w.tasks[40]])
			const ms = await ctx.converge(c, 90_000)
			c.verifyNoLeaks()
			return `converged ${ms}ms after the walsender was killed, ${c.client.bytes() - before} B re-sent`
		},
	},
	{
		id: '9',
		title: 'client beyond retention still converges',
		async run(ctx) {
			const p = ctx.principal()
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, {
					orgs: 1,
					projects: 1,
					tasks: 200,
					comments: 0,
					memberOf: [[p.sub]],
				})
			})
			const c = await ctx.connect(p, ['tasks'])
			await ctx.converge(c)
			await c.client.disconnect()
			await ctx.write('DELETE FROM task WHERE id = $1', [w.tasks[0]])
			await ctx.write(`UPDATE task SET title = 'gone long' WHERE id = $1`, [w.tasks[1]])
			await ctx.adapter.expireRetention()
			await c.client.reconnect()
			return `${await ctx.converge(c, 90_000)}ms`
		},
	},
	{
		id: '10a',
		title: 'authz: forged / expired token rejected',
		async run(ctx) {
			return ctx.adapter.tokenCheck()
		},
	},
	{
		id: '10c',
		title: 'authz: rule needing a token claim; dropped from the next token, rows go',
		async run(ctx) {
			ctx.addRule({ name: 'staff_tags', sql: 'SELECT * FROM tag', claims: ['staff'] })
			await ctx.write(async (q) => {
				for (let i = 0; i < 5; i++)
					await q('INSERT INTO tag VALUES ($1, $2)', [randomUUID(), `t${i}`])
			})
			const staff = { ...ctx.principal('staff'), claims: { grants: ['staff'] } }
			const other = { ...ctx.principal('other'), claims: { grants: ['curator'] } }
			const a = await ctx.connect(staff, ['staff_tags'])
			const b = await ctx.connect(other, ['staff_tags'])
			await ctx.converge(a)
			await ctx.converge(b)
			if (!b.client.errors().some((e) => e.includes('not allowed')))
				throw new Fail(`no refusal for a token without the claim: ${b.client.errors().join('; ')}`)
			// A refreshed token without the grant: the next WANT drops the unit.
			staff.claims.grants = []
			await a.want([{ rule: 'staff_tags' }])
			await ctx.converge(a)
			staff.claims.grants = ['staff']
			await a.want([{ rule: 'staff_tags' }])
			await ctx.converge(a)
			return 'granted: 5 tags; without the claim: refused, 0 rows; revoked at the next token, restored at the one after'
		},
	},
	{
		id: '10b',
		title: 'authz: no row outside visibility, even transiently; revocation purges',
		async run(ctx) {
			const p = ctx.principal()
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, {
					orgs: 2,
					projects: 2,
					tasks: 20,
					comments: 2,
					memberOf: [[p.sub], []],
				})
			})
			const c = await ctx.connect(p, ['projects', 'tasks', 'comments'])
			await c.trackVisibility()
			await ctx.converge(c)
			const member = randomUUID()
			for (let round = 0; round < 3; round++) {
				await ctx.write(`INSERT INTO member VALUES ($1, $2, $3, 'member')`, [
					member,
					w.orgs[1],
					p.sub,
				])
				await ctx.write(`UPDATE task SET title = 'churn ' || $2 WHERE project_id = $1`, [
					w.projects[2],
					round,
				])
				await ctx.write('DELETE FROM member WHERE id = $1', [member])
				await ctx.write(`UPDATE task SET title = 'hidden ' || $2 WHERE project_id = $1`, [
					w.projects[2],
					round,
				])
			}
			await ctx.converge(c)
			c.verifyNoLeaks()
			return 'no leaked row states, revocations purged'
		},
	},
	{
		id: '11',
		title: 'updates leave unchanged TOAST columns intact',
		async run(ctx) {
			const p = ctx.principal()
			let ids: string[] = []
			await ctx.write(async (q) => {
				ids = await seedSink(q, p.sub, false)
			})
			const c = await ctx.connect(p, ['sink'])
			await ctx.converge(c)
			await ctx.write('UPDATE kitchen_sink SET i4 = 42 WHERE id = $1', [ids[0]])
			return `${await ctx.converge(c)}ms`
		},
	},
	{
		id: '11b',
		title: 'out-of-line TOAST (incompressible) kept on updates of other columns',
		async run(ctx) {
			const p = ctx.principal()
			let ids: string[] = []
			await ctx.write(async (q) => {
				ids = await seedSink(q, p.sub, false)
				// ~40 kB of random hex: pglz cannot compress it inline, so
				// Postgres stores it out of line (external TOAST).
				await q(
					`UPDATE kitchen_sink SET big = (SELECT string_agg(md5(random()::text), '') FROM generate_series(1, 1250)) WHERE id = $1`,
					[ids[0]]
				)
			})
			const [ext] = await ctx.db.query(
				`SELECT pg_column_size(big) < octet_length(big) AS compressed, pg_column_size(big) AS stored FROM kitchen_sink WHERE id = $1`,
				[ids[0]]
			)
			const c = await ctx.connect(p, ['sink'])
			await ctx.converge(c)
			await ctx.write('UPDATE kitchen_sink SET i4 = 7 WHERE id = $1', [ids[0]])
			await ctx.write('UPDATE kitchen_sink SET note = $2 WHERE id = $1', [ids[0], 'touched'])
			return `${await ctx.converge(c)}ms (stored ${ext?.stored} B, compressed ${ext?.compressed})`
		},
	},
	{
		id: '11c',
		title: 'REPLICA IDENTITY DEFAULT: unsent TOAST, entering rows, key-only deletes',
		async run(ctx) {
			const table = `ident_default_${randomUUID().slice(0, 8)}`
			const big = `(SELECT string_agg(md5(random()::text || k), '') FROM generate_series(1, 1250) k)`
			await ctx.db.query(
				`CREATE TABLE ${table} (id uuid PRIMARY KEY, owner text NOT NULL, n int NOT NULL, big text NOT NULL)`
			)
			try {
				const p = ctx.principal()
				const ids = [randomUUID(), randomUUID(), randomUUID()]
				for (const id of ids)
					await ctx.db.query(`INSERT INTO ${table} VALUES ($1, 'someone-else', 0, ${big})`, [id])
				await ctx.refreshCatalog()
				// A fast rule, and a subquery rule on the same table (its own
				// table stays DEFAULT; only the member table is FULL).
				ctx.addRule({ name: 'own', sql: `SELECT * FROM ${table} WHERE owner = $sub` })
				ctx.addRule({
					name: 'own_via_member',
					sql: `SELECT * FROM ${table} WHERE owner IN (SELECT user_id FROM member WHERE user_id = $sub)`,
				})
				await ctx.write(`INSERT INTO org VALUES (gen_random_uuid(), 'o')`)
				await ctx.write(
					`INSERT INTO member SELECT gen_random_uuid(), id, $1, 'm' FROM org LIMIT 1`,
					[p.sub]
				)
				const c = await ctx.connect(p, ['own'])
				const c2 = await ctx.connect(ctx.principal(), [])
				await c2.client.close()
				const c3 = await ctx.connect(p, ['own_via_member'])
				await ctx.converge(c)
				await ctx.converge(c3)
				// Enter: owner changes, big is unchanged TOAST and not sent.
				await ctx.write(`UPDATE ${table} SET owner = $2 WHERE id = $1`, [ids[0], p.sub])
				await ctx.write(`UPDATE ${table} SET owner = $2 WHERE id = $1`, [ids[1], p.sub])
				await ctx.converge(c)
				await ctx.converge(c3)
				// Member update with unsent TOAST: the stored value must stay.
				await ctx.write(`UPDATE ${table} SET n = 42 WHERE id = $1`, [ids[0]])
				// TOAST itself changes.
				await ctx.write(`UPDATE ${table} SET big = ${big} WHERE id = $1`, [ids[1]])
				await ctx.converge(c)
				await ctx.converge(c3)
				// Delete: only the key is sent.
				await ctx.write(`DELETE FROM ${table} WHERE id = $1`, [ids[0]])
				const ms = await ctx.converge(c)
				await ctx.converge(c3)
				const [r] = await ctx.db.query(
					`SELECT relreplident::text AS i FROM pg_class WHERE oid = $1::regclass`,
					[table]
				)
				return `${ms}ms, identity left at ${r?.i === 'd' ? 'DEFAULT' : r?.i}`
			} finally {
				await ctx.db.query(`DROP TABLE ${table}`)
			}
		},
	},
	{
		id: '12a',
		title: 'TRUNCATE',
		async run(ctx) {
			const p = ctx.principal()
			await ctx.write(async (q) => tags(q, []))
			const c = await ctx.connect(p, ['tags'])
			await ctx.converge(c)
			await ctx.write('TRUNCATE tag')
			return `${await ctx.converge(c)}ms`
		},
	},
	{
		id: '12b',
		title: 'column added upstream: sync continues on known columns',
		async run(ctx) {
			const table = `ddl_probe_${randomUUID().slice(0, 8)}`
			await ctx.db.query(`CREATE TABLE ${table} (id uuid PRIMARY KEY, label text)`)
			try {
				await ctx.db.query(
					`INSERT INTO ${table} VALUES (gen_random_uuid(), 'a'), (gen_random_uuid(), 'b')`
				)
				await ctx.refreshCatalog()
				ctx.addRule({ name: 'probe', sql: `SELECT * FROM ${table}`, public: true })
				const c = await ctx.connect(ctx.principal(), ['probe'])
				await ctx.converge(c)
				await ctx.write(`ALTER TABLE ${table} ADD COLUMN extra text DEFAULT 'x'`)
				await ctx.write(`UPDATE ${table} SET label = 'changed', extra = 'y' WHERE label = 'a'`)
				await ctx.write(`INSERT INTO ${table} VALUES (gen_random_uuid(), 'c', 'z')`)
				return `${await ctx.converge(c)}ms`
			} finally {
				await ctx.db.query(`DROP TABLE ${table}`)
			}
		},
	},
	{
		id: '12c',
		title:
			'client a release behind: a column its table lacks is skipped, and filled in once the table has it',
		async run(ctx) {
			const table = `ddl_probe_${randomUUID().slice(0, 8)}`
			await ctx.db.query(`CREATE TABLE ${table} (id uuid PRIMARY KEY, label text)`)
			try {
				await ctx.db.query(
					`INSERT INTO ${table} VALUES (gen_random_uuid(), 'a'), (gen_random_uuid(), 'b')`
				)
				// The client's tables are made from the catalog as it is here;
				// the engine starts after the column is added.
				await ctx.refreshCatalog()
				await ctx.db.query(`ALTER TABLE ${table} ADD COLUMN extra text DEFAULT 'x'`)
				ctx.addRule({ name: 'probe', sql: `SELECT * FROM ${table}`, public: true })
				const c = await ctx.connect(ctx.principal(), ['probe'])
				await ctx.converge(c)
				// The missing column alone, with a known one, in a new row.
				await ctx.write(`UPDATE ${table} SET extra = 'y' WHERE label = 'a'`)
				await ctx.write(`UPDATE ${table} SET label = 'changed', extra = 'z' WHERE label = 'b'`)
				await ctx.write(`INSERT INTO ${table} VALUES (gen_random_uuid(), 'c', 'w')`)
				const behind = await ctx.converge(c)
				if (c.client.errors().length)
					throw new Fail(`client errors while behind: ${c.client.errors().join(' | ')}`)
				// The app updates: its table gains the column. The rows it
				// holds must get their values, though nothing changed upstream.
				c.client.replica.db.exec(`ALTER TABLE ${table} ADD COLUMN extra TEXT`)
				await c.client.disconnect()
				await c.client.reconnect()
				const want = JSON.stringify(
					(await ctx.db.query(`SELECT id::text AS id, extra FROM ${table} ORDER BY id`)).map(
						(r) => [r.id, r.extra]
					)
				)
				const start = Date.now()
				for (;;) {
					const got = JSON.stringify(
						c.client.replica.db.selectArrays(`SELECT id, extra FROM ${table} ORDER BY id`)
					)
					if (got === want) break
					if (Date.now() - start > 10_000)
						throw new Fail(`column added to the client's table not filled in: ${got} != ${want}`)
					await sleep(20)
				}
				return `behind: ${behind}ms; filled in ${Date.now() - start}ms after the table gained the column`
			} finally {
				await ctx.db.query(`DROP TABLE ${table}`)
			}
		},
	},
	{
		id: '12d',
		title: 'a table the client does not have: that want is refused for good, the others sync',
		async run(ctx) {
			// Not in the catalog the client's tables are made from.
			const table = `ddl_probe_${randomUUID().slice(0, 8)}`
			await ctx.db.query(`CREATE TABLE ${table} (id uuid PRIMARY KEY, label text)`)
			try {
				await ctx.db.query(`INSERT INTO ${table} VALUES (gen_random_uuid(), 'a')`)
				ctx.addRule({ name: 'probe', sql: `SELECT * FROM ${table}`, public: true })
				await ctx.write(async (q) => tags(q, []))
				const c = await ctx.connect(ctx.principal(), ['tags'], [{ rule: 'probe' }])
				await ctx.converge(c)
				const start = Date.now()
				const refused = () => c.client.failedWants().find((f) => f.rule === 'probe')
				while (!refused() || !c.client.caughtUp()) {
					if (Date.now() - start > 10_000)
						throw new Fail(`want not reported (caught up: ${c.client.caughtUp()})`)
					await sleep(20)
				}
				if (!refused()!.permanent) throw new Fail('reported as failing for now, not for good')
				// Changes to the other want keep flowing, and so do changes to
				// the table the client cannot store.
				await ctx.write(`INSERT INTO ${table} VALUES (gen_random_uuid(), 'b')`)
				await ctx.write(`INSERT INTO tag VALUES (gen_random_uuid(), 'after')`)
				const ms = await ctx.converge(c)
				if (!c.client.caughtUp()) throw new Fail('no longer caught up')
				return `refused for good (${refused()!.error}); others live, ${ms}ms`
			} finally {
				await ctx.db.query(`DROP TABLE ${table}`)
			}
		},
	},
	{
		id: '13',
		title: 'read-your-writes: client can tell when a write is reflected',
		async run(ctx) {
			// The convention from docs/design.md section 12: the write transaction
			// also records the client's last mutation id, and the client syncs
			// its own row. The confirmation must arrive with the data it
			// confirms, including for writes that change nothing else it syncs.
			const p = ctx.principal()
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, { orgs: 1, projects: 1, tasks: 5, comments: 1, memberOf: [[p.sub]] })
			})
			const c = await ctx.connect(p, ['tasks', 'comments', 'mutations'])
			await ctx.converge(c)
			const db = c.client.replica.db
			const confirmed = (n: number) =>
				Number(
					db.selectValue('SELECT last_id FROM client_mutation WHERE client_id = ?', [p.sub]) ?? 0
				) >= n
			let early = 0
			let target = { n: 0, title: '' }
			c.client.onCommit(() => {
				if (
					target.title &&
					confirmed(target.n) &&
					db.selectValue('SELECT title FROM task WHERE id = ?', [w.tasks[0]!]) !== target.title
				)
					early++
			})
			const mutate = async (n: number, sql: string, params: unknown[]) =>
				ctx.write(async (q) => {
					await q(sql, params)
					await q(
						`INSERT INTO client_mutation VALUES ($1, $2) ON CONFLICT (client_id) DO UPDATE SET last_id = excluded.last_id`,
						[p.sub, n]
					)
				})
			const times: number[] = []
			const wait = async (n: number) => {
				const t0 = Date.now()
				while (!confirmed(n)) {
					if (Date.now() - t0 > 20_000) throw new Fail(`mutation ${n} never confirmed`)
					await new Promise((r) => setTimeout(r, 5))
				}
				times.push(Date.now() - t0)
			}
			for (let n = 1; n <= 20; n++) {
				target = { n, title: `ryw ${n}` }
				await mutate(n, 'UPDATE task SET title = $2 WHERE id = $1', [w.tasks[0], target.title])
				await wait(n)
			}
			target = { n: 0, title: '' }
			await mutate(21, `INSERT INTO org VALUES (gen_random_uuid(), 'unrelated')`, [])
			await wait(21)
			if (early)
				throw new Fail(`${early} local commits showed a mutation confirmed before its data arrived`)
			times.sort((a, b) => a - b)
			return `confirmed with its data; p50 ${times[Math.floor(times.length / 2)]}ms; unrelated write confirmed`
		},
	},
	{
		id: '14',
		title: '100k-row transaction',
		async run(ctx) {
			const p = ctx.principal()
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, { orgs: 1, projects: 1, tasks: 0, comments: 0, memberOf: [[p.sub]] })
			})
			const c = await ctx.connect(p, ['tasks'])
			await ctx.converge(c)
			const partial = new Set<number>()
			c.client.onCommit(() => {
				const n = Number(c.client.replica.db.selectValue('SELECT count(*) FROM task'))
				if (n !== 0 && n !== 100_000) partial.add(n)
			})
			await ctx.write(
				`INSERT INTO task (id, project_id, title) SELECT gen_random_uuid(), $1, 'bulk ' || g FROM generate_series(1, 100000) g`,
				[w.projects[0]]
			)
			const ms = await ctx.converge(c, 400_000)
			if (partial.size)
				throw new Fail(
					`converged in ${ms}ms but showed ${partial.size} partial states (e.g. ${[...partial].slice(0, 3).join(', ')} rows)`
				)
			return `${ms}ms, atomic`
		},
	},
	{
		id: '15',
		title: 'subscribe / unsubscribe mid-session, atomically',
		async run(ctx) {
			const p = ctx.principal()
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, {
					orgs: 1,
					projects: 2,
					tasks: 300,
					comments: 1,
					memberOf: [[p.sub]],
				})
			})
			const [a, b] = w.projects as [string, string]
			const wants = (project: string) => [
				{ rule: 'project_tasks', params: { project } },
				{ rule: 'project_comments', params: { project } },
			]
			const c = await ctx.connect(p, wants(a))
			await ctx.converge(c)
			const full = (project: string) =>
				`(SELECT count(*) FROM task WHERE project_id = '${project}') = 300 AND
				 (SELECT count(*) FROM comment c JOIN task t ON t.id = c.task_id WHERE t.project_id = '${project}') = 300`
			let bad = 0
			let commits = 0
			c.client.onCommit(() => {
				commits++
				const db = c.client.replica.db
				const onlyA = db.selectValue(
					`SELECT (${full(a)}) AND NOT EXISTS (SELECT 1 FROM task WHERE project_id = '${b}')`
				)
				const onlyB = db.selectValue(
					`SELECT (${full(b)}) AND NOT EXISTS (SELECT 1 FROM task WHERE project_id = '${a}')`
				)
				if (!onlyA && !onlyB) bad++
			})
			await c.want(wants(b))
			const ms = await ctx.converge(c)
			if (bad)
				throw new Fail(
					`${bad} of ${commits} local commits during the swap showed neither project fully`
				)
			return `swapped in ${ms}ms in ${commits} commit(s)`
		},
	},
	{
		id: '15b',
		title: 'want swapped away and back before the first swap lands',
		async run(ctx) {
			const p = ctx.principal()
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, {
					orgs: 1,
					projects: 2,
					tasks: 300,
					comments: 1,
					memberOf: [[p.sub]],
				})
			})
			const [a, b] = w.projects as [string, string]
			const wants = (project: string) => [
				{ rule: 'project_tasks', params: { project } },
				{ rule: 'project_comments', params: { project } },
				{ rule: 'shared_tasks', params: { project } },
			]
			const c = await ctx.connect(p, wants(a))
			await ctx.converge(c)
			// B needs a snapshot, so the first swap is still in flight when
			// the second (back to A, which the client still holds) arrives.
			for (let i = 0; i < 5; i++) {
				const away = c.want(wants(b))
				await c.want(wants(a))
				await away
				await ctx.converge(c)
			}
			return 'project A intact after 5 swaps away and straight back'
		},
	},
	{
		id: '17',
		title: 'rule dropped while offline: its rows go on reconnect',
		async run(ctx) {
			const p = ctx.principal()
			await ctx.write(async (q) => {
				await seedWorld(q, { orgs: 1, projects: 1, tasks: 10, comments: 2, memberOf: [[p.sub]] })
			})
			const c = await ctx.connect(p, ['tasks', 'comments'])
			await ctx.converge(c)
			await c.client.disconnect()
			await c.want([{ rule: 'tasks' }])
			await ctx.write(`UPDATE task SET title = 'while away'`)
			await c.client.reconnect()
			const ms = await ctx.converge(c)
			const left = Number(c.client.replica.db.selectValue('SELECT count(*) FROM comment'))
			// Converge only compares wanted tables; the dropped rule's rows
			// must not linger unsynced.
			const deadline = Date.now() + 10_000
			let n = left
			while (n > 0 && Date.now() < deadline) {
				await sleep(50)
				n = Number(c.client.replica.db.selectValue('SELECT count(*) FROM comment'))
			}
			if (n > 0) throw new Fail(`${n} rows of the dropped rule still held after reconnect`)
			return `${ms}ms`
		},
	},
	{
		id: '16',
		title: 'two rules on one table (multi-role union)',
		async run(ctx) {
			const p = ctx.principal()
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, {
					orgs: 2,
					projects: 1,
					tasks: 10,
					comments: 0,
					memberOf: [[p.sub], []],
				})
			})
			const c = await ctx.connect(p, [
				'tasks',
				{ rule: 'project_tasks', params: { project: w.projects[0]! } },
			])
			return `${await ctx.converge(c)}ms`
		},
	},
	{
		id: '22',
		title: 'a rule filtering through a view: rows follow writes to its tables',
		async run(ctx) {
			ctx.addRule({
				name: 'admin_projects',
				sql: 'SELECT * FROM project WHERE org_id IN (SELECT org_id FROM admin_member WHERE user_id = $sub)',
			})
			const p = ctx.principal()
			await ctx.write(async (q) => {
				await seedWorld(q, {
					orgs: 2,
					projects: 3,
					tasks: 0,
					comments: 0,
					memberOf: [[p.sub], [p.sub]],
				})
			})
			const c = await ctx.connect(p, ['admin_projects'])
			await ctx.converge(c)
			// Promoted in one org, then the other, then demoted: each through
			// the view's base table.
			await ctx.write(
				`UPDATE member SET role = 'admin' WHERE user_id = $1 AND org_id = (SELECT org_id FROM member WHERE user_id = $1 ORDER BY org_id LIMIT 1)`,
				[p.sub]
			)
			const promote = await ctx.converge(c)
			await ctx.write(`UPDATE member SET role = 'admin' WHERE user_id = $1`, [p.sub])
			await ctx.converge(c)
			await ctx.write(`UPDATE member SET role = 'member' WHERE user_id = $1`, [p.sub])
			const demote = await ctx.converge(c)
			return `promoted in ${promote}ms, demoted in ${demote}ms`
		},
	},
	{
		id: '18',
		title: 'project-scoped rule with a permission gate: grant and revoke per viewer',
		async run(ctx) {
			const alice = ctx.principal('alice')
			const bob = ctx.principal('bob')
			const carol = ctx.principal('carol')
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, {
					orgs: 1,
					projects: 2,
					tasks: 100,
					comments: 1,
					memberOf: [[alice.sub, carol.sub]],
				})
			})
			const project = w.projects[0]!
			const wants = [
				{ rule: 'shared_tasks', params: { project } },
				{ rule: 'shared_comments', params: { project } },
			]
			const conns = [
				await ctx.connect(alice, wants),
				await ctx.connect(bob, wants),
				await ctx.connect(carol, wants),
			]
			for (const c of conns) await c.trackVisibility()
			for (const c of conns) await ctx.converge(c)
			await ctx.write(
				`UPDATE task SET title = 'live' WHERE project_id = $1 AND title LIKE 'task 1%'`,
				[project]
			)
			await ctx.write(`UPDATE task SET project_id = $2 WHERE id = $1`, [w.tasks[0], w.projects[1]])
			for (const c of conns) await ctx.converge(c)
			// Bob gains the project, then Alice loses it, each in one write.
			await ctx.write(`INSERT INTO member VALUES (gen_random_uuid(), $1, $2, 'member')`, [
				w.orgs[0],
				bob.sub,
			])
			await ctx.write(`DELETE FROM member WHERE user_id = $1`, [alice.sub])
			await ctx.write(
				`UPDATE task SET title = 'after' WHERE project_id = $1 AND title LIKE 'task 2%'`,
				[project]
			)
			for (const c of conns) await ctx.converge(c)
			for (const c of conns) c.verifyNoLeaks()
			const n = (c: (typeof conns)[number]) =>
				c.client.replica.db.selectValue('SELECT count(*) FROM task')
			return `alice ${n(conns[0]!)} tasks, bob ${n(conns[1]!)}, carol ${n(conns[2]!)}; no row outside visibility`
		},
	},
	{
		id: '19',
		title: '$sub in the rows, a client parameter and a gate on some of the parameters',
		async run(ctx) {
			const p = ctx.principal()
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, {
					orgs: 2,
					projects: 1,
					tasks: 1,
					comments: 0,
					memberOf: [[p.sub], [p.sub]],
				})
			})
			const c = await ctx.connect(p, [
				{ rule: 'own_membership', params: { project: w.projects[0]! } },
				'tasks',
			])
			await ctx.converge(c)
			// The gate closes, then opens again.
			await ctx.write(`UPDATE project SET archived = true WHERE id = $1`, [w.projects[0]])
			await ctx.converge(c)
			await ctx.write(`UPDATE project SET archived = false WHERE id = $1`, [w.projects[0]])
			return `${await ctx.converge(c)}ms`
		},
	},
	{
		id: '20',
		title: 'caught up means complete: the replica equals the oracle once the client says so',
		async run(ctx) {
			const p = ctx.principal()
			await ctx.write(async (q) => {
				await seedWorld(q, { orgs: 1, projects: 4, tasks: 500, comments: 2, memberOf: [[p.sub]] })
			})
			const c = await ctx.connect(p, ['projects', 'tasks', 'comments'])
			const start = Date.now()
			while (!c.client.caughtUp()) {
				if (Date.now() - start > 30_000) throw new Fail('never caught up')
				await sleep(5)
			}
			const ms = Date.now() - start
			const d = diff(await c.oracle(), c.replicaRows())
			if (d.length)
				throw new Fail(`caught up with ${d.length} rows missing or wrong:\n${formatDiff(d)}`)
			return `caught up in ${ms}ms, ${c.client.replica.db.selectValue('SELECT count(*) FROM comment')} comments`
		},
	},
	{
		id: '21',
		title: 'a want the server cannot evaluate holds back no other, and recovers',
		async run(ctx) {
			const p = ctx.principal()
			// Valid SQL that fails at run time for a bad parameter value.
			ctx.addRule({
				name: 'sink_n',
				sql: 'SELECT * FROM kitchen_sink WHERE owner = $sub AND i4 = $n::int',
				params: ['n'],
			})
			await ctx.write(async (q) => {
				await seedWorld(q, { orgs: 1, projects: 1, tasks: 50, comments: 0, memberOf: [[p.sub]] })
				await q(`INSERT INTO kitchen_sink (id, owner, i4) VALUES (gen_random_uuid(), $1, 7)`, [
					p.sub,
				])
			})
			const bad = { rule: 'sink_n', params: { n: 'oops' } }
			const c = await ctx.connect(p, ['tasks'], [bad])
			await ctx.converge(c)
			const start = Date.now()
			const failing = () => c.client.failedWants!().find((f) => f.rule === 'sink_n')
			while (!failing() || !c.client.caughtUp()) {
				if (Date.now() - start > 10_000)
					throw new Fail(`failing want not reported (caught up: ${c.client.caughtUp()})`)
				await sleep(20)
			}
			if (failing()!.permanent) throw new Fail('a failing query reported as refused')
			// Changes to the healthy want keep flowing.
			await ctx.write(`UPDATE task SET title = 'still live'`)
			await ctx.converge(c)
			// A good value for the same rule: served, and the failure clears.
			await c.want([{ rule: 'tasks' }, { rule: 'sink_n', params: { n: '7' } }])
			const ms = await ctx.converge(c)
			while (c.client.failedWants!().length) {
				if (Date.now() - start > 20_000) throw new Fail('failure never cleared')
				await sleep(20)
			}
			return `reported as failing, others live; fixed want served in ${ms}ms`
		},
	},
	{
		id: '23',
		title: 'row-local filters agree with Postgres on every value form',
		async run(ctx) {
			const p = ctx.principal()
			// Each rule compares a column with a client parameter written in a
			// form Postgres accepts but that differs from its output text, so a
			// live update decided on the WAL row must reach Postgres's verdict.
			// One row per rule, so a wrong verdict on one cannot hide behind
			// another rule's rows.
			const id = randomUUID()
			const cases: Array<[string, string, string, string]> = [
				// char(n) ignores trailing spaces; the WAL sends the value padded.
				['parity_code', 'code <> $v', 'ab', `code = 'zz'`],
				['parity_n', 'i8 = $v', '1_000', 'i8 = 1000'],
				['parity_day', 'd = $v', '2024-2-29', `d = '2024-02-29'`],
				['parity_flag', 'b = $v', 'tru', 'b'],
				[
					'parity_id',
					'id = $v',
					`{${id
						.replaceAll('-', '')
						.toUpperCase()
						.replace(/(.{8})(?=.)/g, '$1-')}}`,
					`id = '${id}'`,
				],
				// The cast cuts the parameter to 'ab' before comparing.
				['parity_cast', 'note = $v::varchar(2)', 'abc', `note = 'ab'`],
			]
			for (const [name, cond] of cases)
				ctx.addRule({
					name,
					sql: `SELECT * FROM kitchen_sink WHERE owner = $sub AND ${cond}`,
					params: ['v'],
				})
			await ctx.write(async (q) => {
				const rows: Array<[string, string]> = [
					[randomUUID(), `code = 'ab'`],
					[randomUUID(), `code = 'zz'`],
					[randomUUID(), 'i8 = 1000'],
					[randomUUID(), `d = '2024-02-29'`],
					[randomUUID(), 'b = true'],
					[id, 'i4 = 1'],
					[randomUUID(), `note = 'ab'`],
					[randomUUID(), `note = 'abc'`],
				]
				for (const [rid, set] of rows) {
					await q('INSERT INTO kitchen_sink (id, owner) VALUES ($1, $2)', [rid, p.sub])
					await q(`UPDATE kitchen_sink SET ${set} WHERE id = $1`, [rid])
				}
			})
			const wants = cases.map(([rule, , v]) => ({ rule, params: { v } }))
			const c = await ctx.connect(p, wants)
			await c.trackVisibility()
			const step = async (name: string): Promise<number> => {
				try {
					return await ctx.converge(c)
				} catch (err) {
					throw err instanceof Fail ? new Fail(`${name}: ${err.message}`) : err
				}
			}
			await step('initial')
			// Touch every row without changing what any rule reads: each unit
			// re-decides each row on the WAL values.
			await ctx.write(`UPDATE kitchen_sink SET tsn = now() WHERE owner = $1`, [p.sub])
			await step('touched')
			// And move each row out of its rule and back.
			await ctx.write(`UPDATE kitchen_sink SET owner = 'x' || owner WHERE owner = $1`, [p.sub])
			await step('moved out')
			await ctx.write(`UPDATE kitchen_sink SET owner = substr(owner, 2) WHERE owner = $1`, [
				'x' + p.sub,
			])
			const ms = await step('moved back')
			c.verifyNoLeaks()
			return `${cases.length} value forms, ${ms}ms`
		},
	},
	{
		id: '24',
		title: 'row leaves through its own column under a rule that also reads related tables',
		async run(ctx) {
			const p = ctx.principal()
			// team_sink's own-table condition (b) narrows which changes need
			// a query. kitchen_sink keeps DEFAULT identity, so an update
			// carries no old row: whether the row was in before is unknown and
			// must not count as "no".
			const ids = [randomUUID(), randomUUID()]
			await ctx.write(async (q) => {
				await seedWorld(q, { orgs: 1, projects: 0, tasks: 0, comments: 0, memberOf: [[p.sub]] })
				for (const id of ids)
					await q('INSERT INTO kitchen_sink (id, owner, b) VALUES ($1, $2, true)', [id, p.sub])
			})
			const c = await ctx.connect(p, ['team_sink'])
			await c.trackVisibility()
			await ctx.converge(c)
			await ctx.write('UPDATE kitchen_sink SET b = false WHERE id = $1', [ids[0]])
			const out = await ctx.converge(c)
			await ctx.write('UPDATE kitchen_sink SET b = true WHERE id = $1', [ids[0]])
			const back = await ctx.converge(c)
			c.verifyNoLeaks()
			return `out ${out}ms, back ${back}ms`
		},
	},
	{
		id: '25',
		title: 'revoked through JOIN ... USING, the only place the column is named',
		async run(ctx) {
			const p = ctx.principal()
			ctx.addRule({
				name: 'using_projects',
				sql: 'SELECT * FROM project WHERE id IN (SELECT p.id FROM project p JOIN member m USING (org_id) WHERE m.user_id = $sub)',
			})
			let w!: Awaited<ReturnType<typeof seedWorld>>
			await ctx.write(async (q) => {
				w = await seedWorld(q, {
					orgs: 2,
					projects: 2,
					tasks: 0,
					comments: 0,
					memberOf: [[p.sub], []],
				})
			})
			const c = await ctx.connect(p, ['using_projects'])
			await ctx.converge(c)
			await ctx.write('UPDATE member SET org_id = $1 WHERE user_id = $2', [w.orgs[1], p.sub])
			return `${await ctx.converge(c, 5000)}ms`
		},
	},
	{
		id: '26',
		title: 'NOT IN with NULLs: on the row, and in what the subquery returns',
		async run(ctx) {
			const p = ctx.principal()
			ctx.addRule({
				name: 'sink_not_tagged',
				sql: 'SELECT * FROM kitchen_sink WHERE owner = $sub AND note NOT IN (SELECT label FROM tag)',
			})
			ctx.addRule({
				name: 'tag_not_archived',
				sql: 'SELECT * FROM tag WHERE label NOT IN (SELECT txn_tag FROM task WHERE project_id IN (SELECT id FROM project WHERE archived)) AND label <> $sub',
			})
			await ctx.write(async (q) => {
				await q(
					`INSERT INTO kitchen_sink (id, owner, note) VALUES (gen_random_uuid(), $1, NULL), (gen_random_uuid(), $1, 'a'), (gen_random_uuid(), $1, 'b')`,
					[p.sub]
				)
				// Tasks without a txn_tag, in a project not archived yet.
				await seedWorld(q, { orgs: 1, projects: 1, tasks: 2, comments: 0, memberOf: [[]] })
			})
			const sink = await ctx.connect(p, ['sink_not_tagged'])
			const tag = await ctx.connect(p, ['tag_not_archived'])
			await ctx.converge(sink)
			// The first tag: x NOT IN (empty) was TRUE for the NULL note too.
			await ctx.write(`INSERT INTO tag VALUES (gen_random_uuid(), 'a')`)
			const row = await ctx.converge(sink, 5000)
			await ctx.converge(tag)
			// The subquery now returns a NULL: no label is NOT IN it.
			await ctx.write('UPDATE project SET archived = true')
			const set = await ctx.converge(tag, 5000)
			await ctx.write('UPDATE project SET archived = false')
			await ctx.converge(tag, 5000)
			await ctx.write('DELETE FROM tag')
			await ctx.converge(sink, 5000)
			return `NULL row out ${row}ms, NULL in the set ${set}ms`
		},
	},
	{
		id: '27',
		title: 'stored generated columns: sent, and filtered on, like any other',
		async run(ctx) {
			const p = ctx.principal()
			const t = await probeTable(
				ctx,
				`id uuid PRIMARY KEY, owner text NOT NULL, a int, twice int GENERATED ALWAYS AS (a * 2) STORED`
			)
			try {
				ctx.addRule({ name: t, sql: `SELECT * FROM ${t} WHERE owner = $sub AND twice <> 10` })
				await ctx.write(`INSERT INTO ${t} VALUES (gen_random_uuid(), $1, 1)`, [p.sub])
				const c = await ctx.connect(p, [t])
				await ctx.converge(c)
				await ctx.write(`INSERT INTO ${t} VALUES (gen_random_uuid(), $1, 2)`, [p.sub])
				await ctx.converge(c, 5000)
				await ctx.write(`UPDATE ${t} SET a = 7 WHERE a = 1`)
				await ctx.converge(c, 5000)
				await ctx.write(`UPDATE ${t} SET a = 5 WHERE a = 7`)
				return `${await ctx.converge(c, 5000)}ms`
			} finally {
				await ctx.db.query(`DROP TABLE ${t}`)
			}
		},
	},
	{
		id: '28',
		title: 'a migration that replaces a column: the new one is never sent as the old',
		async run(ctx) {
			const p = ctx.principal()
			const t = await probeTable(ctx, 'id uuid PRIMARY KEY, title text, note text, hidden bool')
			try {
				// Row-local, so changes are decided on the WAL row alone.
				ctx.addRule({ name: t, sql: `SELECT id, title, note FROM ${t}`, public: true })
				const open = `${t}_open`
				ctx.addRule({
					name: open,
					sql: `SELECT id, title FROM ${t} WHERE hidden IS NOT TRUE`,
					public: true,
				})
				await ctx.write(`INSERT INTO ${t} VALUES (gen_random_uuid(), 'one', 'fine', false)`)
				const c = await ctx.connect(p, [t])
				const o = await ctx.connect(p, [open])
				await ctx.converge(c)
				await ctx.converge(o)
				await ctx.write(`UPDATE ${t} SET title = 'two'`)
				await ctx.converge(c)
				await ctx.db.query(
					`ALTER TABLE ${t} DROP COLUMN note, ADD COLUMN salary text, DROP COLUMN hidden, ADD COLUMN secret bool`
				)
				await ctx.db.query(`INSERT INTO ${t} VALUES (gen_random_uuid(), 'three', 'SALARY', true)`)
				await sleep(1000)
				const db = (x: typeof c) => x.client.replica.db
				const sent = db(c).selectValue(`SELECT count(*) FROM ${t} WHERE note = 'SALARY'`)
				if (sent) throw new Fail('the new column arrived under the old name')
				// Whether a row is hidden can no longer be told.
				const shown = db(o).selectValue(`SELECT count(*) FROM ${t} WHERE title = 'three'`)
				if (shown) throw new Fail('a filter on a dropped column let a row through')
				return 'nothing sent that the rule cannot tell'
			} finally {
				await ctx.db.query(`DROP TABLE ${t}`)
			}
		},
	},
	{
		id: '29',
		title: 'a second engine with fewer rules starts beside this one (a rolling deploy)',
		async run(ctx) {
			const p = ctx.principal()
			await ctx.write(async (q) => {
				await seedWorld(q, { orgs: 1, projects: 1, tasks: 3, comments: 0, memberOf: [[p.sub]] })
			})
			const c = await ctx.connect(p, ['tasks', 'tags'])
			await ctx.converge(c)
			const stop = await ctx.adapter.startSecond([ctx.rule('sink')])
			try {
				await ctx.write(async (q) => {
					await q(`UPDATE task SET title = 'during'`)
					await q(`INSERT INTO tag VALUES (gen_random_uuid(), 'during')`)
				})
				const during = await ctx.converge(c, 5000)
				await stop()
				await ctx.write(`UPDATE task SET title = 'after'`)
				await ctx.converge(c, 5000)
				return `${during}ms with both running`
			} finally {
				await stop()
			}
		},
	},
	{
		id: '30',
		title: 'ORDER BY ... LIMIT follows the column it sorts by, and no other change',
		async run(ctx) {
			const p = ctx.principal()
			const t = await probeTable(ctx, 'id uuid PRIMARY KEY, score int NOT NULL, note text')
			try {
				ctx.addRule({
					name: t,
					sql: `SELECT id, score, note FROM ${t} ORDER BY score DESC LIMIT 2`,
					public: true,
				})
				await ctx.write(`INSERT INTO ${t} SELECT gen_random_uuid(), g FROM generate_series(1, 5) g`)
				const c = await ctx.connect(p, [t])
				await ctx.converge(c)
				await ctx.write(`UPDATE ${t} SET score = 100 WHERE score = 1`)
				const ms = await ctx.converge(c, 5000)
				await ctx.write(`UPDATE ${t} SET note = 'x'`)
				await ctx.converge(c, 5000)
				return `${ms}ms`
			} finally {
				await ctx.db.query(`DROP TABLE ${t}`)
			}
		},
	},
	{
		id: '31',
		title: 'timestamps before year 1 and after 9999, in a snapshot and live',
		async run(ctx) {
			const p = ctx.principal()
			const odd = [
				'0044-03-15 12:00:00.123 BC',
				'4713-01-01 00:00:00 BC',
				'0001-01-01 00:00:00',
				'10000-01-01 00:00:00',
				'275760-09-13 00:00:01',
				'290000-02-28 23:59:59.999',
			]
			const insert = (ts: string) =>
				ctx.write(
					'INSERT INTO kitchen_sink (id, owner, ts, tsn) VALUES (gen_random_uuid(), $1, $2::text::timestamptz, $2::text::timestamp)',
					[p.sub, ts]
				)
			for (const ts of odd) await insert(ts)
			const c = await ctx.connect(p, ['sink'])
			await ctx.converge(c, 5000)
			for (const ts of odd) await insert(ts)
			const ms = await ctx.converge(c, 5000)
			const n = c.client.replica.db.selectValue('SELECT count(*) FROM kitchen_sink')
			if (n !== 2 * odd.length) throw new Fail(`${n} of ${2 * odd.length} rows`)
			return `${ms}ms`
		},
	},
	{
		id: '32',
		title: 'a column changes to a type the engine does not expect: reported, not skipped',
		async run(ctx) {
			const t = await probeTable(ctx, 'id uuid PRIMARY KEY, n int')
			try {
				ctx.addRule({ name: t, sql: `SELECT * FROM ${t}`, public: true })
				await ctx.write(`INSERT INTO ${t} VALUES (gen_random_uuid(), 1)`)
				const c = await ctx.connect(ctx.principal(), [t])
				await ctx.converge(c)
				await ctx.db.query(`ALTER TABLE ${t} ALTER COLUMN n TYPE text`)
				await ctx.db.query(`INSERT INTO ${t} VALUES (gen_random_uuid(), 'PRIVATE')`)
				const start = Date.now()
				for (;;) {
					const f = c.client.failedWants()[0]
					if (f?.error.includes('PRIVATE')) throw new Fail(`the error shows the value: ${f.error}`)
					if (f) return `reported in ${Date.now() - start}ms`
					if (Date.now() - start > 5000) throw new Fail('a row is missing and nothing says so')
					await sleep(20)
				}
			} finally {
				await ctx.db.query(`DROP TABLE ${t}`)
			}
		},
	},
	{
		id: '33',
		title: 'rows deleted after the rows that granted them, in one transaction',
		async run(ctx) {
			const p = ctx.principal()
			const doc = await probeTable(ctx, 'id uuid PRIMARY KEY, title text')
			const grant = await probeTable(ctx, 'id uuid PRIMARY KEY, doc_id uuid, user_id text')
			try {
				ctx.addRule({
					name: doc,
					sql: `SELECT * FROM ${doc} WHERE id IN (SELECT doc_id FROM ${grant} WHERE user_id = $sub)`,
				})
				const ids = Array.from({ length: 4 }, () => randomUUID())
				await ctx.write(async (q) => {
					for (const id of ids) {
						await q(`INSERT INTO ${doc} VALUES ($1, 'x')`, [id])
						await q(`INSERT INTO ${grant} VALUES (gen_random_uuid(), $1, $2)`, [id, p.sub])
					}
				})
				const c = await ctx.connect(p, [doc])
				await ctx.converge(c)
				await ctx.write(async (q) => {
					await q(`DELETE FROM ${grant} WHERE doc_id = $1`, [ids[0]])
					await q(`DELETE FROM ${doc} WHERE id = $1`, [ids[0]])
				})
				const ms = await ctx.converge(c, 5000)
				await ctx.write(async (q) => {
					await q(`DELETE FROM ${doc} WHERE id = $1`, [ids[1]])
					await q(`DELETE FROM ${grant} WHERE doc_id = $1`, [ids[1]])
				})
				await ctx.converge(c, 5000)
				return `${ms}ms`
			} finally {
				await ctx.db.query(`DROP TABLE ${doc}, ${grant}`)
			}
		},
	},
	{
		id: '34',
		title: 'TRUNCATE and reload in one transaction, on a synced table and on a gate',
		async run(ctx) {
			const p = ctx.principal()
			const t = await probeTable(ctx, 'id uuid PRIMARY KEY, n int')
			const closed = await probeTable(ctx, 'id uuid PRIMARY KEY, active bool')
			const gated = `${t}_gated`
			try {
				ctx.addRule({ name: t, sql: `SELECT * FROM ${t}`, public: true })
				ctx.addRule({
					name: gated,
					sql: `SELECT * FROM ${t} WHERE NOT EXISTS (SELECT 1 FROM ${closed} WHERE active)`,
					public: true,
				})
				const fill = `INSERT INTO ${t} SELECT gen_random_uuid(), g FROM generate_series(1, 3) g`
				await ctx.write(fill)
				const c = await ctx.connect(p, [t])
				const g = await ctx.connect(p, [gated])
				await ctx.converge(c)
				await ctx.converge(g)
				await ctx.write(async (q) => {
					await q(fill)
					await q(`TRUNCATE ${t}`)
					await q(fill)
				})
				const ms = await ctx.converge(c, 5000)
				await ctx.converge(g, 5000)
				await ctx.write(async (q) => {
					await q(`TRUNCATE ${closed}`)
					await q(`INSERT INTO ${closed} VALUES (gen_random_uuid(), true)`)
				})
				await ctx.converge(g, 5000)
				return `${ms}ms`
			} finally {
				await ctx.db.query(`DROP TABLE ${t}, ${closed}`)
			}
		},
	},
	{
		id: '35',
		title:
			'a table replaced under a live engine: swapped by renaming, or dropped and created again',
		async run(ctx) {
			const p = ctx.principal()
			const t = await probeTable(ctx, 'id uuid PRIMARY KEY, n int')
			const grant = await probeTable(ctx, 'id uuid PRIMARY KEY, n int, user_id text')
			const mine = `${t}_mine`
			const swap = async (table: string, fill: string) => {
				await ctx.db.query(`CREATE TABLE ${table}_new (LIKE ${table} INCLUDING ALL)`)
				await ctx.db.query(fill)
				await ctx.db.tx(async (q) => {
					await q(`DROP TABLE ${table}`)
					await q(`ALTER TABLE ${table}_new RENAME TO ${table}`)
				})
			}
			try {
				ctx.addRule({ name: t, sql: `SELECT * FROM ${t}`, public: true })
				ctx.addRule({
					name: mine,
					sql: `SELECT * FROM ${t} WHERE n IN (SELECT n FROM ${grant} WHERE user_id = $sub)`,
				})
				await ctx.write(`INSERT INTO ${t} SELECT gen_random_uuid(), g FROM generate_series(1, 3) g`)
				await ctx.write(`INSERT INTO ${grant} VALUES (gen_random_uuid(), 1, $1)`, [p.sub])
				const all = await ctx.connect(p, [t])
				const own = await ctx.connect(p, [mine])
				await ctx.converge(all)
				await ctx.converge(own)

				await swap(t, `INSERT INTO ${t}_new SELECT * FROM ${t} WHERE n < 3`)
				await ctx.write(`INSERT INTO ${t} VALUES (gen_random_uuid(), 1)`)
				const ms = await ctx.converge(all, 10_000)
				await ctx.converge(own, 10_000)
				await ctx.write(`UPDATE ${t} SET n = n + 1`)
				await ctx.converge(all, 5000)

				// The table that decides access: nobody has any now.
				await ctx.write(`INSERT INTO ${t} VALUES (gen_random_uuid(), 1)`)
				await ctx.converge(own, 5000)
				if (!own.replicaRows().get(t)?.size) throw new Fail('nothing to revoke')
				await swap(grant, 'SELECT 1')
				const revoked = await ctx.converge(own, 10_000)

				// Gone, then back: reported meanwhile, and nobody else notices,
				// not even when the engine loses its stream just then.
				const other = await ctx.connect(p, ['sink'])
				own.unchecked = all.unchecked = true
				await ctx.db.query(`DROP TABLE ${t}`)
				const start = Date.now()
				while (!all.client.failedWants().length) {
					if (Date.now() - start > 10_000) throw new Fail('a dropped table is not reported')
					await sleep(20)
				}
				await ctx.write(`INSERT INTO kitchen_sink (id, owner) VALUES (gen_random_uuid(), $1)`, [
					p.sub,
				])
				await ctx.converge(other, 10_000)
				await ctx.db.query(
					`SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots
					 WHERE slot_name LIKE $1 AND database = current_database() AND active`,
					[ctx.adapter.replicationSlots]
				)
				await ctx.write(`INSERT INTO kitchen_sink (id, owner) VALUES (gen_random_uuid(), $1)`, [
					p.sub,
				])
				await ctx.converge(other, 10_000)
				await ctx.db.query(`CREATE TABLE ${t} (id uuid PRIMARY KEY, n int)`)
				await ctx.db.query(`INSERT INTO ${t} VALUES (gen_random_uuid(), 9)`)
				await ctx.converge(all, 15_000)
				return `data ${ms}ms, access ${revoked}ms`
			} finally {
				await ctx.db.query(`DROP TABLE IF EXISTS ${t}, ${grant}, ${t}_new, ${grant}_new`)
			}
		},
	},
	{
		id: '36',
		title: 'infinite floats, in a big snapshot and live',
		async run(ctx) {
			const p = ctx.principal()
			const insert = (n: number) =>
				ctx.write(
					`INSERT INTO kitchen_sink (id, owner, f8)
					 SELECT gen_random_uuid(), $1, (ARRAY['Infinity', '-Infinity', '1.5']::float8[])[g % 3 + 1]
					 FROM generate_series(1, $2::int) g`,
					[p.sub, n]
				)
			await insert(150)
			const c = await ctx.connect(p, ['sink'])
			await ctx.converge(c, 5000)
			await insert(3)
			return `${await ctx.converge(c, 5000)}ms`
		},
	},
]
