// SyncClient against a scripted engine: how soon it connects again after
// a connection that got it nowhere.
import assert from 'node:assert/strict'
import http from 'node:http'
import type { AddressInfo } from 'node:net'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'

import type { Db } from './apply.ts'
import { type CloseDetail, SyncClient, type SyncState } from './client.ts'
import { localsyncTransport, type TransportStatus } from './localdb.ts'
import { type ColumnDesc, memberHash, OP_PUT, rowHash, type SqlValue } from './codec.ts'
import { REC_BINARY, REC_TEXT } from './http.ts'

function sqlite(): Db {
	const db = new DatabaseSync(':memory:')
	return {
		exec(sql, bind) {
			if (bind) db.prepare(sql).run(...(bind as Array<string | number | bigint | null>))
			else db.exec(sql)
		},
		all(sql, bind) {
			return db
				.prepare(sql)
				.all(...((bind ?? []) as Array<string | number | bigint | null>))
				.map((r) => Object.values(r) as SqlValue[])
		},
	}
}

const COLS: ColumnDesc[] = [
	{ name: 'id', kind: 'text' },
	{ name: 'extra', kind: 'text' },
]
const DDL = 'CREATE TABLE task (id TEXT PRIMARY KEY, extra TEXT)'
// A tab running app code a release older than the database: its table
// lacks a column the engine sends.
const BEHIND_DDL = 'CREATE TABLE task (id TEXT PRIMARY KEY)'
// A local database that refuses the rows, which nothing shows before the
// frame is applied.
const REFUSE = `CREATE TRIGGER refuse BEFORE INSERT ON task BEGIN SELECT RAISE(ABORT, 'refused'); END`

const uvarint = (out: number[], v: number) => {
	for (; v >= 0x80; v = Math.floor(v / 128)) out.push((v % 128) | 0x80)
	out.push(v)
}
type Row = [id: string, extra: string | null]
const row = ([id, extra]: Row) => {
	const b = [extra === null ? 0b10 : 0]
	for (const v of extra === null ? [id] : [id, extra]) {
		const s = new TextEncoder().encode(v)
		uvarint(b, s.length)
		b.push(...s)
	}
	return Uint8Array.from(b)
}
const sum = (rows: Row[]) =>
	rows.reduce((a, r) => (a + memberHash(rowHash(COLS, row(r)))) & ((1n << 64n) - 1n), 0n)

/** A frame at lsn: each unit (by ref) reset to these rows; none: only the cursor. */
function frame(lsn: number, resets: Record<number, Row[]> = {}): Uint8Array<ArrayBuffer> {
	const b: number[] = [1]
	uvarint(b, lsn)
	uvarint(b, Object.keys(resets).length)
	for (const [ref, rows] of Object.entries(resets)) {
		uvarint(b, Number(ref))
		b.push(1)
		const c = new DataView(new ArrayBuffer(8))
		c.setBigUint64(0, sum(rows), true)
		b.push(...new Uint8Array(c.buffer))
		uvarint(b, rows.length)
		for (const r of rows) {
			const bytes = row(r)
			b.push(OP_PUT)
			uvarint(b, bytes.length)
			b.push(...bytes)
		}
	}
	return Uint8Array.from(b)
}

type WantMsg = {
	wants: Array<{ id: number; rule: string }>
	have: { units: Array<{ id: number; checksum: string }> }
}
/** The UNITS answer: each want as a unit on the table of that name, ref = its position + 1. */
const units = (want: WantMsg) =>
	JSON.stringify({
		type: 'units',
		epoch: 'e',
		units: want.wants.map((w, i) => ({
			id: w.id,
			ref: i + 1,
			rule: w.rule,
			table: w.rule,
			columns: COLS,
			pk: [0],
		})),
		errors: [],
	})
const SYNCED = JSON.stringify({ type: 'synced' })

const TOKEN = `x.${btoa(JSON.stringify({ sub: 'u' }))}.x`

/** A WebSocket whose other end is `engine`, called with each WANT; or (none) one that never connects. */
function fakeWebSocket(engine?: (ws: FakeSocket, want: WantMsg) => void) {
	const sockets: FakeSocket[] = []
	class Socket implements FakeSocket {
		binaryType = ''
		readyState = 0
		onopen: (() => void) | null = null
		onmessage: ((ev: { data: string | ArrayBuffer }) => void) | null = null
		onclose: ((ev: { code: number }) => void) | null = null
		onerror: (() => void) | null = null
		constructor() {
			sockets.push(this)
			queueMicrotask(() => {
				if (!engine) return this.end(1006)
				this.readyState = 1
				this.onopen?.()
			})
		}
		send(data: string): void {
			engine?.(this, JSON.parse(data) as WantMsg)
		}
		close(): void {
			this.end(1005)
		}
		say(data: string | Uint8Array<ArrayBuffer>): void {
			if (this.readyState === 1)
				this.onmessage?.({ data: typeof data === 'string' ? data : data.buffer })
		}
		end(code: number): void {
			if (this.readyState === 3) return
			this.readyState = 3
			queueMicrotask(() => this.onclose?.({ code }))
		}
	}
	return { sockets, WebSocket: Socket as unknown as typeof WebSocket }
}
type FakeSocket = {
	/** The engine sends a message. */
	say(data: string | Uint8Array<ArrayBuffer>): void
	/** The engine (or the network) closes the connection. */
	end(code: number): void
}

/** Lets the client finish everything that needs no timer. */
const settle = async () => {
	for (let i = 0; i < 10; i++) await new Promise((r) => setImmediate(r))
}

function watch() {
	const states: SyncState[] = []
	const closes: CloseDetail[] = []
	return {
		states,
		closes,
		onState: (s: SyncState, detail?: CloseDetail) => {
			states.push(s)
			if (s === 'closed' && detail) closes.push(detail)
		},
	}
}

void test('a frame that does not apply: every reconnect waits twice as long', async (t) => {
	t.mock.timers.enable({ apis: ['setTimeout'] })
	const db = sqlite()
	db.exec(DDL)
	db.exec(REFUSE)
	let lsn = 100
	const { sockets, WebSocket } = fakeWebSocket((ws, want) => {
		ws.say(units(want))
		ws.say(frame(lsn++, { 1: [['a', 'x']] }))
		ws.say(SYNCED)
	})
	const w = watch()
	const client = new SyncClient({
		url: 'ws://engine.test/sync',
		token: () => TOKEN,
		db,
		transport: 'websocket',
		WebSocket,
		onState: w.onState,
	})
	t.after(() => client.stop())
	client.start([{ rule: 'task' }])
	for (let i = 0; i < 5; i++) {
		await settle()
		assert.equal(sockets.length, i + 1)
		assert.equal(w.closes.length, i + 1)
		assert.match(w.closes[i]!.error, /apply failed: .*refused/)
		t.mock.timers.tick(w.closes[i]!.retryInMs)
	}
	assert.deepEqual(
		w.closes.map((c) => c.retryInMs),
		[250, 500, 1000, 2000, 4000]
	)
	assert.ok(!w.states.includes('live'))

	// The database takes the rows again: the frame applies, and the next
	// failure is the first in a row again.
	db.exec('DROP TRIGGER refuse')
	await settle()
	assert.equal(w.states.at(-1), 'live')
	assert.deepEqual(db.all('SELECT id, extra FROM task'), [['a', 'x']])
	sockets.at(-1)!.end(1006)
	await settle()
	assert.equal(w.closes.at(-1)!.retryInMs, 250)
})

void test('no frame is applied after one of its connection that failed', async (t) => {
	t.mock.timers.enable({ apis: ['setTimeout'] })
	const db = sqlite()
	db.exec(DDL)
	db.exec(REFUSE)
	const { WebSocket } = fakeWebSocket((ws, want) => {
		ws.say(units(want))
		ws.say(frame(100, { 1: [['a', 'x']] }))
		// Only the cursor: applied, it would put the client past the rows
		// it could not store, and the engine would not send them again.
		ws.say(frame(101))
	})
	const w = watch()
	const client = new SyncClient({
		url: 'ws://engine.test/sync',
		token: () => TOKEN,
		db,
		transport: 'websocket',
		WebSocket,
		onState: w.onState,
	})
	t.after(() => client.stop())
	client.start([{ rule: 'task' }])
	await settle()
	assert.equal(w.closes.length, 1)
	assert.deepEqual(db.all(`SELECT v FROM _lsync_state WHERE k = 'cursor'`), [])
})

void test('a token the engine refuses: every reconnect waits twice as long', async (t) => {
	t.mock.timers.enable({ apis: ['setTimeout'] })
	const db = sqlite()
	db.exec(DDL)
	const { WebSocket } = fakeWebSocket((ws) => {
		ws.say(JSON.stringify({ type: 'error', message: 'auth: token is expired' }))
		ws.end(1008)
	})
	const w = watch()
	const client = new SyncClient({
		url: 'ws://engine.test/sync',
		token: () => TOKEN,
		db,
		transport: 'websocket',
		WebSocket,
		onState: w.onState,
	})
	t.after(() => client.stop())
	client.start([{ rule: 'task' }])
	for (let i = 0; i < 4; i++) {
		await settle()
		assert.equal(w.closes.length, i + 1)
		t.mock.timers.tick(w.closes[i]!.retryInMs)
	}
	assert.deepEqual(
		w.closes.map((c) => [c.error, c.retryInMs]),
		[250, 500, 1000, 2000].map((ms) => ['auth: token is expired', ms])
	)
})

void test('a connection that worked until the network dropped it: the shortest wait every time', async (t) => {
	t.mock.timers.enable({ apis: ['setTimeout'] })
	const db = sqlite()
	db.exec(DDL)
	const { sockets, WebSocket } = fakeWebSocket((ws, want) => ws.say(units(want)))
	const w = watch()
	const client = new SyncClient({
		url: 'ws://engine.test/sync',
		token: () => TOKEN,
		db,
		transport: 'websocket',
		WebSocket,
		onState: w.onState,
	})
	t.after(() => client.stop())
	client.start([{ rule: 'task' }])
	for (let i = 0; i < 3; i++) {
		await settle()
		sockets.at(-1)!.end(1006)
		await settle()
		t.mock.timers.tick(w.closes[i]!.retryInMs)
	}
	assert.deepEqual(
		w.closes.map((c) => c.retryInMs),
		[250, 250, 250]
	)
})

void test('a table a release behind: the column it lacks is skipped, and filled in once it is there', async (t) => {
	t.mock.timers.enable({ apis: ['setTimeout'] })
	const db = sqlite()
	db.exec(BEHIND_DDL)
	const rows: Row[] = [
		['a', 'x'],
		['b', null],
	]
	const wants: WantMsg[] = []
	const { sockets, WebSocket } = fakeWebSocket((ws, want) => {
		wants.push(want)
		ws.say(units(want))
		// Equal checksum: nothing to send. Otherwise the unit, whole.
		const has = want.have.units.some((u) => u.checksum === String(sum(rows)))
		ws.say(frame(100 + wants.length, has ? {} : { 1: rows }))
		ws.say(SYNCED)
	})
	const w = watch()
	const notes: string[] = []
	const client = new SyncClient({
		url: 'ws://engine.test/sync',
		token: () => TOKEN,
		db,
		transport: 'websocket',
		WebSocket,
		onState: w.onState,
		onError: (m) => notes.push(m),
	})
	t.after(() => client.stop())
	client.start([{ rule: 'task' }])
	await settle()
	assert.equal(w.states.at(-1), 'live')
	assert.deepEqual(w.closes, [])
	assert.deepEqual(db.all('SELECT id FROM task ORDER BY id'), [['a'], ['b']])
	assert.deepEqual(notes, ['local table task has no column extra: not stored'])

	// A reconnect claims the unit by its checksum, and gets nothing.
	sockets.at(-1)!.end(1000)
	await settle()
	assert.equal(wants.length, 2)
	assert.equal(wants[1]!.have.units.length, 1)

	// The app updates and adds the column. The rows already here lack it,
	// which a checksum over what the engine sent cannot show: the client
	// stops claiming the unit and gets it whole.
	db.exec('ALTER TABLE task ADD COLUMN extra TEXT')
	sockets.at(-1)!.end(1000)
	await settle()
	assert.deepEqual(
		wants.slice(2).map((m) => m.have.units.length),
		[1, 0]
	)
	assert.deepEqual(db.all('SELECT id, extra FROM task ORDER BY id'), [
		['a', 'x'],
		['b', null],
	])
	assert.equal(w.states.at(-1), 'live')
	assert.deepEqual(w.closes, [])

	// Settled: the next reconnect claims it again.
	sockets.at(-1)!.end(1000)
	await settle()
	assert.equal(wants.length, 5)
	assert.equal(wants[4]!.have.units.length, 1)
})

void test('a want the local database cannot store is refused for good, and the others sync', async (t) => {
	t.mock.timers.enable({ apis: ['setTimeout'] })
	const db = sqlite()
	db.exec(DDL)
	// No table `note` at all, and one whose key is not the rule's.
	db.exec('CREATE TABLE label (id TEXT, extra TEXT)')
	// One the engine does not fill: every insert would fail.
	db.exec('CREATE TABLE tag (id TEXT PRIMARY KEY, extra TEXT, owner TEXT NOT NULL)')
	const wants: string[][] = []
	const { sockets, WebSocket } = fakeWebSocket((ws, want) => {
		wants.push(want.wants.map((x) => x.rule))
		ws.say(units(want))
		// Every unit wanted, whole: none of the refused ones is ever claimed.
		ws.say(frame(100, Object.fromEntries(want.wants.map((x, i) => [i + 1, [[x.rule, 'x']]]))))
		ws.say(SYNCED)
	})
	const w = watch()
	let reports = 0
	const client = new SyncClient({
		url: 'ws://engine.test/sync',
		token: () => TOKEN,
		db,
		transport: 'websocket',
		WebSocket,
		onState: w.onState,
		onWantErrors: () => reports++,
	})
	t.after(() => client.stop())
	client.start([{ rule: 'task' }, { rule: 'note' }, { rule: 'label' }, { rule: 'tag' }])
	await settle()
	assert.equal(w.states.at(-1), 'live')
	assert.deepEqual(w.closes, [])
	assert.deepEqual(db.all('SELECT id, extra FROM task'), [['task', 'x']])
	assert.deepEqual(
		client.wantErrors.map((e) => [e.rule, e.permanent]),
		[
			['note', true],
			['label', true],
			['tag', true],
		]
	)
	assert.equal(client.wantErrors[0]!.error, 'no local table note')
	assert.match(
		client.wantErrors[1]!.error,
		/^local table label cannot store the rule: .*ON CONFLICT/
	)
	assert.equal(
		client.wantErrors[2]!.error,
		'local table tag requires owner, which the rule does not send'
	)
	// Nothing of them is held or claimed.
	assert.deepEqual(db.all('SELECT count(*) FROM label UNION ALL SELECT count(*) FROM tag'), [
		[0],
		[0],
	])
	assert.deepEqual(
		db.all(`SELECT def LIKE '%"task"%' FROM _lsync_unit WHERE checksum IS NOT NULL`),
		[[1]]
	)

	// Asked again they would be sent whole again, each time: the client
	// stops asking, and goes on reporting them.
	sockets.at(-1)!.end(1000)
	await settle()
	assert.deepEqual(wants, [['task', 'note', 'label', 'tag'], ['task']])
	assert.equal(client.wantErrors.length, 3)
	assert.equal(reports, 1)
	assert.equal(w.states.at(-1), 'live')
})

void test('a table dropped while its rows are held: that want is refused, the others sync', async (t) => {
	t.mock.timers.enable({ apis: ['setTimeout'] })
	const db = sqlite()
	db.exec(DDL)
	db.exec('CREATE TABLE note (id TEXT PRIMARY KEY, extra TEXT)')
	let lsn = 100
	const { sockets, WebSocket } = fakeWebSocket((ws, want) => {
		ws.say(units(want))
		ws.say(frame(lsn++, Object.fromEntries(want.wants.map((x, i) => [i + 1, [[x.rule, 'x']]]))))
		ws.say(SYNCED)
	})
	const w = watch()
	const client = new SyncClient({
		url: 'ws://engine.test/sync',
		token: () => TOKEN,
		db,
		transport: 'websocket',
		WebSocket,
		onState: w.onState,
	})
	t.after(() => client.stop())
	client.start([{ rule: 'task' }, { rule: 'note' }])
	await settle()
	assert.deepEqual(db.all('SELECT id FROM note'), [['note']])

	db.exec('DROP TABLE note')
	sockets.at(-1)!.end(1000)
	await settle()
	assert.equal(w.states.at(-1), 'live')
	assert.deepEqual(w.closes, [])
	assert.deepEqual(
		client.wantErrors.map((e) => [e.rule, e.error]),
		[['note', 'no local table note']]
	)
	assert.deepEqual(db.all('SELECT tbl FROM _lsync_member'), [['task']])
	// Applied: the frame after the one connection that only withdrew the
	// claims on the changed table.
	assert.deepEqual(db.all(`SELECT v FROM _lsync_state WHERE k = 'cursor'`), [['102']])
})

void test("local column names match the engine's without regard to case, as SQLite matches them", async (t) => {
	t.mock.timers.enable({ apis: ['setTimeout'] })
	const db = sqlite()
	db.exec('CREATE TABLE task (ID TEXT PRIMARY KEY, Extra TEXT NOT NULL)')
	const { WebSocket } = fakeWebSocket((ws, want) => {
		ws.say(units(want))
		ws.say(frame(100, { 1: [['a', 'x']] }))
		ws.say(SYNCED)
	})
	const notes: string[] = []
	const client = new SyncClient({
		url: 'ws://engine.test/sync',
		token: () => TOKEN,
		db,
		transport: 'websocket',
		WebSocket,
		onError: (m) => notes.push(m),
	})
	t.after(() => client.stop())
	client.start([{ rule: 'task' }])
	await settle()
	assert.deepEqual(db.all('SELECT ID, Extra FROM task'), [['a', 'x']])
	assert.deepEqual(notes, [])
	assert.deepEqual(client.wantErrors, [])
})

void test('a WANT is sent on the connection it was made for, whatever order the tokens come in', async (t) => {
	t.mock.timers.enable({ apis: ['setTimeout'] })
	const db = sqlite()
	db.exec(DDL)
	const wanted: number[] = []
	const { WebSocket } = fakeWebSocket((ws, want) => {
		wanted.push(want.wants.length)
		ws.say(units(want))
		ws.say(frame(100, {}))
		ws.say(SYNCED)
	})
	// Each token comes when the test says.
	const tokens: Array<(token: string) => void> = []
	const client = new SyncClient({
		url: 'ws://engine.test/sync',
		token: () => new Promise((resolve) => tokens.push(resolve)),
		db,
		WebSocket,
	})
	t.after(() => client.stop())
	client.start([{ rule: 'task' }])
	await settle()
	void client.want([{ rule: 'task' }, { rule: 'task', params: { p: '1' } }])
	await settle()
	assert.equal(tokens.length, 2)
	tokens[1]!(TOKEN)
	await settle()
	tokens[0]!(TOKEN)
	await settle()
	assert.deepEqual(wanted, [2])
})

void test('a token that never comes is a failed connection, not a client waiting for ever', async (t) => {
	t.mock.timers.enable({ apis: ['setTimeout'] })
	const db = sqlite()
	db.exec(DDL)
	const { sockets, WebSocket } = fakeWebSocket(() => {})
	const w = watch()
	const client = new SyncClient({
		url: 'ws://engine.test/sync',
		token: () => new Promise(() => {}),
		db,
		WebSocket,
		onState: w.onState,
	})
	t.after(() => client.stop())
	client.start([{ rule: 'task' }])
	for (let i = 0; i < 3; i++) {
		await settle()
		t.mock.timers.tick(8_000)
		await settle()
		assert.equal(w.closes.length, i + 1)
		t.mock.timers.tick(w.closes[i]!.retryInMs)
	}
	assert.deepEqual(
		w.closes.map((c) => c.retryInMs),
		[250, 500, 1000]
	)
	assert.match(w.closes[0]!.error, /token/)
	assert.equal(client.connMode, 'websocket')
	assert.equal(sockets.length, 4)
})

void test('a token is refreshed once, late in its life, however short that is or wrong the clock', async (t) => {
	t.mock.timers.enable({ apis: ['setTimeout'] })
	const now = Math.floor(Date.now() / 1000)
	const token = (claims: object) => `x.${btoa(JSON.stringify({ sub: 'u', ...claims }))}.x`
	for (const [name, claims, quietMs, refreshMs] of [
		['a minute to live', { exp: now + 60 }, 40_000, 46_000],
		// It expired ten minutes ago by this clock, which is what is wrong.
		['a clock ten minutes ahead', { iat: now - 640, exp: now - 600 }, 25_000, 31_000],
	] as const) {
		const db = sqlite()
		db.exec(DDL)
		// Answers after the WANT is sent, as an engine does: the client's
		// wait for the first answer starts then.
		const { sockets, WebSocket } = fakeWebSocket((ws, want) =>
			queueMicrotask(() => {
				ws.say(units(want))
				ws.say(frame(100, {}))
				ws.say(SYNCED)
			})
		)
		const client = new SyncClient({
			url: 'ws://engine.test/sync',
			token: () => token(claims),
			db,
			WebSocket,
		})
		client.start([{ rule: 'task' }])
		await settle()
		t.mock.timers.tick(quietMs)
		await settle()
		assert.equal(sockets.length, 1, `${name}: no new connection in ${quietMs}ms`)
		t.mock.timers.tick(refreshMs - quietMs)
		await settle()
		assert.equal(sockets.length, 2, `${name}: refreshed by ${refreshMs}ms`)
		client.stop()
	}
})

void test('a token valid for longer than a timer can wait is not refreshed at once', async () => {
	const db = sqlite()
	db.exec(DDL)
	const { sockets, WebSocket } = fakeWebSocket((ws, want) =>
		queueMicrotask(() => ws.say(units(want)))
	)
	const exp = Math.floor(Date.now() / 1000) + 30 * 86_400
	const client = new SyncClient({
		url: 'ws://engine.test/sync',
		token: () => `x.${btoa(JSON.stringify({ sub: 'u', exp }))}.x`,
		db,
		WebSocket,
	})
	client.start([{ rule: 'task' }])
	// Real timers: only they overflow.
	await new Promise((r) => setTimeout(r, 100))
	client.stop()
	assert.equal(sockets.length, 1)
})

void test('a token that cannot be had says nothing about the transport', async (t) => {
	t.mock.timers.enable({ apis: ['setTimeout'] })
	const db = sqlite()
	db.exec(DDL)
	const { sockets, WebSocket } = fakeWebSocket(() => {})
	const w = watch()
	const client = new SyncClient({
		url: 'ws://engine.test/sync',
		token: () => Promise.reject(Object.assign(new Error('token endpoint 401'), { status: 401 })),
		db,
		WebSocket,
		onState: w.onState,
	})
	t.after(() => client.stop())
	client.start([{ rule: 'task' }])
	for (let i = 0; i < 3; i++) {
		await settle()
		assert.equal(w.closes.length, i + 1)
		t.mock.timers.tick(w.closes[i]!.retryInMs)
	}
	assert.deepEqual(
		w.closes.map((c) => [c.httpStatus, c.retryInMs]),
		[
			[401, 250],
			[401, 500],
			[401, 1000],
		]
	)
	assert.equal(client.connMode, 'websocket')
	assert.equal(sockets.length, 4)
	assert.ok(!client.errors.some((e) => e.includes('WebSocket failed')))
})

void test('after the periodic WebSocket retry fails, a client on long polls goes back to them, unreported', async (t) => {
	t.mock.timers.enable({ apis: ['setTimeout'] })
	const db = sqlite()
	db.exec(DDL)
	// Long polls worked here, long enough ago that WebSockets are due a try.
	db.exec('CREATE TABLE _lsync_state (k TEXT PRIMARY KEY, v TEXT NOT NULL)')
	db.exec(`INSERT INTO _lsync_state VALUES ('transport', ?)`, [`poll ${Date.now() - 11 * 60_000}`])
	const { sockets, WebSocket } = fakeWebSocket()
	const posted: string[] = []
	t.mock.method(globalThis, 'fetch', (url: string) => {
		posted.push(url)
		return new Promise(() => {})
	})
	const w = watch()
	const client = new SyncClient({
		url: 'ws://engine.test/sync',
		token: () => TOKEN,
		db,
		WebSocket,
		onState: w.onState,
	})
	t.after(() => client.stop())
	client.start([{ rule: 'task' }])
	await settle()
	assert.equal(sockets.length, 1)
	assert.equal(client.connMode, 'poll')
	assert.deepEqual(posted, ['http://engine.test/sync/http?mode=poll'])
	assert.deepEqual(w.states, ['connecting'])
})

void test('localdb transport: a new want list ends live until the client is caught up on it', async (t) => {
	t.mock.timers.enable({ apis: ['setTimeout'] })
	const db = sqlite()
	db.exec(DDL)
	// Answers when told to, so the test sees the status in between.
	let answer = () => {}
	const { WebSocket } = fakeWebSocket((ws, want) => {
		answer = () => {
			ws.say(units(want))
			ws.say(frame(100, {}))
			ws.say(SYNCED)
		}
	})
	const real = globalThis.WebSocket
	globalThis.WebSocket = WebSocket
	t.after(() => {
		globalThis.WebSocket = real
	})
	const statuses: TransportStatus['state'][] = []
	const transport = localsyncTransport(
		{ run: async (fn) => fn(db), committed: () => {}, status: (s) => statuses.push(s.state) },
		{
			url: 'ws://engine.test/sync',
			token: TOKEN,
			wants: [{ rule: 'task' }],
			transport: 'websocket',
		}
	)
	t.after(() => transport.stop())
	transport.start()
	await settle()
	answer()
	await settle()
	assert.deepEqual(statuses, ['connecting', 'live'])
	transport.command!({ want: [{ rule: 'task' }, { rule: 'task', params: { p: '1' } }] })
	await settle()
	assert.deepEqual(statuses, ['connecting', 'live', 'connecting'])
	answer()
	await settle()
	assert.deepEqual(statuses, ['connecting', 'live', 'connecting', 'live'])
})

void test(
	'over HTTP, a response that ended before its frame failed to apply is not followed at once',
	{ timeout: 10_000 },
	async (t) => {
		const record = (kind: number, payload: Uint8Array | string) => {
			const body = Buffer.from(payload)
			const head = Buffer.alloc(5)
			head[0] = kind
			head.writeUInt32LE(body.length, 1)
			return Buffer.concat([head, body])
		}
		let requests = 0
		const server = http.createServer(async (req, res) => {
			requests++
			let body = ''
			for await (const c of req) body += String(c)
			res.writeHead(200, { 'content-type': 'application/octet-stream' })
			// A long poll: the response ends with its first frame.
			res.write(record(REC_TEXT, units(JSON.parse(body) as WantMsg)))
			res.end(record(REC_BINARY, frame(100, { 1: [['a', 'x']] })))
		})
		await new Promise<void>((r) => server.listen(0, '127.0.0.1', r))
		const db = sqlite()
		db.exec(DDL)
		db.exec(REFUSE)
		const closes: Array<{ retryInMs: number; requests: number }> = []
		let second = () => {}
		const twice = new Promise<void>((r) => (second = r))
		const client = new SyncClient({
			url: 'ws://engine.test/sync',
			httpUrl: `http://127.0.0.1:${(server.address() as AddressInfo).port}/sync/http`,
			token: () => TOKEN,
			db,
			transport: 'http',
			onState: (s, detail) => {
				if (s !== 'closed' || !detail) return
				closes.push({ retryInMs: detail.retryInMs, requests })
				if (closes.length === 2) second()
			},
		})
		t.after(() => {
			client.stop()
			server.closeAllConnections()
			server.close()
		})
		client.start([{ rule: 'task' }])
		await twice
		assert.deepEqual(closes, [
			{ retryInMs: 250, requests: 1 },
			{ retryInMs: 500, requests: 2 },
		])
	}
)
