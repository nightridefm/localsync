// Applier against hand-built frames on node:sqlite, for orderings the
// engine produces only under load.
import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'

import { Applier, type Db } from './apply.ts'
import {
	type ColumnDesc,
	memberHash,
	OP_PUT,
	OP_REMOVE,
	rowHash,
	type SqlValue,
	type UnitDesc,
} from './codec.ts'

function sqlite(): Db {
	const db = new DatabaseSync(':memory:')
	return {
		exec(sql, bind) {
			if (!bind) return db.exec(sql)
			const stmt = db.prepare(sql)
			// run() reports the last rowid, and throws for one past 2^53.
			stmt.setReadBigInts(true)
			stmt.run(...(bind as Array<string | number | bigint | null>))
		},
		all(sql, bind) {
			return db
				.prepare(sql)
				.all(...((bind ?? []) as Array<string | number | bigint | null>))
				.map((r) => Object.values(r) as SqlValue[])
		},
	}
}

const COLS: ColumnDesc[] = [{ name: 'id', kind: 'text' }]
const unit = (id: number, ref: number): UnitDesc => ({
	id,
	ref,
	rule: `r${id}`,
	table: 'task',
	columns: COLS,
	pk: [0],
})

const uvarint = (out: number[], v: number) => {
	for (; v >= 0x80; v = Math.floor(v / 128)) out.push((v % 128) | 0x80)
	out.push(v)
}
const row = (id: string) => {
	const b = [0]
	const s = new TextEncoder().encode(id)
	uvarint(b, s.length)
	return Uint8Array.from([...b, ...s])
}
const sum = (ids: string[]) =>
	ids.reduce((a, id) => (a + memberHash(rowHash(COLS, row(id)))) & ((1n << 64n) - 1n), 0n)

type Frag = { ref: number; reset?: boolean; puts?: string[]; checksum: bigint }
let lsn = 100
function frame(frags: Frag[]): Uint8Array {
	const b: number[] = [1]
	uvarint(b, lsn++)
	uvarint(b, frags.length)
	for (const f of frags) {
		uvarint(b, f.ref)
		b.push(f.reset ? 1 : 0)
		const c = new DataView(new ArrayBuffer(8))
		c.setBigUint64(0, f.checksum, true)
		b.push(...new Uint8Array(c.buffer))
		uvarint(b, f.puts?.length ?? 0)
		for (const id of f.puts ?? []) {
			const r = row(id)
			b.push(OP_PUT)
			uvarint(b, r.length)
			b.push(...r)
		}
	}
	return Uint8Array.from(b)
}

void test('a unit removed while a WANT for it again is in flight keeps its checksum', () => {
	const db = sqlite()
	db.exec('CREATE TABLE task (id TEXT PRIMARY KEY)')
	const ap = new Applier()
	ap.ensureSchema(db)
	// Ids as SyncClient assigns them, one per definition.
	db.exec(`INSERT INTO _lsync_unit (id, def) VALUES (1, 'project A'), (2, 'project B')`)
	const A = unit(1, 10)
	const B = unit(2, 20)
	ap.setUnits(db, [A])
	assert.deepEqual(
		ap.apply(
			db,
			frame([{ ref: 10, reset: true, puts: ['a1', 'a2'], checksum: sum(['a1', 'a2']) }]),
			'e'
		).drift,
		[]
	)
	// Swap to B, and straight back to A: the second WANT (A, under the
	// same id) is sent before the first swap's frame arrives. That frame
	// removes A; the next one sends A whole again.
	ap.setUnits(db, [B])
	ap.apply(
		db,
		frame([
			{ ref: 10, reset: true, checksum: 0n },
			{ ref: 20, reset: true, puts: ['b1'], checksum: sum(['b1']) },
		]),
		'e'
	)
	ap.setUnits(db, [A])
	const back = ap.apply(
		db,
		frame([
			{ ref: 20, reset: true, checksum: 0n },
			{ ref: 10, reset: true, puts: ['a1', 'a2'], checksum: sum(['a1', 'a2']) },
		]),
		'e'
	)
	assert.deepEqual(back.drift, [])
	// A later delta must build on A's stored checksum.
	const next = ap.apply(
		db,
		frame([{ ref: 10, puts: ['a3'], checksum: sum(['a1', 'a2', 'a3']) }]),
		'e'
	)
	assert.deepEqual(next.drift, [], next.why.join('; '))
	assert.deepEqual(db.all('SELECT id FROM task ORDER BY id'), [['a1'], ['a2'], ['a3']])
	// A claims its checksum on the next WANT; B, dropped, claims nothing.
	assert.deepEqual(db.all('SELECT id, checksum IS NOT NULL FROM _lsync_unit ORDER BY id'), [
		[1, 1],
		[2, 0],
	])
})

test('a database synced before _lsync_table migrates in place, keeping unit ids', () => {
	const db = sqlite()
	db.exec(`CREATE TABLE _lsync_unit (
		id INTEGER PRIMARY KEY, def TEXT NOT NULL UNIQUE, checksum TEXT NOT NULL DEFAULT '0',
		held INTEGER NOT NULL DEFAULT 0, drift INTEGER NOT NULL DEFAULT 0, tbl TEXT, pk_cols TEXT)`)
	db.exec(`INSERT INTO _lsync_unit VALUES
		(1, 'held', '11', 1, 0, 'task', '["id"]'),
		(2, 'drifted', '22', 1, 1, 'task', '["id"]'),
		(3, 'dropped', '0', 0, 0, NULL, NULL)`)
	new Applier().ensureSchema(db)
	assert.deepEqual(db.all('SELECT id, def, checksum FROM _lsync_unit ORDER BY id'), [
		[1, 'held', '11'],
		[2, 'drifted', null],
		[3, 'dropped', null],
	])
	assert.deepEqual(db.all('SELECT tbl, pk_cols FROM _lsync_table'), [['task', '["id"]']])
})

// Rows that leave in bulk: only those no other unit holds, whatever their key.
void test('dropping a big unit deletes exactly the rows nothing else holds', () => {
	const u64 = (v: bigint) => {
		const b: number[] = []
		let z = v << 1n
		for (; z >= 0x80n; z >>= 7n) b.push(Number(z & 0x7fn) | 0x80)
		return [...b, Number(z)]
	}
	const str = (v: string) => {
		const s = new TextEncoder().encode(v)
		const b: number[] = []
		uvarint(b, s.length)
		return [...b, ...s]
	}
	const f64 = (v: number) => [...new Uint8Array(new Float64Array([v]).buffer)]
	const shapes: Array<{ ddl: string; cols: ColumnDesc[]; key: (i: number) => number[] }> = [
		{
			ddl: 'id TEXT PRIMARY KEY',
			cols: [{ name: 'id', kind: 'text' }],
			key: (i) => str(`${i}"'\\[$] \u00e9\u{1F600}`),
		},
		{
			// As text, '007' and '7' are different rows.
			ddl: 'id TEXT PRIMARY KEY',
			cols: [{ name: 'id', kind: 'text' }],
			key: (i) => str(i % 2 ? `${i}` : `00${i + 1}`),
		},
		{
			// Past 2^53, where neighbours would be one JS number.
			ddl: 'id INTEGER PRIMARY KEY',
			cols: [{ name: 'id', kind: 'int' }],
			key: (i) => u64((1n << 60n) + BigInt(i)),
		},
		{
			ddl: 'a INTEGER, "b ""x" TEXT, PRIMARY KEY (a, "b ""x")',
			cols: [
				{ name: 'a', kind: 'int' },
				{ name: 'b "x', kind: 'text' },
			],
			key: (i) => [...u64(BigInt(i % 7)), ...str(`k${i}`)],
		},
	]
	for (const { ddl, cols, key } of shapes) {
		const db = sqlite()
		db.exec(`CREATE TABLE task (${ddl})`)
		const ap = new Applier()
		ap.ensureSchema(db)
		db.exec(`INSERT INTO _lsync_unit (id, def) VALUES (1, 'A'), (2, 'B')`)
		const desc = (id: number): UnitDesc => ({
			id,
			ref: id,
			rule: `r${id}`,
			table: 'task',
			columns: cols,
			pk: cols.map((_, i) => i),
		})
		const full = (i: number) => Uint8Array.from([0, ...key(i)])
		const total = (is: number[]) =>
			is.reduce((a, i) => (a + memberHash(rowHash(cols, full(i)))) & ((1n << 64n) - 1n), 0n)
		const raw = (ref: number, is: number[], checksum: bigint, kind: number, reset: boolean) => {
			const b: number[] = [1]
			uvarint(b, lsn++)
			uvarint(b, 1)
			uvarint(b, ref)
			b.push(reset ? 1 : 0)
			const c = new DataView(new ArrayBuffer(8))
			c.setBigUint64(0, checksum, true)
			b.push(...new Uint8Array(c.buffer))
			uvarint(b, is.length)
			for (const i of is) {
				const r = kind === OP_PUT ? full(i) : Uint8Array.from(key(i))
				b.push(kind)
				uvarint(b, r.length)
				b.push(...r)
			}
			return Uint8Array.from(b)
		}
		const range = (a: number, b: number) => Array.from({ length: b - a }, (_, i) => a + i)
		const count = () => Number(db.all('SELECT count(*) FROM task')[0]![0])
		// A holds 0..4999, B 4900..5199: more than one chunk, 100 shared.
		const [a, b] = [range(0, 5000), range(4900, 5200)]
		ap.setUnits(db, [desc(1), desc(2)])
		for (const [ref, is] of [
			[1, a],
			[2, b],
		] as const)
			assert.deepEqual(ap.apply(db, raw(ref, is, total(is), OP_PUT, true), 'e').drift, [])
		assert.equal(count(), 5200, ddl)
		ap.setUnits(db, [desc(2)])
		ap.apply(db, frame([]), 'e')
		assert.equal(count(), 300, ddl)
		assert.equal(Number(db.all('SELECT count(*) FROM _lsync_member')[0]![0]), 300)
		// The same through a frame that removes many rows, then a few.
		for (const [gone, left] of [
			[range(4900, 5100), range(5100, 5200)],
			[range(5100, 5103), range(5103, 5200)],
		] as const) {
			assert.deepEqual(ap.apply(db, raw(2, gone, total(left), OP_REMOVE, false), 'e').drift, [])
			assert.equal(count(), left.length, ddl)
		}
	}
	// A key JSON may not carry exactly is still deleted, in a frame of many.
	const db = sqlite()
	db.exec('CREATE TABLE task (id REAL PRIMARY KEY)')
	const cols: ColumnDesc[] = [{ name: 'id', kind: 'float' }]
	const ap = new Applier()
	ap.ensureSchema(db)
	db.exec(`INSERT INTO _lsync_unit (id, def) VALUES (1, 'A')`)
	ap.setUnits(db, [{ id: 1, ref: 1, rule: 'r', table: 'task', columns: cols, pk: [0] }])
	const bits = new BigUint64Array(1)
	let seed = 1n
	const exact = Array.from({ length: 2000 }, () => {
		seed = BigInt.asUintN(64, seed * 6364136223846793005n + 1442695040888963407n)
		bits[0] = seed & ~(1n << 62n)
		return new Float64Array(bits.buffer)[0]!
	})
	// In frames of a few rows: those are stored from the wire value.
	for (let i = 0; i < exact.length; i += 50) {
		const b: number[] = [1]
		uvarint(b, lsn++)
		b.push(1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0)
		uvarint(b, 50)
		for (const v of exact.slice(i, i + 50)) b.push(OP_PUT, 9, 0, ...f64(v))
		ap.apply(db, Uint8Array.from(b), 'e')
	}
	assert.equal(Number(db.all('SELECT count(*) FROM task')[0]![0]), 2000)
	ap.setUnits(db, [])
	ap.apply(db, frame([]), 'e')
	assert.equal(Number(db.all('SELECT count(*) FROM task')[0]![0]), 0)
})
