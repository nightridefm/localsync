// Row hashes must match the Go engine byte for byte (wire.RowHash), or every
// unit checksum drifts. Golden data: internal/wire/testdata/rowhash.json.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import path from 'node:path'
import { test } from 'node:test'

import { type ColumnDesc, type Kind, memberHash, Reader, readValue, rowHash } from './codec.ts'

const golden = JSON.parse(
	readFileSync(
		path.resolve(import.meta.dirname, '../../../internal/wire/testdata/rowhash.json'),
		'utf8'
	)
) as { kinds: Kind[]; rows: Array<{ hex: string; hash: string; member: string }> }

void test('row hash matches the Go engine', () => {
	const cols: ColumnDesc[] = golden.kinds.map((kind, i) => ({ name: `c${i}`, kind }))
	for (const r of golden.rows)
		assert.equal(rowHash(cols, Buffer.from(r.hex, 'hex')).toString(), r.hash)
})

void test('member hash matches the Go engine', () => {
	for (const r of golden.rows) assert.equal(memberHash(BigInt(r.hash)).toString(), r.member)
})

void test('timestamps over the whole range Postgres stores', () => {
	const read = (us: bigint) => {
		const b: number[] = []
		let z = BigInt.asUintN(64, (us << 1n) ^ (us >> 63n))
		for (; z >= 0x80n; z >>= 7n) b.push(Number(z & 0x7fn) | 0x80)
		b.push(Number(z))
		return readValue(new Reader(Uint8Array.from(b)), { name: 'ts', kind: 'timestamp' })
	}
	// Microseconds as the engine sends them: internal/wire/codec_test.go.
	assert.equal(read(1772368496789123n), '2026-03-01T12:34:56.789Z')
	assert.equal(read(-1n), '1969-12-31T23:59:59.999Z')
	assert.equal(read(-62135596800500000n), '0000-12-31T23:59:59.500Z')
	assert.equal(read(-210863520000000000n), '-004712-01-01T00:00:00.000Z')
	// Past 2^53 us, where a double no longer holds every millisecond's edge.
	assert.equal(read(253402300799999999n), '9999-12-31T23:59:59.999Z')
	assert.equal(read(253402300800000000n), '+010000-01-01T00:00:00.000Z')
	assert.equal(read(8640000000000000000n), '+275760-09-13T00:00:00.000Z')
	assert.equal(read(8640000000000001000n), '+275760-09-13T00:00:00.001Z')
	assert.equal(read((1n << 63n) - 2n), '+294247-01-10T04:00:54.775Z')
	assert.equal(read(-(1n << 63n) + 1n), '+294247-01-10T04:00:54.775Z')
	assert.equal(read((1n << 63n) - 1n), 'infinity')
	assert.equal(read(-(1n << 63n)), '-infinity')
})
