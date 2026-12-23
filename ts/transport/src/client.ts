// One connection to the engine. The client only ever says what it wants and
// what it has (WANT); the engine answers with the difference as atomic
// frames (docs/design.md section 7). Reconnect, subscribe, unsubscribe,
// token refresh and an engine restart are all the same message, each on a
// new connection, so the haves it carries are exactly what the client has
// applied. The connection is a WebSocket, or HTTP requests where WebSockets
// fail (http.ts).
import { Applier, type ApplyResult, type Db, type UnitsResult } from './apply.ts'
import { MSG_FRAME_PART, type UnitDesc } from './codec.ts'
import { type Conn, HttpConn, httpUrlFor, WsConn } from './http.ts'

export type Want = { rule: string; params?: Record<string, string> }

/**
 * A want the engine does not serve. permanent: refused (unknown rule, not
 * allowed, bad parameters); this WANT will never be served. Otherwise the
 * engine cannot evaluate it right now and keeps retrying; it leaves the
 * list when it recovers.
 */
export type WantError = Want & { error: string; permanent: boolean }

/** Why the connection closed, and when the client tries again. */
export type CloseDetail = { error: string; retryInMs: number; httpStatus?: number }

/**
 * 'open': connected, catching up. 'live': caught up on every want the
 * engine serves (the local database holds all of them at one point in
 * time); a new want list goes back to 'open' until it is.
 */
export type SyncState = 'connecting' | 'open' | 'live' | 'closed'

/** Exclusive access to the local database (localdb runs it inside its write fence). */
export type Run = <T>(fn: (db: Db) => T) => Promise<T>

export type SyncClientOptions = {
	url: string
	token: () => string | Promise<string>
	/** A database used directly, or `run` for access that must be serialised. */
	db?: Db
	run?: Run
	/** After every applied frame, with the local tables it touched. */
	onCommit?: (tables: Set<string>, rows: number) => void
	/** Connection state, for status reporting; detail is set for 'closed'. */
	onState?: (state: SyncState, detail?: CloseDetail) => void
	/** The wants the engine does not serve changed (refused or failing). */
	onWantErrors?: (errors: WantError[]) => void
	onError?: (message: string) => void
	/** Payload bytes received (frames and control), for measurement. */
	onBytes?: (n: number) => void
	WebSocket?: typeof WebSocket
	/**
	 * 'auto' (default): WebSocket, falling back to HTTP when WebSockets
	 * fail on this network (and trying them again every 10 minutes).
	 */
	transport?: 'auto' | 'websocket' | 'http'
	/** The engine's /sync/http URL; default: `url` with http(s) and /http appended. */
	httpUrl?: string
}

/** How the client is connecting: a WebSocket, a streamed HTTP response or long polls. */
export type ConnMode = 'websocket' | 'stream' | 'poll'

type IdError = { id: number; error: string }
type UnitsMsg = {
	type: 'units'
	epoch: string
	units: UnitDesc[]
	/** Refused for good. */
	errors: IdError[]
	/** Failing for now (the engine retries). */
	failures?: IdError[]
}
/** The failing wants changed. */
type FailuresMsg = { type: 'failures'; failures: IdError[] }
/** Every want is delivered (or failing): the client is caught up. */
type SyncedMsg = { type: 'synced' }
type ErrorMsg = { type: 'error'; message: string }
/** Liveness on an idle connection (engine sends one every 15s). */
type BeatMsg = { type: 'beat' }

// The first message (the answer to WANT) must arrive within firstMs, then
// something (a frame or a beat) every idleMs; otherwise the connection is
// dead or a proxy is holding it back.
// A long poll behind a buffering proxy answers only when it ends (the
// engine ends it within 20s).
const firstMs = 10_000
const firstStreamMs = 5_000
const firstPollMs = 30_000
const idleMs = 45_000
// For the app's token: under the engine's own wait for a WANT, so that a
// slow token endpoint is not taken for a transport that does not work.
const tokenMs = 8_000
// After WebSockets failed this often in a row, use HTTP.
const wsFailLimit = 2
const wsRetryMs = 10 * 60_000
// The wait before a reconnect: it doubles (up to retryMaxMs) for each
// connection in a row that failed or never answered.
const retryMs = 250
const retryMaxMs = 10_000
// The longest wait a timer takes (24.8 days); a longer one fires at once.
const timerMaxMs = 2 ** 31 - 1

// A unit is a rule, its parameters and the principal: the same rule for
// someone else (another user signing in on this database, a masquerade) is
// a different unit, so their state is never taken for this user's. Their
// units are then held but not wanted, and the next frame drops them.
const defKey = (w: Want, sub: string) =>
	JSON.stringify([
		w.rule,
		Object.entries(w.params ?? {}).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
		sub,
	])

/**
 * The token's claims, unverified: the engine verifies tokens, the client
 * only names its state by `sub` and schedules refreshes by `exp`.
 */
function claimsOf(token: string): { sub?: unknown; exp?: unknown; iat?: unknown } {
	try {
		return JSON.parse(atob(token.split('.')[1]!.replace(/-/g, '+').replace(/_/g, '/')))
	} catch {
		return {}
	}
}

function subOf(token: string): string {
	const { sub } = claimsOf(token)
	return typeof sub === 'string' ? sub : ''
}

export class SyncClient {
	private opts: SyncClientOptions
	private applier: Applier
	private conn: Conn | null = null
	/** Got a message on the current connection; got an error message. */
	private heard = false
	private failed = false
	private state: SyncState | null = null
	/** The last error on this connection, for the close detail. */
	private lastError = ''
	private lastHttpStatus: number | undefined
	/** Unit id -> want, for the wants sent last. */
	private sent = new Map<number, Want>()
	private refused: WantError[] = []
	private failing: WantError[] = []
	/**
	 * Wants the local database cannot store (apply.ts), by defKey without
	 * the principal: left out of every WANT from then on. Asked again, the
	 * engine would send them whole again, and over long polls each such
	 * answer ends the response.
	 */
	private unstorable = new Map<string, WantError>()
	/** Notes about columns not stored, already passed on. */
	private noted = new Set<string>()
	private watch: ReturnType<typeof setTimeout> | null = null
	private mode: ConnMode
	private wsFailures = 0
	private httpSince = 0
	private auto: boolean
	/** The mode recorded in _lsync_state (auto: where the next start begins). */
	private storedMode = ''
	private wants: Want[] = []
	private epoch = ''
	private stopped = true
	private backoff = retryMs
	private timer: ReturnType<typeof setTimeout> | null = null
	private refreshTimer: ReturnType<typeof setTimeout> | null = null
	private run: Run
	/** Parts of the frame being received. */
	private parts: Uint8Array[] = []
	/** Messages are applied strictly in arrival order, one at a time. */
	private queue: Promise<unknown> = Promise.resolve()
	readonly errors: string[] = []

	constructor(opts: SyncClientOptions) {
		this.opts = opts
		const db = opts.db
		if (opts.run) this.run = opts.run
		else if (db) this.run = async (fn) => fn(db)
		else throw new Error('SyncClient needs db or run')
		this.applier = new Applier()
		this.mode = opts.transport === 'http' ? 'stream' : 'websocket'
		this.auto = (opts.transport ?? 'auto') === 'auto'
	}

	/** The current transport mode (status and tests). */
	get connMode(): ConnMode {
		return this.mode
	}

	private enqueue<T>(fn: () => Promise<T>): Promise<T> {
		const next = this.queue.then(fn)
		this.queue = next.catch(() => {})
		return next
	}

	start(wants: Want[]): void {
		this.wants = wants
		this.stopped = false
		// The local tables may have changed while stopped.
		this.unstorable.clear()
		if (!this.auto) {
			this.connect()
			return
		}
		// Start where this database last connected: on a network that needs
		// HTTP (or long polls), every app load would otherwise wait for the
		// WebSocket and buffering checks again.
		void this.enqueue(() =>
			this.run((db) => {
				this.applier.ensureSchema(db)
				return db.all(`SELECT v FROM _lsync_state WHERE k = 'transport'`)[0]?.[0]
			})
		)
			.then(
				(v) => {
					const [mode, since] = String(v ?? '').split(' ')
					this.storedMode = mode || 'websocket'
					if (mode === 'stream' || mode === 'poll') {
						this.mode = mode
						this.httpSince = Number(since)
					}
				},
				() => {}
			)
			.then(() => this.connect())
	}

	/** Record the mode that works, for the next start. */
	private storeMode(): void {
		if (!this.auto || this.mode === this.storedMode) return
		this.storedMode = this.mode
		const v = `${this.mode} ${this.httpSince}`
		void this.enqueue(() =>
			this.run((db) => db.exec(`INSERT OR REPLACE INTO _lsync_state VALUES ('transport', ?)`, [v]))
		)
	}

	/** Replace the wanted set; applied atomically by the engine. */
	async want(wants: Want[]): Promise<void> {
		this.wants = wants
		// Not caught up on the new list until the engine says so.
		if (this.state === 'live') this.setState('open')
		this.rewant()
	}

	/** The wants not served now: refused, not storable here, then failing. */
	get wantErrors(): WantError[] {
		return [...this.refused, ...this.unstorable.values(), ...this.failing]
	}

	/**
	 * Send WANT again, on a new connection. Frames still in flight on the old
	 * one are dropped with it, so the haves describe what is applied. With no
	 * connection, the pending reconnect sends the current wants.
	 */
	private rewant(): void {
		const conn = this.conn
		if (!conn) return
		this.conn = null
		conn.close()
		this.connect()
	}

	stop(): void {
		this.stopped = true
		if (this.timer) clearTimeout(this.timer)
		if (this.refreshTimer) clearTimeout(this.refreshTimer)
		if (this.watch) clearTimeout(this.watch)
		this.conn?.close()
		this.conn = null
	}

	/** Unit id for a want, stable across connections (one per definition). */
	private unitId(db: Db, w: Want, sub: string): number {
		const key = defKey(w, sub)
		const row = db.all('SELECT id FROM _lsync_unit WHERE def = ?', [key])[0]
		if (row) return Number(row[0])
		db.exec('INSERT INTO _lsync_unit (def) VALUES (?)', [key])
		return Number(db.all('SELECT id FROM _lsync_unit WHERE def = ?', [key])[0]![0])
	}

	private async sendWant(conn: Conn): Promise<void> {
		const wantList = this.wants.filter((w) => !this.unstorable.has(defKey(w, '')))
		// The token first: its subject names the units (defKey). Not waited
		// for without end: a token request that hangs would hold the client
		// with no connection and no retry.
		const token = await new Promise<string>((resolve, reject) => {
			const late = setTimeout(() => reject(new Error('no token in time')), tokenMs)
			Promise.resolve()
				.then(() => this.opts.token())
				.then(resolve, reject)
				.finally(() => clearTimeout(late))
		})
		const sub = subOf(token)
		const { state, wants, have } = await this.enqueue(() =>
			this.run((db) => {
				this.applier.ensureSchema(db)
				return {
					state: new Map(
						db.all('SELECT k, v FROM _lsync_state').map(([k, v]) => [k as string, v as string])
					),
					wants: wantList.map((w) => ({
						id: this.unitId(db, w, sub),
						rule: w.rule,
						params: w.params ?? {},
					})),
					have: db
						.all('SELECT id, checksum FROM _lsync_unit WHERE checksum IS NOT NULL')
						.map(([id, checksum]) => ({ id: Number(id), checksum: String(checksum) })),
				}
			})
		)
		// Only on the connection this WANT was made for: sent on a later
		// one, after that one's own, it would leave the engine serving an
		// earlier want list.
		if (this.conn !== conn || !conn.open) return
		this.sent = new Map(wants.map((w) => [w.id, { rule: w.rule, params: w.params }]))
		conn.send(
			JSON.stringify({
				type: 'want',
				token,
				wants,
				have: { epoch: state.get('epoch') ?? '', cursor: state.get('cursor') ?? '0', units: have },
			})
		)
		this.watchdog(
			conn,
			this.mode === 'poll' ? firstPollMs : this.mode === 'stream' ? firstStreamMs : firstMs
		)
		this.scheduleRefresh(token)
	}

	/** Close conn unless a message arrives within ms (reset per message). */
	private watchdog(conn: Conn, ms: number): void {
		if (this.watch) clearTimeout(this.watch)
		this.watch = setTimeout(() => {
			if (this.conn !== conn) return
			if (!this.heard && this.mode === 'stream') {
				// The response is held back: a proxy buffers it. Long-poll
				// (not a failure: the next request goes out at once).
				this.mode = 'poll'
				this.error('HTTP stream held back by a proxy; long polling')
				this.conn = null
				conn.close()
				this.connect()
				return
			}
			this.error(this.heard ? 'connection idle; reconnecting' : 'no answer to WANT; reconnecting')
			conn.close()
		}, ms)
	}

	/**
	 * The engine stops serving a connection when its token expires, so
	 * re-send WANT (same wants, fresh token) shortly before that.
	 */
	private scheduleRefresh(token: string): void {
		if (this.refreshTimer) clearTimeout(this.refreshTimer)
		const { exp, iat } = claimsOf(token)
		if (typeof exp !== 'number') return
		let left = exp * 1000 - Date.now()
		// Expired already by this clock, so the clock is what is off: go
		// by the token's lifetime instead.
		if (left <= 0 && typeof iat === 'number') left = (exp - iat) * 1000
		// A minute before the end, or a quarter of what is left of a short
		// one: a fixed minute would reconnect a client with minute-long
		// tokens every few seconds.
		const delay = Math.min(timerMaxMs, Math.max(5_000, left - Math.min(60_000, left / 4)))
		this.refreshTimer = setTimeout(() => this.rewant(), delay)
	}

	private connect(): void {
		if (this.stopped) return
		if (this.mode !== 'websocket' && this.auto && Date.now() - this.httpSince > wsRetryMs) {
			// Networks change: try WebSockets again; one more failure returns here.
			this.mode = 'websocket'
			this.wsFailures = wsFailLimit - 1
		}
		const conn: Conn =
			this.mode === 'websocket'
				? new WsConn(this.opts.url, this.opts.WebSocket ?? WebSocket)
				: new HttpConn(this.opts.httpUrl ?? httpUrlFor(this.opts.url), this.mode === 'poll')
		this.conn = conn
		this.heard = false
		this.failed = false
		this.lastError = ''
		this.lastHttpStatus = undefined
		// Through the queue: frames of the previous connection may still be applying.
		this.parts = []
		void this.enqueue(async () => this.applier.resetRefs())
		// The next HTTP request of a live client is not a reconnect.
		if (this.state !== 'open' && this.state !== 'live') this.setState('connecting')
		// From here, not from the WANT: a WebSocket that never opens (a
		// network that drops them silently) would hold a client that has a
		// working transport to return to.
		if (this.mode === 'websocket') this.watchdog(conn, firstMs)
		conn.onopen = () => {
			if (this.conn !== conn) return
			// It opened; from here the wait is for the token (sendWant).
			if (this.watch) clearTimeout(this.watch)
			this.sendWant(conn).catch((err: unknown) => {
				if (this.conn !== conn) return
				// No token, no WANT: close, so the retry (with backoff) fetches
				// one again instead of leaving an idle connection.
				const status = (err as { status?: unknown } | null)?.status
				this.lastHttpStatus = typeof status === 'number' ? status : undefined
				this.error(`token: ${String(err)}`)
				this.failed = true
				conn.close()
			})
		}
		conn.onmessage = (data) => {
			if (this.conn !== conn) return
			if (!this.heard) {
				this.heard = true
				if (this.mode === 'websocket') this.wsFailures = 0
				if (this.state !== 'live') this.setState('open')
				this.storeMode()
			}
			this.watchdog(conn, idleMs)
			this.message(data, conn)
		}
		conn.onclose = (clean) => {
			if (this.conn !== conn) return
			if (this.watch) clearTimeout(this.watch)
			// Behind the frames it delivered: whether they applied decides
			// how soon the next connection follows.
			void this.enqueue(async () => this.ended(conn, clean))
		}
	}

	/**
	 * conn is over: connect again. At once when the engine ended it on
	 * purpose, after the shortest wait when it worked until it broke, and
	 * after a wait that doubles for every connection in a row that failed
	 * (the engine refused it, a frame did not apply) or never answered. An
	 * answer alone proves nothing: a client that cannot store what the
	 * engine sends would reconnect at the shortest wait for ever.
	 */
	private ended(conn: Conn, clean: boolean): void {
		if (this.conn !== conn) return
		this.conn = null
		if (this.watch) clearTimeout(this.watch)
		if (this.stopped) return
		// Not when the token could not be had (failed): that says nothing
		// about the transport.
		if (!this.heard && !this.failed && this.auto) {
			if (this.mode === 'websocket' && ++this.wsFailures >= wsFailLimit) {
				// To the HTTP mode that worked here before, if one did: after
				// the periodic WebSocket retry, a client on long polls would
				// otherwise wait out the held-back stream again. Nothing is
				// reported: the client is where it was, on another transport.
				this.mode = this.storedMode === 'poll' ? 'poll' : 'stream'
				this.httpSince = Date.now()
				this.error('WebSocket failed; trying HTTP')
				this.connect()
				return
			}
			if (this.mode !== 'websocket') {
				// HTTP failed too: likely the engine is down, not the
				// network. Alternate until one of them answers.
				this.mode = 'websocket'
				this.wsFailures = wsFailLimit - 1
			}
		}
		if (this.heard && !this.failed) {
			this.backoff = retryMs
			if (clean) {
				// An HTTP response that ran its course, a restart.
				this.connect()
				return
			}
		}
		this.setState('closed', {
			error: this.lastError || 'connection closed',
			retryInMs: this.backoff,
			httpStatus: this.lastHttpStatus,
		})
		this.timer = setTimeout(() => this.connect(), this.backoff)
		this.backoff = Math.min(this.backoff * 2, retryMaxMs)
	}

	/**
	 * A frame of conn was not applied as the engine meant it: conn is over
	 * now, so no later frame of it is applied on top of the gap.
	 */
	private fail(conn: Conn): void {
		if (this.conn !== conn) return
		this.failed = true
		conn.close()
		this.ended(conn, false)
	}

	private setState(s: SyncState, detail?: CloseDetail): void {
		if (this.state === s) return
		this.state = s
		this.opts.onState?.(s, detail)
	}

	private wantErrorsOf(errs: IdError[], permanent: boolean): WantError[] {
		const out: WantError[] = []
		for (const e of errs) {
			const w = this.sent.get(e.id) ?? { rule: `unit ${e.id}` }
			out.push({ ...w, error: e.error, permanent })
		}
		return out
	}

	private setWantErrors(refused: WantError[] | null, failing: WantError[]): void {
		const before = JSON.stringify([this.refused, this.failing])
		if (refused) this.refused = refused
		this.failing = failing
		if (JSON.stringify([this.refused, this.failing]) !== before)
			this.opts.onWantErrors?.(this.wantErrors)
	}

	private message(data: string | ArrayBuffer, conn: Conn): void {
		if (typeof data === 'string') {
			this.opts.onBytes?.(data.length)
			const m = JSON.parse(data) as UnitsMsg | FailuresMsg | SyncedMsg | ErrorMsg | BeatMsg
			if (m.type === 'units') {
				this.epoch = m.epoch
				const refused = this.wantErrorsOf(m.errors ?? [], true)
				for (const e of refused) this.error(`want ${e.rule}: ${e.error}`)
				this.setWantErrors(refused, this.wantErrorsOf(m.failures ?? [], false))
				void this.enqueue(async () => {
					if (this.conn !== conn) return
					let r: UnitsResult
					try {
						r = await this.run((db) => this.applier.setUnits(db, m.units))
					} catch (err) {
						this.error(`units failed: ${String(err)}`)
						this.fail(conn)
						return
					}
					for (const note of r.notes) {
						if (this.noted.has(note)) continue
						this.noted.add(note)
						this.opts.onError?.(note)
					}
					if (r.reshaped.length) {
						// This WANT claimed rows stored under other columns. The
						// claims are withdrawn now: the next WANT gets them whole.
						this.opts.onError?.(`local table ${r.reshaped.join(', ')} changed; resyncing`)
						this.rewant()
						return
					}
					// A want the local database cannot hold is as refused as
					// one the engine does not serve; the others sync.
					if (!r.unstorable.length) return
					for (const e of this.wantErrorsOf(r.unstorable, true)) {
						this.error(`want ${e.rule}: ${e.error}`)
						this.unstorable.set(defKey(e, ''), e)
					}
					this.opts.onWantErrors?.(this.wantErrors)
				})
			} else if (m.type === 'failures') {
				for (const e of m.failures) this.error(`unit ${e.id}: ${e.error}`)
				this.setWantErrors(null, this.wantErrorsOf(m.failures, false))
			} else if (m.type === 'synced') {
				// After the frame before it is applied: 'live' means the local
				// database holds it.
				void this.enqueue(async () => {
					if (this.conn !== conn) return
					// Caught up: a failure after this is the first in a row.
					this.backoff = retryMs
					this.setState('live')
				})
			} else if (m.type === 'error') {
				this.failed = true
				this.error(m.message)
			}
			return
		}
		const buf = new Uint8Array(data)
		this.opts.onBytes?.(buf.byteLength)
		// A frame may arrive in parts; it is applied once, whole.
		if (buf[0] === MSG_FRAME_PART) {
			this.parts.push(buf)
			return
		}
		const parts = this.parts.length ? [...this.parts, buf] : buf
		this.parts = []
		const epoch = this.epoch
		void this.enqueue(async () => {
			// Frames of a connection that is over are dropped with it: the
			// next WANT's haves say what was applied.
			if (this.conn !== conn) return
			let r: ApplyResult
			try {
				r = await this.run((db) => this.applier.apply(db, parts, epoch))
			} catch (err) {
				this.error(`apply failed: ${String(err)}`)
				this.fail(conn)
				return
			}
			this.opts.onCommit?.(r.tables, r.rows)
			if (r.drift.length) {
				// Checksum drift: the unit is excluded from `have` on the next
				// WANT, so the engine re-sends it whole.
				this.error(`checksum drift in units ${r.drift.join(', ')}; resyncing (${r.why.join('; ')})`)
				this.fail(conn)
			}
		})
	}

	private error(msg: string): void {
		this.lastError = msg
		this.errors.push(msg)
		this.opts.onError?.(msg)
	}
}
