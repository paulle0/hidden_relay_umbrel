// Event store: NIP-01 storage and filter semantics on top of SQLite.
import { DatabaseSync } from 'node:sqlite'
import { verifyEvent } from 'nostr-tools/pure'

export const MAX_LIMIT = 500 // most events returned per filter

const isReplaceable = kind => kind === 0 || kind === 3 || (kind >= 10000 && kind < 20000)
const isEphemeral = kind => kind >= 20000 && kind < 30000
const isAddressable = kind => kind >= 30000 && kind < 40000
const isUint = n => Number.isSafeInteger(n) && n >= 0
const isHex64 = s => typeof s === 'string' && /^[0-9a-f]{64}$/.test(s)

export class Store {
  constructor(path) {
    this.db = new DatabaseSync(path)
    this.db.exec(`
      PRAGMA journal_mode = WAL;
      PRAGMA foreign_keys = ON;
      CREATE TABLE IF NOT EXISTS events (
        seq INTEGER PRIMARY KEY,
        id TEXT NOT NULL UNIQUE,
        pubkey TEXT NOT NULL,
        kind INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        d TEXT NOT NULL,
        json TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS events_author ON events (pubkey, kind, created_at);
      CREATE INDEX IF NOT EXISTS events_kind ON events (kind, created_at);
      CREATE INDEX IF NOT EXISTS events_time ON events (created_at);
      CREATE TABLE IF NOT EXISTS tags (
        seq INTEGER NOT NULL REFERENCES events (seq) ON DELETE CASCADE,
        name TEXT NOT NULL,
        value TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS tags_value ON tags (name, value);
      CREATE INDEX IF NOT EXISTS tags_seq ON tags (seq);
    `)
  }

  count() {
    return this.db.prepare('SELECT count(*) AS n FROM events').get().n
  }

  // Is `pubkey` on the stored follow list (kind 3) of one of `authors`?
  isFollowedBy(pubkey, authors) {
    return !!this.db.prepare(`
      SELECT 1 FROM tags JOIN events USING (seq)
      WHERE tags.name = 'p' AND tags.value = ?
        AND events.kind = 3 AND events.pubkey IN (SELECT value FROM json_each(?))
      LIMIT 1`).get(pubkey, JSON.stringify(authors))
  }

  // Returns { id, accepted, message } with the meaning of a NIP-01 OK message.
  // `maxSize` is the largest event (in bytes of JSON) worth accepting.
  publish(event, maxSize = Infinity) {
    const result = (accepted, message) => ({ id: isHex64(event?.id) ? event.id : '', accepted, message })

    if (!isUint(event?.kind) || event.kind > 65535 || !isUint(event.created_at)) {
      return result(false, 'invalid: malformed event')
    }
    if (!verifyEvent(event)) return result(false, 'invalid: bad id or signature')
    if (isEphemeral(event.kind)) return result(false, 'blocked: ephemeral events are not stored')

    const { id, pubkey, created_at, kind, tags, content, sig } = event
    const json = JSON.stringify({ id, pubkey, created_at, kind, tags, content, sig })
    if (Buffer.byteLength(json) > maxSize) return result(false, 'invalid: event too large')
    if (this.db.prepare('SELECT 1 FROM events WHERE id = ?').get(id)) {
      return result(true, 'duplicate: already have this event')
    }

    const d = isAddressable(kind) ? (tags.find(t => t[0] === 'd')?.[1] ?? '') : ''
    this.db.exec('BEGIN')
    try {
      if (isReplaceable(kind) || isAddressable(kind)) {
        const old = this.db
          .prepare('SELECT seq, id, created_at FROM events WHERE pubkey = ? AND kind = ? AND d = ?')
          .get(pubkey, kind, d)
        // Newest wins; on a tie the lowest id wins.
        if (old && (old.created_at > created_at || (old.created_at === created_at && old.id < id))) {
          this.db.exec('ROLLBACK')
          return result(false, 'blocked: a newer version is already stored')
        }
        if (old) this.db.prepare('DELETE FROM events WHERE seq = ?').run(old.seq)
      }
      const { lastInsertRowid } = this.db
        .prepare('INSERT INTO events (id, pubkey, kind, created_at, d, json) VALUES (?, ?, ?, ?, ?, ?)')
        .run(id, pubkey, kind, created_at, d, json)
      const insertTag = this.db.prepare('INSERT INTO tags (seq, name, value) VALUES (?, ?, ?)')
      for (const [name, value] of tags) {
        if (/^[a-zA-Z]$/.test(name) && value !== undefined) insertTag.run(lastInsertRowid, name, value)
      }
      this.db.exec('COMMIT')
    } catch (err) {
      if (this.db.isTransaction) this.db.exec('ROLLBACK')
      throw err
    }
    return result(true, '')
  }

  // Events matching any of the NIP-01 filters, newest first. Throws on malformed filters.
  query(filters) {
    if (!Array.isArray(filters) || !filters.length || filters.length > 20) {
      throw new Error('filters must be an array of 1 to 20 filters')
    }
    const found = new Map()
    for (const filter of filters) {
      for (const row of this.#queryOne(filter)) found.set(row.id, row)
    }
    return [...found.values()]
      .sort((a, b) => b.created_at - a.created_at || (a.id < b.id ? -1 : 1))
      .map(row => row.json)
  }

  #queryOne(filter) {
    if (!filter || typeof filter !== 'object' || Array.isArray(filter)) {
      throw new Error('a filter must be an object')
    }
    const where = []
    const args = []
    const list = (key, valid) => {
      if (!Array.isArray(filter[key]) || !filter[key].every(valid)) throw new Error(`invalid filter field: ${key}`)
      return JSON.stringify(filter[key])
    }
    const uint = key => {
      if (!isUint(filter[key])) throw new Error(`invalid filter field: ${key}`)
      return filter[key]
    }
    const IN = 'IN (SELECT value FROM json_each(?))'
    let limit = MAX_LIMIT

    for (const key of Object.keys(filter)) {
      if (filter[key] == null) continue
      if (key === 'ids') where.push(`id ${IN}`), args.push(list(key, isHex64))
      else if (key === 'authors') where.push(`pubkey ${IN}`), args.push(list(key, isHex64))
      else if (key === 'kinds') where.push(`kind ${IN}`), args.push(list(key, isUint))
      else if (key === 'since') where.push('created_at >= ?'), args.push(uint(key))
      else if (key === 'until') where.push('created_at <= ?'), args.push(uint(key))
      else if (key === 'limit') limit = Math.min(uint(key), MAX_LIMIT)
      else if (/^#[a-zA-Z]$/.test(key)) {
        where.push(`seq IN (SELECT seq FROM tags WHERE name = ? AND value ${IN})`)
        args.push(key[1], list(key, v => typeof v === 'string'))
      }
      // Unknown fields are ignored.
    }
    return this.db.prepare(`
      SELECT id, created_at, json FROM events
      ${where.length ? 'WHERE ' + where.join(' AND ') : ''}
      ORDER BY created_at DESC, id ASC LIMIT ?`).all(...args, limit)
  }
}
