// The hidden relay: listens on rendezvous relays for requests and answers them.
import WebSocket from 'ws'
import { finalizeEvent, getPublicKey, verifyEvent } from 'nostr-tools/pure'
import * as nip44 from 'nostr-tools/nip44'
import { encodeBytes } from 'nostr-tools/nip19'

const REQUEST = 24194
const RESPONSE = 24195
const MAX_AGE = 120 // seconds a request's created_at may be off
const PING_MS = 30_000
const MAX_RETRY_MS = 60_000

// NIP-44 pads this to a ~55 kB payload, which keeps the whole response event
// below the 64 KiB event limit that is common on relays.
const MAX_PLAINTEXT = 40960
const MAX_EVENT = MAX_PLAINTEXT - 200 // room for the JSON around the events
const MAX_PUBLISH = 200 // events per request, so that the results fit into one response

const now = () => Math.floor(Date.now() / 1000)

export function encodeNrv(pubkey, relays) {
  const tlv = (type, bytes) => [type, bytes.length, ...bytes]
  return encodeBytes('nrv', Uint8Array.from([
    ...tlv(0, Buffer.from(pubkey, 'hex')),
    ...relays.flatMap(url => tlv(1, Buffer.from(url, 'ascii')))
  ]))
}

// Groups event JSON strings so that each group fits into one response.
function split(events) {
  const parts = [[]]
  let size = 0
  for (const json of events) {
    const bytes = Buffer.byteLength(json) + 1
    if (size + bytes > MAX_EVENT && parts.at(-1).length) {
      parts.push([])
      size = 0
    }
    parts.at(-1).push(json)
    size += bytes
  }
  return parts
}

// Runs one decrypted request and returns the response payloads as JSON strings.
export function handleRequest(store, text) {
  let method = ''
  try {
    const request = JSON.parse(text)
    if (typeof request?.method !== 'string') throw new Error('missing method')
    method = request.method.slice(0, 100)
    const params = request.params ?? {}

    if (method === 'request_events') {
      const parts = split(store.query(params.filters))
      return parts.map((events, seq) =>
        `{"result_type":"request_events","result":{"seq":${seq},"total":${parts.length},"events":[${events.join(',')}]}}`)
    }
    if (method === 'publish_events') {
      if (!Array.isArray(params.events)) throw new Error('events must be an array')
      if (params.events.length > MAX_PUBLISH) throw new Error(`at most ${MAX_PUBLISH} events per request`)
      const results = params.events.map(event => store.publish(event, MAX_EVENT))
      return [JSON.stringify({ result_type: method, result: { results } })]
    }
    throw new Error(`unknown method: ${method}`)
  } catch (err) {
    return [JSON.stringify({ result_type: method, error: { code: 'ERROR', message: err.message } })]
  }
}

// One rendezvous relay connection that reconnects until closed.
class Connection {
  connected = false
  error = null
  #retryMs = 1000
  #closed = false

  constructor(url, pubkey, onEvent) {
    this.url = url
    this.pubkey = pubkey
    this.onEvent = onEvent
    this.#open()
  }

  #open() {
    const ws = this.ws = new WebSocket(this.url, { handshakeTimeout: 15_000, maxPayload: 1 << 20 })
    let alive = true
    // Detects connections that died silently, e.g. after a router restart.
    const ping = setInterval(() => {
      if (!alive) return ws.terminate()
      alive = false
      if (ws.readyState === WebSocket.OPEN) ws.ping()
    }, PING_MS)

    ws.on('pong', () => { alive = true })
    ws.on('open', () => {
      alive = true
      const filter = { kinds: [REQUEST], '#p': [this.pubkey], since: now() - MAX_AGE }
      ws.send(JSON.stringify(['REQ', 'requests', filter]))
    })
    ws.on('message', data => {
      alive = true
      let msg
      try { msg = JSON.parse(data) } catch { return }
      if (!Array.isArray(msg)) return
      if (msg[0] === 'EVENT') {
        this.onEvent(msg[2])
      } else if (msg[0] === 'EOSE') {
        // Only now is the relay known to have accepted the subscription.
        this.connected = true
        this.error = null
        this.#retryMs = 1000
      } else if (msg[0] === 'CLOSED') {
        this.error = `subscription closed: ${msg[2]}`
        ws.close()
      } else if (msg[0] === 'OK' && msg[2] === false) {
        console.warn(`${this.url} rejected a response: ${msg[3]}`)
      } else if (msg[0] === 'NOTICE') {
        console.warn(`${this.url} notice: ${msg[1]}`)
      }
    })
    ws.on('error', err => { this.error = err.message || err.code })
    ws.on('close', () => {
      clearInterval(ping)
      this.connected = false
      if (this.#closed) return
      this.error ??= 'connection lost'
      this.retry = setTimeout(() => this.#open(), this.#retryMs)
      this.#retryMs = Math.min(this.#retryMs * 2, MAX_RETRY_MS)
    })
  }

  send(message) {
    if (this.ws.readyState === WebSocket.OPEN) this.ws.send(message)
  }

  close() {
    this.#closed = true
    clearTimeout(this.retry)
    this.ws.terminate()
  }
}

export class HiddenRelay {
  #seen = new Map() // request id -> created_at

  // `isAllowed(pubkey)` decides whose requests are answered.
  constructor({ secretKey, relays, store, isAllowed }) {
    this.secretKey = secretKey
    this.pubkey = getPublicKey(secretKey)
    this.store = store
    this.isAllowed = isAllowed
    this.connections = relays.map(url => new Connection(url, this.pubkey, event => {
      try {
        this.#onRequest(event)
      } catch (err) {
        console.warn(`ignored a request: ${err.message}`)
      }
    }))
  }

  status() {
    return this.connections.map(({ url, connected, error }) => ({ url, connected, error }))
  }

  stop() {
    for (const connection of this.connections) connection.close()
  }

  #onRequest(event) {
    if (event?.kind !== REQUEST || !Array.isArray(event.tags)) return
    if (!(Math.abs(now() - event.created_at) <= MAX_AGE) || this.#seen.has(event.id)) return
    const recipients = event.tags.filter(t => t[0] === 'p')
    if (recipients.length !== 1 || recipients[0][1] !== this.pubkey) return
    if (event.tags.find(t => t[0] === 'encryption')?.[1] !== 'nip44_v2') return
    if (typeof event.pubkey !== 'string' || !this.isAllowed(event.pubkey) || !verifyEvent(event)) return

    // Remember the id only after verification, so that a forged copy can't block the real
    // request, and only as long as the created_at check would still let it through.
    for (const [id, created_at] of this.#seen) if (created_at < now() - MAX_AGE) this.#seen.delete(id)
    this.#seen.set(event.id, event.created_at)

    const key = nip44.getConversationKey(this.secretKey, event.pubkey)
    for (const payload of handleRequest(this.store, nip44.decrypt(event.content, key))) {
      const response = finalizeEvent({
        kind: RESPONSE,
        created_at: now(),
        tags: [['p', event.pubkey], ['e', event.id]],
        content: nip44.encrypt(payload, key)
      }, this.secretKey)
      const message = JSON.stringify(['EVENT', response])
      // The client may listen on any of the rendezvous relays.
      for (const connection of this.connections) connection.send(message)
    }
  }
}
