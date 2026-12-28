// Web UI, stored configuration and start/stop of the hidden relay.
import http from 'node:http'
import fs from 'node:fs'
import path from 'node:path'
import { getPublicKey } from 'nostr-tools/pure'
import * as nip19 from 'nostr-tools/nip19'
import { Store } from './store.js'
import { HiddenRelay, encodeNrv } from './relay.js'

const DATA_DIR = process.env.DATA_DIR ?? './data'
const PORT = Number(process.env.PORT ?? 3000)

fs.mkdirSync(DATA_DIR, { recursive: true })
const configFile = path.join(DATA_DIR, 'config.json')
const config = { nsec: null, relays: ['wss://nos.lol'], whitelist: [], running: false }
if (fs.existsSync(configFile)) Object.assign(config, JSON.parse(fs.readFileSync(configFile, 'utf8')))

const store = new Store(path.join(DATA_DIR, 'events.db'))
const page = fs.readFileSync(new URL('./index.html', import.meta.url))
let relay = null

function decode(type, value) {
  try {
    const decoded = nip19.decode(String(value).trim())
    if (decoded.type === type) return decoded.data
  } catch {}
  throw new Error(type === 'nsec' ? 'Not a valid nsec' : `Not a valid npub: ${value}`)
}

function parseRelay(value) {
  let url
  try { url = new URL(String(value).trim()) } catch {}
  if (!url || !['ws:', 'wss:'].includes(url.protocol)) throw new Error(`Not a valid relay URL: ${value}`)
  const href = url.pathname === '/' && !url.search ? `${url.protocol}//${url.host}` : url.href
  if (href.length > 255) throw new Error('Relay URL is too long')
  return href
}

function isAllowed(pubkey) {
  const whitelist = config.whitelist.map(npub => nip19.decode(npub).data)
  return whitelist.includes(pubkey) || store.isFollowedBy(pubkey, whitelist)
}

// Saves the changed configuration and (re)starts or stops the relay to match it.
function update(changes) {
  const next = { ...config, ...changes }
  fs.writeFileSync(configFile + '.tmp', JSON.stringify(next, null, 2), { mode: 0o600 })
  fs.renameSync(configFile + '.tmp', configFile)
  Object.assign(config, next)
  if (!config.running || 'nsec' in changes || 'relays' in changes) {
    relay?.stop()
    relay = null
  }
  if (config.running && !relay) {
    relay = new HiddenRelay({ secretKey: decode('nsec', config.nsec), relays: config.relays, store, isAllowed })
  }
}

// The nsec never leaves the server.
function state() {
  const pubkey = config.nsec && getPublicKey(decode('nsec', config.nsec))
  return {
    npub: pubkey && nip19.npubEncode(pubkey),
    nrv: pubkey && encodeNrv(pubkey, config.relays),
    relays: config.relays,
    whitelist: config.whitelist,
    running: config.running,
    connections: relay?.status() ?? [],
    events: store.count()
  }
}

const actions = {
  login({ nsec }) {
    update({ nsec: nip19.nsecEncode(decode('nsec', nsec)) })
  },
  logout() {
    update({ nsec: null, running: false })
  },
  relays({ relays }) {
    const urls = [...new Set(relays.map(parseRelay))]
    if (!urls.length) throw new Error('At least one rendezvous relay is required')
    if (urls.length > 10) throw new Error('At most 10 rendezvous relays are supported')
    update({ relays: urls })
  },
  whitelist({ npubs }) {
    update({ whitelist: [...new Set(npubs.map(npub => nip19.npubEncode(decode('npub', npub))))] })
  },
  start() {
    if (!config.nsec) throw new Error('Log in first')
    update({ running: true })
  },
  stop() {
    update({ running: false })
  }
}

async function readJson(req) {
  // Other websites can't send this content type without a CORS preflight, which is never granted.
  if (req.headers['content-type'] !== 'application/json') throw new Error('Expected JSON')
  let body = ''
  for await (const chunk of req) {
    body += chunk
    if (body.length > 1e6) throw new Error('Request too large')
  }
  return JSON.parse(body)
}

const server = http.createServer(async (req, res) => {
  const json = (status, data) => {
    res.writeHead(status, { 'content-type': 'application/json', 'cache-control': 'no-store' })
    res.end(JSON.stringify(data))
  }
  try {
    const action = req.url.match(/^\/api\/(\w+)$/)?.[1]
    if (req.method === 'GET' && req.url === '/') {
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' }).end(page)
    } else if (req.method === 'GET' && action === 'state') {
      json(200, state())
    } else if (req.method === 'POST' && Object.hasOwn(actions, action)) {
      actions[action](await readJson(req))
      json(200, state())
    } else {
      json(404, { error: 'Not found' })
    }
  } catch (err) {
    json(400, { error: err.message })
  }
})

update({}) // resumes the relay if it was running before a restart
server.listen(PORT, () => console.log(`listening on port ${PORT}`))

for (const signal of ['SIGTERM', 'SIGINT']) process.on(signal, () => process.exit(0))
