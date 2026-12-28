// End-to-end test: a client talks to the real server process through a mock rendezvous relay.
import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { setTimeout as sleep } from 'node:timers/promises'
import WebSocket, { WebSocketServer } from 'ws'
import { finalizeEvent, generateSecretKey, getPublicKey, verifyEvent } from 'nostr-tools/pure'
import { bech32 } from '@scure/base'
import { matchFilter } from 'nostr-tools/filter'
import * as nip19 from 'nostr-tools/nip19'
import * as nip44 from 'nostr-tools/nip44'
import { Store } from './store.js'
import { encodeNrv } from './relay.js'

const now = () => Math.floor(Date.now() / 1000)
const sign = (sk, kind, content = '', tags = [], created_at = now()) =>
  JSON.parse(JSON.stringify(finalizeEvent({ kind, content, tags, created_at }, sk))) // drops the "verified" marker

// Forwards events to matching subscriptions, without any verification.
async function mockRelay() {
  const server = new WebSocketServer({ port: 0 })
  const subs = new Map()
  server.on('connection', ws => {
    ws.on('message', data => {
      const [type, a, b] = JSON.parse(data)
      if (type === 'REQ') {
        subs.set(ws, { id: a, filter: b })
        ws.send(JSON.stringify(['EOSE', a]))
      } else if (type === 'EVENT') {
        assert.ok(Buffer.byteLength(data) < 65536, 'event exceeds the usual relay limit')
        for (const [to, sub] of subs) if (matchFilter(sub.filter, a)) to.send(JSON.stringify(['EVENT', sub.id, a]))
      }
    })
    ws.on('close', () => subs.delete(ws))
  })
  await once(server, 'listening')
  return { server, subs, url: `ws://127.0.0.1:${server.address().port}` }
}

test('store follows NIP-01', () => {
  const store = new Store(':memory:')
  const sk = generateSecretKey()
  const pk = getPublicKey(sk)
  const old = sign(sk, 0, 'old', [], 100)
  const recent = sign(sk, 0, 'new', [], 200)
  assert.equal(store.publish(recent).accepted, true)
  assert.equal(store.publish(old).accepted, false)
  assert.match(store.publish(recent).message, /^duplicate:/)
  store.publish(sign(sk, 0, 'newest', [], 300))
  assert.equal(store.query([{ kinds: [0] }]).length, 1)

  store.publish(sign(sk, 30000, 'a', [['d', 'a']], 10))
  store.publish(sign(sk, 30000, 'b', [['d', 'b']], 20))
  store.publish(sign(sk, 30000, 'a2', [['d', 'a']], 30))
  const contents = filters => store.query(filters).map(e => JSON.parse(e).content)
  assert.deepEqual(contents([{ kinds: [30000] }]), ['a2', 'b'])
  assert.deepEqual(contents([{ '#d': ['b'] }]), ['b'])
  assert.deepEqual(contents([{ '#d': ['b'] }, { authors: [pk], limit: 1 }]), ['newest', 'b'])
  assert.deepEqual(contents([{ since: 20, until: 30 }]), ['a2', 'b'])
  assert.deepEqual(contents([{ kinds: [] }]), [])
  assert.deepEqual(contents([{ limit: 0 }]), [])
  assert.throws(() => store.query([{ ids: ["' OR 1"] }]))
  assert.throws(() => store.query([]))

  assert.equal(store.publish(sign(sk, 20001)).accepted, false)
  assert.equal(store.publish({ ...sign(sk, 1), content: 'x' }).message, 'invalid: bad id or signature')
  for (const junk of [null, 1, {}, { kind: 1, created_at: 1 }]) assert.equal(store.publish(junk).accepted, false)
})

test('nrv encoding', () => {
  const pubkey = '3bf0c63fcb93463407af97a5e5ee64fa883d107ef9e558472c4eb9aaaefa459d'
  const relays = ['wss://r.x.com', 'wss://djbas.sadkb.com']
  const { prefix, words } = bech32.decode(encodeNrv(pubkey, relays), 5000)
  assert.equal(prefix, 'nrv')
  assert.equal(Buffer.from(bech32.fromWords(words)).toString('hex'), '0020' + pubkey +
    relays.map(url => '01' + url.length.toString(16).padStart(2, '0') + Buffer.from(url).toString('hex')).join(''))
})

test('serves requests over rendezvous relays', async t => {
  const [r1, r2] = [await mockRelay(), await mockRelay()]
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'hidden-relay-'))
  const port = 20000 + Math.floor(Math.random() * 10000)
  const base = `http://127.0.0.1:${port}/api/`
  let child
  const boot = async () => {
    child = spawn(process.execPath, ['server.js'], {
      cwd: import.meta.dirname, env: { ...process.env, DATA_DIR: dir, PORT: port }, stdio: ['ignore', 'pipe', 'inherit']
    })
    await once(child.stdout, 'data')
  }
  const shutdown = async () => { child.kill(); await once(child, 'exit') }
  const api = async (action, body) => {
    const res = await fetch(base + action, body && {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body)
    })
    return { status: res.status, ...await res.json() }
  }
  const until = async check => {
    for (let i = 0; i < 100; i++) {
      if (await check()) return
      await sleep(50)
    }
    assert.fail('timed out')
  }
  const connected = () => until(async () => {
    const { connections } = await api('state')
    return connections.length === 2 && connections.every(c => c.connected)
  })
  t.after(() => {
    child.kill()
    for (const r of [r1, r2]) { r.server.clients.forEach(c => c.terminate()); r.server.close() }
    fs.rmSync(dir, { recursive: true })
  })

  const [hidden, alice, bob, eve] = Array.from({ length: 4 }, generateSecretKey)
  const hiddenPk = getPublicKey(hidden)

  const makeRequest = (sk, payload, { created_at = now(), encryption = 'nip44_v2' } = {}) =>
    sign(sk, 24194, nip44.encrypt(JSON.stringify(payload), nip44.getConversationKey(sk, hiddenPk)),
      [['encryption', encryption], ['p', hiddenPk]], created_at)

  // Sends a request event on both relays and collects the responses seen on the first one.
  const send = async (sk, request, { forged } = {}) => {
    const [a, b] = [new WebSocket(r1.url), new WebSocket(r2.url)]
    await Promise.all([once(a, 'open'), once(b, 'open')])
    const responses = []
    a.on('message', data => {
      const [type, , event] = JSON.parse(data)
      if (type !== 'EVENT') return
      assert.ok(verifyEvent(event))
      assert.equal(event.pubkey, hiddenPk)
      assert.deepEqual(event.tags, [['p', getPublicKey(sk)], ['e', request.id]])
      responses.push(JSON.parse(nip44.decrypt(event.content, nip44.getConversationKey(sk, hiddenPk))))
    })
    a.send(JSON.stringify(['REQ', 'x', { kinds: [24195], '#p': [getPublicKey(sk)] }]))
    await once(a, 'message')
    if (forged) a.send(JSON.stringify(['EVENT', forged]))
    for (const ws of [a, b]) ws.send(JSON.stringify(['EVENT', request]))
    await sleep(500)
    a.close(); b.close()
    return responses
  }
  const call = (sk, method, params, options) => send(sk, makeRequest(sk, { method, params }, options))

  await boot()
  assert.deepEqual((await api('state')).relays, ['wss://nos.lol'])
  assert.equal((await api('start', {})).status, 400)
  assert.equal((await api('login', { nsec: 'nope' })).status, 400)
  const nsec = nip19.nsecEncode(hidden)
  const login = await api('login', { nsec })
  assert.equal(login.npub, nip19.npubEncode(hiddenPk))
  assert.ok(!JSON.stringify(login).includes(nsec))
  assert.equal((await api('relays', { relays: ['http://x'] })).status, 400)
  const config = await api('relays', { relays: [r1.url + '/', r2.url] })
  assert.equal(config.nrv, encodeNrv(hiddenPk, [r1.url, r2.url]))
  await api('whitelist', { npubs: [nip19.npubEncode(getPublicKey(alice))] })
  await api('start', {})
  await connected()

  // publish + request; each processed once although sent through two relays
  const note = sign(alice, 1, 'hello')
  let res = await call(alice, 'publish_events', { events: [note, { ...note, sig: '00' }, note] })
  assert.equal(res.length, 1)
  assert.equal(res[0].result_type, 'publish_events')
  assert.deepEqual(res[0].result.results.map(r => [r.id, r.accepted]), [[note.id, true], [note.id, false], [note.id, true]])
  res = await call(alice, 'request_events', { filters: [{ kinds: [1] }] })
  assert.deepEqual(res, [{ result_type: 'request_events', result: { seq: 0, total: 1, events: [note] } }])

  // errors
  assert.equal((await call(alice, 'nope'))[0].error.code, 'ERROR')
  assert.equal((await call(alice, 'request_events'))[0].error.code, 'ERROR')

  // ignored requests
  const all = { filters: [{}] }
  assert.deepEqual(await call(alice, 'request_events', all, { created_at: now() - 200 }), [])
  assert.deepEqual(await call(alice, 'request_events', all, { encryption: 'nip04' }), [])
  assert.deepEqual(await call(eve, 'request_events', all), [])
  // a forged copy must not block the real request
  const real = makeRequest(alice, { method: 'request_events', params: all })
  assert.equal((await send(alice, real, { forged: { ...real, sig: '0'.repeat(128) } })).length, 1)

  // follow list of a white-listed npub, read from the store
  assert.deepEqual(await call(bob, 'request_events', all), [])
  const follow = (sk, created_at) => sign(alice, 3, '', [['p', getPublicKey(sk)]], created_at)
  await call(alice, 'publish_events', { events: [follow(bob, now() - 10)] })
  assert.equal((await call(bob, 'request_events', all)).length, 1)
  // follows of follows are not allowed
  await call(bob, 'publish_events', { events: [sign(bob, 3, '', [['p', getPublicKey(eve)]])] })
  assert.deepEqual(await call(eve, 'request_events', all), [])
  // unfollowed again
  await call(alice, 'publish_events', { events: [follow(eve, now())] })
  assert.deepEqual(await call(bob, 'request_events', all), [])

  // big results are split
  const big = Array.from({ length: 6 }, (_, i) => sign(alice, 7, 'ü'.repeat(8000) + i))
  for (const event of big) await call(alice, 'publish_events', { events: [event] })
  res = await call(alice, 'request_events', { filters: [{ kinds: [7] }] })
  assert.ok(res.length > 1)
  assert.deepEqual(res.map(r => [r.result.seq, r.result.total]), res.map((_, i) => [i, res.length]))
  assert.deepEqual(res.flatMap(r => r.result.events).map(e => e.id).sort(), big.map(e => e.id).sort())

  // reconnects after a lost connection
  r1.server.clients.forEach(c => c.terminate())
  await until(async () => (await api('state')).connections.some(c => !c.connected))
  await connected()

  // keeps running with the same data after a restart
  await shutdown()
  await boot()
  await connected()
  assert.equal((await call(alice, 'request_events', { filters: [{ ids: [note.id] }] }))[0].result.events.length, 1)

  // stop
  await api('stop', {})
  await until(() => r1.subs.size === 0 && r2.subs.size === 0)
  assert.deepEqual(await call(alice, 'request_events', all), [])
  assert.equal((await api('state')).running, false)
})
