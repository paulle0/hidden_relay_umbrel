# Hidden Relay for Umbrel

An Umbrel app that runs a hidden relay as described in the
[hidden relay NIP](https://github.com/paulle0/hidden_relay_nip_rpc/blob/main/hidden_relay_nip_rpc.md).
It stores nostr events on your Umbrel and answers encrypted requests that arrive
through public rendezvous relays, so it needs no open port or domain.

This repository is an Umbrel community app store.

## Install

1. Merge to `main`. The `image` workflow publishes `ghcr.io/paulle0/hidden-relay-umbrel`.
2. Once only: make sure that the package is public (GitHub profile → Packages →
   hidden-relay-umbrel → Package settings). Umbrel can't pull a private image.
3. On Umbrel: App Store → ⋯ → Community App Stores, add
   `https://github.com/paulle0/hidden_relay_umbrel` and install Hidden Relay.

## Use

1. Log in with an nsec. It is the identity of the hidden relay, so a dedicated key is a good idea.
2. Check the rendezvous relays (default `wss://nos.lol`).
3. Add white-listed npubs. The relay's own npub is not included automatically.
4. Press Start, and copy the `nrv1…` address into your client.

The relay keeps running in the background, and resumes after a reboot, until you press Stop.

## Behaviour

- **Access:** white-listed npubs, and all npubs on their follow lists, can read and publish.
  Requests from anyone else are ignored silently. A follow list is the newest kind 3 event of a
  white-listed npub *stored on this relay*, so the client has to publish it here first.
- **Storage:** replaceable and addressable events keep only the newest version. Ephemeral events
  and events above about 40 kB (which would not fit into a response) are rejected.
  Deletion (NIP-09) and expiration (NIP-40) requests are not acted upon.
- **Limits:** 500 events per filter, 20 filters and 200 published events per request.
  Use `until` to page through more.
- **nsec:** stored unencrypted in the app's data folder, because the relay must start unattended.
  The UI is protected by the Umbrel login, and never shows the nsec again.

## Develop

```bash
cd app && npm ci && npm test
```

```bash
cd app && npm start
```

The UI is then on http://localhost:3000, with its data in `app/data`.

To release, change the version in `umbrel-app.yml` and the image tag in `docker-compose.yml`
(both in `paulle0-hidden-relay`), and push to `main`.
