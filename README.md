# ScriptCat Value Sync

A self-hosted Go server and ScriptCat userscript that keep GM values the same across browsers.

The server stores values per named group in SQLite, serves the sync engine userscript, and exposes a small token-protected JSON API. The engine installs as a ScriptCat background script and syncs any script that opts into the same `@storageName` store.

## Quick start

```sh
export SYNC_TOKEN="$(openssl rand -hex 32)"
echo "$SYNC_TOKEN"

docker build -t scriptcat-value-sync .
docker run -d \
  --name scriptcat-value-sync \
  --restart unless-stopped \
  -p 8080:8080 \
  -e SYNC_TOKEN="$SYNC_TOKEN" \
  -v scriptcat-value-sync-data:/data \
  scriptcat-value-sync
```

`PUBLIC_URL` is optional. When it is set (for example to `https://sync.example.com`), the served userscript uses it for its download URL and as the prefilled server URL. When it is empty, those values are derived from the request Host, which works for LAN IPs and hostnames. If you use a reverse proxy, set `PUBLIC_URL` to the external origin.

With Compose:

```sh
cp .env.example .env
# edit .env and set SYNC_TOKEN
docker compose up -d --build
```

`compose.yaml` publishes `${PUBLIC_PORT:-8080}` on the host and maps it to container port 8080. Set `PUBLIC_PORT` in `.env` or the environment to use a different host port.

The image is a multi-stage build: Go builds a static binary with the userscript embedded, and the runtime image is `scratch` running as UID 65532 with a `/data` volume for the SQLite database. To use a bind mount instead of a named volume, make the host directory writable by UID 65532.

## Connect ScriptCat

The engine needs a recent ScriptCat build with `@storageName`, `CAT_registerMenuInput`, and `@connect *` support (late 2025 or newer recommended).

1. Open `http://SERVER:8080/g/default` (or `/g/<group>`) and install the linked `sync.user.js` in ScriptCat. Installing directly from `http://SERVER:8080/sync.user.js?group=<group>` also works.
2. In ScriptCat, run the script menu item **Value Sync: set API token** and paste `SYNC_TOKEN`. The server URL is prefilled from the install URL; change it with **Value Sync: set server URL** if needed. **Value Sync: sync now** forces a sync and **Value Sync: status** shows the cursor, last sync time, and last error.
3. Add `@storageName vsync-<group>` to the metadata of each script whose values should sync in that group:

```js
// ==UserScript==
// @name         My Script
// @namespace    example
// @version      1.0.0
// @storageName  vsync-default
// @grant        GM_getValue
// @grant        GM_setValue
// @grant        GM_deleteValue
// @grant        GM_listValues
// ==/UserScript==
```

Scripts sharing a `@storageName` share one GM value store, both across tabs and across scripts. The engine runs as a background script on the same store, so every key in it syncs without per-script network code. Values a script stored before you added `@storageName` stay in its old store and are not migrated automatically.

A complete page script that stores a name and a counter and listens for live updates is in [`examples/demo.user.js`](examples/demo.user.js). It targets `https://example.com/*` so it can be installed without matching every site. Change `@match` and `@storageName` (`vsync-<group>`) to fit your setup, and avoid keys starting with `__vsync__`.

Use one group per independent pool of values. Each group gets its own engine script named `ScriptCat Value Sync (<group>)` with `@storageName vsync-<group>`, and several engine scripts can run side by side. Group names are 1 to 64 characters from `A-Z`, `a-z`, `0-9`, `_`, and `-`, starting with a letter or digit.

## How syncing works

- The engine watches the shared local store every `LOCAL_WATCH_INTERVAL_MS` (default 500 ms). Local creates, updates, and deletes are pushed before any pull in the same cycle.
- Remote changes arrive over one held server-sent-events connection to `GET /api/v1/groups/{group}/stream`. The server pushes each change as an SSE `changes` event as soon as it lands and sends a keepalive comment every 20 seconds, so an idle browser makes one request for the whole session instead of polling. Local writes are pushed over the normal API and the stream delivers remote changes at the same time. A conflict on the stream is sent as a `reset` event and handled like a `409` from a pull.
- If streaming is unavailable (an older server or a ScriptCat build without `responseType: "stream"`), the engine falls back to long polling with `wait=POLL_INTERVAL_MS` (default 55000 ms). The server holds an unchanged pull until a change lands or the wait expires, returning `200` with changes or `304 Not Modified` on timeout, then the engine reconnects. Local writes abort the held long poll so pushes are not delayed.
- Conflicts resolve per key by last write wins in server receive order. Each write gets the next group revision and a server timestamp. Deletes are stored as tombstones so deleted keys do not come back from another browser.
- On first run, state loss, or switching servers, local wins for keys that exist in both places. Keys only on the server are copied down, and every local key is pushed.
- The engine keeps its cursor, per-key hashes, and ETag in the reserved key `__vsync__:state`. Server URL and token live in `__vsync__:server` and `__vsync__:token`. Keys starting with `__vsync__` never sync, and the server rejects them.
- Scripts can hand a changed key to the engine explicitly by writing `{id, key, value, deleted}` to `__vsync__:outbox`. The engine listens on that key and polls it each tick, so the change is pushed even when ScriptCat's background value cache does not pick up another script's writes live.
- The engine stores its effective server URL and group in `__vsync__:server` and `__vsync__:group` at startup. SimpCity Tracking reads those plus `__vsync__:token`, sends the outbox message, and also pushes and pulls its own records directly against the same API, so it keeps syncing even when the engine's background cache cannot see live foreground writes.
- Deletions made while the engine is not running cannot be detected. If a key was removed locally while the engine was disabled and the server still has it, it is restored on the next sync.
- After repeated failures, automatic retries back off from 1 s up to 30 s. Saving the token or choosing **sync now** clears the backoff. The database has a random server identity: if it is replaced (for example after the database file is deleted), the engine receives `409 server_reset`, resets its local sync state, and bootstraps again. A cursor ahead of the server revision receives `409 cursor_ahead` and is handled the same way.
- `POLL_INTERVAL_MS` and `LOCAL_WATCH_INTERVAL_MS` are baked into the served userscript. Restart the server with different values, then reinstall or update the engine script in ScriptCat to pick them up.

## Server configuration

| Variable | Default | Description |
| --- | --- | --- |
| `SYNC_TOKEN` | required | Shared bearer token for the API and engine. Empty fails startup. |
| `ADDR` | `:8080` | Listen address. |
| `DB_PATH` | `./data/value-sync.db` | SQLite database path. The Docker image sets `/data/value-sync.db`. |
| `PUBLIC_URL` | empty | Origin such as `https://sync.example.com`, with no path, query, or credentials. Used for the served userscript and as its prefilled server URL. |
| `POLL_INTERVAL_MS` | `55000` | Idle long-poll wait baked into the served userscript for the fallback path, 1000 to 3600000. The server caps a single wait at 300000 ms. Keep the default below 60 s if a reverse proxy has a 60 s read timeout. |
| `LOCAL_WATCH_INTERVAL_MS` | `500` | Local store watch interval baked into the served userscript, 100 to 60000. |

The only runtime file is the SQLite database, opened in WAL mode with `synchronous=NORMAL`. It also stores the random server identity used to detect a replaced or recreated database. Back up the database file or the `/data` volume.

## HTTP API

All `/api/v1/` endpoints require `Authorization: Bearer $SYNC_TOKEN`. Responses are JSON with `Cache-Control: no-store`. Limits: keys up to 512 bytes, values up to 4 MiB of compact JSON, 500 changes per push, and 32 MiB per request body. Values can be any JSON value including `null`, strings, numbers, booleans, arrays, and objects.

### Endpoints

| Method and path | Purpose |
| --- | --- |
| `GET /healthz` | Unauthenticated health check. |
| `GET /api/v1/groups` | List groups with revision, live key count, tombstone count, and timestamps. |
| `POST /api/v1/groups/{group}/changes` | Apply an ordered batch of changes. Each change is `{"key": "...", "value": <json>, "deleted": false}` or `{"key": "...", "deleted": true}`. Returns one `{key, rev, updatedAt}` per change. |
| `GET /api/v1/groups/{group}/changes?since=<rev>&limit=<n>&server=<id>&wait=<ms>` | Return current entries with `rev > since` in ascending revision order. `limit` defaults to 500 and is capped at 1000. `server` is optional and carries the server identity the client last saw. `wait` is optional; when nothing changed yet, the server holds the request until a change is pushed to the group, the wait expires (capped at 300000 ms), or the client disconnects. Returns `group`, `server`, `cursor`, `latest`, `hasMore`, and `changes`. |
| `GET /api/v1/groups/{group}/stream?since=<rev>&limit=<n>&server=<id>` | Server-sent events stream for the group. Sends `event: changes` with the same JSON payload as a pull whenever entries with `rev > since` appear, plus `: keepalive` comments every 20 seconds. A cursor ahead of the server or a mismatched `server` identity is sent as an `event: reset` frame and closes the stream. |
| `GET /g/{group}/sync.user.js` | Render the engine userscript for a group. Also available as `/sync.user.js?group=<group>` and without `group` for `default`. |
| `GET /` and `GET /g/{group}` | HTML setup page with the install link for the group. |

Pushes are ordered on the server, so the last change for a key wins. A missing value with `deleted: false`, a value with `deleted: true`, and keys starting with `__vsync__` are rejected with `400`.

### Pull example

```sh
curl -sS -H "Authorization: Bearer $SYNC_TOKEN" \
  "http://localhost:8080/api/v1/groups/default/changes?since=0&limit=500"
```

```json
{
  "group": "default",
  "server": "9f2b6c1d4e7a8035b1c2d3e4f5a60718",
  "cursor": 2,
  "latest": 2,
  "hasMore": false,
  "changes": [
    {"key": "greeting", "value": "hello", "deleted": false, "rev": 1, "updatedAt": 1767225600000},
    {"key": "gone", "deleted": true, "rev": 2, "updatedAt": 1767225601000}
  ]
}
```

The response carries `ETag: "<group>-<cursor>"`. Sending that value in `If-None-Match` returns `304 Not Modified` when the result for the cursor is unchanged. With `wait=<ms>`, an unchanged pull stays open until a change arrives (returning `200` with the changes and a new `ETag`) or the wait expires (returning `304` with the same `ETag`). If the `server` parameter does not match the current server identity, the response is `409` with `code: "server_reset"` and the current `server` value. If `since` is greater than the group's latest revision, the response is `409` with `code: "cursor_ahead"` and `latest`. The engine resets its local sync state and bootstraps again on either conflict.

### Push example

```sh
curl -sS -X POST -H "Authorization: Bearer $SYNC_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"changes":[{"key":"greeting","value":"hello","deleted":false},{"key":"gone","deleted":true}]}' \
  "http://localhost:8080/api/v1/groups/default/changes"
```

```json
{
  "group": "default",
  "results": [
    {"key": "greeting", "rev": 1, "updatedAt": 1767225600000},
    {"key": "gone", "rev": 2, "updatedAt": 1767225600000}
  ]
}
```

## Operational notes

- There is no TLS in the container. Put it behind an HTTPS reverse proxy for anything beyond a trusted LAN and set `PUBLIC_URL` to the external origin. When behind a proxy, the server also honors `X-Forwarded-Proto` and `X-Forwarded-Host` if `PUBLIC_URL` is empty. The stream endpoint sets `X-Accel-Buffering: no` and writes a keepalive comment every 20 seconds; make sure the proxy does not buffer responses or apply a shorter idle read timeout. If the stream is cut or rejected the engine reconnects and, if streaming is unsupported, falls back to long polling after `POLL_INTERVAL_MS`.
- Through a named Cloudflare Tunnel, SSE streams pass through as long as the origin sends `text/event-stream` frames; the 20 second keepalive stays under Cloudflare's quiet-connection timeout, and the engine reconnects if an edge restart drops the stream. Quick tunnels (`trycloudflare.com`) can buffer the whole response and break SSE; the engine detects that no stream bytes arrive, retries once, then falls back to long polling, which works because each long poll response completes.
- The server trusts whoever holds `SYNC_TOKEN`. Every browser sharing the token can read and overwrite every group stored on the server.
- The token is never baked into the served userscript. It is stored on each browser under the reserved shared key `__vsync__:token`, so any script that shares the same `@storageName` can read it.
- Values are stored as plain JSON text in SQLite. Tombstones are kept indefinitely so stale browsers cannot resurrect deleted keys.
- SQLite runs with a single connection. This is sized for personal or household use, not for high write concurrency.

## Development

```sh
go test ./...
node --test internal/userscript/engine.test.mjs
go build -o bin/scriptcat-value-sync ./cmd/scriptcat-value-sync
```

The Go tests cover configuration, the HTTP API, validation, authentication, ETags, cursor and server identity resets, and SQLite persistence. The Node test runs the served userscript in a `vm` sandbox with mock `GM_*` APIs and `GM_xmlhttpRequest` wired to HTTP, covering multi-browser convergence, conflicts, bootstrap, backoff, and resets.

Layout:

- `cmd/scriptcat-value-sync`: binary entrypoint and healthcheck subcommand.
- `internal/config`: environment configuration and validation.
- `internal/store`: SQLite persistence and server identity.
- `internal/server`: HTTP routes, auth, and API handlers.
- `internal/userscript`: engine template (`engine.js`), rendering, and the Node test.
- `examples/demo.user.js`: example page script that syncs two values.
