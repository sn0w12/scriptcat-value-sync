import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import vm from "node:vm";

const template = readFileSync(new URL("./engine.js", import.meta.url), "utf8");

function renderEngine({ group, storageName, serverUrl, pollIntervalMS = 5000, localWatchIntervalMS = 500 }) {
  const values = {
    "{{.Version}}": "1.0.0",
    "{{.Group}}": group,
    "{{.GroupJSON}}": JSON.stringify(group),
    "{{.StorageName}}": storageName,
    "{{.StorageNameJSON}}": JSON.stringify(storageName),
    "{{.DefaultServerJSON}}": JSON.stringify(serverUrl),
    "{{.DownloadURL}}": serverUrl + "/g/" + group + "/sync.user.js",
    "{{.ConnectHost}}": new URL(serverUrl).hostname,
    "{{.PollIntervalMS}}": String(pollIntervalMS),
    "{{.LocalWatchIntervalMS}}": String(localWatchIntervalMS),
  };
  let code = template;
  for (const [placeholder, value] of Object.entries(values)) {
    code = code.split(placeholder).join(value);
  }
  if (code.includes("{{") || code.includes("}}")) {
    throw new Error("unresolved template placeholder");
  }
  return code;
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

let fakeServerCounter = 0;

class FakeServer {
  constructor(token = "test-token") {
    this.token = token;
    this.serverId = "server-" + ++fakeServerCounter;
    this.groups = new Map();
    this.log = [];
    this.http = createServer((req, res) => {
      this.handle(req, res).catch((err) => {
        res.statusCode = 500;
        res.end(JSON.stringify({ error: String(err) }));
      });
    });
    this.http.on("request", (req, res) => {
      res.on("finish", () => {
        this.log.push({
          method: req.method,
          path: req.url.split("?")[0],
          query: req.url.includes("?") ? req.url.slice(req.url.indexOf("?") + 1) : "",
          status: res.statusCode,
          ifNoneMatch: req.headers["if-none-match"] || "",
        });
      });
    });
  }

  async start() {
    await new Promise((resolve) => this.http.listen(0, "127.0.0.1", resolve));
    this.url = "http://127.0.0.1:" + this.http.address().port;
    return this;
  }

  async stop() {
    this.http.closeAllConnections?.();
    await new Promise((resolve) => this.http.close(resolve));
  }

  reset() {
    this.groups.clear();
  }

  replace() {
    this.groups.clear();
    this.serverId = "server-" + ++fakeServerCounter;
  }

  ensureGroup(name) {
    let group = this.groups.get(name);
    if (!group) {
      group = { rev: 0, entries: new Map() };
      this.groups.set(name, group);
    }
    return group;
  }

  applyChanges(name, changes) {
    const group = this.ensureGroup(name);
    const results = [];
    for (const change of changes) {
      if (typeof change.key !== "string" || !change.key) throw new Error("invalid key");
      if (change.key.startsWith("__vsync__")) throw new Error("reserved key");
      if (!change.deleted && !Object.prototype.hasOwnProperty.call(change, "value")) {
        throw new Error("value required");
      }
      group.rev += 1;
      group.entries.set(change.key, {
        value: change.deleted ? undefined : structuredClone(change.value),
        deleted: Boolean(change.deleted),
        rev: group.rev,
        updatedAt: Date.now(),
      });
      results.push({ key: change.key, rev: group.rev, updatedAt: Date.now() });
    }
    return results;
  }

  pushDirect(name, changes) {
    return this.applyChanges(name, changes);
  }

  snapshot(name) {
    const group = this.groups.get(name);
    if (!group) return {};
    return Object.fromEntries(
      Array.from(group.entries, ([key, entry]) => [
        key,
        entry.deleted ? { deleted: true, rev: entry.rev } : { value: entry.value, rev: entry.rev },
      ]),
    );
  }

  async handle(req, res) {
    const url = new URL(req.url, this.url);
    const send = (status, payload, headers = {}) => {
      const body = payload === undefined ? "" : JSON.stringify(payload);
      res.writeHead(status, {
        "Content-Type": "application/json; charset=utf-8",
        ...headers,
        ...(body ? { "Content-Length": Buffer.byteLength(body) } : {}),
      });
      res.end(body);
    };
    if (req.headers.authorization !== "Bearer " + this.token) {
      send(401, { error: "unauthorized" });
      return;
    }
    const match = /^\/api\/v1\/groups\/([^/]+)\/changes$/.exec(url.pathname);
    if (!match) {
      send(404, { error: "not found" });
      return;
    }
    const name = decodeURIComponent(match[1]);
    if (req.method === "POST") {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      let body;
      try {
        body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      } catch (_) {
        send(400, { error: "invalid JSON body" });
        return;
      }
      if (!body || !Array.isArray(body.changes)) {
        send(400, { error: "changes array required" });
        return;
      }
      try {
        const results = this.applyChanges(name, body.changes);
        send(200, { group: name, results });
      } catch (err) {
        send(400, { error: err.message });
      }
      return;
    }
    if (req.method === "GET") {
      const since = Number(url.searchParams.get("since") || "0");
      const limit = Number(url.searchParams.get("limit") || "500");
      const providedServer = url.searchParams.get("server") || "";
      if (providedServer && providedServer !== this.serverId) {
        send(409, { error: "server identity changed", code: "server_reset", server: this.serverId });
        return;
      }
      const group = this.groups.get(name);
      const latest = group ? group.rev : 0;
      if (since > latest) {
        send(409, { error: "cursor ahead", code: "cursor_ahead", latest });
        return;
      }
      let entries = group
        ? Array.from(group.entries.entries())
            .filter(([, entry]) => entry.rev > since)
            .sort((a, b) => a[1].rev - b[1].rev)
        : [];
      const hasMore = entries.length > limit;
      entries = entries.slice(0, limit);
      const cursor = entries.length ? entries[entries.length - 1][1].rev : since;
      const etag = `"${name}-${cursor}"`;
      const ifNoneMatch = req.headers["if-none-match"] || "";
      const matched = ifNoneMatch.split(",").some((part) => {
        const candidate = part.trim().replace(/^W\//, "");
        return candidate === "*" || candidate === etag;
      });
      if (matched) {
        res.writeHead(304, { ETag: etag });
        res.end();
        return;
      }
      const changes = entries.map(([key, entry]) => {
        const change = { key, deleted: entry.deleted, rev: entry.rev, updatedAt: entry.updatedAt };
        if (!entry.deleted) change.value = entry.value;
        return change;
      });
      send(200, { group: name, server: this.serverId, cursor, latest, hasMore, changes }, { ETag: etag });
      return;
    }
    send(405, { error: "method not allowed" });
  }
}

let browserCounter = 0;

function createBrowser(serverUrl, { hooks = {}, staleExternal = false } = {}) {
  const id = ++browserCounter;
  const store = new Map();
  const cache = new Map();
  const listeners = new Map();
  let listenerSeq = 0;
  const menus = new Map();
  const notifications = [];
  const intervals = [];
  const timeouts = [];
  const logs = [];
  const clock = { now: 1_700_000_000_000 };
  let inflight = 0;
  let activeLocalTick = null;
  let activeRemoteTick = null;

  class FakeDate extends Date {
    constructor(...args) {
      if (args.length === 0) super(clock.now);
      else super(...args);
    }
    static now() {
      return clock.now;
    }
  }

  const consoleMock = {
    log: (...args) => logs.push(["log", ...args]),
    warn: (...args) => logs.push(["warn", ...args]),
    error: (...args) => logs.push(["error", ...args]),
  };

  function clone(value) {
    return value === undefined ? undefined : structuredClone(value);
  }

  function startXhr(options) {
    inflight++;
    const headers = { ...(options.headers || {}) };
    const init = { method: options.method, headers };
    if (options.data !== undefined && options.data !== null) init.body = options.data;
    fetch(options.url, init)
      .then(async (response) => {
        const text = await response.text();
        const responseHeaders = Array.from(response.headers.entries())
          .map(([key, value]) => `${key}: ${value}`)
          .join("\r\n");
        const result = { status: response.status, responseText: text, responseHeaders };
        if (hooks.beforeOnload) {
          await hooks.beforeOnload(options, result);
        }
        inflight--;
        options.onload(result);
      })
      .catch((err) => {
        inflight--;
        options.onerror({ error: String(err) });
      });
  }

  const sandbox = {
    console: consoleMock,
    URL,
    TextEncoder,
    Date: FakeDate,
    setInterval(fn, ms) {
      intervals.push({ fn, ms });
      return intervals.length;
    },
    setTimeout(fn, ms) {
      timeouts.push({ at: clock.now + ms, fn });
      return timeouts.length;
    },
    GM_getValue(key, defaultValue) {
      const source = staleExternal ? cache : store;
      return source.has(key) ? clone(source.get(key)) : defaultValue;
    },
    GM_setValue(key, value) {
      if (value === undefined) {
        store.delete(key);
        cache.delete(key);
        return;
      }
      const next = clone(value);
      store.set(key, next);
      cache.set(key, clone(next));
    },
    GM_deleteValue(key) {
      store.delete(key);
      cache.delete(key);
    },
    GM_listValues() {
      return Array.from((staleExternal ? cache : store).keys());
    },
    GM_addValueChangeListener(name, fn) {
      const list = listeners.get(name) || [];
      list.push({ id: ++listenerSeq, fn });
      listeners.set(name, list);
      return listenerSeq;
    },
    GM_registerMenuCommand(name, fn, options = {}) {
      menus.set(options.id || name, { name, fn, options });
      return menus.size;
    },
    CAT_registerMenuInput(name, fn, options = {}) {
      menus.set(options.id || name, { name, fn, options });
      return menus.size;
    },
    GM_notification(options) {
      notifications.push(clone(options));
    },
    GM_xmlhttpRequest(options) {
      startXhr(options);
    },
  };

  const browser = {
    id,
    store,
    menus,
    notifications,
    logs,
    clock,
    get inflight() {
      return inflight;
    },
    loadEngine({ group, defaultServer = serverUrl, storageName = "vsync-" + group }) {
      const code = renderEngine({ group, storageName, serverUrl: defaultServer });
      const base = intervals.length;
      if (staleExternal) {
        cache.clear();
        for (const [key, value] of store) cache.set(key, clone(value));
      }
      vm.runInNewContext("(function(){\n" + code + "\n})()", sandbox, { filename: `sync-engine-${group}.js` });
      activeLocalTick = intervals[base].fn;
      activeRemoteTick = intervals[base + 1].fn;
    },
    callMenu(id, value) {
      const menu = menus.get(id);
      if (!menu) throw new Error("unknown menu " + id);
      menu.fn(value);
    },
    hasUser(key) {
      return store.has(key);
    },
    getUser(key) {
      return store.has(key) ? clone(store.get(key)) : undefined;
    },
    setUser(key, value) {
      store.set(key, clone(value));
    },
    deleteUser(key) {
      store.delete(key);
    },
    externalWrite(key, value) {
      const oldValue = store.has(key) ? clone(store.get(key)) : undefined;
      const next = clone(value);
      store.set(key, next);
      for (const { fn } of [...(listeners.get(key) || [])]) {
        fn(key, oldValue, clone(next), true);
      }
    },
    userKeys() {
      return Array.from(store.keys())
        .filter((key) => !key.startsWith("__vsync__"))
        .sort();
    },
    userSnapshot() {
      return Object.fromEntries(browser.userKeys().map((key) => [key, clone(store.get(key))]));
    },
    removeReserved(key) {
      store.delete(key);
    },
    hasReserved(key) {
      return store.has(key);
    },
    runLocal() {
      activeLocalTick();
    },
    runRemote() {
      activeRemoteTick();
    },
    flushTimeouts() {
      let ran = true;
      while (ran) {
        ran = false;
        for (let i = 0; i < timeouts.length; i++) {
          if (timeouts[i].at <= clock.now) {
            const [item] = timeouts.splice(i, 1);
            item.fn();
            ran = true;
            break;
          }
        }
      }
    },
    advance(ms) {
      clock.now += ms;
    },
    lastNotification() {
      return notifications[notifications.length - 1];
    },
    async idle({ timeout = 2500 } = {}) {
      const start = Date.now();
      let quiet = 0;
      while (Date.now() - start < timeout) {
        browser.flushTimeouts();
        if (inflight === 0) {
          await sleep(4);
          browser.flushTimeouts();
          if (inflight === 0) {
            quiet++;
            if (quiet >= 2) return;
          } else {
            quiet = 0;
          }
        } else {
          quiet = 0;
          await sleep(3);
        }
      }
      throw new Error("browser " + id + " did not become idle");
    },
    waitFor(predicate, { timeout = 2500 } = {}) {
      return (async () => {
        const start = Date.now();
        while (Date.now() - start < timeout) {
          browser.flushTimeouts();
          if (predicate()) return;
          await sleep(4);
        }
        throw new Error("condition not met in browser " + id);
      })();
    },
  };
  return browser;
}

async function startBrowser(server, { group = "team", token = "test-token", defaultServer = server.url, hooks, browser = createBrowser(defaultServer, { hooks }) } = {}) {
  browser.loadEngine({ group, defaultServer });
  await browser.idle();
  if (token !== null) {
    browser.callMenu("vsync-api-token", token);
    await browser.idle();
  }
  return browser;
}

test("two browsers converge, including updates, null values, and deletes", async (t) => {
  const server = await new FakeServer().start();
  t.after(() => server.stop());

  const a = await startBrowser(server);
  const b = await startBrowser(server);

  a.setUser("greeting", "hello");
  a.setUser("obj", { b: 2, a: [1, null], nested: { z: true, a: false } });
  a.setUser("flag", false);
  a.setUser("note", null);
  a.setUser("constructor", "ctor");
  a.setUser("toString", "to-string");
  a.setUser("__proto__", { owned: true });
  a.runLocal();
  await a.idle();

  await b.waitFor(() => b.hasReserved("__vsync__:state"));
  b.runRemote();
  await b.idle();

  assert.deepEqual(b.userSnapshot(), {
    flag: false,
    greeting: "hello",
    note: null,
    obj: { b: 2, a: [1, null], nested: { z: true, a: false } },
    constructor: "ctor",
    toString: "to-string",
    ["__proto__"]: { owned: true },
  });
  assert.equal(b.hasUser("note"), true, "null is a stored value, not a delete");

  a.setUser("greeting", "hi");
  a.setUser("obj", { a: [1, 2], b: 3, nested: { a: true, z: false } });
  a.deleteUser("flag");
  a.deleteUser("note");
  a.runLocal();
  await a.idle();

  b.runRemote();
  await b.idle();
  assert.deepEqual(b.userSnapshot(), {
    greeting: "hi",
    obj: { a: [1, 2], b: 3, nested: { a: true, z: false } },
    constructor: "ctor",
    toString: "to-string",
    ["__proto__"]: { owned: true },
  });
  assert.equal(b.hasUser("flag"), false);
  assert.equal(b.hasUser("note"), false);

  const liveKeys = Object.entries(server.snapshot("team"))
    .filter(([, entry]) => !entry.deleted)
    .map(([key]) => key)
    .sort();
  assert.deepEqual(liveKeys, ["__proto__", "constructor", "greeting", "obj", "toString"]);
  assert.equal(Object.keys(server.snapshot("team")).some((key) => key.startsWith("__vsync__")), false);

  a.setUser("reordered", { a: 1, b: 2 });
  a.runLocal();
  await a.idle();
  const revAfterPush = server.groups.get("team").rev;
  a.setUser("reordered", { b: 2, a: 1 });
  a.runLocal();
  await a.idle();
  assert.equal(server.groups.get("team").rev, revAfterPush, "key reordering alone must not push");

  b.runRemote();
  await b.idle();
  assert.deepEqual(a.getUser("reordered"), b.getUser("reordered"));
});

test("bootstrap merges without losing local values, and restart is quiet", async (t) => {
  const server = await new FakeServer().start();
  t.after(() => server.stop());
  server.pushDirect("team", [
    { key: "shared", value: "server" },
    { key: "remote-only", value: { x: 1 } },
  ]);

  const a = createBrowser(server.url);
  a.setUser("shared", "local");
  a.setUser("local-only", "mine");
  await startBrowser(server, { browser: a });

  assert.equal(server.snapshot("team").shared.value, "local");
  assert.equal(server.snapshot("team")["local-only"].value, "mine");
  assert.deepEqual(a.getUser("remote-only"), { x: 1 });
  assert.equal(a.getUser("shared"), "local");
  assert.equal(a.getUser("local-only"), "mine");

  const revBefore = server.groups.get("team").rev;
  const logBefore = server.log.length;
  a.loadEngine({ group: "team", defaultServer: server.url });
  await a.idle();
  assert.equal(server.groups.get("team").rev, revBefore, "restart must not re-push synced values");
  const writes = server.log.slice(logBefore).filter((entry) => entry.method === "POST");
  assert.equal(writes.length, 0);
  assert.equal(a.getUser("local-only"), "mine");

  a.removeReserved("__vsync__:state");
  a.loadEngine({ group: "team", defaultServer: server.url });
  await a.idle();
  assert.equal(a.getUser("local-only"), "mine");
  assert.equal(a.getUser("remote-only").x, 1);
  assert.equal(server.snapshot("team")["local-only"].value, "mine");
  assert.equal(server.snapshot("team")["remote-only"].value.x, 1);
});

test("concurrent edits converge and stale remote values do not overwrite local work", async (t) => {
  const server = await new FakeServer().start();
  t.after(() => server.stop());

  const a = await startBrowser(server);
  const b = await startBrowser(server);

  a.setUser("shared", "base");
  a.setUser("k", "base");
  a.runLocal();
  await a.idle();
  b.runRemote();
  await b.idle();
  assert.equal(b.getUser("shared"), "base");
  assert.equal(b.getUser("k"), "base");

  a.setUser("x", "from-a");
  b.setUser("y", "from-b");
  a.runLocal();
  await a.idle();
  b.runLocal();
  await b.idle();
  a.runRemote();
  await a.idle();
  b.runRemote();
  await b.idle();
  for (const browser of [a, b]) {
    assert.equal(browser.getUser("x"), "from-a");
    assert.equal(browser.getUser("y"), "from-b");
    assert.equal(browser.getUser("shared"), "base");
  }

  b.setUser("k", "b-first");
  a.setUser("k", "a-second");
  a.runLocal();
  await a.idle();
  assert.equal(server.snapshot("team").k.value, "a-second");
  b.runLocal();
  await b.idle();
  assert.equal(b.getUser("k"), "b-first");
  assert.equal(server.snapshot("team").k.value, "b-first");
  a.runRemote();
  await a.idle();
  assert.equal(a.getUser("k"), "b-first");

  a.setUser("k", "a-newer");
  a.runLocal();
  await a.idle();
  b.setUser("k", "b-newer");
  b.runLocal();
  await b.idle();
  a.runRemote();
  await a.idle();
  b.runRemote();
  await b.idle();
  assert.equal(a.getUser("k"), "b-newer");
  assert.equal(b.getUser("k"), "b-newer");
  assert.equal(server.snapshot("team").k.value, "b-newer");

  a.runRemote();
  await a.idle();
  const logBefore = server.log.length;
  a.runRemote();
  await a.idle();
  const pulls = server.log.slice(logBefore).filter((entry) => entry.method === "GET");
  assert.equal(pulls.length, 1);
  assert.equal(pulls[0].status, 304);
  assert.ok(pulls[0].ifNoneMatch.length > 0);

  server.pushDirect("team", [{ key: "external", value: 99 }]);
  a.runRemote();
  await a.idle();
  assert.equal(a.getUser("external"), 99);
});

test("configuration, auth errors, backoff, cursor reset, and server switching", async (t) => {
  const server = await new FakeServer().start();
  const server2 = await new FakeServer().start();
  t.after(async () => {
    await server.stop();
    await server2.stop();
  });

  const a = createBrowser(server.url);
  a.loadEngine({ group: "team", defaultServer: server.url });
  await a.idle();

  a.callMenu("vsync-sync-now");
  await a.idle();
  assert.match(a.lastNotification().text, /Set the server URL and API token/);
  assert.equal(a.notifications.some((item) => /Sync complete/.test(item.text)), false);

  a.callMenu("vsync-api-token", "wrong-token");
  await a.idle();
  a.setUser("v", 1);
  a.runLocal();
  await a.idle();
  assert.equal(server.log.filter((entry) => entry.status === 401).length >= 1, true);
  a.callMenu("vsync-status");
  const failedStatus = a.lastNotification().text;
  assert.match(failedStatus, /Token: set/);
  assert.match(failedStatus, /Last error: unauthorized/);
  assert.match(failedStatus, /Last sync: never/);

  const failedLogLength = server.log.length;
  a.advance(100);
  a.runLocal();
  await a.idle();
  assert.equal(server.log.length, failedLogLength, "backoff must suppress immediate retries");
  a.advance(1500);
  a.runLocal();
  await a.idle();
  assert.ok(server.log.length > failedLogLength, "retry happens once backoff expires");

  a.callMenu("vsync-api-token", "test-token");
  await a.idle();
  assert.equal(server.snapshot("team").v.value, 1);
  a.callMenu("vsync-status");
  const okStatus = a.lastNotification().text;
  assert.match(okStatus, /Cursor: [1-9]/);
  assert.doesNotMatch(okStatus, /Last error/);

  server.reset();
  a.runRemote();
  await a.idle();
  assert.equal(server.snapshot("team").v.value, 1, "cursor reset repushes local state to a fresh server");
  assert.equal(a.getUser("v"), 1);
  a.callMenu("vsync-status");
  assert.doesNotMatch(a.lastNotification().text, /Last error/);
  assert.ok(server.log.some((entry) => entry.status === 409));

  const oldCursor = a.store.get("__vsync__:state").cursor;
  server.replace();
  for (let i = 0; i <= oldCursor; i++) {
    server.pushDirect("team", [{ key: "remote-" + i, value: i }]);
  }
  a.runRemote();
  await a.idle();
  for (let i = 0; i <= oldCursor; i++) {
    assert.equal(a.getUser("remote-" + i), i, "all entries on a replaced server are pulled even when revisions overlap the old cursor");
  }
  assert.equal(server.snapshot("team").v.value, 1);
  assert.equal(a.getUser("v"), 1);

  server2.pushDirect("team", [{ key: "remote-only", value: { from: "server2" } }]);
  a.callMenu("vsync-server-url", server2.url + "///");
  await a.idle();
  assert.equal(a.getUser("v"), 1);
  assert.deepEqual(a.getUser("remote-only"), { from: "server2" });
  assert.equal(server2.snapshot("team").v.value, 1);
  a.callMenu("vsync-status");
  assert.ok(a.lastNotification().text.includes("Server: " + server2.url + "\n"));
});

test("quiet local watch ticks do not clear a previous failure or fake a sync", async (t) => {
  const server = await new FakeServer().start();
  t.after(() => server.stop());
  const a = await startBrowser(server);
  a.callMenu("vsync-status");
  const initialSync = /Last sync: (.+)/.exec(a.lastNotification().text)[1];
  assert.notEqual(initialSync, "never");

  a.callMenu("vsync-api-token", "wrong-token");
  await a.idle();
  a.callMenu("vsync-status");
  const failedStatus = a.lastNotification().text;
  assert.match(failedStatus, /Last error: unauthorized/);
  const failedSync = /Last sync: (.+)/.exec(failedStatus)[1];

  a.advance(5000);
  const logBefore = server.log.length;
  a.runLocal();
  await a.idle();
  assert.equal(server.log.length, logBefore, "no network activity for a quiet local tick");
  a.callMenu("vsync-status");
  const stillFailed = a.lastNotification().text;
  assert.match(stillFailed, /Last error: unauthorized/);
  assert.equal(/Last sync: (.+)/.exec(stillFailed)[1], failedSync);

  a.callMenu("vsync-api-token", "test-token");
  await a.idle();
  a.callMenu("vsync-status");
  assert.doesNotMatch(a.lastNotification().text, /Last error/);
  assert.notEqual(/Last sync: (.+)/.exec(a.lastNotification().text)[1], failedSync);
});

test("manual token change recovers from a backoff without waiting", async (t) => {
  const server = await new FakeServer().start();
  t.after(() => server.stop());
  const a = createBrowser(server.url);
  await startBrowser(server, { browser: a, token: "wrong-token" });
  a.setUser("key", "value");
  a.runLocal();
  await a.idle();
  a.runLocal();
  await a.idle();
  const failures = server.log.filter((entry) => entry.status === 401).length;
  a.runLocal();
  await a.idle();
  assert.equal(server.log.filter((entry) => entry.status === 401).length, failures, "still inside the backoff window");

  a.callMenu("vsync-api-token", "test-token");
  await a.idle();
  assert.equal(server.snapshot("team").key.value, "value");
});

test("local writes made while a remote poll is in flight are not lost", async (t) => {
  const server = await new FakeServer().start();
  t.after(() => server.stop());
  let fired = false;
  const hooks = {
    async beforeOnload(options, result) {
      if (fired || options.method !== "POST" || !options.data || !options.data.includes('"race"')) return;
      fired = true;
      server.pushDirect("team", [{ key: "race", value: "remote-later" }]);
      hooks.onPostApplied?.();
    },
  };
  const a = createBrowser(server.url, { hooks });
  await startBrowser(server, { browser: a });
  a.setUser("race", "local-first");
  a.setUser("other", 1);
  hooks.onPostApplied = () => {
    a.setUser("race", "local-second");
  };
  a.runLocal();
  await a.idle();
  assert.equal(a.getUser("race"), "local-second");
  assert.equal(server.snapshot("team").race.value, "remote-later");
  a.runLocal();
  await a.idle();
  assert.equal(server.snapshot("team").race.value, "local-second");
  assert.equal(a.getUser("race"), "local-second");
});

test("outbox updates sync keys the engine cannot see through its local value cache", async (t) => {
  const server = await new FakeServer().start();
  t.after(() => server.stop());
  const a = createBrowser(server.url, { staleExternal: true });
  await startBrowser(server, { browser: a });
  const key = "simpcity-tracking:v1:thread:243041:device-1";
  const record = { threadId: "243041", postId: "103", publishedAt: 1710000103, page: 2, viewedAt: 1000 };

  a.externalWrite(key, record);
  a.runLocal();
  await a.idle();
  assert.equal(server.groups.size, 0, "stale engine cache does not discover the external key");

  a.externalWrite("__vsync__:outbox", { id: "msg-1", key, value: record, deleted: false });
  await a.idle();
  assert.deepEqual(server.snapshot("team")[key].value, record);

  a.runLocal();
  await a.idle();
  assert.deepEqual(server.snapshot("team")[key].value, record, "stale cache absence must not push a tombstone");

  const remoteRecord = { threadId: "243041", postId: "200", publishedAt: 1710000200, page: 4, viewedAt: 2 };
  server.pushDirect("team", [{ key, value: remoteRecord }]);
  a.runRemote();
  await a.idle();
  assert.deepEqual(a.store.get(key), remoteRecord, "remote update is applied to an external key");

  const updated = { threadId: "243041", postId: "201", publishedAt: 1710000201, page: 4, viewedAt: 3 };
  a.externalWrite(key, updated);
  a.externalWrite("__vsync__:outbox", { id: "msg-2", key, value: updated, deleted: false });
  await a.idle();
  assert.deepEqual(server.snapshot("team")[key].value, updated);

  a.runRemote();
  await a.idle();
  assert.equal(a.store.get(key).postId, "201", "pull after local outbox push does not overwrite it");

  a.loadEngine({ group: "team", defaultServer: server.url });
  await a.idle();
  assert.equal(a.store.get(key).postId, "201");
  assert.equal(server.snapshot("team")[key].value.postId, "201");
});
