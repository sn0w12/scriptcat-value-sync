// ==UserScript==
// @name         ScriptCat Value Sync ({{.Group}})
// @namespace    scriptcat-value-sync
// @version      {{.Version}}
// @description  Sync GM values across browsers through your self-hosted value sync server.
// @background
// @storageName  {{.StorageName}}
// @grant        GM_getValue
// @grant        GM_setValue
// @grant        GM_deleteValue
// @grant        GM_listValues
// @grant        GM_addValueChangeListener
// @grant        GM_xmlhttpRequest
// @grant        GM_registerMenuCommand
// @grant        GM_notification
// @grant        CAT_registerMenuInput
// @connect      {{.ConnectHost}}
// @connect      *
// @downloadURL  {{.DownloadURL}}
// @updateURL    {{.DownloadURL}}
// ==/UserScript==

const GROUP = {{.GroupJSON}};
const STORAGE_NAME = {{.StorageNameJSON}};
const DEFAULT_SERVER = {{.DefaultServerJSON}};
const POLL_INTERVAL_MS = {{.PollIntervalMS}};
const LOCAL_WATCH_INTERVAL_MS = {{.LocalWatchIntervalMS}};

const RESERVED_PREFIX = "__vsync__";
const KEY_SERVER = RESERVED_PREFIX + ":server";
const KEY_TOKEN = RESERVED_PREFIX + ":token";
const KEY_STATE = RESERVED_PREFIX + ":state";
const KEY_OUTBOX = RESERVED_PREFIX + ":outbox";
const KEY_GROUP = RESERVED_PREFIX + ":group";
const REQUEST_TIMEOUT_MS = 20000;
const PAGE_LIMIT = 500;
const MAX_PUSH_CHANGES = 200;
const MAX_PUSH_BYTES = 8 * 1024 * 1024;
const MAX_PAGES_PER_PULL = 20;

const apiBase = "/api/v1/groups/" + encodeURIComponent(GROUP);

const runtime = {
  lastSyncAt: 0,
  lastError: "",
  loggedError: "",
  failures: 0,
  retryAfter: 0,
};

let running = false;
let rerun = false;
let rerunForce = false;
let rerunManual = false;
const outboxPending = new Map();
const processedOutboxIds = new Set();

function isReservedKey(key) {
  return typeof key === "string" && key.startsWith(RESERVED_PREFIX);
}

function freshState() {
  return {
    version: 1,
    serverId: "",
    cursor: 0,
    etag: "",
    synced: Object.create(null),
    external: Object.create(null),
  };
}

function sanitizeExternal(raw) {
  const external = Object.create(null);
  if (!raw || typeof raw !== "object") return external;
  for (const key of Object.keys(raw)) {
    if (!isReservedKey(key) && raw[key] === true) external[key] = true;
  }
  return external;
}

function sanitizeSynced(raw) {
  const synced = Object.create(null);
  if (!raw || typeof raw !== "object") return synced;
  for (const key of Object.keys(raw)) {
    const entry = raw[key];
    if (isReservedKey(key) || !entry || typeof entry !== "object") continue;
    const rev = Number(entry.rev);
    if (!Number.isFinite(rev) || rev < 0) continue;
    const deleted = entry.deleted === true;
    const hash = !deleted && typeof entry.hash === "string" ? entry.hash : null;
    synced[key] = { rev: Math.floor(rev), hash, deleted };
  }
  return synced;
}

function loadState() {
  try {
    const raw = GM_getValue(KEY_STATE);
    if (raw && typeof raw === "object") {
      const cursor = Number(raw.cursor);
      return {
        version: 1,
        serverId: typeof raw.serverId === "string" ? raw.serverId : "",
        cursor: Number.isFinite(cursor) && cursor > 0 ? Math.floor(cursor) : 0,
        etag: typeof raw.etag === "string" ? raw.etag : "",
        synced: sanitizeSynced(raw.synced),
        external: sanitizeExternal(raw.external),
      };
    }
  } catch (err) {
    console.warn("[vsync] failed to read sync state", err);
  }
  return freshState();
}

let state = loadState();

function saveState() {
  GM_setValue(KEY_STATE, state);
}

function getServer() {
  const stored = GM_getValue(KEY_SERVER);
  const value = typeof stored === "string" && stored.trim() ? stored.trim() : DEFAULT_SERVER;
  return value.replace(/\/+$/, "");
}

function getToken() {
  const stored = GM_getValue(KEY_TOKEN);
  return typeof stored === "string" ? stored.trim() : "";
}

function publishEngineConfig() {
  try {
    const stored = GM_getValue(KEY_SERVER);
    if (typeof stored !== "string" || !stored.trim()) GM_setValue(KEY_SERVER, DEFAULT_SERVER);
    GM_setValue(KEY_GROUP, GROUP);
  } catch (error) {
    console.warn("[vsync] could not publish engine config", error);
  }
}

function canonicalJSON(value) {
  if (value === null) return "null";
  const type = typeof value;
  if (type === "number") return Number.isFinite(value) ? JSON.stringify(value) : "null";
  if (type === "boolean" || type === "string") return JSON.stringify(value);
  if (Array.isArray(value)) {
    return "[" + value.map((item) => {
      if (item === undefined || typeof item === "function" || typeof item === "symbol") return "null";
      return canonicalJSON(item);
    }).join(",") + "]";
  }
  if (type === "object") {
    const keys = Object.keys(value).filter((key) => {
      const item = value[key];
      return item !== undefined && typeof item !== "function" && typeof item !== "symbol";
    }).sort();
    return "{" + keys.map((key) => JSON.stringify(key) + ":" + canonicalJSON(value[key])).join(",") + "}";
  }
  return "null";
}

function cyrb53(text) {
  let h1 = 0xdeadbeef;
  let h2 = 0x41c6ce57;
  for (let i = 0; i < text.length; i++) {
    const ch = text.charCodeAt(i);
    h1 = Math.imul(h1 ^ ch, 2654435761);
    h2 = Math.imul(h2 ^ ch, 1597334677);
  }
  h1 = Math.imul(h1 ^ (h1 >>> 16), 2246822507);
  h1 ^= Math.imul(h2 ^ (h2 >>> 13), 3266489909);
  h2 = Math.imul(h2 ^ (h2 >>> 16), 2246822507);
  h2 ^= Math.imul(h1 ^ (h1 >>> 13), 3266489909);
  return 4294967296 * (2097151 & h2) + (h1 >>> 0);
}

function hashValue(value) {
  return cyrb53(canonicalJSON(value)).toString(16);
}

function localValues() {
  const result = new Map();
  for (const key of GM_listValues()) {
    if (isReservedKey(key)) continue;
    const value = GM_getValue(key);
    if (value === undefined) continue;
    result.set(key, value);
  }
  return result;
}

function pendingLocalChanges() {
  const local = localValues();
  const pending = [];
  for (const key of Array.from(local.keys()).sort()) {
    const value = local.get(key);
    const hash = hashValue(value);
    const synced = state.synced[key];
    if (!synced || synced.deleted || synced.hash !== hash) {
      pending.push({ key, value, hash, deleted: false });
    }
  }
  for (const key of Object.keys(state.synced).sort()) {
    if (isReservedKey(key) || state.external[key]) continue;
    const synced = state.synced[key];
    if (!synced || synced.deleted) continue;
    if (!local.has(key)) {
      pending.push({ key, hash: null, deleted: true });
    }
  }
  return pending;
}

function processOutboxMessage(message, fromPoll) {
  if (!message || typeof message !== "object") return;
  const id = typeof message.id === "string" && message.id ? message.id : null;
  if (!id || processedOutboxIds.has(id)) return;
  const key = message.key;
  if (typeof key !== "string" || !key || isReservedKey(key)) return;
  let change;
  if (message.deleted === true) {
    change = { key, hash: null, deleted: true };
  } else {
    if (!Object.prototype.hasOwnProperty.call(message, "value")) return;
    change = { key, value: message.value, hash: hashValue(message.value), deleted: false };
  }
  processedOutboxIds.add(id);
  if (processedOutboxIds.size > 200) {
    processedOutboxIds.delete(processedOutboxIds.values().next().value);
  }
  state.external[key] = true;
  outboxPending.set(key, change);
  try {
    saveState();
  } catch (error) {
    console.warn("[vsync] could not persist external key state", error);
  }
  if (!fromPoll) void requestTick(false, false);
}

function pollOutbox() {
  let message = null;
  try {
    message = GM_getValue(KEY_OUTBOX, null);
  } catch (error) {
    console.warn("[vsync] could not read outbox", error);
    return;
  }
  processOutboxMessage(message, true);
}

function startOutboxListener() {
  try {
    if (GM_getValue(KEY_OUTBOX, undefined) === undefined) GM_setValue(KEY_OUTBOX, null);
  } catch (error) {
    console.warn("[vsync] could not initialize outbox", error);
  }
  if (typeof GM_addValueChangeListener !== "function") return;
  try {
    GM_addValueChangeListener(KEY_OUTBOX, (_name, _oldValue, newValue) => {
      processOutboxMessage(newValue, false);
    });
  } catch (error) {
    console.warn("[vsync] could not listen for outbox updates", error);
  }
}

function headerValue(headers, name) {
  if (!headers) return "";
  const wanted = name.toLowerCase();
  for (const line of String(headers).split(/\r?\n/)) {
    const sep = line.indexOf(":");
    if (sep > 0 && line.slice(0, sep).trim().toLowerCase() === wanted) {
      return line.slice(sep + 1).trim();
    }
  }
  return "";
}

function apiRequest(config, method, path, body, extraHeaders) {
  return new Promise((resolve, reject) => {
    const headers = Object.assign({
      "Authorization": "Bearer " + config.token,
      "Accept": "application/json",
    }, extraHeaders || {});
    if (body !== null && body !== undefined) {
      headers["Content-Type"] = "application/json";
    }
    GM_xmlhttpRequest({
      method,
      url: config.server + path,
      headers,
      data: body === null || body === undefined ? undefined : body,
      timeout: REQUEST_TIMEOUT_MS,
      responseType: "text",
      onload(res) {
        resolve({
          status: res.status,
          text: res.responseText || "",
          headers: res.responseHeaders || "",
        });
      },
      onerror(res) {
        let detail = "";
        if (res && (res.error || res.statusText)) {
          detail = ": " + (res.error || res.statusText);
        }
        reject(new Error("network error" + detail));
      },
      ontimeout() {
        reject(new Error("request timed out"));
      },
      onabort() {
        reject(new Error("request aborted"));
      },
    });
  });
}

function responseError(res) {
  if (res.status === 401) {
    return new Error("unauthorized: check the API token");
  }
  try {
    const data = JSON.parse(res.text);
    if (data && typeof data.error === "string") {
      return new Error(data.error + " (HTTP " + res.status + ")");
    }
  } catch (_) {
  }
  return new Error("HTTP " + res.status);
}

const textEncoder = typeof TextEncoder !== "undefined" ? new TextEncoder() : null;

function utf8Length(text) {
  if (textEncoder) return textEncoder.encode(text).length;
  return unescape(encodeURIComponent(text)).length;
}

function buildPushChunks(pending) {
  const chunks = [];
  let current = [];
  let bytes = 0;
  for (const change of pending) {
    const wire = change.deleted
      ? { key: change.key, deleted: true }
      : { key: change.key, value: change.value, deleted: false };
    const size = utf8Length(JSON.stringify(wire)) + 1;
    if (current.length > 0 && (current.length >= MAX_PUSH_CHANGES || bytes + size > MAX_PUSH_BYTES)) {
      chunks.push(current);
      current = [];
      bytes = 0;
    }
    current.push({ change, wire });
    bytes += size;
  }
  if (current.length > 0) chunks.push(current);
  return chunks;
}

async function pushPending(config, pending) {
  for (const chunk of buildPushChunks(pending)) {
    const body = JSON.stringify({ changes: chunk.map((item) => item.wire) });
    const res = await apiRequest(config, "POST", apiBase + "/changes", body);
    if (res.status !== 200) throw responseError(res);
    let data;
    try {
      data = JSON.parse(res.text);
    } catch (_) {
      throw new Error("invalid push response from server");
    }
    const results = new Map();
    if (data && Array.isArray(data.results)) {
      for (const item of data.results) {
        if (item && typeof item.key === "string") results.set(item.key, item);
      }
    }
    for (const item of chunk) {
      const result = results.get(item.change.key);
      if (!result || !Number.isFinite(Number(result.rev))) {
        throw new Error("push response did not include key " + JSON.stringify(item.change.key));
      }
    }
    for (const item of chunk) {
      const result = results.get(item.change.key);
      const change = item.change;
      state.synced[change.key] = {
        rev: Math.floor(Number(result.rev)),
        hash: change.deleted ? null : change.hash,
        deleted: change.deleted,
      };
    }
    saveState();
  }
}

function applyRemoteChange(change) {
  if (!change || typeof change.key !== "string" || isReservedKey(change.key)) return;
  const rev = Number(change.rev);
  if (!Number.isFinite(rev)) return;
  const key = change.key;
  const synced = state.synced[key];
  if (synced && synced.rev >= rev) return;
  if (outboxPending.has(key)) return;
  if (!state.external[key]) {
    const currentValue = GM_getValue(key);
    const currentHash = currentValue === undefined ? null : hashValue(currentValue);
    const syncedHash = synced && !synced.deleted ? synced.hash : null;
    if (currentHash !== syncedHash) return;
  }
  if (change.deleted === true) {
    if (state.external[key] || GM_getValue(key) !== undefined) GM_deleteValue(key);
    state.synced[key] = { rev, hash: null, deleted: true };
    return;
  }
  if (!Object.prototype.hasOwnProperty.call(change, "value")) return;
  GM_setValue(key, change.value);
  state.synced[key] = { rev, hash: hashValue(change.value), deleted: false };
}

async function pullRemote(config) {
  for (let page = 0; page < MAX_PAGES_PER_PULL; page++) {
    const headers = {};
    if (state.etag) headers["If-None-Match"] = state.etag;
    let path = apiBase + "/changes?since=" + encodeURIComponent(String(state.cursor)) + "&limit=" + PAGE_LIMIT;
    if (state.serverId) path += "&server=" + encodeURIComponent(state.serverId);
    const res = await apiRequest(config, "GET", path, null, headers);
    if (res.status === 304) return false;
    if (res.status === 409) {
      const err = new Error("server cursor is behind client; resetting local sync state");
      err.reset = true;
      throw err;
    }
    if (res.status !== 200) throw responseError(res);
    let data;
    try {
      data = JSON.parse(res.text);
    } catch (_) {
      throw new Error("invalid pull response from server");
    }
    if (!data || !Array.isArray(data.changes)) {
      throw new Error("invalid pull response from server");
    }
    for (const change of data.changes) applyRemoteChange(change);
    const cursor = Number(data.cursor);
    if (!Number.isFinite(cursor)) {
      throw new Error("pull response is missing a cursor");
    }
    if (typeof data.server === "string") state.serverId = data.server;
    state.cursor = Math.max(state.cursor, Math.floor(cursor));
    state.etag = headerValue(res.headers, "ETag");
    saveState();
    if (!data.hasMore) return false;
  }
  return true;
}

async function runTick(forceNetwork, manual) {
  pollOutbox();
  const config = { server: getServer(), token: getToken() };
  if (!config.server || !config.token) {
    if (manual) notify("Value Sync", "Set the server URL and API token from the script menu first.");
    return null;
  }
  const outboxSnapshot = Array.from(outboxPending.entries());
  const byKey = new Map();
  for (const change of pendingLocalChanges()) byKey.set(change.key, change);
  for (const [key, change] of outboxSnapshot) byKey.set(key, change);
  const pending = Array.from(byKey.values());
  if (pending.length === 0 && !forceNetwork) return "skipped";
  if (pending.length > 0) {
    await pushPending(config, pending);
    for (const [key, change] of outboxSnapshot) {
      if (outboxPending.get(key) === change) outboxPending.delete(key);
    }
  }
  return (await pullRemote(config)) ? "more" : "done";
}

function describeError(err) {
  if (err && typeof err.message === "string" && err.message) return err.message;
  return String(err);
}

function recordError(err, manual) {
  const message = describeError(err);
  runtime.failures += 1;
  const delay = Math.min(30000, 1000 * Math.pow(2, runtime.failures - 1));
  runtime.retryAfter = Date.now() + delay;
  runtime.lastError = message;
  if (runtime.loggedError !== message) {
    runtime.loggedError = message;
    console.error("[vsync] sync failed: " + message);
  }
  if (manual) notify("Value Sync failed", message);
}

function resetBackoff() {
  runtime.failures = 0;
  runtime.retryAfter = 0;
  runtime.loggedError = "";
}

async function requestTick(forceNetwork, manual) {
  if (!manual && Date.now() < runtime.retryAfter) return;
  if (running) {
    rerun = true;
    rerunForce = rerunForce || forceNetwork;
    rerunManual = rerunManual || manual;
    return;
  }
  running = true;
  try {
    const outcome = await runTick(forceNetwork, manual);
    if (outcome === null || outcome === "skipped") return;
    runtime.failures = 0;
    runtime.retryAfter = 0;
    runtime.lastSyncAt = Date.now();
    runtime.lastError = "";
    runtime.loggedError = "";
    if (manual) notify("Value Sync", "Sync complete for group " + GROUP + ".");
    if (outcome === "more") {
      rerun = true;
      rerunForce = true;
    }
  } catch (err) {
    if (err && err.reset) {
      resetBackoff();
      state = freshState();
      saveState();
      rerun = true;
      rerunForce = true;
    } else {
      recordError(err, manual);
    }
  } finally {
    running = false;
    if (rerun) {
      const nextForce = rerunForce;
      const nextManual = rerunManual;
      rerun = false;
      rerunForce = false;
      rerunManual = false;
      setTimeout(() => {
        void requestTick(nextForce, nextManual);
      }, 0);
    }
  }
}

function notify(title, text) {
  try {
    if (typeof GM_notification === "function") {
      GM_notification({ title, text, timeout: 8000 });
      return;
    }
  } catch (err) {
    console.warn("[vsync] notification failed", err);
  }
  console.log("[vsync] " + title + ": " + text);
}

function formatTimestamp(ms) {
  if (!ms) return "never";
  try {
    return new Date(ms).toLocaleString();
  } catch (_) {
    return new Date(ms).toISOString();
  }
}

function buildStatusText() {
  const lines = [
    "Group: " + GROUP,
    "Storage: " + STORAGE_NAME,
    "Server: " + getServer(),
    "Token: " + (getToken() ? "set" : "not set"),
    "Cursor: " + state.cursor,
    "Tracked keys: " + Object.keys(state.synced).length,
    "Last sync: " + formatTimestamp(runtime.lastSyncAt),
  ];
  if (runtime.lastError) lines.push("Last error: " + runtime.lastError);
  return lines.join("\n");
}

function registerMenus() {
  if (typeof CAT_registerMenuInput === "function") {
    CAT_registerMenuInput("Value Sync: set server URL", (input) => {
      if (typeof input !== "string") return;
      const value = input.trim().replace(/\/+$/, "");
      if (!value) {
        notify("Value Sync", "Server URL cannot be empty.");
        return;
      }
      if (!/^https?:\/\/[^\s/?#]+(?:\/[^\s?#]*)?$/i.test(value)) {
        notify("Value Sync", "Enter a valid http:// or https:// server URL.");
        return;
      }
      const previous = getServer();
      GM_setValue(KEY_SERVER, value);
      if (previous !== value) {
        state = freshState();
        saveState();
      }
      resetBackoff();
      notify("Value Sync", "Server URL saved.");
      void requestTick(true, false);
    }, {
      id: "vsync-server-url",
      inputType: "text",
      title: "Sync server URL",
      inputLabel: "Server URL",
      inputPlaceholder: "https://sync.example.com",
      inputDefaultValue: getServer(),
    });

    CAT_registerMenuInput("Value Sync: set API token", (input) => {
      if (typeof input !== "string") return;
      GM_setValue(KEY_TOKEN, input.trim());
      resetBackoff();
      notify("Value Sync", input.trim() ? "API token saved." : "API token cleared.");
      void requestTick(true, false);
    }, {
      id: "vsync-api-token",
      inputType: "text",
      title: "Sync API token",
      inputLabel: "API token",
      inputPlaceholder: "Paste the SYNC_TOKEN value",
      inputDefaultValue: "",
    });
  } else {
    GM_registerMenuCommand("Value Sync: server URL and token menu unavailable in this ScriptCat version", () => {
      notify("Value Sync", "This ScriptCat version lacks CAT_registerMenuInput. Use a recent ScriptCat build to set the server URL and token from the menu.");
    }, { id: "vsync-menu-unavailable" });
  }

  GM_registerMenuCommand("Value Sync: sync now", () => {
    resetBackoff();
    void requestTick(true, true);
  }, { id: "vsync-sync-now" });

  GM_registerMenuCommand("Value Sync: status", () => {
    notify("Value Sync status", buildStatusText());
  }, { id: "vsync-status" });
}

return new Promise((resolve, reject) => {
  try {
    publishEngineConfig();
    startOutboxListener();
    registerMenus();
    setInterval(() => {
      void requestTick(false, false);
    }, LOCAL_WATCH_INTERVAL_MS);
    setInterval(() => {
      void requestTick(true, false);
    }, POLL_INTERVAL_MS);
    console.log("[vsync] engine started", { group: GROUP, storageName: STORAGE_NAME, server: getServer() });
    void requestTick(true, false);
  } catch (err) {
    reject(err);
  }
});
