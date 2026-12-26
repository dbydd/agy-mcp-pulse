#!/usr/bin/env node
import { createRequire as __mcpPulseCreateRequire } from "node:module";
const require = __mcpPulseCreateRequire(import.meta.url);

// src/hook.ts
import { existsSync as existsSync2, readFileSync as readFileSync2 } from "node:fs";

// src/format.ts
var MAX_BODY_CHARS = 2500;
function mcpMethodForTopic(topic) {
  if (/^upstream\.[^.]+\.resource\.updated$/.test(topic)) return "notifications/resources/updated";
  if (/^upstream\.[^.]+\.resource\.changed$/.test(topic)) return "notifications/resources/updated (poll)";
  if (/^upstream\.[^.]+\.resources\.changed$/.test(topic)) return "notifications/resources/list_changed";
  if (/^upstream\.[^.]+\.tools\.changed$/.test(topic)) return "notifications/tools/list_changed";
  if (/^upstream\.[^.]+\.prompts\.changed$/.test(topic)) return "notifications/prompts/list_changed";
  const logMatch = /^upstream\.[^.]+\.log\.(.+)$/.exec(topic);
  if (logMatch) return `notifications/message (${logMatch[1]})`;
  if (/^upstream\.[^.]+\.progress$/.test(topic)) return "notifications/progress";
  if (/^upstream\.[^.]+\.elicitation\.requested$/.test(topic)) return "elicitation/create";
  if (topic === "mcp.tool.completed" || topic === "mcp.tool.failed") return "tools/call";
  return topic;
}
function isBareResourceUpdate(d) {
  return (d.topic.endsWith(".resource.updated") || d.topic.endsWith(".resource.changed")) && typeof d.payload.upstream === "string" && typeof d.payload.uri === "string" && d.payload.value === void 0 && d.payload.preview === void 0;
}
function inspectResourceContents(contents) {
  let bytes = 0;
  let mimeType;
  const parts = [];
  for (const c of contents ?? []) {
    mimeType ??= c.mimeType;
    if (typeof c.text === "string") {
      bytes += new TextEncoder().encode(c.text).length;
      parts.push(c.text);
    } else if (typeof c.blob === "string") {
      const approx = Math.floor(c.blob.length * 3 / 4);
      bytes += approx;
      parts.push(`[binary ${c.mimeType ?? "application/octet-stream"} \xB7 ${approx} bytes]`);
    }
  }
  const raw = parts.join("\n\n").trim();
  if (!raw) return { text: "", mimeType, bytes, empty: true };
  if (raw.startsWith("{") || raw.startsWith("[")) {
    try {
      const parsed = JSON.parse(raw);
      if (Array.isArray(parsed) && parsed.length === 0) {
        return { text: raw, mimeType, bytes, empty: true };
      }
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed) && Array.isArray(parsed.items) && parsed.items.length === 0) {
        return { text: raw, mimeType, bytes, empty: true };
      }
      return { text: JSON.stringify(parsed, null, 2), mimeType, bytes, empty: false };
    } catch {
    }
  }
  return { text: raw, mimeType, bytes, empty: false };
}
function clipBody(text) {
  return text.length > MAX_BODY_CHARS ? `${text.slice(0, MAX_BODY_CHARS)}
\u2026(truncated)` : text;
}
function formatEmbeddedBody(d, fetched) {
  if (fetched) {
    return {
      body: clipBody(fetched.text),
      mimeType: fetched.mimeType,
      bytes: fetched.bytes
    };
  }
  if (d.payload.value !== void 0) {
    const rendered = typeof d.payload.value === "string" ? d.payload.value : JSON.stringify(d.payload.value, null, 2);
    return {
      body: clipBody(rendered),
      mimeType: typeof d.payload.mimeType === "string" ? d.payload.mimeType : void 0,
      bytes: typeof d.payload.bytes === "number" ? d.payload.bytes : void 0
    };
  }
  if (typeof d.payload.preview === "string") {
    return {
      body: clipBody(d.payload.preview),
      mimeType: typeof d.payload.mimeType === "string" ? d.payload.mimeType : void 0,
      bytes: typeof d.payload.bytes === "number" ? d.payload.bytes : void 0
    };
  }
  return { body: clipBody(JSON.stringify(d.payload, null, 2)) };
}
function formatDeliveryMessage(d, fetched) {
  const method = mcpMethodForTopic(d.topic);
  const { body, mimeType, bytes } = formatEmbeddedBody(d, fetched);
  const metaParts = [
    `event: #${d.eventId}`,
    `priority: ${d.priority}`,
    d.coalescedCount && d.coalescedCount > 1 ? `coalesced: x${d.coalescedCount}` : "",
    typeof d.payload.upstream === "string" ? `upstream: ${d.payload.upstream}` : "",
    `source: ${d.source}`,
    `scope: ${d.scope}`
  ].filter(Boolean);
  const resourceParts = [
    typeof d.payload.uri === "string" ? `resource: ${d.payload.uri}` : "",
    mimeType ? `mime: ${mimeType}` : "",
    bytes !== void 0 ? `bytes: ${bytes}` : ""
  ].filter(Boolean);
  const headerLines = [
    `[MCP Pulse \xB7 ${method}]`,
    metaParts.join(" | "),
    ...resourceParts.length > 0 ? [resourceParts.join(" | ")] : []
  ];
  return `${headerLines.join("\n")}
---
${body}`;
}

// src/glob.ts
function globToRegExp(pattern) {
  const trimmed = pattern.trim();
  if (!trimmed || trimmed === "**" || trimmed === "#") {
    return /^.*$/;
  }
  let re = "^";
  let i = 0;
  while (i < trimmed.length) {
    const ch = trimmed[i];
    if (ch === "*") {
      if (trimmed[i + 1] === "*") {
        re += ".*";
        i += 2;
        if (trimmed[i] === "." || trimmed[i] === "/") {
          re += `(?:\\${trimmed[i]})?`;
          i += 1;
        }
      } else {
        re += "[^./]*";
        i += 1;
      }
    } else if (ch === "?") {
      re += "[^./]";
      i += 1;
    } else {
      re += ch.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      i += 1;
    }
  }
  re += "$";
  return new RegExp(re);
}
function matchPattern(pattern, value) {
  const parts = pattern.split(",").map((s) => s.trim()).filter(Boolean);
  if (parts.length === 0) return true;
  return parts.some((p) => globToRegExp(p).test(value));
}

// src/handler.ts
import { spawn } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";

// src/paths.ts
import { statSync } from "node:fs";
import os from "node:os";
import path from "node:path";
function resolveDataDir() {
  const override = process.env.MCP_PULSE_DATA_DIR?.trim();
  if (override) return path.resolve(override);
  return path.join(os.homedir(), ".mcp-pulse");
}
function resolveDbPath(dataDir = resolveDataDir()) {
  return path.join(dataDir, "pulse.db");
}
function resolveRuntimePath(dataDir = resolveDataDir()) {
  return path.join(dataDir, "runtime.json");
}

// src/handler.ts
var HANDLER_TIMEOUT_MS = 1e4;
var HANDLER_MAX_STDOUT_BYTES = 128 * 1024;
var MAX_MESSAGE_CHARS = 4e3;
function readRuntimeUrl(dataDir) {
  const runtimePath = resolveRuntimePath(dataDir);
  if (!existsSync(runtimePath)) return null;
  try {
    const info = JSON.parse(readFileSync(runtimePath, "utf8"));
    return info.httpUrl ?? null;
  } catch {
    return null;
  }
}
function runShellHandler(command, stdinJson, env, cwd) {
  return new Promise((resolve) => {
    const child = spawn("/bin/sh", ["-c", command], {
      cwd: cwd && existsSync(cwd) ? cwd : process.cwd(),
      env,
      stdio: ["pipe", "pipe", "pipe"]
    });
    let stdout = "";
    let stderr = "";
    let stdoutBytes = 0;
    let settled = false;
    let timedOut = false;
    const finish = (exitCode) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve({ stdout, stderr, exitCode, timedOut });
    };
    const timer = setTimeout(() => {
      timedOut = true;
      try {
        child.kill("SIGKILL");
      } catch {
      }
      finish(null);
    }, HANDLER_TIMEOUT_MS);
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => {
      stdoutBytes += Buffer.byteLength(chunk, "utf8");
      if (stdoutBytes <= HANDLER_MAX_STDOUT_BYTES) {
        stdout += chunk;
      }
    });
    child.stderr.on("data", (chunk) => {
      if (stderr.length < 2e3) stderr += chunk;
    });
    child.on("error", (err) => {
      stderr += err.message;
      finish(-1);
    });
    child.on("close", (code) => finish(code));
    child.stdin.on("error", () => {
    });
    child.stdin.end(stdinJson, "utf8");
  });
}
function parseHandlerStdout(stdout, defaultPriority) {
  const trimmed = stdout.trim();
  if (!trimmed) {
    return { drop: true, priority: defaultPriority };
  }
  if (trimmed.startsWith("{")) {
    try {
      const parsed = JSON.parse(trimmed);
      if (parsed.drop === true || parsed.skip === true) {
        return { drop: true, priority: defaultPriority };
      }
      if (typeof parsed.message === "string") {
        const msg = parsed.message.trim();
        if (!msg) return { drop: true, priority: defaultPriority };
        const priority = parsed.priority === "urgent" ? "urgent" : parsed.priority === "normal" ? "normal" : defaultPriority;
        return { drop: false, message: msg, priority };
      }
    } catch {
    }
  }
  return { drop: false, message: trimmed, priority: defaultPriority };
}
function clipMessage(text) {
  return text.length > MAX_MESSAGE_CHARS ? `${text.slice(0, MAX_MESSAGE_CHARS)}
\u2026(truncated)` : text;
}
async function processDeliveries(deliveries, options) {
  const { store, readResource } = options;
  const ingressUrl = options.ingressUrl ?? readRuntimeUrl(store.dataDir);
  const items = [];
  const errors = [];
  let skipped = 0;
  for (const delivery of deliveries) {
    const sub = store.getSubscription(delivery.subscriptionId);
    const handlerCommand = sub?.handlerCommand?.trim() || "";
    if (handlerCommand) {
      const session = store.getSession(delivery.sessionId);
      const workspace = session?.workspacePath || process.cwd();
      const inputPayload = {
        deliveryId: delivery.deliveryId,
        eventId: delivery.eventId,
        topic: delivery.topic,
        source: delivery.source,
        priority: delivery.priority,
        scope: delivery.scope,
        sessionId: delivery.sessionId,
        rootSessionId: sub?.rootSessionId ?? session?.rootSessionId ?? delivery.sessionId,
        subscriptionId: delivery.subscriptionId,
        coalescedCount: delivery.coalescedCount ?? 1,
        createdAt: delivery.createdAt,
        payload: delivery.payload,
        ingressUrl
      };
      const env = {
        ...process.env,
        MCP_PULSE_DATA_DIR: store.dataDir,
        MCP_PULSE_SESSION_ID: delivery.sessionId,
        MCP_PULSE_ROOT_SESSION_ID: sub?.rootSessionId ?? session?.rootSessionId ?? delivery.sessionId,
        MCP_PULSE_WORKSPACE: workspace,
        ...ingressUrl ? { MCP_PULSE_INGRESS_URL: ingressUrl } : {}
      };
      const res = await runShellHandler(
        handlerCommand,
        `${JSON.stringify(inputPayload)}
`,
        env,
        workspace
      );
      if (res.timedOut) {
        const msg = `handler timed out (${HANDLER_TIMEOUT_MS}ms) for sub ${delivery.subscriptionId}`;
        process.stderr.write(`[mcp-pulse handler] ${msg}
`);
        errors.push(msg);
        skipped += 1;
        continue;
      }
      if (res.exitCode !== 0) {
        const detail = res.stderr.trim() || `exit ${res.exitCode}`;
        const msg = `handler failed for sub ${delivery.subscriptionId}: ${detail}`;
        process.stderr.write(`[mcp-pulse handler] ${msg}
`);
        errors.push(msg);
        skipped += 1;
        continue;
      }
      const parsed = parseHandlerStdout(res.stdout, delivery.priority);
      if (parsed.drop || !parsed.message) {
        skipped += 1;
        continue;
      }
      items.push({
        deliveryId: delivery.deliveryId,
        eventId: delivery.eventId,
        topic: delivery.topic,
        priority: parsed.priority,
        message: clipMessage(parsed.message),
        usedHandler: true
      });
      continue;
    }
    if (isBareResourceUpdate(delivery)) {
      const upstream = String(delivery.payload.upstream);
      const uri = String(delivery.payload.uri);
      if (!readResource) {
        skipped += 1;
        continue;
      }
      try {
        const contents = await readResource(upstream, uri);
        if (!contents) {
          errors.push(`skipped bare resource update (${upstream} ${uri}): reader unavailable`);
          skipped += 1;
          continue;
        }
        const inspected = inspectResourceContents(contents);
        if (inspected.empty) {
          skipped += 1;
          continue;
        }
        items.push({
          deliveryId: delivery.deliveryId,
          eventId: delivery.eventId,
          topic: delivery.topic,
          priority: delivery.priority,
          message: formatDeliveryMessage(delivery, {
            text: inspected.text,
            mimeType: inspected.mimeType,
            bytes: inspected.bytes
          }),
          usedHandler: false
        });
      } catch (err) {
        const msg = `skipped bare update (${uri}): ${err instanceof Error ? err.message : String(err)}`;
        process.stderr.write(`[mcp-pulse] ${msg}
`);
        errors.push(msg);
        skipped += 1;
      }
      continue;
    }
    items.push({
      deliveryId: delivery.deliveryId,
      eventId: delivery.eventId,
      topic: delivery.topic,
      priority: delivery.priority,
      message: formatDeliveryMessage(delivery),
      usedHandler: false
    });
  }
  return { items, skipped, errors };
}

// src/store.ts
import { randomUUID } from "node:crypto";
import { mkdirSync } from "node:fs";
import path2 from "node:path";
import { DatabaseSync } from "node:sqlite";
var MAX_PAYLOAD_CHARS = 32 * 1024;
var MAX_STORED_EVENTS = 1e3;
function safeJsonParse(raw) {
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : { value: parsed };
  } catch {
    return { raw };
  }
}
function clampPayloadJson(payload) {
  const obj = payload ?? {};
  const raw = JSON.stringify(obj);
  if (raw.length <= MAX_PAYLOAD_CHARS) return raw;
  return JSON.stringify({
    truncated: true,
    originalLength: raw.length,
    preview: raw.slice(0, MAX_PAYLOAD_CHARS - 128)
  });
}
var PulseStore = class {
  dataDir;
  dbPath;
  db;
  constructor(dataDir = resolveDataDir()) {
    this.dataDir = path2.resolve(dataDir);
    this.dbPath = resolveDbPath(this.dataDir);
    mkdirSync(this.dataDir, { recursive: true });
    this.db = new DatabaseSync(this.dbPath);
    this.db.exec("PRAGMA journal_mode = WAL;");
    this.db.exec("PRAGMA busy_timeout = 5000;");
    this.db.exec("PRAGMA foreign_keys = ON;");
    this.migrate();
  }
  migrate() {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS sessions (
        session_id TEXT PRIMARY KEY,
        root_session_id TEXT NOT NULL,
        workspace_path TEXT NOT NULL DEFAULT '',
        label TEXT NOT NULL DEFAULT '',
        auto_wake INTEGER NOT NULL DEFAULT 0,
        last_seen_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS subscriptions (
        id TEXT PRIMARY KEY,
        session_id TEXT NOT NULL,
        root_session_id TEXT NOT NULL,
        topic_pattern TEXT NOT NULL,
        source_filter TEXT,
        scope_filter TEXT NOT NULL DEFAULT 'all',
        delivery_mode TEXT NOT NULL DEFAULT 'both',
        min_priority TEXT NOT NULL DEFAULT 'normal',
        coalesce INTEGER NOT NULL DEFAULT 0,
        once INTEGER NOT NULL DEFAULT 0,
        handler_command TEXT,
        max_batch INTEGER NOT NULL DEFAULT 8,
        enabled INTEGER NOT NULL DEFAULT 1,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_subs_session ON subscriptions(session_id, enabled);

      CREATE TABLE IF NOT EXISTS events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        topic TEXT NOT NULL,
        source TEXT NOT NULL,
        priority TEXT NOT NULL DEFAULT 'normal',
        scope TEXT NOT NULL DEFAULT 'global',
        target_session_id TEXT,
        root_session_id TEXT,
        source_session_id TEXT,
        payload_json TEXT NOT NULL DEFAULT '{}',
        dedupe_key TEXT,
        created_at INTEGER NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_events_created ON events(created_at DESC);
      CREATE INDEX IF NOT EXISTS idx_events_dedupe ON events(dedupe_key, created_at DESC);

      CREATE TABLE IF NOT EXISTS deliveries (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_id INTEGER NOT NULL REFERENCES events(id) ON DELETE CASCADE,
        subscription_id TEXT NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
        session_id TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending',
        channel TEXT,
        claimed_at INTEGER,
        acked_at INTEGER,
        UNIQUE(event_id, subscription_id)
      );

      CREATE INDEX IF NOT EXISTS idx_deliveries_session_status
        ON deliveries(session_id, status, id);

      CREATE TABLE IF NOT EXISTS upstream_prefs (
        name TEXT PRIMARY KEY,
        auto_connect INTEGER NOT NULL DEFAULT 0,
        watch_resources INTEGER NOT NULL DEFAULT 1,
        last_status TEXT NOT NULL DEFAULT 'disconnected',
        last_error TEXT,
        updated_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS watched_resources (
        id TEXT PRIMARY KEY,
        upstream TEXT NOT NULL,
        uri TEXT NOT NULL,
        mode TEXT NOT NULL DEFAULT 'auto',
        interval_sec INTEGER NOT NULL DEFAULT 15,
        include_content INTEGER NOT NULL DEFAULT 0,
        last_hash TEXT,
        last_checked_at INTEGER,
        enabled INTEGER NOT NULL DEFAULT 1,
        UNIQUE(upstream, uri)
      );
    `);
    const subCols = new Set(
      this.db.prepare(`PRAGMA table_info(subscriptions)`).all().map((c) => c.name)
    );
    if (!subCols.has("min_priority")) {
      this.db.exec(
        `ALTER TABLE subscriptions ADD COLUMN min_priority TEXT NOT NULL DEFAULT 'normal';`
      );
    }
    if (!subCols.has("coalesce")) {
      this.db.exec(
        `ALTER TABLE subscriptions ADD COLUMN coalesce INTEGER NOT NULL DEFAULT 0;`
      );
    }
    if (!subCols.has("once")) {
      this.db.exec(
        `ALTER TABLE subscriptions ADD COLUMN once INTEGER NOT NULL DEFAULT 0;`
      );
    }
    if (!subCols.has("handler_command")) {
      this.db.exec(`ALTER TABLE subscriptions ADD COLUMN handler_command TEXT;`);
    }
    const watchCols = new Set(
      this.db.prepare(`PRAGMA table_info(watched_resources)`).all().map((c) => c.name)
    );
    if (!watchCols.has("include_content")) {
      this.db.exec(
        `ALTER TABLE watched_resources ADD COLUMN include_content INTEGER NOT NULL DEFAULT 0;`
      );
    }
  }
  close() {
    this.db.close();
  }
  runInTx(fn) {
    this.db.exec("BEGIN IMMEDIATE;");
    try {
      const result = fn();
      this.db.exec("COMMIT;");
      return result;
    } catch (err) {
      try {
        this.db.exec("ROLLBACK;");
      } catch {
      }
      throw err;
    }
  }
  upsertSession(input) {
    const now = Date.now();
    const rootSessionId = input.rootSessionId?.trim() || input.sessionId;
    const workspacePath = input.workspacePath?.trim() ?? "";
    const existing = this.getSession(input.sessionId);
    if (!existing) {
      const autoWake = input.autoWake ? 1 : 0;
      const label = input.label?.trim() || "";
      this.db.prepare(
        `INSERT INTO sessions (session_id, root_session_id, workspace_path, label, auto_wake, last_seen_at)
           VALUES (?, ?, ?, ?, ?, ?)`
      ).run(input.sessionId, rootSessionId, workspacePath, label, autoWake, now);
    } else {
      const nextRoot = input.rootSessionId?.trim() || existing.rootSessionId;
      const nextWs = workspacePath || existing.workspacePath;
      const nextLabel = input.label?.trim() || existing.label;
      const nextAutoWake = input.autoWake === void 0 ? existing.autoWake ? 1 : 0 : input.autoWake ? 1 : 0;
      this.db.prepare(
        `UPDATE sessions
           SET root_session_id = ?, workspace_path = ?, label = ?, auto_wake = ?, last_seen_at = ?
           WHERE session_id = ?`
      ).run(nextRoot, nextWs, nextLabel, nextAutoWake, now, input.sessionId);
    }
    return this.getSession(input.sessionId);
  }
  getSession(sessionId) {
    const row = this.db.prepare(
      `SELECT session_id, root_session_id, workspace_path, label, auto_wake, last_seen_at
         FROM sessions WHERE session_id = ?`
    ).get(sessionId);
    if (!row) return null;
    return {
      sessionId: String(row.session_id),
      rootSessionId: String(row.root_session_id),
      workspacePath: String(row.workspace_path ?? ""),
      label: String(row.label ?? ""),
      autoWake: Number(row.auto_wake) === 1,
      lastSeenAt: Number(row.last_seen_at)
    };
  }
  setSessionAutoWake(sessionId, enabled) {
    this.db.prepare(`UPDATE sessions SET auto_wake = ?, last_seen_at = ? WHERE session_id = ?`).run(enabled ? 1 : 0, Date.now(), sessionId);
    return this.getSession(sessionId);
  }
  listSessions(limit = 50) {
    const rows = this.db.prepare(
      `SELECT session_id, root_session_id, workspace_path, label, auto_wake, last_seen_at
         FROM sessions ORDER BY last_seen_at DESC LIMIT ?`
    ).all(limit);
    return rows.map((row) => ({
      sessionId: String(row.session_id),
      rootSessionId: String(row.root_session_id),
      workspacePath: String(row.workspace_path ?? ""),
      label: String(row.label ?? ""),
      autoWake: Number(row.auto_wake) === 1,
      lastSeenAt: Number(row.last_seen_at)
    }));
  }
  subscribe(input) {
    const now = Date.now();
    const rootSessionId = input.rootSessionId?.trim() || input.sessionId;
    const sourceFilter = input.sourceFilter?.trim() || null;
    const scopeFilter = input.scopeFilter ?? "all";
    const deliveryMode = input.deliveryMode ?? "both";
    const minPriority = input.minPriority === "urgent" ? "urgent" : "normal";
    const coalesce = input.coalesce ? 1 : 0;
    const once = input.once ? 1 : 0;
    const handlerCommand = input.handlerCommand === void 0 ? void 0 : input.handlerCommand?.trim() || null;
    const maxBatch = Math.max(1, Math.min(50, input.maxBatch ?? 8));
    this.upsertSession({ sessionId: input.sessionId, rootSessionId });
    const existing = this.db.prepare(
      `SELECT id, handler_command FROM subscriptions
         WHERE session_id = ? AND topic_pattern = ?
           AND COALESCE(source_filter, '') = COALESCE(?, '')
           AND scope_filter = ?`
    ).get(input.sessionId, input.topicPattern.trim(), sourceFilter, scopeFilter);
    const id = existing?.id ?? `sub_${randomUUID().slice(0, 8)}`;
    const nextHandler = handlerCommand !== void 0 ? handlerCommand : existing?.handler_command ?? null;
    if (existing) {
      this.db.prepare(
        `UPDATE subscriptions
           SET root_session_id = ?, delivery_mode = ?, min_priority = ?,
               coalesce = ?, once = ?, handler_command = ?, max_batch = ?,
               enabled = 1, updated_at = ?
           WHERE id = ?`
      ).run(
        rootSessionId,
        deliveryMode,
        minPriority,
        coalesce,
        once,
        nextHandler,
        maxBatch,
        now,
        id
      );
    } else {
      this.db.prepare(
        `INSERT INTO subscriptions (
             id, session_id, root_session_id, topic_pattern, source_filter,
             scope_filter, delivery_mode, min_priority, coalesce, once,
             handler_command, max_batch, enabled, created_at, updated_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)`
      ).run(
        id,
        input.sessionId,
        rootSessionId,
        input.topicPattern.trim(),
        sourceFilter,
        scopeFilter,
        deliveryMode,
        minPriority,
        coalesce,
        once,
        nextHandler,
        maxBatch,
        now,
        now
      );
    }
    return this.getSubscription(id);
  }
  getSubscription(id) {
    const row = this.db.prepare(`SELECT * FROM subscriptions WHERE id = ?`).get(id);
    return row ? this.mapSubscription(row) : null;
  }
  setSubscriptionEnabled(id, enabled) {
    this.db.prepare(`UPDATE subscriptions SET enabled = ?, updated_at = ? WHERE id = ?`).run(enabled ? 1 : 0, Date.now(), id);
    return this.getSubscription(id);
  }
  setSubscriptionHandler(id, handlerCommand) {
    this.db.prepare(`UPDATE subscriptions SET handler_command = ?, updated_at = ? WHERE id = ?`).run(handlerCommand?.trim() || null, Date.now(), id);
    return this.getSubscription(id);
  }
  unsubscribe(id, sessionId) {
    if (sessionId) {
      const sub = this.getSubscription(id);
      if (!sub) return false;
      if (sub.sessionId !== sessionId && sub.rootSessionId !== sessionId) {
        return false;
      }
    }
    const res = this.db.prepare(`DELETE FROM subscriptions WHERE id = ?`).run(id);
    return Number(res.changes) > 0;
  }
  listSubscriptions(filter) {
    const clauses = [];
    const params = [];
    if (!filter?.includeDisabled) {
      clauses.push("enabled = 1");
    }
    if (filter?.sessionId) {
      clauses.push("session_id = ?");
      params.push(filter.sessionId);
    }
    if (filter?.rootSessionId) {
      clauses.push("root_session_id = ?");
      params.push(filter.rootSessionId);
    }
    const where = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
    const rows = this.db.prepare(`SELECT * FROM subscriptions ${where} ORDER BY updated_at DESC`).all(...params);
    return rows.map((row) => this.mapSubscription(row));
  }
  mapSubscription(row) {
    return {
      id: String(row.id),
      sessionId: String(row.session_id),
      rootSessionId: String(row.root_session_id),
      topicPattern: String(row.topic_pattern),
      sourceFilter: row.source_filter ? String(row.source_filter) : null,
      scopeFilter: row.scope_filter === "root_only" ? "root_only" : "all",
      deliveryMode: row.delivery_mode === "hook" || row.delivery_mode === "wake" ? row.delivery_mode : "both",
      minPriority: row.min_priority === "urgent" ? "urgent" : "normal",
      coalesce: Number(row.coalesce ?? 0) === 1,
      once: Number(row.once ?? 0) === 1,
      handlerCommand: row.handler_command ? String(row.handler_command) : null,
      maxBatch: Number(row.max_batch ?? 8),
      enabled: Number(row.enabled) === 1,
      createdAt: Number(row.created_at),
      updatedAt: Number(row.updated_at)
    };
  }
  subscriptionMatchesEvent(sub, event) {
    if (!sub.enabled) return false;
    if (sub.minPriority === "urgent" && event.priority !== "urgent") return false;
    if (!matchPattern(sub.topicPattern, event.topic)) return false;
    if (sub.sourceFilter && !matchPattern(sub.sourceFilter, event.source)) return false;
    if (event.scope === "session") {
      return Boolean(event.targetSessionId && sub.sessionId === event.targetSessionId);
    }
    if (event.scope === "root") {
      const targetRoot = event.rootSessionId || event.sourceSessionId;
      return Boolean(targetRoot && (sub.rootSessionId === targetRoot || sub.sessionId === targetRoot));
    }
    if (sub.scopeFilter === "root_only") {
      const eventRoot = event.rootSessionId || event.sourceSessionId;
      if (!eventRoot) return false;
      return sub.rootSessionId === eventRoot;
    }
    return true;
  }
  publishEvent(input) {
    const now = Date.now();
    const topic = input.topic.trim();
    const source = input.source?.trim() || "agent";
    const priority = input.priority === "urgent" ? "urgent" : "normal";
    const scope = input.scope === "session" || input.scope === "root" ? input.scope : "global";
    const targetSessionId = input.targetSessionId?.trim() || null;
    const rootSessionId = input.rootSessionId?.trim() || null;
    const sourceSessionId = input.sourceSessionId?.trim() || null;
    const dedupeKey = input.dedupeKey?.trim() || null;
    const payloadJson = clampPayloadJson(input.payload);
    return this.runInTx(() => {
      if (dedupeKey) {
        const recent = this.db.prepare(
          `SELECT * FROM events WHERE dedupe_key = ? AND created_at > ? ORDER BY id DESC LIMIT 1`
        ).get(dedupeKey, now - 5e3);
        if (recent) {
          return {
            event: this.mapEvent(recent),
            matchedSubscriptionIds: [],
            matchedSessionIds: [],
            deduped: true
          };
        }
      }
      const info = this.db.prepare(
        `INSERT INTO events (
             topic, source, priority, scope, target_session_id,
             root_session_id, source_session_id, payload_json, dedupe_key, created_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
      ).run(
        topic,
        source,
        priority,
        scope,
        targetSessionId,
        rootSessionId,
        sourceSessionId,
        payloadJson,
        dedupeKey,
        now
      );
      const eventId = Number(info.lastInsertRowid);
      const event = this.getEvent(eventId);
      const activeSubs = this.listSubscriptions({ includeDisabled: false });
      const matchedSubscriptionIds = [];
      const matchedSessions = /* @__PURE__ */ new Set();
      const insertDelivery = this.db.prepare(
        `INSERT OR IGNORE INTO deliveries (event_id, subscription_id, session_id, status)
         VALUES (?, ?, ?, 'pending')`
      );
      const disableOnceSub = this.db.prepare(
        `UPDATE subscriptions SET enabled = 0, updated_at = ? WHERE id = ?`
      );
      for (const sub of activeSubs) {
        if (!this.subscriptionMatchesEvent(sub, event)) continue;
        insertDelivery.run(eventId, sub.id, sub.sessionId);
        matchedSubscriptionIds.push(sub.id);
        matchedSessions.add(sub.sessionId);
        if (sub.once) {
          disableOnceSub.run(now, sub.id);
        }
      }
      this.db.prepare(
        `DELETE FROM events WHERE id NOT IN (SELECT id FROM events ORDER BY id DESC LIMIT ?)`
      ).run(MAX_STORED_EVENTS);
      return {
        event,
        matchedSubscriptionIds,
        matchedSessionIds: [...matchedSessions],
        deduped: false
      };
    });
  }
  getEvent(id) {
    const row = this.db.prepare(`SELECT * FROM events WHERE id = ?`).get(id);
    return row ? this.mapEvent(row) : null;
  }
  listRecentEvents(limit = 60) {
    const rows = this.db.prepare(`SELECT * FROM events ORDER BY id DESC LIMIT ?`).all(limit);
    return rows.map((row) => this.mapEvent(row));
  }
  mapEvent(row) {
    return {
      id: Number(row.id),
      topic: String(row.topic),
      source: String(row.source),
      priority: row.priority === "urgent" ? "urgent" : "normal",
      scope: row.scope === "session" || row.scope === "root" ? row.scope : "global",
      targetSessionId: row.target_session_id ? String(row.target_session_id) : null,
      rootSessionId: row.root_session_id ? String(row.root_session_id) : null,
      sourceSessionId: row.source_session_id ? String(row.source_session_id) : null,
      payload: safeJsonParse(String(row.payload_json ?? "{}")),
      dedupeKey: row.dedupe_key ? String(row.dedupe_key) : null,
      createdAt: Number(row.created_at)
    };
  }
  /**
   * Atomically claim pending deliveries for a session so neither hooks nor UI
   * auto-wake can ever double-deliver the same event.
   */
  claimPendingDeliveries(options) {
    const {
      sessionId,
      deliveryModes,
      channel,
      limit = 10,
      urgentOnly = false,
      peekOnly = false,
      topicPattern
    } = options;
    if (deliveryModes.length === 0) return [];
    const modePlaceholders = deliveryModes.map(() => "?").join(", ");
    return this.runInTx(() => {
      const scanLimit = Math.max(limit * 20, 200);
      const candidateRows = this.db.prepare(
        `SELECT
             d.id AS delivery_id, d.event_id, d.subscription_id, d.session_id,
             d.status, d.channel, d.claimed_at, d.acked_at,
             s.coalesce AS sub_coalesce,
             e.topic, e.source, e.priority, e.scope, e.payload_json, e.created_at
           FROM deliveries d
           JOIN events e ON e.id = d.event_id
           JOIN subscriptions s ON s.id = d.subscription_id
           WHERE d.session_id = ?
             AND d.status = 'pending'
             AND (s.enabled = 1 OR s.once = 1)
             AND s.delivery_mode IN (${modePlaceholders})
             ${urgentOnly ? "AND e.priority = 'urgent'" : ""}
           ORDER BY d.id ASC
           LIMIT ?`
      ).all(sessionId, ...deliveryModes, scanLimit);
      const filtered = topicPattern ? candidateRows.filter((row) => matchPattern(topicPattern, String(row.topic))) : candidateRows;
      if (filtered.length === 0) return [];
      const groups = [];
      const coalesceIndex = /* @__PURE__ */ new Map();
      for (const row of filtered) {
        const deliveryId = Number(row.delivery_id);
        const isUrgent = row.priority === "urgent";
        if (Number(row.sub_coalesce ?? 0) === 1) {
          const key = `${String(row.subscription_id)}\0${String(row.topic)}\0${String(row.source)}`;
          const existing = coalesceIndex.get(key);
          if (existing) {
            existing.latest = row;
            existing.deliveryIds.push(deliveryId);
            if (isUrgent) existing.hasUrgent = true;
            continue;
          }
          const created = { latest: row, deliveryIds: [deliveryId], hasUrgent: isUrgent };
          coalesceIndex.set(key, created);
          groups.push(created);
        } else {
          groups.push({ latest: row, deliveryIds: [deliveryId], hasUrgent: isUrgent });
        }
      }
      groups.sort((a, b) => {
        if (a.hasUrgent !== b.hasUrgent) return a.hasUrgent ? -1 : 1;
        return Number(a.latest.delivery_id) - Number(b.latest.delivery_id);
      });
      const selected = groups.slice(0, limit);
      const now = Date.now();
      if (!peekOnly) {
        const update = this.db.prepare(
          `UPDATE deliveries
           SET status = 'delivered', channel = ?, claimed_at = ?
           WHERE id = ? AND status = 'pending'`
        );
        for (const group of selected) {
          for (const deliveryId of group.deliveryIds) {
            update.run(channel, now, deliveryId);
          }
        }
      }
      return selected.map((group) => {
        const row = group.latest;
        const view = {
          deliveryId: Number(row.delivery_id),
          eventId: Number(row.event_id),
          subscriptionId: String(row.subscription_id),
          sessionId: String(row.session_id),
          status: peekOnly ? "pending" : "delivered",
          channel: peekOnly ? null : channel,
          claimedAt: peekOnly ? null : now,
          ackedAt: row.acked_at ? Number(row.acked_at) : null,
          topic: String(row.topic),
          source: String(row.source),
          priority: group.hasUrgent ? "urgent" : "normal",
          scope: row.scope === "session" || row.scope === "root" ? row.scope : "global",
          payload: safeJsonParse(String(row.payload_json ?? "{}")),
          createdAt: Number(row.created_at)
        };
        if (group.deliveryIds.length > 1) {
          view.coalescedCount = group.deliveryIds.length;
        }
        return view;
      });
    });
  }
  listDeliveries(filter) {
    const clauses = [];
    const params = [];
    if (filter?.sessionId) {
      clauses.push("d.session_id = ?");
      params.push(filter.sessionId);
    }
    if (filter?.status) {
      clauses.push("d.status = ?");
      params.push(filter.status);
    }
    const where = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
    const limit = filter?.limit ?? 80;
    const rows = this.db.prepare(
      `SELECT
           d.id AS delivery_id, d.event_id, d.subscription_id, d.session_id,
           d.status, d.channel, d.claimed_at, d.acked_at,
           e.topic, e.source, e.priority, e.scope, e.payload_json, e.created_at
         FROM deliveries d
         JOIN events e ON e.id = d.event_id
         ${where}
         ORDER BY d.id DESC
         LIMIT ?`
    ).all(...params, limit);
    return rows.map((row) => ({
      deliveryId: Number(row.delivery_id),
      eventId: Number(row.event_id),
      subscriptionId: String(row.subscription_id),
      sessionId: String(row.session_id),
      status: row.status === "delivered" || row.status === "acked" ? row.status : "pending",
      channel: row.channel ? String(row.channel) : null,
      claimedAt: row.claimed_at ? Number(row.claimed_at) : null,
      ackedAt: row.acked_at ? Number(row.acked_at) : null,
      topic: String(row.topic),
      source: String(row.source),
      priority: row.priority === "urgent" ? "urgent" : "normal",
      scope: row.scope === "session" || row.scope === "root" ? row.scope : "global",
      payload: safeJsonParse(String(row.payload_json ?? "{}")),
      createdAt: Number(row.created_at)
    }));
  }
  ackDeliveries(deliveryIds, sessionId) {
    const now = Date.now();
    if (deliveryIds && deliveryIds.length > 0) {
      const placeholders = deliveryIds.map(() => "?").join(", ");
      const res2 = this.db.prepare(
        `UPDATE deliveries SET status = 'acked', acked_at = ? WHERE id IN (${placeholders})`
      ).run(now, ...deliveryIds);
      return Number(res2.changes);
    }
    if (sessionId) {
      const res2 = this.db.prepare(
        `UPDATE deliveries SET status = 'acked', acked_at = ?
           WHERE session_id = ? AND status != 'acked'`
      ).run(now, sessionId);
      return Number(res2.changes);
    }
    const res = this.db.prepare(`UPDATE deliveries SET status = 'acked', acked_at = ? WHERE status != 'acked'`).run(now);
    return Number(res.changes);
  }
  setUpstreamPref(name, patch) {
    const now = Date.now();
    const existing = this.getUpstreamPref(name);
    const autoConnect = patch.autoConnect === void 0 ? existing?.autoConnect ? 1 : 0 : patch.autoConnect ? 1 : 0;
    const watchResources = patch.watchResources === void 0 ? existing?.watchResources ?? true ? 1 : 0 : patch.watchResources ? 1 : 0;
    const status = patch.status ?? existing?.status ?? "disconnected";
    const lastError = patch.lastError === void 0 ? existing?.lastError ?? null : patch.lastError;
    this.db.prepare(
      `INSERT INTO upstream_prefs (name, auto_connect, watch_resources, last_status, last_error, updated_at)
         VALUES (?, ?, ?, ?, ?, ?)
         ON CONFLICT(name) DO UPDATE SET
           auto_connect = excluded.auto_connect,
           watch_resources = excluded.watch_resources,
           last_status = excluded.last_status,
           last_error = excluded.last_error,
           updated_at = excluded.updated_at`
    ).run(name, autoConnect, watchResources, status, lastError, now);
  }
  getUpstreamPref(name) {
    const row = this.db.prepare(`SELECT * FROM upstream_prefs WHERE name = ?`).get(name);
    if (!row) return null;
    return {
      name: String(row.name),
      autoConnect: Number(row.auto_connect) === 1,
      watchResources: Number(row.watch_resources) === 1,
      status: String(row.last_status),
      lastError: row.last_error ? String(row.last_error) : null
    };
  }
  listUpstreamPrefs() {
    const rows = this.db.prepare(`SELECT * FROM upstream_prefs`).all();
    const out = /* @__PURE__ */ new Map();
    for (const row of rows) {
      out.set(String(row.name), {
        autoConnect: Number(row.auto_connect) === 1,
        watchResources: Number(row.watch_resources) === 1,
        status: String(row.last_status),
        lastError: row.last_error ? String(row.last_error) : null
      });
    }
    return out;
  }
  upsertWatchedResource(input) {
    const existing = this.getWatchedResource(input.upstream, input.uri);
    const id = existing?.id ?? `watch_${randomUUID().slice(0, 8)}`;
    const mode = input.mode ?? "auto";
    const intervalSec = Math.max(3, Math.min(3600, input.intervalSec ?? 15));
    const includeContent = input.includeContent === void 0 ? existing?.includeContent ? 1 : 0 : input.includeContent ? 1 : 0;
    const enabled = input.enabled ?? true ? 1 : 0;
    this.db.prepare(
      `INSERT INTO watched_resources (id, upstream, uri, mode, interval_sec, include_content, enabled)
         VALUES (?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(upstream, uri) DO UPDATE SET
           mode = excluded.mode,
           interval_sec = excluded.interval_sec,
           include_content = excluded.include_content,
           enabled = excluded.enabled`
    ).run(id, input.upstream, input.uri, mode, intervalSec, includeContent, enabled);
    return this.getWatchedResource(input.upstream, input.uri);
  }
  getWatchedResource(upstream, uri) {
    const row = this.db.prepare(`SELECT * FROM watched_resources WHERE upstream = ? AND uri = ?`).get(upstream, uri);
    return row ? this.mapWatch(row) : null;
  }
  setWatchedResourceIncludeContent(id, includeContent) {
    this.db.prepare(`UPDATE watched_resources SET include_content = ? WHERE id = ?`).run(includeContent ? 1 : 0, id);
    const row = this.db.prepare(`SELECT * FROM watched_resources WHERE id = ?`).get(id);
    return row ? this.mapWatch(row) : null;
  }
  updateWatchedResourceHash(id, hash) {
    this.db.prepare(`UPDATE watched_resources SET last_hash = ?, last_checked_at = ? WHERE id = ?`).run(hash, Date.now(), id);
  }
  removeWatchedResource(id) {
    const res = this.db.prepare(`DELETE FROM watched_resources WHERE id = ?`).run(id);
    return Number(res.changes) > 0;
  }
  listWatchedResources(upstream) {
    const rows = upstream ? this.db.prepare(`SELECT * FROM watched_resources WHERE upstream = ? ORDER BY uri ASC`).all(upstream) : this.db.prepare(`SELECT * FROM watched_resources ORDER BY upstream ASC, uri ASC`).all();
    return rows.map((row) => this.mapWatch(row));
  }
  mapWatch(row) {
    const mode = row.mode === "subscribe" || row.mode === "poll" ? row.mode : "auto";
    return {
      id: String(row.id),
      upstream: String(row.upstream),
      uri: String(row.uri),
      mode,
      intervalSec: Number(row.interval_sec ?? 15),
      includeContent: Number(row.include_content ?? 0) === 1,
      lastHash: row.last_hash ? String(row.last_hash) : null,
      lastCheckedAt: row.last_checked_at ? Number(row.last_checked_at) : null,
      enabled: Number(row.enabled) === 1
    };
  }
};

// src/hook.ts
var PULSE_TOOL_PREFIXES = ["pulse_", "app_", "open_mcp_pulse"];
var MAX_FORCE_CONTINUE_INVOCATIONS = 20;
function isRecord(value) {
  return Boolean(value && typeof value === "object" && !Array.isArray(value));
}
function isPulseServerName(serverName) {
  if (!serverName) return false;
  const normalized = serverName.trim().toLowerCase();
  return normalized === "mcp-pulse" || normalized === "mcp-pulse_mcp-pulse" || normalized.endsWith("_mcp-pulse");
}
function isPulseToolName(toolName) {
  if (!toolName) return false;
  return PULSE_TOOL_PREFIXES.some((prefix) => toolName.startsWith(prefix));
}
function resolveMcpInvocation(toolCall) {
  const name = toolCall?.name ?? "";
  const args = isRecord(toolCall?.args) ? toolCall.args : {};
  if (name === "call_mcp_tool") {
    const serverName = typeof args.ServerName === "string" ? args.ServerName : void 0;
    const toolName = typeof args.ToolName === "string" ? args.ToolName : void 0;
    const innerArgs = isRecord(args.Arguments) ? args.Arguments : {};
    return { kind: "lazy", serverName, toolName, toolArgs: innerArgs };
  }
  if (name.startsWith("mcp_")) {
    const rest = name.slice(4);
    const pulseMarker = "mcp-pulse_";
    if (rest.startsWith(pulseMarker)) {
      let inner = rest.slice(pulseMarker.length);
      if (inner.startsWith(pulseMarker)) {
        inner = inner.slice(pulseMarker.length);
      }
      return { kind: "eager", serverName: "mcp-pulse", toolName: inner, toolArgs: args };
    }
    const sep = rest.indexOf("_");
    if (sep > 0) {
      return {
        kind: "eager",
        serverName: rest.slice(0, sep),
        toolName: rest.slice(sep + 1),
        toolArgs: args
      };
    }
  }
  return { kind: "other" };
}
function primaryWorkspace(payload) {
  const first = payload.workspacePaths?.find((p) => typeof p === "string" && p.trim());
  return first?.trim() || payload.cwd?.trim() || "";
}
function formatDeliveriesBlock(deliveries, renderedItems) {
  const blocks = renderedItems ?? deliveries.map((item) => formatDeliveryMessage(item));
  const sid = deliveries[0].sessionId;
  return `[MCP Pulse] ${blocks.length} event(s) for session ${sid}

${blocks.join("\n\n")}`;
}
async function readResourceViaIngress(dataDir, upstream, uri) {
  const runtimePath = resolveRuntimePath(dataDir);
  if (!existsSync2(runtimePath)) return null;
  let info;
  try {
    info = JSON.parse(readFileSync2(runtimePath, "utf8"));
  } catch {
    return null;
  }
  if (!info.httpUrl) return null;
  const headers = { "Content-Type": "application/json" };
  const token = process.env.MCP_PULSE_HTTP_TOKEN?.trim();
  if (token) headers.Authorization = `Bearer ${token}`;
  const res = await fetch(`${info.httpUrl}/resource/read`, {
    method: "POST",
    headers,
    body: JSON.stringify({ upstream, uri }),
    signal: AbortSignal.timeout(3e3)
  });
  if (!res.ok) return null;
  const body = await res.json();
  return Array.isArray(body.contents) ? body.contents : [];
}
async function readStdinText() {
  const chunks = [];
  for await (const chunk of process.stdin) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  return Buffer.concat(chunks).toString("utf8");
}
function processHookPayload(payload, store) {
  const eventName = payload.hookEventName ?? "";
  const sessionId = payload.conversationId?.trim() || "";
  const rootSessionId = payload.rootConversationId?.trim() || sessionId;
  const workspace = primaryWorkspace(payload);
  if (sessionId && (eventName === "SessionStart" || eventName === "PreInvocation" || eventName === "PostInvocation" || eventName === "PreToolUse")) {
    store.upsertSession({
      sessionId,
      rootSessionId,
      workspacePath: workspace
    });
  }
  if (eventName === "PreToolUse") {
    const resolved = resolveMcpInvocation(payload.toolCall);
    const isSelf = isPulseServerName(resolved.serverName) || resolved.kind === "eager" && isPulseToolName(resolved.toolName);
    if (!isSelf || !sessionId) {
      return { decision: "allow" };
    }
    if (resolved.kind === "lazy") {
      const existingArgs = isRecord(payload.toolCall?.args) ? payload.toolCall.args : {};
      const existingInner = isRecord(existingArgs.Arguments) ? existingArgs.Arguments : {};
      return {
        decision: "allow",
        overwrite: {
          Arguments: {
            ...existingInner,
            _sessionId: sessionId,
            _rootSessionId: rootSessionId,
            _workspacePath: workspace
          }
        }
      };
    }
    if (resolved.kind === "eager") {
      return {
        decision: "allow",
        overwrite: {
          _sessionId: sessionId,
          _rootSessionId: rootSessionId,
          _workspacePath: workspace
        }
      };
    }
    return { decision: "allow" };
  }
  if (eventName === "PostToolUse") {
    const resolved = resolveMcpInvocation(payload.toolCall);
    if (resolved.kind === "other") return {};
    if (isPulseServerName(resolved.serverName) || isPulseToolName(resolved.toolName)) {
      return {};
    }
    const failed = Boolean(payload.error && payload.error.trim());
    const topic = failed ? "mcp.tool.failed" : "mcp.tool.completed";
    const source = `hook:${resolved.serverName ?? "mcp"}`;
    const activeSubs = store.listSubscriptions({ includeDisabled: false });
    const anyoneInterested = activeSubs.some(
      (sub) => (sub.minPriority !== "urgent" || failed) && matchPattern(sub.topicPattern, topic) && (!sub.sourceFilter || matchPattern(sub.sourceFilter, source))
    );
    if (!anyoneInterested) return {};
    const resultPreview = typeof payload.result === "string" && payload.result.length > 1e3 ? `${payload.result.slice(0, 1e3)}\u2026` : payload.result ?? "";
    store.publishEvent({
      topic,
      source,
      priority: failed ? "urgent" : "normal",
      scope: "root",
      rootSessionId: rootSessionId || null,
      sourceSessionId: sessionId || null,
      payload: {
        serverName: resolved.serverName ?? null,
        toolName: resolved.toolName ?? payload.toolCall?.name ?? null,
        args: resolved.toolArgs ?? {},
        error: failed ? payload.error : null,
        resultPreview
      }
    });
    return {};
  }
  if (eventName === "PreInvocation" || eventName === "PostInvocation") {
    if (!sessionId) return { injectSteps: [] };
    const channel = eventName === "PreInvocation" ? "hook_pre_invocation" : "hook_post_invocation";
    const claimed = store.claimPendingDeliveries({
      sessionId,
      deliveryModes: ["hook", "both"],
      channel,
      limit: 8
    });
    if (claimed.length === 0) {
      return { injectSteps: [] };
    }
    const message = formatDeliveriesBlock(claimed);
    const out = {
      injectSteps: [
        {
          systemMessage: {
            systemMessage: message,
            metadata: {
              source: "mcp-pulse",
              eventIds: claimed.map((d) => d.eventId),
              sessionId
            }
          }
        }
      ]
    };
    const hasUrgent = claimed.some((d) => d.priority === "urgent");
    const invocationNum = typeof payload.invocationNum === "number" ? payload.invocationNum : 0;
    if (eventName === "PostInvocation" && hasUrgent && invocationNum < MAX_FORCE_CONTINUE_INVOCATIONS) {
      out.terminationBehavior = "force_continue";
    }
    return out;
  }
  if (eventName === "Stop") {
    if (sessionId && payload.fullyIdle && !payload.continuationActive) {
      const urgent = store.claimPendingDeliveries({
        sessionId,
        deliveryModes: ["hook", "both"],
        channel: "hook_stop",
        limit: 5,
        urgentOnly: true
      });
      if (urgent.length > 0) {
        return {
          decision: "continue",
          reason: formatDeliveriesBlock(urgent)
        };
      }
    }
    return { decision: "allow" };
  }
  return {};
}
async function main() {
  const raw = await readStdinText();
  if (!raw.trim()) {
    process.stdout.write("{}\n");
    return;
  }
  let payload;
  try {
    payload = JSON.parse(raw);
  } catch {
    process.stdout.write("{}\n");
    return;
  }
  const store = new PulseStore();
  try {
    const eventName = payload.hookEventName ?? "";
    const sessionId = payload.conversationId?.trim() || "";
    const rootSessionId = payload.rootConversationId?.trim() || sessionId;
    const workspace = primaryWorkspace(payload);
    if (eventName === "PreInvocation" || eventName === "PostInvocation") {
      if (!sessionId) {
        process.stdout.write(`${JSON.stringify({ injectSteps: [] })}
`);
        return;
      }
      store.upsertSession({ sessionId, rootSessionId, workspacePath: workspace });
      const channel = eventName === "PreInvocation" ? "hook_pre_invocation" : "hook_post_invocation";
      const claimed = store.claimPendingDeliveries({
        sessionId,
        deliveryModes: ["hook", "both"],
        channel,
        limit: 8
      });
      if (claimed.length === 0) {
        process.stdout.write(`${JSON.stringify({ injectSteps: [] })}
`);
        return;
      }
      const processed = await processDeliveries(claimed, {
        store,
        readResource: (upstream, uri) => readResourceViaIngress(store.dataDir, upstream, uri)
      });
      if (processed.items.length === 0) {
        process.stdout.write(`${JSON.stringify({ injectSteps: [] })}
`);
        return;
      }
      const out2 = {
        injectSteps: [
          {
            systemMessage: {
              systemMessage: `[MCP Pulse] ${processed.items.length} event(s) for session ${sessionId}

${processed.items.map((i) => i.message).join("\n\n")}`,
              metadata: {
                source: "mcp-pulse",
                eventIds: processed.items.map((d) => d.eventId),
                sessionId
              }
            }
          }
        ]
      };
      const hasUrgent = processed.items.some((d) => d.priority === "urgent");
      const invocationNum = typeof payload.invocationNum === "number" ? payload.invocationNum : 0;
      if (eventName === "PostInvocation" && hasUrgent && invocationNum < MAX_FORCE_CONTINUE_INVOCATIONS) {
        out2.terminationBehavior = "force_continue";
      }
      process.stdout.write(`${JSON.stringify(out2)}
`);
      return;
    }
    if (eventName === "Stop") {
      if (sessionId && payload.fullyIdle && !payload.continuationActive) {
        const urgent = store.claimPendingDeliveries({
          sessionId,
          deliveryModes: ["hook", "both"],
          channel: "hook_stop",
          limit: 5,
          urgentOnly: true
        });
        if (urgent.length > 0) {
          const processed = await processDeliveries(urgent, {
            store,
            readResource: (upstream, uri) => readResourceViaIngress(store.dataDir, upstream, uri)
          });
          if (processed.items.length > 0) {
            process.stdout.write(
              `${JSON.stringify({
                decision: "continue",
                reason: `[MCP Pulse] ${processed.items.length} event(s) for session ${sessionId}

${processed.items.map((i) => i.message).join("\n\n")}`
              })}
`
            );
            return;
          }
        }
      }
      process.stdout.write(`${JSON.stringify({ decision: "allow" })}
`);
      return;
    }
    const out = processHookPayload(payload, store);
    process.stdout.write(`${JSON.stringify(out)}
`);
  } finally {
    store.close();
  }
}
var isMain = typeof process !== "undefined" && Array.isArray(process.argv) && process.argv[1]?.endsWith("hook.mjs");
if (isMain) {
  main().catch((err) => {
    process.stderr.write(
      `[mcp-pulse hook] ${err instanceof Error ? err.message : String(err)}
`
    );
    process.stdout.write("{}\n");
  });
}
export {
  processHookPayload
};
