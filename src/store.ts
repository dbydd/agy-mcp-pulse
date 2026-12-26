import { randomUUID } from "node:crypto";
import { mkdirSync } from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { matchPattern } from "./glob.ts";
import { resolveDataDir, resolveDbPath } from "./paths.ts";
import type {
  DeliveryMode,
  DeliveryStatus,
  DeliveryView,
  EventPriority,
  EventRecord,
  EventScope,
  SessionRecord,
  SubscriptionRecord,
  UpstreamConnectionStatus,
  WatchedResourceRecord,
} from "./types.ts";

export interface PublishInput {
  topic: string;
  source?: string;
  priority?: EventPriority;
  scope?: EventScope;
  targetSessionId?: string | null;
  rootSessionId?: string | null;
  sourceSessionId?: string | null;
  payload?: Record<string, unknown>;
  dedupeKey?: string | null;
}

export interface SubscribeInput {
  sessionId: string;
  rootSessionId?: string;
  topicPattern: string;
  sourceFilter?: string | null;
  scopeFilter?: "all" | "root_only";
  deliveryMode?: DeliveryMode;
  minPriority?: EventPriority;
  coalesce?: boolean;
  once?: boolean;
  handlerCommand?: string | null;
  maxBatch?: number;
}

export interface PublishResult {
  event: EventRecord;
  matchedSubscriptionIds: string[];
  matchedSessionIds: string[];
  deduped: boolean;
}

const MAX_PAYLOAD_CHARS = 32 * 1024;
const MAX_STORED_EVENTS = 1000;

function safeJsonParse(raw: string): Record<string, unknown> {
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : { value: parsed };
  } catch {
    return { raw };
  }
}

function clampPayloadJson(payload: Record<string, unknown> | undefined): string {
  const obj = payload ?? {};
  const raw = JSON.stringify(obj);
  if (raw.length <= MAX_PAYLOAD_CHARS) return raw;
  return JSON.stringify({
    truncated: true,
    originalLength: raw.length,
    preview: raw.slice(0, MAX_PAYLOAD_CHARS - 128),
  });
}

/**
 * SQLite WAL store shared across the long-lived MCP server (`server.mjs`)
 * and short-lived native hook processes (`hook.mjs`).
 */
export class PulseStore {
  readonly dataDir: string;
  readonly dbPath: string;
  readonly db: DatabaseSync;

  constructor(dataDir = resolveDataDir()) {
    this.dataDir = path.resolve(dataDir);
    this.dbPath = resolveDbPath(this.dataDir);
    mkdirSync(this.dataDir, { recursive: true });
    this.db = new DatabaseSync(this.dbPath);
    this.db.exec("PRAGMA journal_mode = WAL;");
    this.db.exec("PRAGMA busy_timeout = 5000;");
    this.db.exec("PRAGMA foreign_keys = ON;");
    this.migrate();
  }

  private migrate(): void {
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

    // Idempotent column upgrades for existing pulse.db files.
    const subCols = new Set(
      (
        this.db.prepare(`PRAGMA table_info(subscriptions)`).all() as Array<{
          name: string;
        }>
      ).map((c) => c.name),
    );
    if (!subCols.has("min_priority")) {
      this.db.exec(
        `ALTER TABLE subscriptions ADD COLUMN min_priority TEXT NOT NULL DEFAULT 'normal';`,
      );
    }
    if (!subCols.has("coalesce")) {
      this.db.exec(
        `ALTER TABLE subscriptions ADD COLUMN coalesce INTEGER NOT NULL DEFAULT 0;`,
      );
    }
    if (!subCols.has("once")) {
      this.db.exec(
        `ALTER TABLE subscriptions ADD COLUMN once INTEGER NOT NULL DEFAULT 0;`,
      );
    }
    if (!subCols.has("handler_command")) {
      this.db.exec(`ALTER TABLE subscriptions ADD COLUMN handler_command TEXT;`);
    }

    const watchCols = new Set(
      (
        this.db.prepare(`PRAGMA table_info(watched_resources)`).all() as Array<{
          name: string;
        }>
      ).map((c) => c.name),
    );
    if (!watchCols.has("include_content")) {
      this.db.exec(
        `ALTER TABLE watched_resources ADD COLUMN include_content INTEGER NOT NULL DEFAULT 0;`,
      );
    }
  }

  close(): void {
    this.db.close();
  }

  private runInTx<T>(fn: () => T): T {
    this.db.exec("BEGIN IMMEDIATE;");
    try {
      const result = fn();
      this.db.exec("COMMIT;");
      return result;
    } catch (err) {
      try {
        this.db.exec("ROLLBACK;");
      } catch {
        // Ignore rollback failure.
      }
      throw err;
    }
  }

  upsertSession(input: {
    sessionId: string;
    rootSessionId?: string;
    workspacePath?: string;
    label?: string;
    autoWake?: boolean;
  }): SessionRecord {
    const now = Date.now();
    const rootSessionId = input.rootSessionId?.trim() || input.sessionId;
    const workspacePath = input.workspacePath?.trim() ?? "";
    const existing = this.getSession(input.sessionId);

    if (!existing) {
      const autoWake = input.autoWake ? 1 : 0;
      const label = input.label?.trim() || "";
      this.db
        .prepare(
          `INSERT INTO sessions (session_id, root_session_id, workspace_path, label, auto_wake, last_seen_at)
           VALUES (?, ?, ?, ?, ?, ?)`,
        )
        .run(input.sessionId, rootSessionId, workspacePath, label, autoWake, now);
    } else {
      const nextRoot = input.rootSessionId?.trim() || existing.rootSessionId;
      const nextWs = workspacePath || existing.workspacePath;
      const nextLabel = input.label?.trim() || existing.label;
      const nextAutoWake =
        input.autoWake === undefined ? (existing.autoWake ? 1 : 0) : input.autoWake ? 1 : 0;
      this.db
        .prepare(
          `UPDATE sessions
           SET root_session_id = ?, workspace_path = ?, label = ?, auto_wake = ?, last_seen_at = ?
           WHERE session_id = ?`,
        )
        .run(nextRoot, nextWs, nextLabel, nextAutoWake, now, input.sessionId);
    }

    return this.getSession(input.sessionId)!;
  }

  getSession(sessionId: string): SessionRecord | null {
    const row = this.db
      .prepare(
        `SELECT session_id, root_session_id, workspace_path, label, auto_wake, last_seen_at
         FROM sessions WHERE session_id = ?`,
      )
      .get(sessionId) as Record<string, unknown> | undefined;
    if (!row) return null;
    return {
      sessionId: String(row.session_id),
      rootSessionId: String(row.root_session_id),
      workspacePath: String(row.workspace_path ?? ""),
      label: String(row.label ?? ""),
      autoWake: Number(row.auto_wake) === 1,
      lastSeenAt: Number(row.last_seen_at),
    };
  }

  setSessionAutoWake(sessionId: string, enabled: boolean): SessionRecord | null {
    this.db
      .prepare(`UPDATE sessions SET auto_wake = ?, last_seen_at = ? WHERE session_id = ?`)
      .run(enabled ? 1 : 0, Date.now(), sessionId);
    return this.getSession(sessionId);
  }

  listSessions(limit = 50): SessionRecord[] {
    const rows = this.db
      .prepare(
        `SELECT session_id, root_session_id, workspace_path, label, auto_wake, last_seen_at
         FROM sessions ORDER BY last_seen_at DESC LIMIT ?`,
      )
      .all(limit) as Array<Record<string, unknown>>;
    return rows.map((row) => ({
      sessionId: String(row.session_id),
      rootSessionId: String(row.root_session_id),
      workspacePath: String(row.workspace_path ?? ""),
      label: String(row.label ?? ""),
      autoWake: Number(row.auto_wake) === 1,
      lastSeenAt: Number(row.last_seen_at),
    }));
  }

  subscribe(input: SubscribeInput): SubscriptionRecord {
    const now = Date.now();
    const rootSessionId = input.rootSessionId?.trim() || input.sessionId;
    const sourceFilter = input.sourceFilter?.trim() || null;
    const scopeFilter = input.scopeFilter ?? "all";
    const deliveryMode = input.deliveryMode ?? "both";
    const minPriority: EventPriority = input.minPriority === "urgent" ? "urgent" : "normal";
    const coalesce = input.coalesce ? 1 : 0;
    const once = input.once ? 1 : 0;
    const handlerCommand =
      input.handlerCommand === undefined
        ? undefined
        : input.handlerCommand?.trim() || null;
    const maxBatch = Math.max(1, Math.min(50, input.maxBatch ?? 8));

    this.upsertSession({ sessionId: input.sessionId, rootSessionId });

    // Upsert by (session_id, topic_pattern, source_filter, scope_filter) so repeated subscribes stay idempotent.
    const existing = this.db
      .prepare(
        `SELECT id, handler_command FROM subscriptions
         WHERE session_id = ? AND topic_pattern = ?
           AND COALESCE(source_filter, '') = COALESCE(?, '')
           AND scope_filter = ?`,
      )
      .get(input.sessionId, input.topicPattern.trim(), sourceFilter, scopeFilter) as
      | { id: string; handler_command: string | null }
      | undefined;

    const id = existing?.id ?? `sub_${randomUUID().slice(0, 8)}`;
    const nextHandler =
      handlerCommand !== undefined
        ? handlerCommand
        : existing?.handler_command ?? null;
    if (existing) {
      this.db
        .prepare(
          `UPDATE subscriptions
           SET root_session_id = ?, delivery_mode = ?, min_priority = ?,
               coalesce = ?, once = ?, handler_command = ?, max_batch = ?,
               enabled = 1, updated_at = ?
           WHERE id = ?`,
        )
        .run(
          rootSessionId,
          deliveryMode,
          minPriority,
          coalesce,
          once,
          nextHandler,
          maxBatch,
          now,
          id,
        );
    } else {
      this.db
        .prepare(
          `INSERT INTO subscriptions (
             id, session_id, root_session_id, topic_pattern, source_filter,
             scope_filter, delivery_mode, min_priority, coalesce, once,
             handler_command, max_batch, enabled, created_at, updated_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)`,
        )
        .run(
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
          now,
        );
    }

    return this.getSubscription(id)!;
  }

  getSubscription(id: string): SubscriptionRecord | null {
    const row = this.db
      .prepare(`SELECT * FROM subscriptions WHERE id = ?`)
      .get(id) as Record<string, unknown> | undefined;
    return row ? this.mapSubscription(row) : null;
  }

  setSubscriptionEnabled(id: string, enabled: boolean): SubscriptionRecord | null {
    this.db
      .prepare(`UPDATE subscriptions SET enabled = ?, updated_at = ? WHERE id = ?`)
      .run(enabled ? 1 : 0, Date.now(), id);
    return this.getSubscription(id);
  }

  setSubscriptionHandler(
    id: string,
    handlerCommand: string | null,
  ): SubscriptionRecord | null {
    this.db
      .prepare(`UPDATE subscriptions SET handler_command = ?, updated_at = ? WHERE id = ?`)
      .run(handlerCommand?.trim() || null, Date.now(), id);
    return this.getSubscription(id);
  }

  unsubscribe(id: string, sessionId?: string): boolean {
    if (sessionId) {
      const sub = this.getSubscription(id);
      if (!sub) return false;
      // Allow owner session or its root session to remove the subscription.
      if (sub.sessionId !== sessionId && sub.rootSessionId !== sessionId) {
        return false;
      }
    }
    const res = this.db.prepare(`DELETE FROM subscriptions WHERE id = ?`).run(id);
    return Number(res.changes) > 0;
  }

  listSubscriptions(filter?: {
    sessionId?: string;
    rootSessionId?: string;
    includeDisabled?: boolean;
  }): SubscriptionRecord[] {
    const clauses: string[] = [];
    const params: Array<string | number> = [];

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
    const rows = this.db
      .prepare(`SELECT * FROM subscriptions ${where} ORDER BY updated_at DESC`)
      .all(...params) as Array<Record<string, unknown>>;
    return rows.map((row) => this.mapSubscription(row));
  }

  private mapSubscription(row: Record<string, unknown>): SubscriptionRecord {
    return {
      id: String(row.id),
      sessionId: String(row.session_id),
      rootSessionId: String(row.root_session_id),
      topicPattern: String(row.topic_pattern),
      sourceFilter: row.source_filter ? String(row.source_filter) : null,
      scopeFilter: row.scope_filter === "root_only" ? "root_only" : "all",
      deliveryMode:
        row.delivery_mode === "hook" || row.delivery_mode === "wake" ? row.delivery_mode : "both",
      minPriority: row.min_priority === "urgent" ? "urgent" : "normal",
      coalesce: Number(row.coalesce ?? 0) === 1,
      once: Number(row.once ?? 0) === 1,
      handlerCommand: row.handler_command ? String(row.handler_command) : null,
      maxBatch: Number(row.max_batch ?? 8),
      enabled: Number(row.enabled) === 1,
      createdAt: Number(row.created_at),
      updatedAt: Number(row.updated_at),
    };
  }

  private subscriptionMatchesEvent(sub: SubscriptionRecord, event: EventRecord): boolean {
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
    // Global event: respect subscriber's own root_only isolation if requested.
    if (sub.scopeFilter === "root_only") {
      const eventRoot = event.rootSessionId || event.sourceSessionId;
      if (!eventRoot) return false;
      return sub.rootSessionId === eventRoot;
    }
    return true;
  }

  publishEvent(input: PublishInput): PublishResult {
    const now = Date.now();
    const topic = input.topic.trim();
    const source = input.source?.trim() || "agent";
    const priority: EventPriority = input.priority === "urgent" ? "urgent" : "normal";
    const scope: EventScope =
      input.scope === "session" || input.scope === "root" ? input.scope : "global";
    const targetSessionId = input.targetSessionId?.trim() || null;
    const rootSessionId = input.rootSessionId?.trim() || null;
    const sourceSessionId = input.sourceSessionId?.trim() || null;
    const dedupeKey = input.dedupeKey?.trim() || null;
    const payloadJson = clampPayloadJson(input.payload);

    return this.runInTx(() => {
      if (dedupeKey) {
        const recent = this.db
          .prepare(
            `SELECT * FROM events WHERE dedupe_key = ? AND created_at > ? ORDER BY id DESC LIMIT 1`,
          )
          .get(dedupeKey, now - 5_000) as Record<string, unknown> | undefined;
        if (recent) {
          return {
            event: this.mapEvent(recent),
            matchedSubscriptionIds: [],
            matchedSessionIds: [],
            deduped: true,
          };
        }
      }

      const info = this.db
        .prepare(
          `INSERT INTO events (
             topic, source, priority, scope, target_session_id,
             root_session_id, source_session_id, payload_json, dedupe_key, created_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          topic,
          source,
          priority,
          scope,
          targetSessionId,
          rootSessionId,
          sourceSessionId,
          payloadJson,
          dedupeKey,
          now,
        );

      const eventId = Number(info.lastInsertRowid);
      const event = this.getEvent(eventId)!;
      const activeSubs = this.listSubscriptions({ includeDisabled: false });
      const matchedSubscriptionIds: string[] = [];
      const matchedSessions = new Set<string>();

      const insertDelivery = this.db.prepare(
        `INSERT OR IGNORE INTO deliveries (event_id, subscription_id, session_id, status)
         VALUES (?, ?, ?, 'pending')`,
      );

      const disableOnceSub = this.db.prepare(
        `UPDATE subscriptions SET enabled = 0, updated_at = ? WHERE id = ?`,
      );

      for (const sub of activeSubs) {
        if (!this.subscriptionMatchesEvent(sub, event)) continue;
        insertDelivery.run(eventId, sub.id, sub.sessionId);
        matchedSubscriptionIds.push(sub.id);
        matchedSessions.add(sub.sessionId);
        if (sub.once) {
          // Disable atomically on first match so no second delivery can ever queue.
          disableOnceSub.run(now, sub.id);
        }
      }

      // Bounded history cleanup so SQLite stays compact over long runs.
      this.db
        .prepare(
          `DELETE FROM events WHERE id NOT IN (SELECT id FROM events ORDER BY id DESC LIMIT ?)`,
        )
        .run(MAX_STORED_EVENTS);

      return {
        event,
        matchedSubscriptionIds,
        matchedSessionIds: [...matchedSessions],
        deduped: false,
      };
    });
  }

  getEvent(id: number): EventRecord | null {
    const row = this.db.prepare(`SELECT * FROM events WHERE id = ?`).get(id) as
      | Record<string, unknown>
      | undefined;
    return row ? this.mapEvent(row) : null;
  }

  listRecentEvents(limit = 60): EventRecord[] {
    const rows = this.db
      .prepare(`SELECT * FROM events ORDER BY id DESC LIMIT ?`)
      .all(limit) as Array<Record<string, unknown>>;
    return rows.map((row) => this.mapEvent(row));
  }

  private mapEvent(row: Record<string, unknown>): EventRecord {
    return {
      id: Number(row.id),
      topic: String(row.topic),
      source: String(row.source),
      priority: row.priority === "urgent" ? "urgent" : "normal",
      scope:
        row.scope === "session" || row.scope === "root" ? row.scope : "global",
      targetSessionId: row.target_session_id ? String(row.target_session_id) : null,
      rootSessionId: row.root_session_id ? String(row.root_session_id) : null,
      sourceSessionId: row.source_session_id ? String(row.source_session_id) : null,
      payload: safeJsonParse(String(row.payload_json ?? "{}")),
      dedupeKey: row.dedupe_key ? String(row.dedupe_key) : null,
      createdAt: Number(row.created_at),
    };
  }

  /**
   * Atomically claim pending deliveries for a session so neither hooks nor UI
   * auto-wake can ever double-deliver the same event.
   */
  claimPendingDeliveries(options: {
    sessionId: string;
    deliveryModes: DeliveryMode[];
    channel: string;
    limit?: number;
    urgentOnly?: boolean;
    peekOnly?: boolean;
    topicPattern?: string;
  }): DeliveryView[] {
    const {
      sessionId,
      deliveryModes,
      channel,
      limit = 10,
      urgentOnly = false,
      peekOnly = false,
      topicPattern,
    } = options;

    if (deliveryModes.length === 0) return [];
    const modePlaceholders = deliveryModes.map(() => "?").join(", ");

    return this.runInTx(() => {
      const scanLimit = Math.max(limit * 20, 200);
      const candidateRows = this.db
        .prepare(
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
           LIMIT ?`,
        )
        .all(sessionId, ...deliveryModes, scanLimit) as Array<Record<string, unknown>>;

      const filtered = topicPattern
        ? candidateRows.filter((row) => matchPattern(topicPattern, String(row.topic)))
        : candidateRows;

      if (filtered.length === 0) return [];

      // Collapse bursts sharing (subscription_id, topic, source) when coalesce=1,
      // keeping the newest payload while draining every folded row so nothing replays.
      interface GroupedEntry {
        latest: Record<string, unknown>;
        deliveryIds: number[];
        hasUrgent: boolean;
      }
      const groups: GroupedEntry[] = [];
      const coalesceIndex = new Map<string, GroupedEntry>();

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
          const created: GroupedEntry = { latest: row, deliveryIds: [deliveryId], hasUrgent: isUrgent };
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
           WHERE id = ? AND status = 'pending'`,
        );
        for (const group of selected) {
          for (const deliveryId of group.deliveryIds) {
            update.run(channel, now, deliveryId);
          }
        }
      }

      return selected.map((group) => {
        const row = group.latest;
        const view: DeliveryView = {
          deliveryId: Number(row.delivery_id),
          eventId: Number(row.event_id),
          subscriptionId: String(row.subscription_id),
          sessionId: String(row.session_id),
          status: (peekOnly ? "pending" : "delivered") as DeliveryStatus,
          channel: peekOnly ? null : channel,
          claimedAt: peekOnly ? null : now,
          ackedAt: row.acked_at ? Number(row.acked_at) : null,
          topic: String(row.topic),
          source: String(row.source),
          priority: group.hasUrgent ? "urgent" : "normal",
          scope: row.scope === "session" || row.scope === "root" ? row.scope : "global",
          payload: safeJsonParse(String(row.payload_json ?? "{}")),
          createdAt: Number(row.created_at),
        };
        if (group.deliveryIds.length > 1) {
          view.coalescedCount = group.deliveryIds.length;
        }
        return view;
      });
    });
  }

  listDeliveries(filter?: {
    sessionId?: string;
    status?: DeliveryStatus;
    limit?: number;
  }): DeliveryView[] {
    const clauses: string[] = [];
    const params: Array<string | number> = [];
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
    const rows = this.db
      .prepare(
        `SELECT
           d.id AS delivery_id, d.event_id, d.subscription_id, d.session_id,
           d.status, d.channel, d.claimed_at, d.acked_at,
           e.topic, e.source, e.priority, e.scope, e.payload_json, e.created_at
         FROM deliveries d
         JOIN events e ON e.id = d.event_id
         ${where}
         ORDER BY d.id DESC
         LIMIT ?`,
      )
      .all(...params, limit) as Array<Record<string, unknown>>;

    return rows.map((row) => ({
      deliveryId: Number(row.delivery_id),
      eventId: Number(row.event_id),
      subscriptionId: String(row.subscription_id),
      sessionId: String(row.session_id),
      status:
        row.status === "delivered" || row.status === "acked" ? row.status : "pending",
      channel: row.channel ? String(row.channel) : null,
      claimedAt: row.claimed_at ? Number(row.claimed_at) : null,
      ackedAt: row.acked_at ? Number(row.acked_at) : null,
      topic: String(row.topic),
      source: String(row.source),
      priority: row.priority === "urgent" ? "urgent" : "normal",
      scope: row.scope === "session" || row.scope === "root" ? row.scope : "global",
      payload: safeJsonParse(String(row.payload_json ?? "{}")),
      createdAt: Number(row.created_at),
    }));
  }

  ackDeliveries(deliveryIds?: number[], sessionId?: string): number {
    const now = Date.now();
    if (deliveryIds && deliveryIds.length > 0) {
      const placeholders = deliveryIds.map(() => "?").join(", ");
      const res = this.db
        .prepare(
          `UPDATE deliveries SET status = 'acked', acked_at = ? WHERE id IN (${placeholders})`,
        )
        .run(now, ...deliveryIds);
      return Number(res.changes);
    }
    if (sessionId) {
      const res = this.db
        .prepare(
          `UPDATE deliveries SET status = 'acked', acked_at = ?
           WHERE session_id = ? AND status != 'acked'`,
        )
        .run(now, sessionId);
      return Number(res.changes);
    }
    const res = this.db
      .prepare(`UPDATE deliveries SET status = 'acked', acked_at = ? WHERE status != 'acked'`)
      .run(now);
    return Number(res.changes);
  }

  setUpstreamPref(
    name: string,
    patch: {
      autoConnect?: boolean;
      watchResources?: boolean;
      status?: UpstreamConnectionStatus;
      lastError?: string | null;
    },
  ): void {
    const now = Date.now();
    const existing = this.getUpstreamPref(name);
    const autoConnect =
      patch.autoConnect === undefined ? (existing?.autoConnect ? 1 : 0) : patch.autoConnect ? 1 : 0;
    const watchResources =
      patch.watchResources === undefined
        ? existing?.watchResources ?? true
          ? 1
          : 0
        : patch.watchResources
          ? 1
          : 0;
    const status = patch.status ?? existing?.status ?? "disconnected";
    const lastError = patch.lastError === undefined ? existing?.lastError ?? null : patch.lastError;

    this.db
      .prepare(
        `INSERT INTO upstream_prefs (name, auto_connect, watch_resources, last_status, last_error, updated_at)
         VALUES (?, ?, ?, ?, ?, ?)
         ON CONFLICT(name) DO UPDATE SET
           auto_connect = excluded.auto_connect,
           watch_resources = excluded.watch_resources,
           last_status = excluded.last_status,
           last_error = excluded.last_error,
           updated_at = excluded.updated_at`,
      )
      .run(name, autoConnect, watchResources, status, lastError, now);
  }

  getUpstreamPref(name: string): {
    name: string;
    autoConnect: boolean;
    watchResources: boolean;
    status: UpstreamConnectionStatus;
    lastError: string | null;
  } | null {
    const row = this.db
      .prepare(`SELECT * FROM upstream_prefs WHERE name = ?`)
      .get(name) as Record<string, unknown> | undefined;
    if (!row) return null;
    return {
      name: String(row.name),
      autoConnect: Number(row.auto_connect) === 1,
      watchResources: Number(row.watch_resources) === 1,
      status: String(row.last_status) as UpstreamConnectionStatus,
      lastError: row.last_error ? String(row.last_error) : null,
    };
  }

  listUpstreamPrefs(): Map<
    string,
    {
      autoConnect: boolean;
      watchResources: boolean;
      status: UpstreamConnectionStatus;
      lastError: string | null;
    }
  > {
    const rows = this.db
      .prepare(`SELECT * FROM upstream_prefs`)
      .all() as Array<Record<string, unknown>>;
    const out = new Map<
      string,
      {
        autoConnect: boolean;
        watchResources: boolean;
        status: UpstreamConnectionStatus;
        lastError: string | null;
      }
    >();
    for (const row of rows) {
      out.set(String(row.name), {
        autoConnect: Number(row.auto_connect) === 1,
        watchResources: Number(row.watch_resources) === 1,
        status: String(row.last_status) as UpstreamConnectionStatus,
        lastError: row.last_error ? String(row.last_error) : null,
      });
    }
    return out;
  }

  upsertWatchedResource(input: {
    upstream: string;
    uri: string;
    mode?: "auto" | "subscribe" | "poll";
    intervalSec?: number;
    includeContent?: boolean;
    enabled?: boolean;
  }): WatchedResourceRecord {
    const existing = this.getWatchedResource(input.upstream, input.uri);
    const id = existing?.id ?? `watch_${randomUUID().slice(0, 8)}`;
    const mode = input.mode ?? "auto";
    const intervalSec = Math.max(3, Math.min(3600, input.intervalSec ?? 15));
    const includeContent =
      input.includeContent === undefined
        ? existing?.includeContent
          ? 1
          : 0
        : input.includeContent
          ? 1
          : 0;
    const enabled = input.enabled ?? true ? 1 : 0;

    this.db
      .prepare(
        `INSERT INTO watched_resources (id, upstream, uri, mode, interval_sec, include_content, enabled)
         VALUES (?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(upstream, uri) DO UPDATE SET
           mode = excluded.mode,
           interval_sec = excluded.interval_sec,
           include_content = excluded.include_content,
           enabled = excluded.enabled`,
      )
      .run(id, input.upstream, input.uri, mode, intervalSec, includeContent, enabled);

    return this.getWatchedResource(input.upstream, input.uri)!;
  }

  getWatchedResource(upstream: string, uri: string): WatchedResourceRecord | null {
    const row = this.db
      .prepare(`SELECT * FROM watched_resources WHERE upstream = ? AND uri = ?`)
      .get(upstream, uri) as Record<string, unknown> | undefined;
    return row ? this.mapWatch(row) : null;
  }

  setWatchedResourceIncludeContent(id: string, includeContent: boolean): WatchedResourceRecord | null {
    this.db
      .prepare(`UPDATE watched_resources SET include_content = ? WHERE id = ?`)
      .run(includeContent ? 1 : 0, id);
    const row = this.db
      .prepare(`SELECT * FROM watched_resources WHERE id = ?`)
      .get(id) as Record<string, unknown> | undefined;
    return row ? this.mapWatch(row) : null;
  }

  updateWatchedResourceHash(id: string, hash: string): void {
    this.db
      .prepare(`UPDATE watched_resources SET last_hash = ?, last_checked_at = ? WHERE id = ?`)
      .run(hash, Date.now(), id);
  }

  removeWatchedResource(id: string): boolean {
    const res = this.db.prepare(`DELETE FROM watched_resources WHERE id = ?`).run(id);
    return Number(res.changes) > 0;
  }

  listWatchedResources(upstream?: string): WatchedResourceRecord[] {
    const rows = (
      upstream
        ? this.db
            .prepare(`SELECT * FROM watched_resources WHERE upstream = ? ORDER BY uri ASC`)
            .all(upstream)
        : this.db.prepare(`SELECT * FROM watched_resources ORDER BY upstream ASC, uri ASC`).all()
    ) as Array<Record<string, unknown>>;
    return rows.map((row) => this.mapWatch(row));
  }

  private mapWatch(row: Record<string, unknown>): WatchedResourceRecord {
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
      enabled: Number(row.enabled) === 1,
    };
  }
}
