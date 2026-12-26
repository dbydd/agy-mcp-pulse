import { createHash } from "node:crypto";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { SSEClientTransport } from "@modelcontextprotocol/sdk/client/sse.js";
import { getDefaultEnvironment, StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import {
  ElicitRequestSchema,
  LoggingMessageNotificationSchema,
  ProgressNotificationSchema,
  PromptListChangedNotificationSchema,
  ResourceListChangedNotificationSchema,
  ResourceUpdatedNotificationSchema,
  ToolListChangedNotificationSchema,
} from "@modelcontextprotocol/sdk/types.js";
import { discoverUpstreamConfigs, toPublicUpstreamInfo } from "./configDiscovery.ts";
import type { PulseStore } from "./store.ts";
import type {
  DiscoveredUpstreamRaw,
  PromptSummary,
  ResourceSummary,
  ResourceTemplateSummary,
  UpstreamConnectionStatus,
  UpstreamPublicInfo,
  UpstreamTransportKind,
} from "./types.ts";

interface ActiveConnection {
  name: string;
  client: Client;
  transportKind: UpstreamTransportKind;
  status: UpstreamConnectionStatus;
  lastError: string | null;
}

const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;

function errMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

function isAuthError(msg: string): boolean {
  const lower = msg.toLowerCase();
  return (
    lower.includes("401") ||
    lower.includes("unauthorized") ||
    lower.includes("forbidden") ||
    lower.includes("403") ||
    lower.includes("oauth")
  );
}

const MAX_PREVIEW_CHARS = 2000;
const MAX_JSON_VALUE_CHARS = 4000;
const RESOURCE_READ_TIMEOUT_MS = 5_000;

interface InspectedResource {
  hash: string;
  bytes: number;
  preview: string;
  value?: unknown;
  mimeType?: string;
  truncated: boolean;
  empty: boolean;
}

function inspectResourceResult(res: {
  contents: Array<{ uri: string; mimeType?: string; text?: string; blob?: string }>;
}): InspectedResource {
  const h = createHash("sha256");
  let totalBytes = 0;
  let firstText: string | undefined;
  let mimeType: string | undefined;

  for (const item of res.contents) {
    h.update(item.uri);
    mimeType ??= item.mimeType;
    if (typeof item.text === "string") {
      h.update("text:");
      h.update(item.text);
      totalBytes += Buffer.byteLength(item.text, "utf8");
      if (firstText === undefined) firstText = item.text;
    } else if (typeof item.blob === "string") {
      h.update("blob:");
      h.update(item.blob);
      totalBytes += Math.floor((item.blob.length * 3) / 4);
      if (firstText === undefined) firstText = `[binary blob ${totalBytes} bytes]`;
    }
  }

  const hash = h.digest("hex");
  const rawText = firstText ?? "";
  let value: unknown;
  let empty = res.contents.length === 0 || rawText.trim().length === 0;
  let truncated = rawText.length > MAX_PREVIEW_CHARS;
  const preview = truncated ? rawText.slice(0, MAX_PREVIEW_CHARS) : rawText;

  if (!empty && (rawText.trimStart().startsWith("{") || rawText.trimStart().startsWith("["))) {
    try {
      const parsed = JSON.parse(rawText) as unknown;
      if (Array.isArray(parsed) && parsed.length === 0) {
        empty = true;
      } else if (
        parsed &&
        typeof parsed === "object" &&
        !Array.isArray(parsed) &&
        Array.isArray((parsed as { items?: unknown }).items) &&
        (parsed as { items: unknown[] }).items.length === 0
      ) {
        empty = true;
      }
      const serialized = JSON.stringify(parsed);
      if (serialized.length <= MAX_JSON_VALUE_CHARS) {
        value = parsed;
        truncated = false;
      }
    } catch {
      // Plain text starting with `{` or `[`.
    }
  }

  return { hash, bytes: totalBytes, preview, value, mimeType, truncated, empty };
}

export class UpstreamManager {
  private readonly store: PulseStore;
  private workspacePath: string;
  private readonly connections = new Map<string, ActiveConnection>();
  private readonly connecting = new Map<string, Promise<UpstreamPublicInfo>>();
  private readonly resourceUpdateChains = new Map<string, Promise<void>>();
  private watchTimer: ReturnType<typeof setInterval> | null = null;
  private watchRunning = false;

  constructor(store: PulseStore, initialWorkspacePath: string) {
    this.store = store;
    this.workspacePath = initialWorkspacePath;
  }

  setWorkspacePath(nextPath: string | null | undefined): void {
    if (nextPath?.trim()) {
      this.workspacePath = nextPath.trim();
    }
  }

  getDiscovery(workspaceOverride?: string): {
    upstreams: DiscoveredUpstreamRaw[];
    configPaths: {
      globalMcpConfig: string;
      workspaceMcpConfig: string | null;
      pulseSourcesConfig: string;
    };
  } {
    if (workspaceOverride?.trim()) {
      this.workspacePath = workspaceOverride.trim();
    }
    return discoverUpstreamConfigs(this.workspacePath, this.store.dataDir);
  }

  listUpstreams(workspaceOverride?: string): UpstreamPublicInfo[] {
    const { upstreams } = this.getDiscovery(workspaceOverride);
    const prefs = this.store.listUpstreamPrefs();

    return upstreams.map((raw) => {
      const pref = prefs.get(raw.name);
      const active = this.connections.get(raw.name);
      const caps = active?.client.getServerCapabilities();
      const version = active?.client.getServerVersion();

      return toPublicUpstreamInfo(raw, {
        autoConnect: pref?.autoConnect ?? false,
        status: raw.disabled
          ? "disabled"
          : active?.status ?? (this.connecting.has(raw.name) ? "connecting" : pref?.status ?? "disconnected"),
        lastError: active?.lastError ?? pref?.lastError ?? null,
        capabilities: {
          tools: Boolean(caps?.tools),
          resources: Boolean(caps?.resources),
          resourceSubscribe: Boolean(caps?.resources?.subscribe),
          prompts: Boolean(caps?.prompts),
          logging: Boolean(caps?.logging),
        },
        serverInfo: version ? { name: version.name, version: version.version } : null,
      });
    });
  }

  async connectAutoEnabled(): Promise<void> {
    const prefs = this.store.listUpstreamPrefs();
    const { upstreams } = this.getDiscovery();
    const targets = upstreams.filter((u) => !u.disabled && prefs.get(u.name)?.autoConnect);
    await Promise.allSettled(targets.map((u) => this.connect(u.name)));
  }

  startWatcherLoop(): void {
    if (this.watchTimer) return;
    this.watchTimer = setInterval(() => {
      void this.tickWatchedResources();
    }, 3_000);
    this.watchTimer.unref?.();
  }

  async shutdown(): Promise<void> {
    if (this.watchTimer) {
      clearInterval(this.watchTimer);
      this.watchTimer = null;
    }
    const names = [...this.connections.keys()];
    await Promise.allSettled(names.map((n) => this.disconnect(n)));
  }

  async connect(name: string, options?: { autoConnect?: boolean }): Promise<UpstreamPublicInfo> {
    if (options?.autoConnect !== undefined) {
      this.store.setUpstreamPref(name, { autoConnect: options.autoConnect });
    }
    const existingPromise = this.connecting.get(name);
    if (existingPromise) return existingPromise;

    const task = this.connectInternal(name, options?.autoConnect).finally(() => {
      this.connecting.delete(name);
    });
    this.connecting.set(name, task);
    return task;
  }

  private createClient(name: string): Client {
    const client = new Client(
      { name: "mcp-pulse-bridge", version: "0.1.0" },
      {
        capabilities: {
          elicitation: { form: {}, url: {} },
        },
      },
    );

    client.setNotificationHandler(ResourceUpdatedNotificationSchema, (n) => {
      const uri = n.params.uri;
      const watch = this.store.getWatchedResource(name, uri);
      if (!watch?.includeContent) {
        // Default keeps notification payload cursor/URI-only for cross-client privacy compatibility
        // (e.g. codex-pulse / onlyne). Opt in via `includeContent: true` to embed the resource value.
        this.store.publishEvent({
          topic: `upstream.${name}.resource.updated`,
          source: `upstream:${name}`,
          priority: "normal",
          scope: "global",
          payload: { upstream: name, uri },
          dedupeKey: `res-upd:${name}:${uri}`,
        });
        return;
      }

      const key = `${name}\0${uri}`;
      const prev = this.resourceUpdateChains.get(key) ?? Promise.resolve();
      const next = prev
        .catch(() => undefined)
        .then(() => this.publishEnrichedResourceUpdate(name, client, uri));
      this.resourceUpdateChains.set(key, next);
      void next.finally(() => {
        if (this.resourceUpdateChains.get(key) === next) {
          this.resourceUpdateChains.delete(key);
        }
      });
    });

    client.setNotificationHandler(ResourceListChangedNotificationSchema, () => {
      this.store.publishEvent({
        topic: `upstream.${name}.resources.changed`,
        source: `upstream:${name}`,
        scope: "global",
        payload: { upstream: name },
      });
    });

    client.setNotificationHandler(ToolListChangedNotificationSchema, () => {
      this.store.publishEvent({
        topic: `upstream.${name}.tools.changed`,
        source: `upstream:${name}`,
        scope: "global",
        payload: { upstream: name },
      });
    });

    client.setNotificationHandler(PromptListChangedNotificationSchema, () => {
      this.store.publishEvent({
        topic: `upstream.${name}.prompts.changed`,
        source: `upstream:${name}`,
        scope: "global",
        payload: { upstream: name },
      });
    });

    client.setNotificationHandler(LoggingMessageNotificationSchema, (n) => {
      const level = n.params.level || "info";
      this.store.publishEvent({
        topic: `upstream.${name}.log.${level}`,
        source: `upstream:${name}`,
        priority: level === "error" || level === "critical" || level === "alert" || level === "emergency" ? "urgent" : "normal",
        scope: "global",
        payload: {
          upstream: name,
          level,
          logger: n.params.logger ?? null,
          data: n.params.data,
        },
      });
    });

    client.setNotificationHandler(ProgressNotificationSchema, (n) => {
      this.store.publishEvent({
        topic: `upstream.${name}.progress`,
        source: `upstream:${name}`,
        scope: "global",
        payload: {
          upstream: name,
          progressToken: n.params.progressToken,
          progress: n.params.progress,
          total: n.params.total ?? null,
          message: n.params.message ?? null,
        },
      });
    });

    client.setRequestHandler(ElicitRequestSchema, (req) => {
      this.store.publishEvent({
        topic: `upstream.${name}.elicitation.requested`,
        source: `upstream:${name}`,
        priority: "urgent",
        scope: "global",
        payload: {
          upstream: name,
          message: req.params.message,
          mode: "mode" in req.params ? req.params.mode : "form",
          url: "url" in req.params ? req.params.url : undefined,
          requestedSchema: "requestedSchema" in req.params ? req.params.requestedSchema : undefined,
        },
      });
      return { action: "decline" };
    });

    return client;
  }

  private async connectWithTransport(
    raw: DiscoveredUpstreamRaw,
    transportKind: UpstreamTransportKind,
  ): Promise<Client> {
    const client = this.createClient(raw.name);
    const timeoutMs =
      raw.timeoutSeconds && raw.timeoutSeconds > 0
        ? raw.timeoutSeconds * 1000
        : DEFAULT_REQUEST_TIMEOUT_MS;

    if (transportKind === "stdio") {
      if (!raw.command) throw new Error(`Upstream "${raw.name}" missing command`);
      const transport = new StdioClientTransport({
        command: raw.command,
        args: raw.args,
        env: raw.env ? { ...getDefaultEnvironment(), ...raw.env } : undefined,
        cwd: raw.cwd,
        stderr: "pipe",
      });
      transport.stderr?.on("data", (chunk: Buffer) => {
        const line = chunk.toString("utf8").trim();
        if (line) {
          process.stderr.write(`[upstream:${raw.name}] ${line}\n`);
        }
      });
      transport.onclose = () => {
        const active = this.connections.get(raw.name);
        if (active && active.client === client) {
          this.connections.delete(raw.name);
          this.store.setUpstreamPref(raw.name, { status: "disconnected" });
        }
      };
      await client.connect(transport, { timeout: timeoutMs });
      return client;
    }

    if (!raw.url) throw new Error(`Upstream "${raw.name}" missing url`);
    const urlObj = new URL(raw.url);
    const requestInit = raw.headers ? { headers: raw.headers } : undefined;

    if (transportKind === "sse") {
      const transport = new SSEClientTransport(urlObj, { requestInit });
      transport.onclose = () => {
        const active = this.connections.get(raw.name);
        if (active && active.client === client) {
          this.connections.delete(raw.name);
          this.store.setUpstreamPref(raw.name, { status: "disconnected" });
        }
      };
      await client.connect(transport, { timeout: timeoutMs });
      return client;
    }

    const transport = new StreamableHTTPClientTransport(urlObj, { requestInit });
    transport.onclose = () => {
      const active = this.connections.get(raw.name);
      if (active && active.client === client) {
        this.connections.delete(raw.name);
        this.store.setUpstreamPref(raw.name, { status: "disconnected" });
      }
    };
    await client.connect(transport, { timeout: timeoutMs });
    return client;
  }

  private async connectInternal(
    name: string,
    autoConnect?: boolean,
  ): Promise<UpstreamPublicInfo> {
    const { upstreams } = this.getDiscovery();
    const raw = upstreams.find((u) => u.name === name);
    if (!raw) {
      throw new Error(`Upstream "${name}" not found in mcp_config.json or sources.json`);
    }
    if (raw.disabled) {
      throw new Error(`Upstream "${name}" is disabled in ${raw.configPath}`);
    }

    await this.disconnect(name);

    try {
      let usedTransport: UpstreamTransportKind = raw.transport;
      let client: Client;
      try {
        client = await this.connectWithTransport(raw, raw.transport);
      } catch (primaryErr) {
        // Automatic fallback from streamable-http to legacy SSE when servers only speak /sse.
        const msg = errMessage(primaryErr);
        if (raw.transport === "streamable-http" && !isAuthError(msg)) {
          try {
            client = await this.connectWithTransport(raw, "sse");
            usedTransport = "sse";
          } catch {
            throw primaryErr;
          }
        } else {
          throw primaryErr;
        }
      }

      this.connections.set(name, {
        name,
        client,
        transportKind: usedTransport,
        status: "connected",
        lastError: null,
      });
      this.store.setUpstreamPref(name, {
        autoConnect,
        status: "connected",
        lastError: null,
      });

      // Re-arm any enabled watched resources for this upstream.
      const watches = this.store.listWatchedResources(name).filter((w) => w.enabled);
      for (const watch of watches) {
        if ((watch.mode === "auto" || watch.mode === "subscribe") && client.getServerCapabilities()?.resources?.subscribe) {
          await client.subscribeResource({ uri: watch.uri }).catch(() => undefined);
        }
      }

      this.store.publishEvent({
        topic: `upstream.${name}.connected`,
        source: `upstream:${name}`,
        scope: "global",
        payload: {
          upstream: name,
          transport: usedTransport,
          capabilities: client.getServerCapabilities() ?? {},
        },
      });
    } catch (err) {
      const msg = errMessage(err);
      const status: UpstreamConnectionStatus = isAuthError(msg) ? "auth_required" : "error";
      this.store.setUpstreamPref(name, {
        autoConnect,
        status,
        lastError: msg,
      });
      throw new Error(`Failed to connect upstream "${name}": ${msg}`);
    }

    return this.listUpstreams().find((u) => u.name === name)!;
  }

  async disconnect(name: string): Promise<void> {
    const active = this.connections.get(name);
    if (!active) {
      this.store.setUpstreamPref(name, { status: "disconnected" });
      return;
    }
    this.connections.delete(name);
    try {
      await active.client.close();
    } catch {
      // Ignore close error.
    }
    this.store.setUpstreamPref(name, { status: "disconnected", lastError: null });
  }

  private async ensureClient(name: string): Promise<Client> {
    const active = this.connections.get(name);
    if (active && active.status === "connected") {
      return active.client;
    }
    await this.connect(name);
    const next = this.connections.get(name);
    if (!next) throw new Error(`Upstream "${name}" could not connect`);
    return next.client;
  }

  async listPrompts(upstreamName?: string): Promise<PromptSummary[]> {
    const targets = upstreamName
      ? [upstreamName]
      : [...this.connections.values()].filter((c) => c.status === "connected").map((c) => c.name);
    const out: PromptSummary[] = [];
    for (const name of targets) {
      const client = await this.ensureClient(name);
      if (!client.getServerCapabilities()?.prompts) continue;
      const res = await client.listPrompts();
      for (const p of res.prompts ?? []) {
        out.push({
          upstream: name,
          name: p.name,
          title: p.title,
          description: p.description,
          arguments: p.arguments,
        });
      }
    }
    return out;
  }

  async getPrompt(
    upstreamName: string,
    promptName: string,
    args?: Record<string, string>,
  ) {
    const client = await this.ensureClient(upstreamName);
    return await client.getPrompt({ name: promptName, arguments: args });
  }

  async listResources(upstreamName?: string): Promise<{
    resources: ResourceSummary[];
    templates: ResourceTemplateSummary[];
  }> {
    const targets = upstreamName
      ? [upstreamName]
      : [...this.connections.values()].filter((c) => c.status === "connected").map((c) => c.name);
    const resources: ResourceSummary[] = [];
    const templates: ResourceTemplateSummary[] = [];

    for (const name of targets) {
      const client = await this.ensureClient(name);
      if (!client.getServerCapabilities()?.resources) continue;
      const res = await client.listResources();
      for (const r of res.resources ?? []) {
        resources.push({
          upstream: name,
          uri: r.uri,
          name: r.name,
          title: r.title,
          description: r.description,
          mimeType: r.mimeType,
        });
      }
      try {
        const tmpl = await client.listResourceTemplates();
        for (const t of tmpl.resourceTemplates ?? []) {
          templates.push({
            upstream: name,
            uriTemplate: t.uriTemplate,
            name: t.name,
            title: t.title,
            description: t.description,
            mimeType: t.mimeType,
          });
        }
      } catch {
        // Optional method; ignore if server omits resource templates.
      }
    }
    return { resources, templates };
  }

  async readResource(upstreamName: string, uri: string) {
    const client = await this.ensureClient(upstreamName);
    return await client.readResource({ uri });
  }

  async listTools(upstreamName: string) {
    const client = await this.ensureClient(upstreamName);
    return await client.listTools();
  }

  async callTool(upstreamName: string, toolName: string, args?: Record<string, unknown>) {
    const client = await this.ensureClient(upstreamName);
    return await client.callTool({ name: toolName, arguments: args ?? {} });
  }

  private async publishEnrichedResourceUpdate(
    name: string,
    client: Client,
    uri: string,
  ): Promise<void> {
    try {
      const res = await client.readResource({ uri }, { timeout: RESOURCE_READ_TIMEOUT_MS });
      const info = inspectResourceResult(res);
      const watch = this.store.getWatchedResource(name, uri);
      const unchanged = Boolean(watch && watch.lastHash !== null && watch.lastHash === info.hash);
      if (watch) {
        this.store.updateWatchedResourceHash(watch.id, info.hash);
      }
      if (unchanged || info.empty) {
        return;
      }
      const payload: Record<string, unknown> = {
        upstream: name,
        uri,
        mimeType: info.mimeType ?? null,
        bytes: info.bytes,
        hash: info.hash,
      };
      if (info.value !== undefined) {
        payload.value = info.value;
      } else {
        payload.preview = info.preview;
      }
      if (info.truncated) {
        payload.truncated = true;
      }
      this.store.publishEvent({
        topic: `upstream.${name}.resource.updated`,
        source: `upstream:${name}`,
        priority: "normal",
        scope: "global",
        payload,
        dedupeKey: `res-upd:${name}:${uri}:${info.hash}`,
      });
    } catch (err) {
      const msg = errMessage(err);
      process.stderr.write(`[mcp-pulse] resource read failed (${name} ${uri}): ${msg}\n`);
      this.store.publishEvent({
        topic: `upstream.${name}.resource.read_error`,
        source: `upstream:${name}`,
        priority: "normal",
        scope: "global",
        payload: { upstream: name, uri, readError: msg },
      });
    }
  }

  async watchResource(input: {
    upstream: string;
    uri: string;
    mode?: "auto" | "subscribe" | "poll";
    intervalSec?: number;
    includeContent?: boolean;
  }) {
    const client = await this.ensureClient(input.upstream);
    const watch = this.store.upsertWatchedResource({
      upstream: input.upstream,
      uri: input.uri,
      mode: input.mode ?? "auto",
      intervalSec: input.intervalSec ?? 15,
      includeContent: input.includeContent,
      enabled: true,
    });

    if (
      (watch.mode === "auto" || watch.mode === "subscribe") &&
      client.getServerCapabilities()?.resources?.subscribe
    ) {
      await client.subscribeResource({ uri: watch.uri }).catch(() => undefined);
    }

    // Seed baseline hash immediately so the first diff triggers cleanly on actual changes.
    try {
      const snapshot = await client.readResource({ uri: watch.uri });
      const hashed = inspectResourceResult(snapshot);
      this.store.updateWatchedResourceHash(watch.id, hashed.hash);
    } catch {
      // Ignore baseline read errors (e.g. write-only/lazy resources).
    }

    return this.store.listWatchedResources(input.upstream).find((w) => w.id === watch.id) ?? watch;
  }

  private async tickWatchedResources(): Promise<void> {
    if (this.watchRunning) return;
    this.watchRunning = true;
    try {
      const now = Date.now();
      const watches = this.store.listWatchedResources().filter((w) => w.enabled);
      for (const watch of watches) {
        const active = this.connections.get(watch.upstream);
        if (!active || active.status !== "connected") continue;

        const supportsSubscribe = Boolean(
          active.client.getServerCapabilities()?.resources?.subscribe,
        );
        // If mode is subscribe-only or auto with native subscribe, only poll when mode === "poll" or subscribe unsupported.
        const shouldPoll =
          watch.mode === "poll" || (watch.mode === "auto" && !supportsSubscribe);
        if (!shouldPoll) continue;

        const dueMs = watch.intervalSec * 1000;
        if (watch.lastCheckedAt && now - watch.lastCheckedAt < dueMs) continue;

        try {
          const res = await active.client.readResource({ uri: watch.uri });
          const info = inspectResourceResult(res);
          const changed = watch.lastHash !== null && watch.lastHash !== info.hash;
          this.store.updateWatchedResourceHash(watch.id, info.hash);

          if (changed && !info.empty) {
            const payload: Record<string, unknown> = {
              upstream: watch.upstream,
              uri: watch.uri,
              mimeType: info.mimeType ?? null,
              bytes: info.bytes,
              hash: info.hash,
            };
            if (info.value !== undefined) payload.value = info.value;
            else payload.preview = info.preview;
            if (info.truncated) payload.truncated = true;
            this.store.publishEvent({
              topic: `upstream.${watch.upstream}.resource.changed`,
              source: `upstream:${watch.upstream}`,
              scope: "global",
              payload,
              dedupeKey: `poll:${watch.upstream}:${watch.uri}:${info.hash}`,
            });
          }
        } catch {
          // Keep watcher resilient across transient upstream read errors.
        }
      }
    } finally {
      this.watchRunning = false;
    }
  }
}
