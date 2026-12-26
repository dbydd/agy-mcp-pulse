import { timingSafeEqual } from "node:crypto";
import { mkdirSync, rmSync, writeFileSync } from "node:fs";
import http, { type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import path from "node:path";
import { resolveRuntimePath } from "./paths.ts";
import type { PulseStore } from "./store.ts";
import type { EventPriority, EventScope, RuntimeInfo } from "./types.ts";
import type { UpstreamManager } from "./upstreamManager.ts";

const MAX_BODY_BYTES = 256 * 1024;

function writeJson(res: ServerResponse, status: number, body: unknown): void {
  const raw = JSON.stringify(body);
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Content-Length": Buffer.byteLength(raw, "utf8"),
  });
  res.end(raw);
}

async function readBody(req: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of req) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    total += buf.length;
    if (total > MAX_BODY_BYTES) {
      throw new Error(`Request body exceeded ${MAX_BODY_BYTES} bytes`);
    }
    chunks.push(buf);
  }
  return Buffer.concat(chunks).toString("utf8");
}

function authorized(req: IncomingMessage, token: string | null): boolean {
  if (!token) return true;
  const header = req.headers.authorization ?? "";
  const provided = header.startsWith("Bearer ") ? header.slice(7).trim() : "";
  if (!provided) return false;
  const a = Buffer.from(provided, "utf8");
  const b = Buffer.from(token, "utf8");
  return a.length === b.length && timingSafeEqual(a, b);
}

export class LocalEventIngress {
  private readonly store: PulseStore;
  private readonly upstreams: UpstreamManager | null;
  private readonly runtimePath: string;
  private readonly authToken: string | null;
  private server: http.Server | null = null;
  private url: string | null = null;

  constructor(store: PulseStore, upstreams?: UpstreamManager) {
    this.store = store;
    this.upstreams = upstreams ?? null;
    this.runtimePath = resolveRuntimePath(store.dataDir);
    this.authToken = process.env.MCP_PULSE_HTTP_TOKEN?.trim() || null;
  }

  getInfo(): RuntimeInfo {
    return {
      httpUrl: this.url,
      pid: this.server ? process.pid : null,
      startedAt: this.server ? Date.now() : null,
      dataDir: this.store.dataDir,
      tokenRequired: Boolean(this.authToken),
    };
  }

  async start(): Promise<string | null> {
    if (process.env.MCP_PULSE_DISABLE_HTTP === "1") {
      return null;
    }

    const requestedPort = Number.parseInt(process.env.MCP_PULSE_HTTP_PORT ?? "0", 10);
    const port = Number.isFinite(requestedPort) && requestedPort >= 0 ? requestedPort : 0;

    this.server = http.createServer((req, res) => {
      void this.handleRequest(req, res);
    });

    await new Promise<void>((resolve, reject) => {
      const srv = this.server!;
      srv.once("error", reject);
      srv.listen(port, "127.0.0.1", () => {
        srv.off("error", reject);
        resolve();
      });
    });

    const addr = this.server.address() as AddressInfo | null;
    if (addr) {
      this.url = `http://127.0.0.1:${addr.port}`;
      mkdirSync(path.dirname(this.runtimePath), { recursive: true });
      writeFileSync(
        this.runtimePath,
        `${JSON.stringify(
          {
            httpUrl: this.url,
            pid: process.pid,
            startedAt: Date.now(),
            dataDir: this.store.dataDir,
            tokenRequired: Boolean(this.authToken),
          },
          null,
          2,
        )}\n`,
        { mode: 0o600 },
      );
    }

    return this.url;
  }

  async stop(): Promise<void> {
    if (!this.server) return;
    const srv = this.server;
    this.server = null;
    this.url = null;
    await new Promise<void>((resolve) => {
      srv.close(() => resolve());
    });
    try {
      rmSync(this.runtimePath, { force: true });
    } catch {
      // Best-effort cleanup.
    }
  }

  private async handleRequest(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const reqUrl = req.url ?? "/";
    if (req.method === "GET" && reqUrl === "/health") {
      writeJson(res, 200, { ok: true, pid: process.pid, dataDir: this.store.dataDir });
      return;
    }

    if (req.method === "POST" && reqUrl === "/events") {
      if (!authorized(req, this.authToken)) {
        writeJson(res, 401, { error: "Unauthorized" });
        return;
      }

      try {
        const raw = await readBody(req);
        const parsed = (raw.trim() ? JSON.parse(raw) : {}) as Record<string, unknown>;
        const topic = typeof parsed.topic === "string" ? parsed.topic.trim() : "";
        if (!topic) {
          writeJson(res, 400, { error: "Missing required string field: topic" });
          return;
        }
        const priority: EventPriority = parsed.priority === "urgent" ? "urgent" : "normal";
        const scope: EventScope =
          parsed.scope === "session" || parsed.scope === "root" ? parsed.scope : "global";
        const payload =
          parsed.payload && typeof parsed.payload === "object" && !Array.isArray(parsed.payload)
            ? (parsed.payload as Record<string, unknown>)
            : parsed.data !== undefined
              ? { data: parsed.data }
              : {};

        const result = this.store.publishEvent({
          topic,
          source: typeof parsed.source === "string" ? parsed.source : "webhook",
          priority,
          scope,
          targetSessionId:
            typeof parsed.targetSessionId === "string" ? parsed.targetSessionId : null,
          rootSessionId:
            typeof parsed.rootSessionId === "string" ? parsed.rootSessionId : null,
          sourceSessionId:
            typeof parsed.sourceSessionId === "string" ? parsed.sourceSessionId : null,
          dedupeKey: typeof parsed.dedupeKey === "string" ? parsed.dedupeKey : null,
          payload,
        });

        writeJson(res, 202, {
          ok: true,
          eventId: result.event.id,
          deduped: result.deduped,
          matchedSessions: result.matchedSessionIds,
        });
      } catch (err) {
        writeJson(res, 400, {
          error: err instanceof Error ? err.message : String(err),
        });
      }
      return;
    }

    if (req.method === "POST" && reqUrl === "/resource/read") {
      if (!authorized(req, this.authToken)) {
        writeJson(res, 401, { error: "Unauthorized" });
        return;
      }
      if (!this.upstreams) {
        writeJson(res, 503, { error: "Upstream manager unavailable" });
        return;
      }
      try {
        const raw = await readBody(req);
        const parsed = (raw.trim() ? JSON.parse(raw) : {}) as Record<string, unknown>;
        const upstream = typeof parsed.upstream === "string" ? parsed.upstream.trim() : "";
        const uri = typeof parsed.uri === "string" ? parsed.uri.trim() : "";
        if (!upstream || !uri) {
          writeJson(res, 400, { error: "Missing required string fields: upstream, uri" });
          return;
        }
        const readRes = await this.upstreams.readResource(upstream, uri);
        writeJson(res, 200, { ok: true, contents: readRes.contents ?? [] });
      } catch (err) {
        writeJson(res, 502, {
          error: err instanceof Error ? err.message : String(err),
        });
      }
      return;
    }

    writeJson(res, 404, { error: "Not found" });
  }
}
