import { chmodSync, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { parseJsonc } from "./glob.ts";
import {
  resolveDataDir,
  resolveGlobalMcpConfigPath,
  resolvePulseSourcesPath,
  resolveWorkspaceMcpConfigPath,
} from "./paths.ts";
import type {
  DiscoveredUpstreamRaw,
  UpstreamPublicInfo,
  UpstreamTransportKind,
} from "./types.ts";

interface RawMcpServerEntry {
  command?: unknown;
  args?: unknown;
  env?: unknown;
  cwd?: unknown;
  serverUrl?: unknown;
  url?: unknown;
  httpUrl?: unknown;
  sseUrl?: unknown;
  transport?: unknown;
  headers?: unknown;
  oauth?: unknown;
  disabled?: unknown;
  timeoutSeconds?: unknown;
}

function expandHomePath(value: string): string {
  if (value === "~") return os.homedir();
  if (value.startsWith("~/")) return path.join(os.homedir(), value.slice(2));
  return value;
}

function isStringRecord(val: unknown): val is Record<string, string> {
  if (!val || typeof val !== "object" || Array.isArray(val)) return false;
  return true;
}

function toStringRecord(val: unknown): Record<string, string> | undefined {
  if (!isStringRecord(val)) return undefined;
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(val)) {
    if (typeof v === "string") {
      out[k] = v;
    } else if (v !== undefined && v !== null) {
      out[k] = String(v);
    }
  }
  return Object.keys(out).length > 0 ? out : undefined;
}

function isSelfServer(name: string, entry: RawMcpServerEntry): boolean {
  const normalized = name.trim().toLowerCase();
  if (normalized === "mcp-pulse" || normalized === "mcp-pulse_mcp-pulse") {
    return true;
  }
  const args = Array.isArray(entry.args) ? entry.args.map(String) : [];
  if (args.some((a) => a.includes("mcp-pulse") && a.includes("server.mjs"))) {
    return true;
  }
  return false;
}

function detectTransportAndUrl(entry: RawMcpServerEntry): {
  transport: UpstreamTransportKind | null;
  url?: string;
} {
  if (typeof entry.command === "string" && entry.command.trim()) {
    return { transport: "stdio" };
  }
  const explicitTransport =
    typeof entry.transport === "string" ? entry.transport.trim().toLowerCase() : "";

  const sseUrl = typeof entry.sseUrl === "string" ? entry.sseUrl.trim() : "";
  const serverUrl = typeof entry.serverUrl === "string" ? entry.serverUrl.trim() : "";
  const url = typeof entry.url === "string" ? entry.url.trim() : "";
  const httpUrl = typeof entry.httpUrl === "string" ? entry.httpUrl.trim() : "";

  if (sseUrl) {
    return { transport: "sse", url: sseUrl };
  }
  const resolvedUrl = serverUrl || url || httpUrl;
  if (!resolvedUrl) return { transport: null };

  if (explicitTransport === "sse") {
    return { transport: "sse", url: resolvedUrl };
  }
  if (explicitTransport === "streamable-http" || explicitTransport === "http") {
    return { transport: "streamable-http", url: resolvedUrl };
  }
  // Heuristic: `/sse` suffix usually signals legacy HTTP+SSE endpoints.
  try {
    const parsed = new URL(resolvedUrl);
    if (parsed.pathname.endsWith("/sse")) {
      return { transport: "sse", url: resolvedUrl };
    }
  } catch {
    // Keep default transport.
  }
  return { transport: "streamable-http", url: resolvedUrl };
}

function readMcpConfigFile(
  filePath: string | null,
  origin: "global" | "workspace" | "pulse",
): DiscoveredUpstreamRaw[] {
  if (!filePath || !existsSync(filePath)) return [];
  let parsed: unknown;
  try {
    parsed = parseJsonc(readFileSync(filePath, "utf8"));
  } catch (err) {
    process.stderr.write(
      `[mcp-pulse] skipped invalid MCP config ${filePath}: ${err instanceof Error ? err.message : String(err)}\n`,
    );
    return [];
  }
  if (!parsed || typeof parsed !== "object") return [];
  const root = parsed as Record<string, unknown>;
  const map =
    root.mcpServers && typeof root.mcpServers === "object" && !Array.isArray(root.mcpServers)
      ? (root.mcpServers as Record<string, RawMcpServerEntry>)
      : null;
  if (!map) return [];

  const results: DiscoveredUpstreamRaw[] = [];
  for (const [name, rawEntry] of Object.entries(map)) {
    if (!rawEntry || typeof rawEntry !== "object" || Array.isArray(rawEntry)) continue;
    if (isSelfServer(name, rawEntry)) continue;

    const detected = detectTransportAndUrl(rawEntry);
    if (!detected.transport) continue;

    const args = Array.isArray(rawEntry.args)
      ? rawEntry.args.filter((v): v is string => typeof v === "string")
      : undefined;

    results.push({
      name,
      origin,
      configPath: filePath,
      transport: detected.transport,
      disabled: rawEntry.disabled === true,
      command:
        typeof rawEntry.command === "string" ? expandHomePath(rawEntry.command.trim()) : undefined,
      args,
      env: toStringRecord(rawEntry.env),
      cwd: typeof rawEntry.cwd === "string" ? expandHomePath(rawEntry.cwd.trim()) : undefined,
      url: detected.url,
      headers: toStringRecord(rawEntry.headers),
      hasOauth: Boolean(rawEntry.oauth && typeof rawEntry.oauth === "object"),
      timeoutSeconds:
        typeof rawEntry.timeoutSeconds === "number" ? rawEntry.timeoutSeconds : undefined,
    });
  }
  return results;
}

export function discoverUpstreamConfigs(
  workspacePath: string | null | undefined,
  dataDir = resolveDataDir(),
): {
  upstreams: DiscoveredUpstreamRaw[];
  configPaths: {
    globalMcpConfig: string;
    workspaceMcpConfig: string | null;
    pulseSourcesConfig: string;
  };
} {
  const globalMcpConfig = resolveGlobalMcpConfigPath();
  const workspaceMcpConfig = resolveWorkspaceMcpConfigPath(workspacePath);
  const pulseSourcesConfig = resolvePulseSourcesPath(dataDir);

  const merged = new Map<string, DiscoveredUpstreamRaw>();
  for (const entry of readMcpConfigFile(globalMcpConfig, "global")) {
    merged.set(entry.name, entry);
  }
  for (const entry of readMcpConfigFile(workspaceMcpConfig, "workspace")) {
    merged.set(entry.name, entry);
  }
  for (const entry of readMcpConfigFile(pulseSourcesConfig, "pulse")) {
    merged.set(entry.name, entry);
  }

  return {
    upstreams: [...merged.values()].sort((a, b) => a.name.localeCompare(b.name)),
    configPaths: {
      globalMcpConfig,
      workspaceMcpConfig,
      pulseSourcesConfig,
    },
  };
}

export function redactTargetPreview(raw: DiscoveredUpstreamRaw): string {
  if (raw.transport === "stdio") {
    const cmd = raw.command ? path.basename(raw.command) : "stdio";
    const argPreview = (raw.args ?? []).slice(0, 3).join(" ");
    return argPreview ? `${cmd} ${argPreview}` : cmd;
  }
  if (!raw.url) return raw.transport;
  try {
    const parsed = new URL(raw.url);
    return `${parsed.origin}${parsed.pathname}`;
  } catch {
    return raw.url.split("?")[0] ?? raw.url;
  }
}

export function toPublicUpstreamInfo(
  raw: DiscoveredUpstreamRaw,
  runtime?: Partial<UpstreamPublicInfo>,
): UpstreamPublicInfo {
  return {
    name: raw.name,
    origin: raw.origin,
    configPath: raw.configPath,
    transport: raw.transport,
    disabled: raw.disabled,
    autoConnect: runtime?.autoConnect ?? false,
    status: raw.disabled ? "disabled" : runtime?.status ?? "disconnected",
    lastError: runtime?.lastError ?? null,
    targetPreview: redactTargetPreview(raw),
    headerKeys: Object.keys(raw.headers ?? {}),
    envKeys: Object.keys(raw.env ?? {}),
    hasOauth: raw.hasOauth,
    capabilities: runtime?.capabilities ?? {
      tools: false,
      resources: false,
      resourceSubscribe: false,
      prompts: false,
      logging: false,
    },
    serverInfo: runtime?.serverInfo ?? null,
  };
}

export function upsertPulseSource(
  name: string,
  entry: Record<string, unknown>,
  dataDir = resolveDataDir(),
): string {
  const filePath = resolvePulseSourcesPath(dataDir);
  mkdirSync(path.dirname(filePath), { recursive: true });
  let root: { mcpServers: Record<string, unknown> } = { mcpServers: {} };
  if (existsSync(filePath)) {
    try {
      const parsed = parseJsonc(readFileSync(filePath, "utf8")) as Record<string, unknown>;
      if (parsed && typeof parsed.mcpServers === "object" && parsed.mcpServers) {
        root = { mcpServers: { ...(parsed.mcpServers as Record<string, unknown>) } };
      }
    } catch {
      root = { mcpServers: {} };
    }
  }
  root.mcpServers[name.trim()] = entry;
  writeFileSync(filePath, `${JSON.stringify(root, null, 2)}\n`, { mode: 0o600 });
  try {
    chmodSync(filePath, 0o600);
  } catch {
    // Best-effort permissions tightening.
  }
  return filePath;
}

export function removePulseSource(name: string, dataDir = resolveDataDir()): boolean {
  const filePath = resolvePulseSourcesPath(dataDir);
  if (!existsSync(filePath)) return false;
  try {
    const parsed = parseJsonc(readFileSync(filePath, "utf8")) as Record<string, unknown>;
    const servers = parsed?.mcpServers as Record<string, unknown> | undefined;
    if (!servers || !(name in servers)) return false;
    delete servers[name];
    writeFileSync(filePath, `${JSON.stringify({ mcpServers: servers }, null, 2)}\n`, {
      mode: 0o600,
    });
    return true;
  } catch {
    return false;
  }
}
