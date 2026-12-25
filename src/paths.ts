import { statSync } from "node:fs";
import os from "node:os";
import path from "node:path";

/**
 * Resolve the single shared state directory used identically by both the
 * MCP server (`server.mjs`) and native hook scripts (`hook.mjs`), across
 * Antigravity App, IDE, and CLI (`agy`).
 */
export function resolveDataDir(): string {
  const override = process.env.MCP_PULSE_DATA_DIR?.trim();
  if (override) return path.resolve(override);
  return path.join(os.homedir(), ".mcp-pulse");
}

export function resolveDbPath(dataDir = resolveDataDir()): string {
  return path.join(dataDir, "pulse.db");
}

export function resolveRuntimePath(dataDir = resolveDataDir()): string {
  return path.join(dataDir, "runtime.json");
}

export function resolvePulseSourcesPath(dataDir = resolveDataDir()): string {
  return path.join(dataDir, "sources.json");
}

export function resolveGlobalMcpConfigPath(): string {
  const override = process.env.MCP_PULSE_GLOBAL_MCP_CONFIG?.trim();
  if (override) return path.resolve(override);
  return path.join(os.homedir(), ".gemini", "config", "mcp_config.json");
}

export function resolveWorkspaceRoot(explicit?: string): string {
  const candidates = [
    explicit,
    process.env.ANTIGRAVITY_WORKSPACE_ROOT,
    process.env.WORKSPACE_ROOT,
    process.cwd(),
  ];
  for (const candidate of candidates) {
    const trimmed = candidate?.trim();
    if (!trimmed) continue;
    const normalized = path.resolve(trimmed.startsWith("file://") ? trimmed.slice(7) : trimmed);
    try {
      if (statSync(normalized).isDirectory()) return normalized;
    } catch {
      // Try next candidate.
    }
  }
  return process.cwd();
}

export function resolveWorkspaceMcpConfigPath(workspaceRoot: string | null | undefined): string | null {
  if (!workspaceRoot?.trim()) return null;
  const root = path.resolve(workspaceRoot);
  const candidates = [
    path.join(root, ".agents", "mcp_config.json"),
    path.join(root, ".agent", "mcp_config.json"),
  ];
  for (const file of candidates) {
    try {
      if (statSync(file).isFile()) return file;
    } catch {
      // Try fallback.
    }
  }
  return candidates[0] ?? null;
}
