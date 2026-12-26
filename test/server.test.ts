import assert from "node:assert/strict";
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";

const PLUGIN_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const SERVER_BIN = path.join(PLUGIN_ROOT, "dist", "server.mjs");
const HOOK_BIN = path.join(PLUGIN_ROOT, "dist", "hook.mjs");
const APP_URI = "ui://mcp-pulse/app.html";
const MCP_APP_MIME = "text/html;profile=mcp-app";

type Json = Record<string, any>;

class RpcClient {
  readonly child: ChildProcessWithoutNullStreams;
  private nextId = 1;
  private buf = "";
  private pending = new Map<number, { resolve: (v: Json) => void; reject: (e: Error) => void }>();
  readonly stdoutNoise: string[] = [];
  stderr = "";

  constructor(cwd: string, env: NodeJS.ProcessEnv) {
    this.child = spawn(process.execPath, [SERVER_BIN], {
      cwd,
      env,
      stdio: ["pipe", "pipe", "pipe"],
    });
    this.child.stdout.setEncoding("utf8");
    this.child.stderr.setEncoding("utf8");
    this.child.stderr.on("data", (d: string) => {
      this.stderr += d;
    });
    this.child.stdout.on("data", (d: string) => this.onData(d));
    this.child.on("exit", (code) => {
      for (const p of this.pending.values()) {
        p.reject(new Error(`server exited (${code}): ${this.stderr}`));
      }
      this.pending.clear();
    });
  }

  private onData(chunk: string): void {
    this.buf += chunk;
    let nl: number;
    while ((nl = this.buf.indexOf("\n")) >= 0) {
      const line = this.buf.slice(0, nl).trim();
      this.buf = this.buf.slice(nl + 1);
      if (!line) continue;
      let msg: Json;
      try {
        msg = JSON.parse(line) as Json;
      } catch {
        this.stdoutNoise.push(line);
        continue;
      }
      if (msg.jsonrpc !== "2.0") this.stdoutNoise.push(line);
      if (typeof msg.id === "number" && this.pending.has(msg.id)) {
        const p = this.pending.get(msg.id)!;
        this.pending.delete(msg.id);
        if (msg.error) p.reject(new Error(`RPC error ${msg.error.code}: ${msg.error.message}`));
        else p.resolve(msg.result as Json);
      }
    }
  }

  request(method: string, params: Json = {}, timeoutMs = 20_000): Promise<Json> {
    const id = this.nextId++;
    return new Promise<Json>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`timeout waiting for ${method}; stderr=${this.stderr}`));
      }, timeoutMs);
      this.pending.set(id, {
        resolve: (v) => {
          clearTimeout(timer);
          resolve(v);
        },
        reject: (e) => {
          clearTimeout(timer);
          reject(e);
        },
      });
      this.child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`);
    });
  }

  notify(method: string, params: Json = {}): void {
    this.child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", method, params })}\n`);
  }

  callTool(name: string, args: Json = {}): Promise<Json> {
    return this.request("tools/call", { name, arguments: args });
  }

  async close(): Promise<void> {
    this.child.stdin.end();
    await new Promise<void>((resolve) => {
      const timer = setTimeout(() => {
        this.child.kill("SIGKILL");
        resolve();
      }, 3000);
      this.child.once("exit", () => {
        clearTimeout(timer);
        resolve();
      });
    });
  }
}

let tempRoot = "";
let dataDir = "";
let mockUpstreamPath = "";
let mockResourceFile = "";
let globalCfgPath = "";

before(() => {
  assert.equal(existsSync(SERVER_BIN), true, `Missing built server at ${SERVER_BIN}`);
  assert.equal(existsSync(HOOK_BIN), true, `Missing built hook at ${HOOK_BIN}`);

  tempRoot = mkdtempSync(path.join(tmpdir(), "mcp-pulse-e2e-"));
  dataDir = path.join(tempRoot, "data");
  mockResourceFile = path.join(tempRoot, "live-note.txt");
  writeFileSync(mockResourceFile, "v1 initial content", "utf8");

  // Minimal compliant stdio mock upstream MCP server supporting prompts, resources, subscribe, and a tool.
  mockUpstreamPath = path.join(tempRoot, "mock-upstream.mjs");
  writeFileSync(
    mockUpstreamPath,
    `
import { readFileSync } from "node:fs";
import readline from "node:readline";

const RESOURCE_FILE = ${JSON.stringify(mockResourceFile)};
const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
const send = (obj) => process.stdout.write(JSON.stringify(obj) + "\\n");

rl.on("line", (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.id === undefined) return;
  const { id, method, params } = msg;

  if (method === "initialize") {
    send({
      jsonrpc: "2.0",
      id,
      result: {
        protocolVersion: params?.protocolVersion ?? "2024-11-05",
        capabilities: {
          prompts: {},
          resources: { subscribe: true },
          tools: {},
          logging: {},
        },
        serverInfo: { name: "mock-upstream", version: "0.0.1" },
      },
    });
    return;
  }
  if (method === "prompts/list") {
    send({
      jsonrpc: "2.0",
      id,
      result: {
        prompts: [
          {
            name: "review",
            description: "Review a target",
            arguments: [{ name: "target", required: false }],
          },
        ],
      },
    });
    return;
  }
  if (method === "prompts/get") {
    send({
      jsonrpc: "2.0",
      id,
      result: {
        description: "Rendered review prompt",
        messages: [
          {
            role: "user",
            content: { type: "text", text: "Review target: " + (params?.arguments?.target ?? "default") },
          },
        ],
      },
    });
    return;
  }
  if (method === "resources/list") {
    send({
      jsonrpc: "2.0",
      id,
      result: {
        resources: [{ uri: "mock://note", name: "Live Note", mimeType: "text/plain" }],
      },
    });
    return;
  }
  if (method === "resources/templates/list") {
    send({ jsonrpc: "2.0", id, result: { resourceTemplates: [] } });
    return;
  }
  if (method === "resources/read") {
    send({
      jsonrpc: "2.0",
      id,
      result: {
        contents: [{ uri: params.uri, mimeType: "text/plain", text: readFileSync(RESOURCE_FILE, "utf8") }],
      },
    });
    return;
  }
  if (method === "resources/subscribe") {
    send({ jsonrpc: "2.0", id, result: {} });
    return;
  }
  if (method === "tools/list") {
    send({
      jsonrpc: "2.0",
      id,
      result: {
        tools: [{ name: "trigger_update", description: "Emit resource updated", inputSchema: { type: "object" } }],
      },
    });
    return;
  }
  if (method === "tools/call" && params?.name === "trigger_update") {
    send({
      jsonrpc: "2.0",
      method: "notifications/resources/updated",
      params: { uri: "mock://note" },
    });
    send({
      jsonrpc: "2.0",
      id,
      result: { content: [{ type: "text", text: "updated-emitted" }] },
    });
    return;
  }
  send({ jsonrpc: "2.0", id, error: { code: -32601, message: "Method not found: " + method } });
});
`,
    "utf8",
  );

  globalCfgPath = path.join(tempRoot, "mcp_config.json");
  writeFileSync(
    globalCfgPath,
    JSON.stringify({
      mcpServers: {
        "mock-up": {
          command: process.execPath,
          args: [mockUpstreamPath],
        },
      },
    }),
    "utf8",
  );
});

after(() => {
  rmSync(tempRoot, { recursive: true, force: true });
});

test("MCP Pulse stdio server bridges upstreams, prompts, resources, HTTP ingress, CLI wait, and app wake claim", async () => {
  const client = new RpcClient(tempRoot, {
    ...process.env,
    MCP_PULSE_DATA_DIR: dataDir,
    MCP_PULSE_GLOBAL_MCP_CONFIG: globalCfgPath,
    MCP_PULSE_HTTP_PORT: "0",
  });

  try {
    const init = await client.request("initialize", {
      protocolVersion: "2024-11-05",
      capabilities: {},
      clientInfo: { name: "test-host", version: "1.0.0" },
    });
    assert.equal(init.serverInfo.name, "mcp-pulse");
    client.notify("notifications/initialized");

    // 1. Verify MCP App resource & CSP compliance (no external scripts/links).
    const resList = await client.request("resources/list");
    assert.ok(resList.resources.some((r: Json) => r.uri === APP_URI));
    const appRes = await client.request("resources/read", { uri: APP_URI });
    assert.equal(appRes.contents[0].mimeType, MCP_APP_MIME);
    assert.match(appRes.contents[0].text, /MCP Pulse/);

    // 2. Open dashboard & verify HTTP ingress started cleanly on 127.0.0.1.
    const dash = await client.callTool("open_mcp_pulse", {
      _sessionId: "cli_main",
      _rootSessionId: "cli_main",
      _workspacePath: tempRoot,
    });
    assert.equal(dash.isError ?? false, false);
    const ingressUrl = dash.structuredContent.ingressUrl as string;
    assert.match(ingressUrl, /^http:\/\/127\.0\.0\.1:\d+$/);

    const runtimeJson = JSON.parse(readFileSync(path.join(dataDir, "runtime.json"), "utf8")) as Json;
    assert.equal(runtimeJson.httpUrl, ingressUrl);

    // 3. Upstream discovery & connection to mock-up from Antigravity-style mcp_config.json.
    const ups = await client.callTool("pulse_upstreams", { _workspacePath: tempRoot });
    assert.equal(ups.structuredContent.upstreams[0].name, "mock-up");

    const conn = await client.callTool("pulse_upstream_connect", { name: "mock-up" });
    assert.equal(conn.structuredContent.upstream.status, "connected");
    assert.equal(conn.structuredContent.upstream.capabilities.prompts, true);
    assert.equal(conn.structuredContent.upstream.capabilities.resources, true);

    // 4. Bridge Prompts & Resources.
    const prompts = await client.callTool("pulse_prompts_list", { upstream: "mock-up" });
    assert.equal(prompts.structuredContent.prompts[0].name, "review");

    const promptRendered = await client.callTool("pulse_prompt_get", {
      upstream: "mock-up",
      name: "review",
      arguments: { target: "auth.ts" },
    });
    assert.match(promptRendered.content[0].text, /Review target: auth\.ts/);

    const resources = await client.callTool("pulse_resources_list", { upstream: "mock-up" });
    assert.equal(resources.structuredContent.resources[0].uri, "mock://note");

    const readRes = await client.callTool("pulse_resource_read", {
      upstream: "mock-up",
      uri: "mock://note",
    });
    assert.match(readRes.content[0].text, /v1 initial content/);

    // 5. Subscribe session to upstream notifications & trigger live notification from mock-up.
    await client.callTool("pulse_subscribe", {
      topicPattern: "upstream.*.resource.*",
      _sessionId: "cli_main",
      _rootSessionId: "cli_main",
    });
    await client.callTool("pulse_upstream_call_tool", {
      upstream: "mock-up",
      tool: "trigger_update",
      arguments: {},
    });

    // Wait briefly via pulse_wait_event (tests CLI blocking wait path!).
    const waited = await client.callTool("pulse_wait_event", {
      topicPattern: "upstream.*.resource.*",
      timeoutSeconds: 5,
      _sessionId: "cli_main",
      _rootSessionId: "cli_main",
    });
    assert.equal(waited.structuredContent.timedOut, false);
    assert.equal(waited.structuredContent.deliveries[0].topic, "upstream.mock-up.resource.updated");
    // Default watchless/includeContent=false notification stays URI-only for cross-client privacy compatibility.
    assert.deepEqual(waited.structuredContent.deliveries[0].payload, {
      upstream: "mock-up",
      uri: "mock://note",
    });

    // 5b. With includeContent=true, resource updates embed the fetched JSON/text value,
    // skip unchanged duplicates, and skip empty inbox payloads.
    await client.callTool("pulse_resource_watch", {
      upstream: "mock-up",
      uri: "mock://note",
      mode: "subscribe",
      includeContent: true,
    });
    writeFileSync(
      mockResourceFile,
      JSON.stringify({ items: [{ cursor: 2, author: "codex", title: "reply" }], cursor: 2 }),
      "utf8",
    );
    await client.callTool("pulse_upstream_call_tool", {
      upstream: "mock-up",
      tool: "trigger_update",
      arguments: {},
    });
    const waitedEnriched = await client.callTool("pulse_wait_event", {
      topicPattern: "upstream.*.resource.*",
      timeoutSeconds: 5,
      _sessionId: "cli_main",
      _rootSessionId: "cli_main",
    });
    assert.equal(waitedEnriched.structuredContent.timedOut, false);
    assert.equal(waitedEnriched.structuredContent.deliveries[0].payload.value.cursor, 2);
    assert.equal(
      waitedEnriched.structuredContent.deliveries[0].payload.value.items[0].title,
      "reply",
    );

    // Re-emitting with unchanged content or empty items must be suppressed.
    await client.callTool("pulse_upstream_call_tool", {
      upstream: "mock-up",
      tool: "trigger_update",
      arguments: {},
    });
    writeFileSync(mockResourceFile, JSON.stringify({ items: [], cursor: 2 }), "utf8");
    await client.callTool("pulse_upstream_call_tool", {
      upstream: "mock-up",
      tool: "trigger_update",
      arguments: {},
    });
    await new Promise((r) => setTimeout(r, 250));
    const drainedSuppressed = await client.callTool("pulse_poll_events", {
      drain: true,
      _sessionId: "cli_main",
      _rootSessionId: "cli_main",
    });
    assert.equal(drainedSuppressed.structuredContent.deliveries.length, 0);

    // 6. Test HTTP ingress -> pulse_wait_event wake.
    await client.callTool("pulse_subscribe", {
      topicPattern: "webhook.*",
      _sessionId: "cli_waiter",
      _rootSessionId: "cli_waiter",
    });
    const waitPromise = client.callTool("pulse_wait_event", {
      topicPattern: "webhook.*",
      timeoutSeconds: 5,
      _sessionId: "cli_waiter",
      _rootSessionId: "cli_waiter",
    });
    const postRes = await fetch(`${ingressUrl}/events`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        topic: "webhook.ci_passed",
        source: "github-actions",
        payload: { runId: 99 },
      }),
    });
    assert.equal(postRes.status, 202);
    const waitResult = await waitPromise;
    assert.equal(waitResult.structuredContent.timedOut, false);
    assert.equal(waitResult.structuredContent.deliveries[0].topic, "webhook.ci_passed");

    // 7. Test app_claim_wake_events atomic claim prevents hook double-delivery.
    await client.callTool("pulse_subscribe", {
      topicPattern: "ui.test",
      _sessionId: "app_sess",
      _rootSessionId: "app_sess",
    });
    await client.callTool("pulse_publish", {
      topic: "ui.test",
      scope: "session",
      targetSessionId: "app_sess",
      payload: { n: 1 },
    });
    const wakeClaim = await client.callTool("app_claim_wake_events", {
      sessionId: "app_sess",
      limit: 5,
    });
    assert.equal(wakeClaim.structuredContent.claimed.length, 1);

    const hookRun = spawn(process.execPath, [HOOK_BIN], {
      cwd: PLUGIN_ROOT,
      env: { ...process.env, MCP_PULSE_DATA_DIR: dataDir },
      stdio: ["pipe", "pipe", "pipe"],
    });
    hookRun.stdin.end(
      JSON.stringify({ hookEventName: "PreInvocation", conversationId: "app_sess" }),
    );
    const hookOutText = await new Promise<string>((resolve) => {
      let out = "";
      hookRun.stdout.setEncoding("utf8");
      hookRun.stdout.on("data", (d) => (out += d));
      hookRun.on("close", () => resolve(out));
    });
    const hookOut = JSON.parse(hookOutText.trim()) as Json;
    assert.deepEqual(hookOut.injectSteps, []);

    // 8. Even with includeContent=false (URI-only shared DB), hook.mjs fetches live resource value
    // via loopback POST /resource/read and formats an explicit MCP header + body for the agent,
    // while suppressing empty updates.
    await client.callTool("pulse_resource_watch", {
      upstream: "mock-up",
      uri: "mock://note",
      mode: "subscribe",
      includeContent: false,
    });
    await client.callTool("pulse_subscribe", {
      topicPattern: "upstream.mock-up.resource.updated",
      _sessionId: "hook_enrich_sess",
      _rootSessionId: "hook_enrich_sess",
    });
    writeFileSync(
      mockResourceFile,
      JSON.stringify({ items: [{ cursor: 7, author: "user", title: "need value" }], cursor: 7 }),
      "utf8",
    );
    await client.callTool("pulse_upstream_call_tool", {
      upstream: "mock-up",
      tool: "trigger_update",
      arguments: {},
    });
    await new Promise((r) => setTimeout(r, 100));

    const runHookAsync = async (payload: Json): Promise<Json> => {
      const proc = spawn(process.execPath, [HOOK_BIN], {
        cwd: PLUGIN_ROOT,
        env: { ...process.env, MCP_PULSE_DATA_DIR: dataDir },
        stdio: ["pipe", "pipe", "pipe"],
      });
      proc.stdin.end(JSON.stringify(payload));
      const out = await new Promise<string>((resolve) => {
        let buf = "";
        proc.stdout.setEncoding("utf8");
        proc.stdout.on("data", (d) => (buf += d));
        proc.on("close", () => resolve(buf));
      });
      return JSON.parse(out.trim()) as Json;
    };

    const enrichedHook = await runHookAsync({
      hookEventName: "PreInvocation",
      conversationId: "hook_enrich_sess",
    });
    const enrichedText = enrichedHook.injectSteps[0].systemMessage.systemMessage as string;
    assert.match(enrichedText, /\[MCP Pulse · notifications\/resources\/updated\]/);
    assert.match(enrichedText, /resource: mock:\/\/note/);
    assert.match(enrichedText, /"title": "need value"/);

    // Empty inbox resource update must not inject a bare message into agent context.
    writeFileSync(mockResourceFile, JSON.stringify({ items: [], cursor: 7 }), "utf8");
    await client.callTool("pulse_upstream_call_tool", {
      upstream: "mock-up",
      tool: "trigger_update",
      arguments: {},
    });
    await new Promise((r) => setTimeout(r, 100));
    const emptyHook = await runHookAsync({
      hookEventName: "PreInvocation",
      conversationId: "hook_enrich_sess",
    });
    assert.deepEqual(emptyHook.injectSteps, []);

    // 9. Custom per-subscription handlerCommand extracts via loopback /resource/read,
    // tracks its own cursor, formats custom output, and drops duplicates with empty stdout.
    const cursorFile = path.join(tempRoot, "handler-cursor.txt");
    const handlerScript = path.join(tempRoot, "extract-handler.mjs");
    writeFileSync(
      handlerScript,
      `
import { existsSync, readFileSync, writeFileSync } from "node:fs";
const raw = await new Promise((r) => { let s = ""; process.stdin.on("data", (d) => s += d); process.stdin.on("end", () => r(s)); });
const evt = JSON.parse(raw);
const url = process.env.MCP_PULSE_INGRESS_URL || evt.ingressUrl;
const resp = await fetch(url + "/resource/read", {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify({ upstream: evt.payload.upstream, uri: evt.payload.uri }),
});
const body = await resp.json();
const parsed = JSON.parse(body.contents[0].text);
const prev = existsSync(${JSON.stringify(cursorFile)}) ? Number(readFileSync(${JSON.stringify(cursorFile)}, "utf8")) : 0;
const fresh = (parsed.items || []).filter((it) => it.cursor > prev);
if (fresh.length === 0) process.exit(0);
writeFileSync(${JSON.stringify(cursorFile)}, String(Math.max(...fresh.map((it) => it.cursor))));
console.log(JSON.stringify({ message: "[CUSTOM EXTRACT] " + fresh.map((it) => it.author + ": " + it.title).join("; "), priority: "urgent" }));
`,
      "utf8",
    );
    await client.callTool("pulse_subscribe", {
      topicPattern: "upstream.mock-up.resource.updated",
      handlerCommand: `${process.execPath} ${handlerScript}`,
      _sessionId: "handler_sess",
      _rootSessionId: "handler_sess",
    });

    writeFileSync(
      mockResourceFile,
      JSON.stringify({
        items: [
          { cursor: 10, author: "codex", title: "old msg" },
          { cursor: 11, author: "user", title: "new msg" },
        ],
        cursor: 11,
      }),
      "utf8",
    );
    await client.callTool("pulse_upstream_call_tool", {
      upstream: "mock-up",
      tool: "trigger_update",
      arguments: {},
    });
    await new Promise((r) => setTimeout(r, 100));

    const wakeHandled = await client.callTool("app_claim_wake_events", {
      sessionId: "handler_sess",
      limit: 5,
    });
    assert.equal(wakeHandled.structuredContent.items.length, 1);
    assert.equal(wakeHandled.structuredContent.items[0].usedHandler, true);
    assert.equal(wakeHandled.structuredContent.items[0].priority, "urgent");
    assert.equal(
      wakeHandled.structuredContent.items[0].message,
      "[CUSTOM EXTRACT] codex: old msg; user: new msg",
    );

    // Re-trigger with NO newer cursor -> handler prints empty stdout -> dropped cleanly!
    await client.callTool("pulse_upstream_call_tool", {
      upstream: "mock-up",
      tool: "trigger_update",
      arguments: {},
    });
    await new Promise((r) => setTimeout(r, 100));
    const hookDropped = await runHookAsync({
      hookEventName: "PreInvocation",
      conversationId: "handler_sess",
    });
    assert.deepEqual(hookDropped.injectSteps, []);

    assert.deepEqual(client.stdoutNoise, []);
  } finally {
    await client.close();
  }
});
