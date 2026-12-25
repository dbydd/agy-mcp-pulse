import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, test } from "node:test";
import { discoverUpstreamConfigs, toPublicUpstreamInfo } from "../src/configDiscovery.ts";
import { matchPattern } from "../src/glob.ts";
import { PulseStore } from "../src/store.ts";

let tempRoot = "";

before(() => {
  tempRoot = mkdtempSync(path.join(tmpdir(), "mcp-pulse-store-"));
});

after(() => {
  rmSync(tempRoot, { recursive: true, force: true });
});

test("matchPattern supports wildcards, multi-segment **, and comma patterns", () => {
  assert.equal(matchPattern("upstream.*.resource.*", "upstream.github.resource.updated"), true);
  assert.equal(matchPattern("upstream.*.resource.*", "upstream.github.tools.changed"), false);
  assert.equal(matchPattern("upstream.**", "upstream.github.resource.updated"), true);
  assert.equal(matchPattern("mcp.tool.*, webhook.**", "webhook.ci.done"), true);
  assert.equal(matchPattern("agent.ping", "agent.pong"), false);
});

test("store isolates subscriptions by session, root tree, and topicPattern claims", () => {
  const dataDir = path.join(tempRoot, "isolation");
  const store = new PulseStore(dataDir);
  try {
    store.subscribe({
      sessionId: "sub_a",
      rootSessionId: "root_1",
      topicPattern: "upstream.*.resource.*",
      deliveryMode: "both",
    });
    store.subscribe({
      sessionId: "sub_a",
      rootSessionId: "root_1",
      topicPattern: "mcp.tool.*",
      deliveryMode: "hook",
    });
    store.subscribe({
      sessionId: "sub_b",
      rootSessionId: "root_1",
      topicPattern: "upstream.*.resource.*",
      deliveryMode: "both",
    });
    store.subscribe({
      sessionId: "other_root",
      rootSessionId: "other_root",
      topicPattern: "**",
      scopeFilter: "root_only",
      deliveryMode: "both",
    });

    // Root-scoped event hits sub_a & sub_b, not other_root.
    const rootEvent = store.publishEvent({
      topic: "upstream.demo.resource.updated",
      source: "upstream:demo",
      scope: "root",
      rootSessionId: "root_1",
      payload: { uri: "file:///a.txt" },
    });
    assert.deepEqual(rootEvent.matchedSessionIds.sort(), ["sub_a", "sub_b"]);

    // Session-targeted event hits ONLY sub_b.
    store.publishEvent({
      topic: "upstream.demo.resource.updated",
      source: "upstream:demo",
      scope: "session",
      targetSessionId: "sub_b",
      rootSessionId: "root_1",
      payload: { uri: "file:///b.txt" },
    });

    // Unrelated mcp.tool event hits sub_a.
    store.publishEvent({
      topic: "mcp.tool.completed",
      source: "hook:gdrive",
      scope: "root",
      rootSessionId: "root_1",
      payload: { ok: true },
    });

    // Claim ONLY resource events for sub_a; mcp.tool.completed must remain pending!
    const claimedRes = store.claimPendingDeliveries({
      sessionId: "sub_a",
      deliveryModes: ["hook", "wake", "both"],
      channel: "mcp_wait",
      topicPattern: "upstream.*.resource.*",
    });
    assert.equal(claimedRes.length, 1);
    assert.equal(claimedRes[0]!.topic, "upstream.demo.resource.updated");

    // Second claim on same filter sees nothing (exactly-once).
    const secondClaim = store.claimPendingDeliveries({
      sessionId: "sub_a",
      deliveryModes: ["hook", "both"],
      channel: "hook_pre_invocation",
      topicPattern: "upstream.*.resource.*",
    });
    assert.equal(secondClaim.length, 0);

    // Unfiltered hook claim still receives the untouched mcp.tool.completed delivery.
    const remainingHook = store.claimPendingDeliveries({
      sessionId: "sub_a",
      deliveryModes: ["hook", "both"],
      channel: "hook_pre_invocation",
    });
    assert.equal(remainingHook.length, 1);
    assert.equal(remainingHook[0]!.topic, "mcp.tool.completed");

    // sub_b receives both root and session-targeted resource events.
    const subBClaim = store.claimPendingDeliveries({
      sessionId: "sub_b",
      deliveryModes: ["hook", "both"],
      channel: "hook_pre_invocation",
    });
    assert.equal(subBClaim.length, 2);
  } finally {
    store.close();
  }
});

test("configDiscovery reads global + workspace mcp_config.json, skips self, and redacts secrets", () => {
  const cfgRoot = path.join(tempRoot, "cfg");
  const wsDir = path.join(cfgRoot, "ws");
  const dataDir = path.join(cfgRoot, "pulse-data");
  mkdirSync(path.join(wsDir, ".agents"), { recursive: true });
  mkdirSync(dataDir, { recursive: true });

  const globalCfgPath = path.join(cfgRoot, "global_mcp_config.json");
  writeFileSync(
    globalCfgPath,
    JSON.stringify({
      mcpServers: {
        "mcp-pulse": { command: "node", args: ["/abs/mcp-pulse/dist/server.mjs"] },
        "github": {
          serverUrl: "https://api.githubcopilot.com/mcp/?token=secret",
          headers: { Authorization: "Bearer super-secret-token" },
        },
        "local-db": {
          command: "python3",
          args: ["db.py"],
          env: { DB_PASS: "top-secret" },
        },
      },
    }),
  );

  writeFileSync(
    path.join(wsDir, ".agents", "mcp_config.json"),
    JSON.stringify({
      mcpServers: {
        "local-db": {
          command: "python3",
          args: ["ws_db.py"],
          env: { WS_KEY: "ws-secret" },
        },
        "legacy-sse": {
          url: "http://127.0.0.1:9999/sse",
        },
      },
    }),
  );

  const prevGlobal = process.env.MCP_PULSE_GLOBAL_MCP_CONFIG;
  process.env.MCP_PULSE_GLOBAL_MCP_CONFIG = globalCfgPath;
  try {
    const discovered = discoverUpstreamConfigs(wsDir, dataDir);
    const names = discovered.upstreams.map((u) => u.name);
    assert.deepEqual(names, ["github", "legacy-sse", "local-db"]);

    const wsDb = discovered.upstreams.find((u) => u.name === "local-db")!;
    assert.equal(wsDb.origin, "workspace");
    assert.deepEqual(wsDb.args, ["ws_db.py"]);

    const sse = discovered.upstreams.find((u) => u.name === "legacy-sse")!;
    assert.equal(sse.transport, "sse");

    const pubGithub = toPublicUpstreamInfo(discovered.upstreams.find((u) => u.name === "github")!);
    assert.equal(pubGithub.targetPreview, "https://api.githubcopilot.com/mcp/");
    assert.deepEqual(pubGithub.headerKeys, ["Authorization"]);
    assert.equal(JSON.stringify(pubGithub).includes("super-secret-token"), false);

    const pubDb = toPublicUpstreamInfo(wsDb);
    assert.deepEqual(pubDb.envKeys, ["WS_KEY"]);
    assert.equal(JSON.stringify(pubDb).includes("ws-secret"), false);
  } finally {
    if (prevGlobal === undefined) delete process.env.MCP_PULSE_GLOBAL_MCP_CONFIG;
    else process.env.MCP_PULSE_GLOBAL_MCP_CONFIG = prevGlobal;
  }
});
