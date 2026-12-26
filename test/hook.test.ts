import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";
import { PulseStore } from "../src/store.ts";

const PLUGIN_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const HOOK_BIN = path.join(PLUGIN_ROOT, "dist", "hook.mjs");

let dataDir = "";

function runHook(payload: Record<string, unknown>): Record<string, unknown> {
  assert.equal(existsSync(HOOK_BIN), true, `Missing built hook at ${HOOK_BIN} (run build first)`);
  const res = spawnSync(process.execPath, [HOOK_BIN], {
    input: JSON.stringify(payload),
    encoding: "utf8",
    cwd: PLUGIN_ROOT,
    env: { ...process.env, MCP_PULSE_DATA_DIR: dataDir },
  });
  assert.equal(res.status, 0, `hook exited ${res.status}: ${res.stderr}`);
  return JSON.parse(res.stdout.trim()) as Record<string, unknown>;
}

before(() => {
  dataDir = mkdtempSync(path.join(tmpdir(), "mcp-pulse-hook-"));
});

after(() => {
  rmSync(dataDir, { recursive: true, force: true });
});

test("PreToolUse binds conversationId for lazy and eager mcp-pulse calls", () => {
  const lazyOut = runHook({
    hookEventName: "PreToolUse",
    conversationId: "sub_child_1",
    rootConversationId: "root_main",
    workspacePaths: ["/tmp/proj"],
    toolCall: {
      id: "tc_1",
      name: "call_mcp_tool",
      args: {
        ServerName: "mcp-pulse_mcp-pulse",
        ToolName: "pulse_subscribe",
        Arguments: { topicPattern: "agent.*" },
      },
    },
  });
  assert.equal(lazyOut.decision, "allow");
  const lazyOverwrite = lazyOut.overwrite as { Arguments: Record<string, unknown> };
  assert.equal(lazyOverwrite.Arguments._sessionId, "sub_child_1");
  assert.equal(lazyOverwrite.Arguments._rootSessionId, "root_main");
  assert.equal(lazyOverwrite.Arguments._workspacePath, "/tmp/proj");
  assert.equal(lazyOverwrite.Arguments.topicPattern, "agent.*");

  const eagerOut = runHook({
    hookEventName: "PreToolUse",
    conversationId: "sub_child_2",
    rootConversationId: "root_main",
    cwd: "/tmp/proj2",
    toolCall: {
      id: "tc_2",
      name: "mcp_mcp-pulse_pulse_publish",
      args: { topic: "agent.ready" },
    },
  });
  assert.deepEqual(eagerOut.overwrite, {
    _sessionId: "sub_child_2",
    _rootSessionId: "root_main",
    _workspacePath: "/tmp/proj2",
  });
});

test("PostToolUse captures external MCP calls and skips self calls, then PreInvocation/PostInvocation inject once", () => {
  const store = new PulseStore(dataDir);
  try {
    store.subscribe({
      sessionId: "sess_listener",
      rootSessionId: "root_tree",
      topicPattern: "mcp.tool.*",
      deliveryMode: "both",
    });
  } finally {
    store.close();
  }

  // Self call must NOT emit an event.
  runHook({
    hookEventName: "PostToolUse",
    conversationId: "sess_worker",
    rootConversationId: "root_tree",
    toolCall: {
      id: "tc_self",
      name: "call_mcp_tool",
      args: { ServerName: "mcp-pulse_mcp-pulse", ToolName: "pulse_poll_events", Arguments: {} },
    },
    result: "ok",
  });

  // External MCP tool failure emits urgent mcp.tool.failed.
  runHook({
    hookEventName: "PostToolUse",
    conversationId: "sess_worker",
    rootConversationId: "root_tree",
    toolCall: {
      id: "tc_ext",
      name: "call_mcp_tool",
      args: { ServerName: "gdrive", ToolName: "read_file", Arguments: { id: "123" } },
    },
    error: "403 permission denied",
  });

  // PreInvocation injects for sess_listener and leaves other sessions empty.
  const otherPre = runHook({
    hookEventName: "PreInvocation",
    conversationId: "sess_unrelated",
    rootConversationId: "root_tree",
    invocationNum: 0,
  });
  assert.deepEqual(otherPre.injectSteps, []);

  const listenerPre = runHook({
    hookEventName: "PreInvocation",
    conversationId: "sess_listener",
    rootConversationId: "root_tree",
    invocationNum: 1,
  });
  const steps = listenerPre.injectSteps as Array<{ systemMessage: { systemMessage: string } }>;
  assert.equal(steps.length, 1);
  assert.match(steps[0]!.systemMessage.systemMessage, /\[MCP Pulse · tools\/call\]/);
  assert.match(steps[0]!.systemMessage.systemMessage, /priority: urgent/);

  // Second PreInvocation must not repeat the already-injected event.
  const listenerPre2 = runHook({
    hookEventName: "PreInvocation",
    conversationId: "sess_listener",
    rootConversationId: "root_tree",
    invocationNum: 2,
  });
  assert.deepEqual(listenerPre2.injectSteps, []);

  // Urgent event arriving mid-turn triggers force_continue on PostInvocation & Stop continuation guard.
  const store2 = new PulseStore(dataDir);
  try {
    store2.publishEvent({
      topic: "mcp.tool.failed",
      source: "hook:ci",
      priority: "urgent",
      scope: "session",
      targetSessionId: "sess_listener",
      payload: { step: "post" },
    });
  } finally {
    store2.close();
  }

  const postInv = runHook({
    hookEventName: "PostInvocation",
    conversationId: "sess_listener",
    rootConversationId: "root_tree",
    invocationNum: 3,
  });
  assert.equal(postInv.terminationBehavior, "force_continue");
  assert.equal((postInv.injectSteps as unknown[]).length, 1);
});

test("Stop hook continues once on urgent pending event when fullyIdle and not already continuing", () => {
  const store = new PulseStore(dataDir);
  try {
    store.subscribe({
      sessionId: "sess_stop",
      rootSessionId: "sess_stop",
      topicPattern: "alerts.*",
    });
    store.publishEvent({
      topic: "alerts.crash",
      priority: "urgent",
      scope: "session",
      targetSessionId: "sess_stop",
      payload: { code: 137 },
    });
  } finally {
    store.close();
  }

  const firstStop = runHook({
    hookEventName: "Stop",
    conversationId: "sess_stop",
    fullyIdle: true,
    continuationActive: false,
  });
  assert.equal(firstStop.decision, "continue");
  assert.match(String(firstStop.reason), /alerts\.crash/);

  // Even if another urgent event existed, continuationActive=true prevents infinite stop loops.
  const secondStop = runHook({
    hookEventName: "Stop",
    conversationId: "sess_stop",
    fullyIdle: true,
    continuationActive: true,
  });
  assert.equal(secondStop.decision, "allow");
});

test("Hook formats coalesced bursts as [xN] and honors minPriority in PostToolUse interest check", () => {
  const isoDir = mkdtempSync(path.join(tmpdir(), "mcp-pulse-hook-filter-"));
  try {
    const store = new PulseStore(isoDir);
    try {
      store.subscribe({
        sessionId: "sess_urgent_hook",
        rootSessionId: "sess_urgent_hook",
        topicPattern: "mcp.tool.*",
        minPriority: "urgent",
      });
      store.subscribe({
        sessionId: "sess_burst",
        rootSessionId: "sess_burst",
        topicPattern: "watch.tick",
        coalesce: true,
      });
      store.publishEvent({ topic: "watch.tick", source: "w1", scope: "session", targetSessionId: "sess_burst", payload: { seq: 1 } });
      store.publishEvent({ topic: "watch.tick", source: "w1", scope: "session", targetSessionId: "sess_burst", payload: { seq: 2 } });
      store.publishEvent({ topic: "watch.tick", source: "w1", scope: "session", targetSessionId: "sess_burst", payload: { seq: 3 } });
    } finally {
      store.close();
    }

    // Normal MCP completion should NOT be recorded when only urgent-only subscriber exists.
    const postRes = spawnSync(process.execPath, [HOOK_BIN], {
      input: JSON.stringify({
        hookEventName: "PostToolUse",
        conversationId: "sess_urgent_hook",
        rootConversationId: "sess_urgent_hook",
        toolCall: { id: "t1", name: "call_mcp_tool", args: { ServerName: "demo", ToolName: "ok_tool", Arguments: {} } },
        result: "fine",
      }),
      encoding: "utf8",
      cwd: PLUGIN_ROOT,
      env: { ...process.env, MCP_PULSE_DATA_DIR: isoDir },
    });
    assert.equal(postRes.status, 0);

    const storeCheck = new PulseStore(isoDir);
    try {
      const mcpEvents = storeCheck.listRecentEvents(20).filter((e) => e.topic.startsWith("mcp.tool."));
      assert.equal(mcpEvents.length, 0);
    } finally {
      storeCheck.close();
    }

    // PreInvocation for sess_burst emits [x3] with latest payload seq=3.
    const burstRes = spawnSync(process.execPath, [HOOK_BIN], {
      input: JSON.stringify({
        hookEventName: "PreInvocation",
        conversationId: "sess_burst",
        rootConversationId: "sess_burst",
      }),
      encoding: "utf8",
      cwd: PLUGIN_ROOT,
      env: { ...process.env, MCP_PULSE_DATA_DIR: isoDir },
    });
    assert.equal(burstRes.status, 0);
    const burstOut = JSON.parse(burstRes.stdout.trim()) as {
      injectSteps: Array<{ systemMessage: { systemMessage: string } }>;
    };
    assert.equal(burstOut.injectSteps.length, 1);
    assert.match(burstOut.injectSteps[0]!.systemMessage.systemMessage, /\[MCP Pulse · watch\.tick\]/);
    assert.match(burstOut.injectSteps[0]!.systemMessage.systemMessage, /coalesced: x3/);
    assert.match(burstOut.injectSteps[0]!.systemMessage.systemMessage, /"seq": 3/);
  } finally {
    rmSync(isoDir, { recursive: true, force: true });
  }
});
