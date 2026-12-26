import {
  App,
  applyDocumentTheme,
  applyHostFonts,
  applyHostStyleVariables,
  type McpUiHostContext,
  type StandardSchemaV1,
} from "@modelcontextprotocol/ext-apps";
import type {
  DeliveryView,
  PromptSummary,
  PulseUiState,
  ResourceSummary,
  ResourceTemplateSummary,
} from "../types.ts";

type TabId = "stream" | "subscriptions" | "upstreams" | "explorer";

function passthroughSchema<T>(): StandardSchemaV1<unknown, T> {
  return {
    "~standard": {
      version: 1,
      vendor: "mcp-pulse",
      validate(value: unknown) {
        return { value: value as T };
      },
    },
  };
}

const anySchema = passthroughSchema<Record<string, unknown>>();

function esc(value: unknown): string {
  return String(value ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function shortId(id: string | null | undefined): string {
  if (!id) return "none";
  return id.length > 14 ? `${id.slice(0, 8)}…${id.slice(-4)}` : id;
}

function formatTime(ms: number): string {
  try {
    return new Date(ms).toLocaleTimeString([], {
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hour12: false,
    });
  } catch {
    return String(ms);
  }
}

const app = new App({ name: "MCP Pulse", version: "0.1.0" }, {});
const root = document.getElementById("app") as HTMLElement;

let state: PulseUiState | null = null;
let activeTab: TabId = "stream";
let selectedSessionId: string | null = null;
let showAllSessions = false;
let pollSec: 0 | 2 | 5 = 2;
let pollTimer: ReturnType<typeof setInterval> | null = null;
let statusMessage = "";
let statusIsError = false;
let wakeInFlight = false;
const lastWakeContentByUri = new Map<string, string>();
const streamResourcePreviews = new Map<number, string>();

// Explorer tab state
let explorerUpstream = "";
let explorerPrompts: PromptSummary[] = [];
let explorerResources: ResourceSummary[] = [];
let explorerTemplates: ResourceTemplateSummary[] = [];
let explorerPreviewTitle = "";
let explorerPreviewText = "";
let explorerPreviewUri = "";

function setStatus(msg: string, isError = false): void {
  statusMessage = msg;
  statusIsError = isError;
}

function applyTheme(ctx: McpUiHostContext | undefined): void {
  if (!ctx) return;
  if (ctx.theme) applyDocumentTheme(ctx.theme);
  if (ctx.styles?.variables) applyHostStyleVariables(ctx.styles.variables);
  if (ctx.styles?.css?.fonts) applyHostFonts(ctx.styles.css.fonts);
}

function canSendMessage(): boolean {
  return Boolean(app.getHostCapabilities()?.message);
}

function canUpdateContext(): boolean {
  return Boolean(app.getHostCapabilities()?.updateModelContext);
}

async function callAppTool<T = Record<string, unknown>>(
  name: string,
  args: Record<string, unknown>,
): Promise<T> {
  const res = await app.callServerTool({ name, arguments: args });
  if (res.isError) {
    const first = res.content?.find((c) => c.type === "text");
    throw new Error(first && "text" in first ? first.text : `${name} failed`);
  }
  return (res.structuredContent ?? {}) as T;
}

async function refreshState(checkWake = true): Promise<void> {
  try {
    const next = await callAppTool<PulseUiState>("app_get_state", {
      sessionId: selectedSessionId ?? undefined,
      recentLimit: 80,
    });
    state = next;
    if (!selectedSessionId) {
      selectedSessionId =
        next.currentSessionId ?? next.sessions[0]?.sessionId ?? null;
    }
    if (!explorerUpstream) {
      const connected = next.upstreams.find((u) => u.status === "connected");
      explorerUpstream = connected?.name ?? next.upstreams[0]?.name ?? "";
    }
    if (checkWake) {
      await maybeAutoWake();
    }
  } catch (err) {
    setStatus(err instanceof Error ? err.message : String(err), true);
  }
  render();
}

function isBareResourceUpdate(d: DeliveryView): boolean {
  return (
    (d.topic.endsWith(".resource.updated") || d.topic.endsWith(".resource.changed")) &&
    typeof d.payload.upstream === "string" &&
    typeof d.payload.uri === "string" &&
    d.payload.value === undefined &&
    d.payload.preview === undefined
  );
}

function inspectReadContents(
  contents: Array<{ uri?: string; text?: string; mimeType?: string }> | undefined,
): { text: string; empty: boolean } {
  const raw = (contents ?? [])
    .map((c) => (typeof c.text === "string" ? c.text : `[binary ${c.mimeType ?? ""}]`))
    .join("\n\n")
    .trim();
  if (!raw) return { text: "", empty: true };
  if (raw.startsWith("{") || raw.startsWith("[")) {
    try {
      const parsed = JSON.parse(raw) as unknown;
      if (Array.isArray(parsed) && parsed.length === 0) return { text: raw, empty: true };
      if (
        parsed &&
        typeof parsed === "object" &&
        !Array.isArray(parsed) &&
        Array.isArray((parsed as { items?: unknown }).items) &&
        (parsed as { items: unknown[] }).items.length === 0
      ) {
        return { text: raw, empty: true };
      }
    } catch {
      // Plain text starting with `{` or `[`.
    }
  }
  return { text: raw, empty: false };
}

function formatDeliveryForWake(d: DeliveryView, fetchedText?: string): string {
  const countTag = d.coalescedCount && d.coalescedCount > 1 ? ` [x${d.coalescedCount}]` : "";
  if (fetchedText !== undefined) {
    const uri = String(d.payload.uri ?? "");
    const clipped = fetchedText.length > 2000 ? `${fetchedText.slice(0, 2000)}…(truncated)` : fetchedText;
    return `- #${d.eventId} [${d.priority}]${countTag} ${d.topic} (${uri}):\n${clipped}`;
  }
  if (d.payload.value !== undefined) {
    const uri = String(d.payload.uri ?? "");
    const rendered = JSON.stringify(d.payload.value, null, 2);
    const clipped = rendered.length > 2000 ? `${rendered.slice(0, 2000)}…(truncated)` : rendered;
    return `- #${d.eventId} [${d.priority}]${countTag} ${d.topic}${uri ? ` (${uri})` : ""}:\n${clipped}`;
  }
  if (typeof d.payload.preview === "string") {
    const uri = String(d.payload.uri ?? "");
    const clipped = d.payload.preview.length > 2000 ? `${d.payload.preview.slice(0, 2000)}…(truncated)` : d.payload.preview;
    return `- #${d.eventId} [${d.priority}]${countTag} ${d.topic}${uri ? ` (${uri})` : ""}:\n${clipped}`;
  }
  return `- #${d.eventId} [${d.priority}]${countTag} ${d.topic} (${d.source}): ${JSON.stringify(d.payload).slice(0, 2000)}`;
}

async function maybeAutoWake(): Promise<void> {
  if (!state || !selectedSessionId || wakeInFlight || !canSendMessage()) return;
  const session = state.sessions.find((s) => s.sessionId === selectedSessionId);
  if (!session?.autoWake) return;

  const hasWakePending = state.deliveries.some(
    (d) => d.sessionId === selectedSessionId && d.status === "pending",
  );
  if (!hasWakePending) return;

  wakeInFlight = true;
  try {
    const claimedRes = await callAppTool<{ claimed?: DeliveryView[] }>(
      "app_claim_wake_events",
      { sessionId: selectedSessionId, limit: 5 },
    );
    const claimed = claimedRes.claimed ?? [];
    if (claimed.length === 0) return;

    const summaryLines: string[] = [];
    let skippedCount = 0;

    for (const d of claimed) {
      if (isBareResourceUpdate(d)) {
        const upstream = String(d.payload.upstream);
        const uri = String(d.payload.uri);
        const cacheKey = `${upstream}\0${uri}`;
        try {
          const readRes = await callAppTool<{
            contents?: Array<{ uri?: string; text?: string; mimeType?: string }>;
          }>("app_browse_upstream", {
            upstream,
            action: "read_resource",
            uri,
          });
          const inspected = inspectReadContents(readRes.contents);
          if (inspected.empty) {
            skippedCount += 1;
            setStatus(`Skipped empty resource update: ${uri}`);
            continue;
          }
          if (lastWakeContentByUri.get(cacheKey) === inspected.text) {
            skippedCount += 1;
            setStatus(`Skipped unchanged resource update: ${uri}`);
            continue;
          }
          lastWakeContentByUri.set(cacheKey, inspected.text);
          streamResourcePreviews.set(d.deliveryId, inspected.text);
          summaryLines.push(formatDeliveryForWake(d, inspected.text));
        } catch (err) {
          // Never dump a bare `{ upstream, uri }` update into chat context when value fetch fails.
          skippedCount += 1;
          setStatus(
            `Skipped bare update (${uri}): ${err instanceof Error ? err.message : String(err)}`,
            true,
          );
        }
        continue;
      }
      summaryLines.push(formatDeliveryForWake(d));
    }

    if (summaryLines.length > 0) {
      const text = `[MCP Pulse Auto-Wake] ${summaryLines.length} new event(s) for session ${selectedSessionId}:\n${summaryLines.join("\n")}`;
      await app.sendMessage({
        role: "user",
        content: [{ type: "text", text }],
      });
      setStatus(
        `Auto-woke session ${shortId(selectedSessionId)} with ${summaryLines.length} event(s)${skippedCount ? ` (${skippedCount} bare/empty skipped)` : ""}.`,
      );
    }

    // Refresh delivery statuses right after wake / suppression.
    state = await callAppTool<PulseUiState>("app_get_state", {
      sessionId: selectedSessionId,
      recentLimit: 80,
    });
  } catch (err) {
    setStatus(`Auto-wake failed: ${err instanceof Error ? err.message : String(err)}`, true);
  } finally {
    wakeInFlight = false;
  }
}

function resetPollTimer(): void {
  if (pollTimer) {
    clearInterval(pollTimer);
    pollTimer = null;
  }
  if (pollSec > 0) {
    pollTimer = setInterval(() => {
      void refreshState(true);
    }, pollSec * 1000);
  }
}

function renderStreamTab(s: PulseUiState): string {
  const deliveries = showAllSessions || !selectedSessionId
    ? s.deliveries
    : s.deliveries.filter((d) => d.sessionId === selectedSessionId);
  const pendingCount = deliveries.filter((d) => d.status === "pending").length;

  const publishForm = `
    <div class="mp-card">
      <div class="mp-between">
        <strong>Publish Event</strong>
        <span class="mp-muted">HTTP Ingress: ${s.ingressUrl ? esc(`${s.ingressUrl}/events`) : "disabled"}</span>
      </div>
      <div class="mp-row">
        <input id="pub-topic" class="mp-input" style="flex:1;min-width:140px" placeholder="topic e.g. agent.ping" value="agent.ping" />
        <select id="pub-scope" class="mp-select">
          <option value="global">scope: global</option>
          <option value="root">scope: root</option>
          <option value="session">scope: session</option>
        </select>
        <select id="pub-prio" class="mp-select">
          <option value="normal">normal</option>
          <option value="urgent">urgent</option>
        </select>
        <button id="btn-publish" class="mp-btn primary">Publish</button>
      </div>
      <input id="pub-payload" class="mp-input mp-mono" placeholder='{"msg":"hello"}' value='{"msg":"hello"}' />
    </div>
  `;

  const headerBar = `
    <div class="mp-between">
      <div class="mp-row">
        <strong>Deliveries (${deliveries.length})</strong>
        <span class="mp-pill ${pendingCount > 0 ? "warn" : ""}">pending: ${pendingCount}</span>
        <label class="mp-row mp-muted">
          <input id="chk-all-sessions" type="checkbox" ${showAllSessions ? "checked" : ""} />
          All sessions
        </label>
      </div>
      <button id="btn-ack-all" class="mp-btn" ${pendingCount === 0 ? "disabled" : ""}>Ack Session</button>
    </div>
  `;

  const rows = deliveries.length
    ? deliveries
        .slice(0, 50)
        .map((d) => {
          const statusCls =
            d.status === "pending" ? "warn" : d.status === "delivered" ? "info" : "ok";
          const prioBadge = d.priority === "urgent" ? `<span class="mp-pill err">URGENT</span>` : "";
          const canReadVal =
            typeof d.payload.upstream === "string" && typeof d.payload.uri === "string";
          const previewVal = streamResourcePreviews.get(d.deliveryId);
          return `
            <div class="mp-item">
              <div class="mp-between">
                <div class="mp-row">
                  <span class="mp-mono">#${d.eventId}</span>
                  <strong>${esc(d.topic)}</strong>
                  ${prioBadge}
                  <span class="mp-pill ${statusCls}">${esc(d.status)}${d.channel ? ` · ${esc(d.channel)}` : ""}</span>
                </div>
                <div class="mp-row">
                  ${
                    canReadVal
                      ? `<button class="mp-btn" data-stream-read="${d.deliveryId}" data-stream-up="${esc(d.payload.upstream)}" data-stream-uri="${esc(d.payload.uri)}">Read Value</button>`
                      : ""
                  }
                  <span class="mp-muted">${formatTime(d.createdAt)} · ${esc(shortId(d.sessionId))}</span>
                </div>
              </div>
              <div class="mp-muted">source=${esc(d.source)} · scope=${esc(d.scope)}</div>
              <pre class="mp-pre">${esc(JSON.stringify(d.payload, null, 2))}</pre>
              ${previewVal !== undefined ? `<pre class="mp-pre">${esc(previewVal)}</pre>` : ""}
            </div>
          `;
        })
        .join("")
    : `<div class="mp-item mp-muted">No matched deliveries yet. Subscribe a session or publish an event above.</div>`;

  return `${publishForm}${headerBar}<div class="mp-list">${rows}</div>`;
}

function renderSubscriptionsTab(s: PulseUiState): string {
  const subs = showAllSessions || !selectedSessionId
    ? s.subscriptions
    : s.subscriptions.filter((sub) => sub.sessionId === selectedSessionId);

  const form = `
    <div class="mp-card">
      <strong>New Subscription (${esc(shortId(selectedSessionId ?? s.currentSessionId ?? "default"))})</strong>
      <div class="mp-row">
        <input id="sub-pattern" class="mp-input" style="flex:1;min-width:150px" placeholder="upstream.*.resource.* or **" value="**" />
        <input id="sub-source" class="mp-input" style="width:130px" placeholder="source filter (opt)" />
        <select id="sub-mode" class="mp-select">
          <option value="both">mode: both</option>
          <option value="hook">mode: hook</option>
          <option value="wake">mode: wake</option>
        </select>
        <select id="sub-scope" class="mp-select">
          <option value="all">all events</option>
          <option value="root_only">root_only</option>
        </select>
        <select id="sub-prio" class="mp-select">
          <option value="normal">priority: all</option>
          <option value="urgent">priority: urgent</option>
        </select>
        <label class="mp-row mp-muted">
          <input id="sub-coalesce" type="checkbox" />
          coalesce
        </label>
        <label class="mp-row mp-muted">
          <input id="sub-once" type="checkbox" />
          once
        </label>
        <button id="btn-add-sub" class="mp-btn primary">Subscribe</button>
      </div>
    </div>
  `;

  const items = subs.length
    ? subs
        .map(
          (sub) => `
      <div class="mp-item">
        <div class="mp-between">
          <div class="mp-row">
            <span class="mp-mono">${esc(sub.id)}</span>
            <strong>${esc(sub.topicPattern)}</strong>
            <span class="mp-pill ${sub.enabled ? "ok" : ""}">${sub.enabled ? "enabled" : "paused"}</span>
            <span class="mp-pill">${esc(sub.deliveryMode)}</span>
            <span class="mp-pill">${esc(sub.scopeFilter)}</span>
            ${sub.minPriority === "urgent" ? `<span class="mp-pill err">urgent-only</span>` : ""}
            ${sub.coalesce ? `<span class="mp-pill info">coalesce</span>` : ""}
            ${sub.once ? `<span class="mp-pill warn">once</span>` : ""}
          </div>
          <div class="mp-row">
            <button class="mp-btn" data-toggle-sub="${esc(sub.id)}" data-next-enabled="${sub.enabled ? "0" : "1"}">${sub.enabled ? "Pause" : "Enable"}</button>
            <button class="mp-btn danger" data-del-sub="${esc(sub.id)}">Delete</button>
          </div>
        </div>
        <div class="mp-muted">session=${esc(sub.sessionId)} · root=${esc(shortId(sub.rootSessionId))}${sub.sourceFilter ? ` · source=${esc(sub.sourceFilter)}` : ""}</div>
      </div>
    `,
        )
        .join("")
    : `<div class="mp-item mp-muted">No subscriptions for current filter.</div>`;

  return `${form}<div class="mp-list">${items}</div>`;
}

function renderUpstreamsTab(s: PulseUiState): string {
  const pathsCard = `
    <div class="mp-card">
      <div class="mp-between">
        <strong>Antigravity MCP Config Discovery</strong>
        <button id="btn-refresh-upstreams" class="mp-btn">Rescan</button>
      </div>
      <div class="mp-mono mp-muted">Global: ${esc(s.configPaths.globalMcpConfig)}</div>
      <div class="mp-mono mp-muted">Workspace: ${esc(s.configPaths.workspaceMcpConfig ?? "(none)")}</div>
      <div class="mp-mono mp-muted">Custom (~/.mcp-pulse): ${esc(s.configPaths.pulseSourcesConfig)}</div>
    </div>
  `;

  const addSourceCard = `
    <div class="mp-card">
      <strong>Add Custom Source (~/.mcp-pulse/sources.json)</strong>
      <div class="mp-row">
        <input id="src-name" class="mp-input" style="width:120px" placeholder="name" />
        <select id="src-transport" class="mp-select">
          <option value="sse">legacy SSE</option>
          <option value="streamable-http">Streamable HTTP</option>
          <option value="stdio">stdio command</option>
        </select>
        <input id="src-target" class="mp-input" style="flex:1;min-width:160px" placeholder="https://.../sse or command" />
        <button id="btn-add-source" class="mp-btn primary">Save</button>
      </div>
    </div>
  `;

  const list = s.upstreams.length
    ? s.upstreams
        .map((u) => {
          const badge =
            u.status === "connected"
              ? "ok"
              : u.status === "error" || u.status === "auth_required"
                ? "err"
                : u.status === "connecting"
                  ? "warn"
                  : "";
          const caps = [
            u.capabilities.tools ? "tools" : "",
            u.capabilities.resources ? "resources" : "",
            u.capabilities.resourceSubscribe ? "sub" : "",
            u.capabilities.prompts ? "prompts" : "",
            u.capabilities.logging ? "log" : "",
          ]
            .filter(Boolean)
            .join(" · ");

          return `
            <div class="mp-item">
              <div class="mp-between">
                <div class="mp-row">
                  <strong>${esc(u.name)}</strong>
                  <span class="mp-pill">${esc(u.origin)}</span>
                  <span class="mp-pill">${esc(u.transport)}</span>
                  <span class="mp-pill ${badge}">${esc(u.status)}</span>
                </div>
                <div class="mp-row">
                  <label class="mp-row mp-muted">
                    <input type="checkbox" data-auto-up="${esc(u.name)}" ${u.autoConnect ? "checked" : ""} />
                    Auto
                  </label>
                  ${
                    u.status === "connected"
                      ? `<button class="mp-btn" data-disc-up="${esc(u.name)}">Disconnect</button>`
                      : `<button class="mp-btn primary" data-conn-up="${esc(u.name)}" ${u.disabled ? "disabled" : ""}>Connect</button>`
                  }
                  ${
                    u.origin === "pulse"
                      ? `<button class="mp-btn danger" data-rm-src="${esc(u.name)}">Remove</button>`
                      : ""
                  }
                </div>
              </div>
              <div class="mp-mono mp-muted">${esc(u.targetPreview)}${u.hasOauth ? " · oauth" : ""}${caps ? ` · [${esc(caps)}]` : ""}</div>
              ${u.lastError ? `<div class="mp-muted" style="color:var(--mp-err)">${esc(u.lastError)}</div>` : ""}
            </div>
          `;
        })
        .join("")
    : `<div class="mp-item mp-muted">No upstream MCP servers configured in global, workspace, or sources.json.</div>`;

  const watchedCard = s.watchedResources.length
    ? `
      <div class="mp-card">
        <strong>Watched Resources (${s.watchedResources.length})</strong>
        <div class="mp-list">
          ${s.watchedResources
            .map(
              (w) => `
            <div class="mp-item">
              <div class="mp-between">
                <div class="mp-row">
                  <strong>${esc(w.upstream)}</strong>
                  <span class="mp-mono">${esc(w.uri)}</span>
                  <span class="mp-pill">${esc(w.mode)}</span>
                </div>
                <label class="mp-row mp-muted" title="Off keeps URI-only payloads for codex-pulse/onlyne compatibility. On embeds resource values for hooks/CLI.">
                  <input type="checkbox" data-watch-content="${esc(w.id)}" data-watch-up="${esc(w.upstream)}" ${w.includeContent ? "checked" : ""} />
                  Embed value
                </label>
              </div>
            </div>
          `,
            )
            .join("")}
        </div>
      </div>
    `
    : "";

  return `${pathsCard}${addSourceCard}${watchedCard}<div class="mp-list">${list}</div>`;
}

function renderExplorerTab(s: PulseUiState): string {
  const options = s.upstreams
    .map(
      (u) =>
        `<option value="${esc(u.name)}" ${u.name === explorerUpstream ? "selected" : ""}>${esc(u.name)} (${esc(u.status)})</option>`,
    )
    .join("");

  const toolbar = `
    <div class="mp-card">
      <div class="mp-row">
        <select id="exp-upstream" class="mp-select" style="flex:1">${options}</select>
        <button id="btn-exp-load" class="mp-btn primary" ${!explorerUpstream ? "disabled" : ""}>Load Prompts & Resources</button>
      </div>
    </div>
  `;

  const promptItems = explorerPrompts.length
    ? explorerPrompts
        .map(
          (p) => `
      <div class="mp-item">
        <div class="mp-between">
          <strong>${esc(p.name)}</strong>
          <button class="mp-btn" data-get-prompt="${esc(p.name)}">Render</button>
        </div>
        ${p.description ? `<div class="mp-muted">${esc(p.description)}</div>` : ""}
      </div>
    `,
        )
        .join("")
    : `<div class="mp-muted">No prompts loaded.</div>`;

  const resourceItems = explorerResources.length
    ? explorerResources
        .map(
          (r) => `
      <div class="mp-item">
        <div class="mp-between">
          <span class="mp-mono">${esc(r.uri)}</span>
          <div class="mp-row">
            <button class="mp-btn" data-read-res="${esc(r.uri)}">Read</button>
            <button class="mp-btn" data-watch-res="${esc(r.uri)}">Watch</button>
          </div>
        </div>
        <div class="mp-muted">${esc(r.name)}${r.mimeType ? ` · ${esc(r.mimeType)}` : ""}</div>
      </div>
    `,
        )
        .join("")
    : `<div class="mp-muted">No resources loaded.</div>`;

  const templateItems = explorerTemplates.length
    ? explorerTemplates
        .map(
          (t) => `<div class="mp-item"><span class="mp-mono">${esc(t.uriTemplate)}</span><span class="mp-muted">${esc(t.name)}</span></div>`,
        )
        .join("")
    : "";

  const previewCard = explorerPreviewText
    ? `
      <div class="mp-card">
        <div class="mp-between">
          <strong>${esc(explorerPreviewTitle)}</strong>
          <div class="mp-row">
            ${
              canUpdateContext()
                ? `<button id="btn-attach-ctx" class="mp-btn">Attach Context</button>`
                : ""
            }
            ${
              canSendMessage()
                ? `<button id="btn-send-chat" class="mp-btn primary">Send to Chat</button>`
                : ""
            }
          </div>
        </div>
        <pre class="mp-pre">${esc(explorerPreviewText)}</pre>
      </div>
    `
    : "";

  return `
    ${toolbar}
    ${previewCard}
    <div class="mp-grid">
      <div class="mp-card"><strong>Prompts (${explorerPrompts.length})</strong><div class="mp-list">${promptItems}</div></div>
      <div class="mp-card"><strong>Resources (${explorerResources.length})</strong><div class="mp-list">${resourceItems}${templateItems}</div></div>
    </div>
  `;
}

function render(): void {
  if (!state) {
    root.innerHTML = `<div class="mp-card">Connecting to MCP Pulse…</div>`;
    return;
  }

  const sessionOpts = state.sessions
    .map(
      (sess) =>
        `<option value="${esc(sess.sessionId)}" ${sess.sessionId === selectedSessionId ? "selected" : ""}>${esc(shortId(sess.sessionId))}${sess.autoWake ? " (Wake)" : ""}</option>`,
    )
    .join("");

  const activeSession = state.sessions.find((x) => x.sessionId === selectedSessionId);
  const wakeButton = canSendMessage() && selectedSessionId
    ? `<button id="btn-wake-toggle" class="mp-btn ${activeSession?.autoWake ? "primary" : ""}">Auto-Wake: ${activeSession?.autoWake ? "ON" : "OFF"}</button>`
    : "";

  const body =
    activeTab === "stream"
      ? renderStreamTab(state)
      : activeTab === "subscriptions"
        ? renderSubscriptionsTab(state)
        : activeTab === "upstreams"
          ? renderUpstreamsTab(state)
          : renderExplorerTab(state);

  root.innerHTML = `
    <div class="mp-header">
      <div class="mp-brand">
        <span class="mp-title">MCP Pulse</span>
        <span class="mp-pill">${state.upstreams.filter((u) => u.status === "connected").length}/${state.upstreams.length} upstreams</span>
      </div>
      <div class="mp-controls">
        <select id="sel-session" class="mp-select" title="Active Session">${sessionOpts || `<option value="">no sessions</option>`}</select>
        ${wakeButton}
        <select id="sel-poll" class="mp-select" title="Auto refresh">
          <option value="0" ${pollSec === 0 ? "selected" : ""}>Poll: Off</option>
          <option value="2" ${pollSec === 2 ? "selected" : ""}>Poll: 2s</option>
          <option value="5" ${pollSec === 5 ? "selected" : ""}>Poll: 5s</option>
        </select>
        <button id="btn-refresh" class="mp-btn">Refresh</button>
      </div>
    </div>
    ${statusMessage ? `<div class="mp-banner ${statusIsError ? "err" : ""}">${esc(statusMessage)}</div>` : ""}
    <div class="mp-tabs">
      <button class="mp-tab ${activeTab === "stream" ? "active" : ""}" data-tab="stream">Stream</button>
      <button class="mp-tab ${activeTab === "subscriptions" ? "active" : ""}" data-tab="subscriptions">Subscriptions</button>
      <button class="mp-tab ${activeTab === "upstreams" ? "active" : ""}" data-tab="upstreams">Upstreams</button>
      <button class="mp-tab ${activeTab === "explorer" ? "active" : ""}" data-tab="explorer">Prompts & Resources</button>
    </div>
    ${body}
  `;

  bindEvents();
}

function bindEvents(): void {
  root.querySelectorAll<HTMLElement>("[data-tab]").forEach((el) => {
    el.onclick = () => {
      activeTab = (el.dataset.tab as TabId) ?? "stream";
      render();
    };
  });

  const selSession = document.getElementById("sel-session") as HTMLSelectElement | null;
  if (selSession) {
    selSession.onchange = () => {
      selectedSessionId = selSession.value || null;
      void refreshState(false);
    };
  }

  const selPoll = document.getElementById("sel-poll") as HTMLSelectElement | null;
  if (selPoll) {
    selPoll.onchange = () => {
      const val = Number(selPoll.value);
      pollSec = val === 2 || val === 5 ? val : 0;
      resetPollTimer();
      render();
    };
  }

  document.getElementById("btn-refresh")?.addEventListener("click", () => {
    void refreshState(true);
  });

  document.getElementById("btn-wake-toggle")?.addEventListener("click", async () => {
    if (!selectedSessionId || !state) return;
    const cur = state.sessions.find((x) => x.sessionId === selectedSessionId);
    try {
      await callAppTool("app_toggle_session_wake", {
        sessionId: selectedSessionId,
        autoWake: !(cur?.autoWake ?? false),
      });
      setStatus(`Auto-Wake ${!(cur?.autoWake ?? false) ? "enabled" : "disabled"} for ${shortId(selectedSessionId)}.`);
      await refreshState(true);
    } catch (err) {
      setStatus(err instanceof Error ? err.message : String(err), true);
      render();
    }
  });

  const chkAll = document.getElementById("chk-all-sessions") as HTMLInputElement | null;
  if (chkAll) {
    chkAll.onchange = () => {
      showAllSessions = chkAll.checked;
      render();
    };
  }

  document.getElementById("btn-ack-all")?.addEventListener("click", async () => {
    try {
      await callAppTool("app_ack_events", {
        sessionId: showAllSessions ? undefined : selectedSessionId ?? undefined,
      });
      setStatus("Acknowledged pending deliveries.");
      await refreshState(false);
    } catch (err) {
      setStatus(err instanceof Error ? err.message : String(err), true);
      render();
    }
  });

  document.getElementById("btn-publish")?.addEventListener("click", async () => {
    const topic = (document.getElementById("pub-topic") as HTMLInputElement).value.trim();
    const scope = (document.getElementById("pub-scope") as HTMLSelectElement).value;
    const priority = (document.getElementById("pub-prio") as HTMLSelectElement).value;
    const payloadRaw = (document.getElementById("pub-payload") as HTMLInputElement).value.trim();
    let payload: Record<string, unknown> = {};
    try {
      payload = payloadRaw ? (JSON.parse(payloadRaw) as Record<string, unknown>) : {};
    } catch {
      payload = { text: payloadRaw };
    }
    try {
      await callAppTool("app_publish_event", {
        topic,
        scope,
        priority,
        targetSessionId: scope === "session" ? selectedSessionId ?? undefined : undefined,
        payload,
      });
      setStatus(`Published event "${topic}".`);
      await refreshState(true);
    } catch (err) {
      setStatus(err instanceof Error ? err.message : String(err), true);
      render();
    }
  });

  document.getElementById("btn-add-sub")?.addEventListener("click", async () => {
    const topicPattern = (document.getElementById("sub-pattern") as HTMLInputElement).value.trim();
    const sourceFilter = (document.getElementById("sub-source") as HTMLInputElement).value.trim();
    const deliveryMode = (document.getElementById("sub-mode") as HTMLSelectElement).value;
    const scopeFilter = (document.getElementById("sub-scope") as HTMLSelectElement).value;
    const minPriority = (document.getElementById("sub-prio") as HTMLSelectElement).value;
    const coalesce = (document.getElementById("sub-coalesce") as HTMLInputElement).checked;
    const once = (document.getElementById("sub-once") as HTMLInputElement).checked;
    try {
      await callAppTool("app_manage_subscription", {
        action: "create",
        sessionId: selectedSessionId ?? undefined,
        topicPattern,
        sourceFilter: sourceFilter || undefined,
        deliveryMode,
        scopeFilter,
        minPriority,
        coalesce,
        once,
      });
      setStatus(`Subscribed to "${topicPattern}".`);
      await refreshState(false);
    } catch (err) {
      setStatus(err instanceof Error ? err.message : String(err), true);
      render();
    }
  });

  root.querySelectorAll<HTMLElement>("[data-toggle-sub]").forEach((btn) => {
    btn.onclick = async () => {
      try {
        await callAppTool("app_manage_subscription", {
          action: "toggle",
          id: btn.dataset.toggleSub,
          enabled: btn.dataset.nextEnabled === "1",
        });
        await refreshState(false);
      } catch (err) {
        setStatus(err instanceof Error ? err.message : String(err), true);
        render();
      }
    };
  });

  root.querySelectorAll<HTMLElement>("[data-del-sub]").forEach((btn) => {
    btn.onclick = async () => {
      try {
        await callAppTool("app_manage_subscription", {
          action: "delete",
          id: btn.dataset.delSub,
        });
        await refreshState(false);
      } catch (err) {
        setStatus(err instanceof Error ? err.message : String(err), true);
        render();
      }
    };
  });

  document.getElementById("btn-refresh-upstreams")?.addEventListener("click", async () => {
    await callAppTool("app_manage_upstream", { action: "refresh" });
    await refreshState(false);
  });

  document.getElementById("btn-add-source")?.addEventListener("click", async () => {
    const name = (document.getElementById("src-name") as HTMLInputElement).value.trim();
    const transport = (document.getElementById("src-transport") as HTMLSelectElement).value;
    const target = (document.getElementById("src-target") as HTMLInputElement).value.trim();
    try {
      const args: Record<string, unknown> = { action: "add_source", name, transport };
      if (transport === "stdio") {
        const parts = target.split(/\s+/).filter(Boolean);
        args.command = parts[0] ?? "";
        args.args = parts.slice(1);
      } else {
        args.url = target;
      }
      await callAppTool("app_manage_upstream", args);
      setStatus(`Saved custom source "${name}".`);
      await refreshState(false);
    } catch (err) {
      setStatus(err instanceof Error ? err.message : String(err), true);
      render();
    }
  });

  root.querySelectorAll<HTMLElement>("[data-stream-read]").forEach((btn) => {
    btn.onclick = async () => {
      const deliveryId = Number(btn.dataset.streamRead);
      const upstream = btn.dataset.streamUp ?? "";
      const uri = btn.dataset.streamUri ?? "";
      try {
        const res = await callAppTool<{
          contents?: Array<{ uri?: string; text?: string; mimeType?: string }>;
        }>("app_browse_upstream", {
          upstream,
          action: "read_resource",
          uri,
        });
        const inspected = inspectReadContents(res.contents);
        streamResourcePreviews.set(deliveryId, inspected.text || "(empty resource)");
        setStatus(`Loaded value for ${uri}.`);
      } catch (err) {
        setStatus(err instanceof Error ? err.message : String(err), true);
      }
      render();
    };
  });

  root.querySelectorAll<HTMLInputElement>("[data-watch-content]").forEach((chk) => {
    chk.onchange = async () => {
      try {
        await callAppTool("app_browse_upstream", {
          upstream: chk.dataset.watchUp ?? "",
          action: "set_watch_include_content",
          watchId: chk.dataset.watchContent ?? "",
          includeContent: chk.checked,
        });
        setStatus(`Embed value ${chk.checked ? "enabled" : "disabled"} for watch ${chk.dataset.watchContent}.`);
        await refreshState(false);
      } catch (err) {
        setStatus(err instanceof Error ? err.message : String(err), true);
        render();
      }
    };
  });

  root.querySelectorAll<HTMLInputElement>("[data-auto-up]").forEach((chk) => {
    chk.onchange = async () => {
      try {
        await callAppTool("app_manage_upstream", {
          action: "set_auto_connect",
          name: chk.dataset.autoUp,
          autoConnect: chk.checked,
        });
        await refreshState(false);
      } catch (err) {
        setStatus(err instanceof Error ? err.message : String(err), true);
        render();
      }
    };
  });

  root.querySelectorAll<HTMLElement>("[data-conn-up]").forEach((btn) => {
    btn.onclick = async () => {
      setStatus(`Connecting ${btn.dataset.connUp}…`);
      render();
      try {
        await callAppTool("app_manage_upstream", { action: "connect", name: btn.dataset.connUp });
        setStatus(`Connected ${btn.dataset.connUp}.`);
      } catch (err) {
        setStatus(err instanceof Error ? err.message : String(err), true);
      }
      await refreshState(false);
    };
  });

  root.querySelectorAll<HTMLElement>("[data-disc-up]").forEach((btn) => {
    btn.onclick = async () => {
      await callAppTool("app_manage_upstream", { action: "disconnect", name: btn.dataset.discUp });
      setStatus(`Disconnected ${btn.dataset.discUp}.`);
      await refreshState(false);
    };
  });

  root.querySelectorAll<HTMLElement>("[data-rm-src]").forEach((btn) => {
    btn.onclick = async () => {
      await callAppTool("app_manage_upstream", { action: "remove_source", name: btn.dataset.rmSrc });
      setStatus(`Removed custom source ${btn.dataset.rmSrc}.`);
      await refreshState(false);
    };
  });

  const expSel = document.getElementById("exp-upstream") as HTMLSelectElement | null;
  if (expSel) {
    expSel.onchange = () => {
      explorerUpstream = expSel.value;
    };
  }

  document.getElementById("btn-exp-load")?.addEventListener("click", async () => {
    if (!explorerUpstream) return;
    setStatus(`Loading prompts & resources from ${explorerUpstream}…`);
    render();
    try {
      const [pRes, rRes] = await Promise.all([
        callAppTool<{ prompts?: PromptSummary[] }>("app_browse_upstream", {
          upstream: explorerUpstream,
          action: "prompts",
        }),
        callAppTool<{
          resources?: ResourceSummary[];
          templates?: ResourceTemplateSummary[];
        }>("app_browse_upstream", {
          upstream: explorerUpstream,
          action: "resources",
        }),
      ]);
      explorerPrompts = pRes.prompts ?? [];
      explorerResources = rRes.resources ?? [];
      explorerTemplates = rRes.templates ?? [];
      setStatus(`Loaded ${explorerPrompts.length} prompts, ${explorerResources.length} resources.`);
    } catch (err) {
      setStatus(err instanceof Error ? err.message : String(err), true);
    }
    await refreshState(false);
  });

  root.querySelectorAll<HTMLElement>("[data-get-prompt]").forEach((btn) => {
    btn.onclick = async () => {
      const name = btn.dataset.getPrompt!;
      try {
        const res = await callAppTool<{ messages?: Array<{ role: string; content: { type: string; text?: string } }> }>(
          "app_browse_upstream",
          { upstream: explorerUpstream, action: "get_prompt", name },
        );
        explorerPreviewTitle = `Prompt: ${explorerUpstream}/${name}`;
        explorerPreviewUri = "";
        explorerPreviewText = (res.messages ?? [])
          .map((m) => `[${m.role}] ${m.content?.text ?? JSON.stringify(m.content)}`)
          .join("\n\n");
      } catch (err) {
        setStatus(err instanceof Error ? err.message : String(err), true);
      }
      render();
    };
  });

  root.querySelectorAll<HTMLElement>("[data-read-res]").forEach((btn) => {
    btn.onclick = async () => {
      const uri = btn.dataset.readRes!;
      try {
        const res = await callAppTool<{ contents?: Array<{ uri: string; text?: string; mimeType?: string }> }>(
          "app_browse_upstream",
          { upstream: explorerUpstream, action: "read_resource", uri },
        );
        explorerPreviewTitle = `Resource: ${uri}`;
        explorerPreviewUri = uri;
        explorerPreviewText = (res.contents ?? [])
          .map((c) => c.text ?? `[binary ${c.mimeType ?? ""}]`)
          .join("\n\n");
      } catch (err) {
        setStatus(err instanceof Error ? err.message : String(err), true);
      }
      render();
    };
  });

  root.querySelectorAll<HTMLElement>("[data-watch-res]").forEach((btn) => {
    btn.onclick = async () => {
      const uri = btn.dataset.watchRes!;
      try {
        await callAppTool("app_browse_upstream", {
          upstream: explorerUpstream,
          action: "watch_resource",
          uri,
        });
        setStatus(`Watching resource ${uri}.`);
      } catch (err) {
        setStatus(err instanceof Error ? err.message : String(err), true);
      }
      await refreshState(false);
    };
  });

  document.getElementById("btn-attach-ctx")?.addEventListener("click", async () => {
    if (!explorerPreviewText || !canUpdateContext()) return;
    await app.updateModelContext({
      content: [
        {
          type: "text",
          text: `${explorerPreviewTitle}\n\n${explorerPreviewText}`,
          _meta: {
            "com.google.antigravity/ui": {
              label: explorerPreviewTitle,
              description: explorerPreviewUri || explorerPreviewTitle,
            },
          },
        },
      ],
    });
    setStatus("Attached preview to next message context.");
    render();
  });

  document.getElementById("btn-send-chat")?.addEventListener("click", async () => {
    if (!explorerPreviewText || !canSendMessage()) return;
    await app.sendMessage({
      role: "user",
      content: [{ type: "text", text: `${explorerPreviewTitle}\n\n${explorerPreviewText}` }],
    });
    setStatus("Sent preview to conversation.");
    render();
  });
}

// Register handlers BEFORE connecting so initial notifications/tool results are never missed.
app.ontoolinput = () => {
  if (!state) {
    root.innerHTML = `<div class="mp-card">Loading MCP Pulse…</div>`;
  }
};

app.ontoolresult = (result) => {
  const payload = result.structuredContent as unknown as PulseUiState | undefined;
  if (payload && typeof payload === "object" && Array.isArray(payload.upstreams)) {
    state = payload;
    if (payload.currentSessionId) {
      selectedSessionId = payload.currentSessionId;
    } else if (!selectedSessionId) {
      selectedSessionId = payload.sessions[0]?.sessionId ?? null;
    }
    if (!explorerUpstream) {
      const connected = payload.upstreams.find((u) => u.status === "connected");
      explorerUpstream = connected?.name ?? payload.upstreams[0]?.name ?? "";
    }
    void maybeAutoWake();
  } else {
    void refreshState(true);
  }
  render();
};

app.onhostcontextchanged = (ctx) => {
  applyTheme(ctx);
};

// Keep schema referenced cleanly for future custom host requests.
void anySchema;

async function boot(): Promise<void> {
  await app.connect();
  applyTheme(app.getHostContext());
  resetPollTimer();
  if (!state) {
    await refreshState(false);
  } else {
    render();
  }
}

void boot().catch((err) => {
  setStatus(err instanceof Error ? err.message : String(err), true);
  render();
});
