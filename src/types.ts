export type EventScope = "global" | "root" | "session";
export type EventPriority = "normal" | "urgent";
export type DeliveryMode = "hook" | "wake" | "both";
export type DeliveryStatus = "pending" | "delivered" | "acked";
export type UpstreamTransportKind = "stdio" | "streamable-http" | "sse";
export type UpstreamConnectionStatus =
  | "disconnected"
  | "connecting"
  | "connected"
  | "auth_required"
  | "disabled"
  | "error";

export interface SessionRecord {
  sessionId: string;
  rootSessionId: string;
  workspacePath: string;
  label: string;
  autoWake: boolean;
  lastSeenAt: number;
}

export interface SubscriptionRecord {
  id: string;
  sessionId: string;
  rootSessionId: string;
  topicPattern: string;
  sourceFilter: string | null;
  scopeFilter: "all" | "root_only";
  deliveryMode: DeliveryMode;
  minPriority: EventPriority;
  coalesce: boolean;
  once: boolean;
  handlerCommand: string | null;
  maxBatch: number;
  enabled: boolean;
  createdAt: number;
  updatedAt: number;
}

export interface EventRecord {
  id: number;
  topic: string;
  source: string;
  priority: EventPriority;
  scope: EventScope;
  targetSessionId: string | null;
  rootSessionId: string | null;
  sourceSessionId: string | null;
  payload: Record<string, unknown>;
  dedupeKey: string | null;
  createdAt: number;
}

export interface DeliveryView {
  deliveryId: number;
  eventId: number;
  subscriptionId: string;
  sessionId: string;
  status: DeliveryStatus;
  channel: string | null;
  claimedAt: number | null;
  ackedAt: number | null;
  topic: string;
  source: string;
  priority: EventPriority;
  scope: EventScope;
  payload: Record<string, unknown>;
  createdAt: number;
  coalescedCount?: number;
}

export interface DiscoveredUpstreamRaw {
  name: string;
  origin: "global" | "workspace" | "pulse";
  configPath: string;
  transport: UpstreamTransportKind;
  disabled: boolean;
  command?: string;
  args?: string[];
  env?: Record<string, string>;
  cwd?: string;
  url?: string;
  headers?: Record<string, string>;
  hasOauth: boolean;
  timeoutSeconds?: number;
}

export interface UpstreamPublicInfo {
  name: string;
  origin: "global" | "workspace" | "pulse";
  configPath: string;
  transport: UpstreamTransportKind;
  disabled: boolean;
  autoConnect: boolean;
  status: UpstreamConnectionStatus;
  lastError: string | null;
  targetPreview: string;
  headerKeys: string[];
  envKeys: string[];
  hasOauth: boolean;
  capabilities: {
    tools: boolean;
    resources: boolean;
    resourceSubscribe: boolean;
    prompts: boolean;
    logging: boolean;
  };
  serverInfo: {
    name?: string;
    version?: string;
  } | null;
}

export interface WatchedResourceRecord {
  id: string;
  upstream: string;
  uri: string;
  mode: "auto" | "subscribe" | "poll";
  intervalSec: number;
  includeContent: boolean;
  lastHash: string | null;
  lastCheckedAt: number | null;
  enabled: boolean;
}

export interface PromptSummary {
  upstream: string;
  name: string;
  title?: string;
  description?: string;
  arguments?: Array<{
    name: string;
    description?: string;
    required?: boolean;
  }>;
}

export interface ResourceSummary {
  upstream: string;
  uri: string;
  name: string;
  title?: string;
  description?: string;
  mimeType?: string;
}

export interface ResourceTemplateSummary {
  upstream: string;
  uriTemplate: string;
  name: string;
  title?: string;
  description?: string;
  mimeType?: string;
}

export interface RuntimeInfo {
  httpUrl: string | null;
  pid: number | null;
  startedAt: number | null;
  dataDir: string;
  tokenRequired: boolean;
}

export interface PulseUiState {
  generatedAt: string;
  dataDir: string;
  workspacePath: string;
  currentSessionId: string | null;
  currentRootSessionId: string | null;
  ingressUrl: string | null;
  tokenRequired: boolean;
  sessions: SessionRecord[];
  subscriptions: SubscriptionRecord[];
  recentEvents: EventRecord[];
  deliveries: DeliveryView[];
  upstreams: UpstreamPublicInfo[];
  watchedResources: WatchedResourceRecord[];
  configPaths: {
    globalMcpConfig: string;
    workspaceMcpConfig: string | null;
    pulseSourcesConfig: string;
  };
}
