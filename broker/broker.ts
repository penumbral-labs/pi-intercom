import net from "net";
import { chmodSync, mkdirSync, readdirSync, readFileSync, renameSync, rmSync, writeFileSync, unlinkSync } from "fs";
import { dirname, join } from "path";
import { createHash, randomUUID } from "crypto";
import { encodeFrame, writeFrame, writeMessage, createMessageReader, IntercomFrameTooLargeError, MAX_FRAME_BYTES } from "./framing.ts";
import { isMessage, isMessageReceipt, isSessionId, isSessionRegistration, messageDeliveryFingerprint } from "./protocol.ts";
import {
  ensureIntercomRuntimeDir,
  getBrokerListenTarget,
  getBrokerPortFilePath,
  getIntercomDirPath,
  INTERCOM_DIR_MODE,
  INTERCOM_PROTOCOL_NAME,
  INTERCOM_PROTOCOL_VERSION,
  INTERCOM_RUNTIME_FILE_MODE,
  restrictIntercomRuntimeFile,
  type BrokerConnectTarget,
} from "./paths.ts";
import { getAskTimeoutMs } from "../config.ts";
import { normalizeCwd } from "../cwd.ts";
import { EXACT_ID_SEND_FEATURE, EXACT_SEND_FEATURE, EXTENSION_BUS_FEATURE, MAX_EXTENSIONS_PER_SESSION, SESSION_HELD_ERROR_CODE } from "../types.ts";
import type { DeliveryState, SessionInfo, Message, BrokerMessage, ExtensionCapability, MessageControl, MessageReceiptStatus } from "../types.ts";
import { ExtensionStateManager } from "./extension-state.ts";
import { assertNoLiveBroker } from "./runtime-claim.ts";
import { resolveHerdrLocations } from "../herdr-location.ts";

const MESSAGE_TOO_LARGE_REASON = "Message is too large after broker metadata was added";
const SESSION_LIST_TOO_LARGE_CODE = "E_SESSION_LIST_TOO_LARGE";
const SESSION_LIST_TOO_LARGE_REASON = "Intercom session list is too large";
const INTERCOM_DIR = getIntercomDirPath();
const LISTEN_TARGET = getBrokerListenTarget();
const PID_PATH = join(INTERCOM_DIR, "broker.pid");
const PORT_PATH = getBrokerPortFilePath(INTERCOM_DIR);
const PENDING_ASKS_DIR = join(INTERCOM_DIR, "pending-asks");
const SCOPED_PENDING_ASKS_DIR = join(PENDING_ASKS_DIR, "scoped");
const PENDING_ASK_TEMP_NAME = /^\.tmp\.([1-9]\d*)\.[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const BROKER_STATE_ID = randomUUID();
const BROKER_FEATURES = [EXTENSION_BUS_FEATURE, EXACT_SEND_FEATURE, EXACT_ID_SEND_FEATURE];
const MAX_SESSIONS = 128;
const MAX_PENDING_ASK_EDGES_PER_SESSION = 16;
const MAX_PENDING_ASK_EDGES = MAX_SESSIONS * 4;
const MAX_UNREGISTERED_CONNECTIONS = 32;
const REGISTRATION_TIMEOUT_MS = 1000;
const RATE_LIMIT_CAPACITY = 240;
const RATE_LIMIT_REFILL_PER_SECOND = 120;
const PRESENCE_HEARTBEAT_MS = 1000;
const MAX_EXTENSION_MESSAGE_BYTES = 16 * 1024;
const MAX_EXTENSION_STATE_BYTES = 64 * 1024;
const MESSAGE_RECEIPT_ROUTE_RETENTION_MS = 60 * 60 * 1000;
const DISCONNECTED_SESSION_RETENTION_MS = 24 * 60 * 60 * 1000;
const MAILBOX_MESSAGE_RETENTION_MS = 24 * 60 * 60 * 1000;
const MAX_MAILBOX_MESSAGES = 256;
const DELIVERY_RECORD_RETENTION_MS = 60 * 60 * 1000;
const MAX_DELIVERY_RECORDS = 4096;
// Must stay below the client's 10s send timeout, so an unconfirmed send resolves as unknown instead of throwing.
const RECEIPT_TIMEOUT_MS = readPositiveIntEnv(process.env.PI_INTERCOM_RECEIPT_TIMEOUT_MS, 5000, 10_000);
const RECEIPT_PROOF_STATUSES = new Set<MessageReceiptStatus>(["receiver_received", "acknowledged", "queued", "injected"]);
const LIVENESS_MISSED_INTERVALS = 3;
const LIVENESS_SWEEP_MS = readPositiveIntEnv(process.env.PI_INTERCOM_LIVENESS_SWEEP_MS, 10_000);
const TCP_KEEPALIVE_DELAY_MS = 30_000;

function readPositiveIntEnv(raw: string | undefined, fallback: number, limit = Infinity): number {
  const value = Number(raw);
  return Number.isSafeInteger(value) && value > 0 && value < limit ? value : fallback;
}

function serializedPayloadSize(payload: unknown): number | null {
  try {
    const json = JSON.stringify(payload);
    return json === undefined ? null : Buffer.byteLength(json, "utf8");
  } catch {
    return null;
  }
}

interface ConnectedSession {
  socket: net.Socket;
  info: SessionInfo;
  mailboxCwd: string;
  key: string;
  scopeId?: string;
  lastPresenceBroadcastAt: number;
  ownerOrder: number;
  extensions?: ExtensionCapability[];
  /** Stable Pi session identity used only for live Herdr snapshot joins. This
   * is a self-asserted local-client hint, not authenticated location evidence. */
  herdrSessionPath?: string;
  acknowledgesReceipts: boolean;
  /** Heartbeat interval the client promised; absent for clients that never heartbeat. */
  livenessIntervalMs?: number;
  lastInboundAt: number;
}

/** A socket delivery whose success reply waits for the receiver's receipt. */
interface PendingReceipt {
  senderSocket: net.Socket;
  fromKey: string;
  messageId: string;
  targetSocket: net.Socket;
  answeredAsk?: { messageId: string; edge: AskEdge };
  askEdge?: AskEdge;
  reservedAsk?: { predecessor: AskEdge; route: MessageReceiptRoute };
  demoted?: "late_reply";
  timer: NodeJS.Timeout;
}

interface DeliveryRecord {
  fingerprint: string;
  state: DeliveryState;
  demoted?: "late_reply";
  reason?: string;
  code?: string;
  retryable: boolean;
  createdAt: number;
}

interface NamespaceOwner {
  namespace: string;
  sessionKey: string;
  sessionId: string;
  socket: net.Socket;
  epoch: string;
  scopeId?: string;
}

interface ConnectionState {
  socket: net.Socket;
  tokens: number;
  lastRefillAt: number;
}

interface AskEdge {
  from: string;
  to: string;
  scopeId?: string;
  createdAt: number;
  reservedFor?: string;
}

interface PendingAskRecord {
  askId: string;
  messageId: string;
  asker: { sessionId: string; name: string | null };
  target: { sessionId: string; name: string | null };
  question: string;
  createdAt: number;
  expiresAt: number;
}

interface MessageReceiptRoute {
  from: string;
  to: string;
  /** Set for asks, so only an ask can be answered by a late reply. Asks are never queued. */
  expectsReply?: boolean;
  /** Kept in the mailbox until this receiver proves receipt or the delivery is dropped. */
  mailboxEntry?: MailboxMessage;
  /** Authored identity reserved until this receiver proves receipt, disconnects or expires. */
  unprovedFingerprint?: string;
  createdAt: number;
}

interface DisconnectedSession {
  info: SessionInfo;
  mailboxCwd: string;
  key: string;
  scopeId?: string;
  disconnectedAt: number;
}

interface MailboxMessage {
  from: SessionInfo;
  fromMailboxCwd: string;
  fromKey: string;
  fromScopeId?: string;
  target: SessionInfo;
  targetMailboxCwd: string;
  targetKey: string;
  targetScopeId?: string;
  exactId: boolean;
  fingerprint: string;
  message: Message;
  queuedAt: number;
}

function normalizeScopeId(value: unknown): string | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (typeof value !== "string") {
    throw new Error("Invalid register scopeId");
  }
  const trimmed = value.trim();
  return trimmed ? trimmed : undefined;
}

// Clients share this host, so a signal-0 probe tells whether a claimed pid still runs.
// EPERM means it exists under another user.
function isProcessAlive(pid: number): boolean {
  if (!Number.isSafeInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return isRecord(error) && error.code === "EPERM";
  }
}

function pendingAskTempWriterIsGone(fileName: string): boolean {
  const match = PENDING_ASK_TEMP_NAME.exec(fileName);
  if (!match) return false;
  const pid = Number(match[1]);
  if (pid > 0x7fffffff) return false;
  try {
    process.kill(pid, 0);
    return false;
  } catch (error) {
    // EPERM (or another probe failure) does not prove the writer is gone.
    return isRecord(error) && error.code === "ESRCH";
  }
}

function sameScope(a: string | undefined, b: string | undefined): boolean {
  return a === b;
}

function scopedSessionKey(scopeId: string | undefined, sessionId: string): string {
  return JSON.stringify([scopeId ?? null, sessionId]);
}

function scopedExtensionKey(scopeId: string | undefined, namespace: string): string {
  return JSON.stringify([scopeId ?? null, namespace]);
}

function scopedExtensionStateNamespace(scopeId: string | undefined, namespace: string): string {
  if (!scopeId) {
    return namespace;
  }
  return JSON.stringify(["scope", createHash("sha256").update(scopeId).digest("hex"), namespace]);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isPendingAskRecord(value: unknown): value is PendingAskRecord {
  if (!isRecord(value) || !isRecord(value.asker) || !isRecord(value.target)) {
    return false;
  }
  return typeof value.askId === "string"
    && typeof value.messageId === "string"
    && typeof value.asker.sessionId === "string"
    && (typeof value.asker.name === "string" || value.asker.name === null)
    && typeof value.target.sessionId === "string"
    && (typeof value.target.name === "string" || value.target.name === null)
    && typeof value.question === "string"
    && Number.isSafeInteger(value.createdAt)
    && Number.isSafeInteger(value.expiresAt)
    && value.expiresAt >= value.createdAt;
}

function pendingAskRecordPath(messageId: string, scopeId?: string): string {
  const basename = `${encodeURIComponent(messageId)}.json`;
  if (!scopeId) return join(PENDING_ASKS_DIR, basename);
  const scopeHash = createHash("sha256").update(scopeId).digest("hex");
  return join(SCOPED_PENDING_ASKS_DIR, `${scopeHash}-${basename}`);
}

function ensurePendingAskRecordDir(dir: string): void {
  mkdirSync(dir, { recursive: true, mode: INTERCOM_DIR_MODE });
  if (process.platform !== "win32") {
    chmodSync(dir, INTERCOM_DIR_MODE);
  }
}

class IntercomBroker {
  private sessions = new Map<string, ConnectedSession>();
  private askEdges = new Map<string, AskEdge>();
  private askEdgesByAsker = new Map<string, number>();
  private askEdgesByPair = new Map<string, number>();
  private reservedAskSuccessors = new Map<string, string>();
  private messageReceiptRoutes = new Map<string, MessageReceiptRoute>();
  private unprovedReceiptCount = 0;
  private deferredMailboxFlushes = new Set<ConnectedSession>();
  private mailboxFlushScheduled = false;
  private disconnectedSessions = new Map<string, DisconnectedSession>();
  private mailboxMessages: MailboxMessage[] = [];
  private deliveryRecords = new Map<string, DeliveryRecord>();
  private pendingReceipts = new Map<string, PendingReceipt>();
  private connections = new Set<net.Socket>();
  private unregisteredConnections = new Set<net.Socket>();
  private server: net.Server;
  private lastLivenessSweepAt = Date.now();
  private shutdownTimer: NodeJS.Timeout | null = null;
  private readonly askTimeoutMs = getAskTimeoutMs();
  private namespaceOwners = new Map<string, NamespaceOwner>();
  private nextOwnerOrder = 1;
  private extensionStateManager: ExtensionStateManager;

  constructor() {
    ensureIntercomRuntimeDir(INTERCOM_DIR);
    this.prunePendingAskRecords({ removeOrphanedTemps: true });
    this.extensionStateManager = new ExtensionStateManager(INTERCOM_DIR);
    if (typeof LISTEN_TARGET === "string" && process.platform !== "win32") {
      try {
        unlinkSync(LISTEN_TARGET);
      } catch {
        // A clean startup has no stale socket to remove.
      }
    }
    this.server = net.createServer(this.handleConnection.bind(this));
  }

  start(): void {
    const onListening = () => {
      if (typeof LISTEN_TARGET === "string") {
        restrictIntercomRuntimeFile(LISTEN_TARGET);
      } else {
        const address = this.server.address();
        if (!address || typeof address === "string") {
          throw new Error("Intercom TCP broker started without a TCP address");
        }
        const endpoint: BrokerConnectTarget = {
          transport: "tcp",
          host: LISTEN_TARGET.host,
          port: address.port,
          stateId: BROKER_STATE_ID,
        };
        writeFileSync(PORT_PATH, `${JSON.stringify(endpoint)}\n`, { mode: INTERCOM_RUNTIME_FILE_MODE });
        restrictIntercomRuntimeFile(PORT_PATH);
      }
      writeFileSync(PID_PATH, String(process.pid), { mode: INTERCOM_RUNTIME_FILE_MODE });
      restrictIntercomRuntimeFile(PID_PATH);
      console.log(`Intercom broker started (pid: ${process.pid})`);
    };

    if (typeof LISTEN_TARGET === "string") {
      this.server.listen(LISTEN_TARGET, onListening);
    } else {
      this.server.listen({ host: LISTEN_TARGET.host, port: LISTEN_TARGET.port }, onListening);
    }
    process.on("SIGTERM", () => this.shutdown());
    process.on("SIGINT", () => this.shutdown());
    setInterval(() => {
      this.evictSilentSessions();
      if (this.deferredMailboxFlushes.size) this.pruneMessageReceiptRoutes();
    }, LIVENESS_SWEEP_MS).unref();
  }

  // Local pipes/Unix sockets close when their owning process exits. Silence on an
  // open socket only means the client's event loop may be busy (e.g. synchronous
  // tools), not that it died. Keep heartbeat eviction only for TCP, where a dead
  // peer can leave a half-open connection; socket close/error handles local cleanup.
  private evictSilentSessions(): void {
    if (typeof LISTEN_TARGET === "string") return;
    const now = Date.now();
    const sinceLastSweepMs = now - this.lastLivenessSweepAt;
    this.lastLivenessSweepAt = now;
    // A sweep this late means the broker itself was paused (system sleep suspends the
    // broker and its clients together); a missed tick plus 1s covers ordinary timer lag.
    if (sinceLastSweepMs > 2 * LIVENESS_SWEEP_MS + 1000) {
      for (const session of this.sessions.values()) session.lastInboundAt = now;
      return;
    }
    for (const session of this.sessions.values()) {
      if (session.livenessIntervalMs === undefined) continue;
      const silentMs = now - session.lastInboundAt;
      if (silentMs <= session.livenessIntervalMs * LIVENESS_MISSED_INTERVALS) continue;
      console.log(`Dropping session ${session.info.id}: no heartbeat for ${silentMs}ms`);
      session.socket.destroy();
    }
  }

  private handleConnection(socket: net.Socket): void {
    this.connections.add(socket);
    // Lets the OS notice a dead peer on the TCP transport; pipes and Unix sockets ignore it.
    socket.setKeepAlive(true, TCP_KEEPALIVE_DELAY_MS);
    let sessionKey: string | null = null;
    let registrationTimeout: NodeJS.Timeout | null = null;
    const armRegistrationTimeout = () => {
      if (registrationTimeout) {
        clearTimeout(registrationTimeout);
      }
      this.unregisteredConnections.delete(socket);
      this.unregisteredConnections.add(socket);
      this.evictOldestUnregisteredConnections(socket);
      registrationTimeout = setTimeout(() => {
        if (!sessionKey) {
          socket.destroy();
        }
      }, REGISTRATION_TIMEOUT_MS);
      registrationTimeout.unref?.();
    };
    const clearRegistrationTimeout = () => {
      if (registrationTimeout) {
        clearTimeout(registrationTimeout);
        registrationTimeout = null;
      }
      this.unregisteredConnections.delete(socket);
    };
    armRegistrationTimeout();
    const connection: ConnectionState = {
      socket,
      tokens: RATE_LIMIT_CAPACITY,
      lastRefillAt: Date.now(),
    };

    const reader = createMessageReader((msg) => {
      if (!this.consumeToken(connection)) {
        writeMessage(socket, { type: "error", error: "Intercom broker rate limit exceeded" });
        socket.destroy(new Error("Intercom broker rate limit exceeded"));
        return;
      }
      const session = sessionKey ? this.sessions.get(sessionKey) : undefined;
      if (session?.socket === socket) session.lastInboundAt = Date.now();
      this.handleMessage(socket, msg, sessionKey, (id) => {
        sessionKey = id;
        if (id) {
          clearRegistrationTimeout();
        } else {
          armRegistrationTimeout();
        }
      });
    }, (error) => {
      socket.destroy(error);
    });

    socket.on("data", reader);

    socket.on("close", () => {
      clearRegistrationTimeout();
      this.connections.delete(socket);
      this.settlePendingReceiptsForSocket(socket);
      if (sessionKey) {
        const existing = this.sessions.get(sessionKey);
        if (existing?.socket === socket) {
          this.rememberDisconnectedSession(existing);
          this.sessions.delete(sessionKey);
          this.clearMessageReceiptRoutesForSession(sessionKey);
          this.broadcast({ type: "session_left", sessionId: existing.info.id }, sessionKey, existing.scopeId);
          this.recomputeNamespaceOwners();
          this.scheduleShutdownCheck();
        }
      }
    });

    socket.on("error", (error) => {
      console.error("Socket error:", error);
    });
  }

  private evictOldestUnregisteredConnections(currentSocket: net.Socket): void {
    while (this.unregisteredConnections.size > MAX_UNREGISTERED_CONNECTIONS) {
      const [oldest] = this.unregisteredConnections;
      if (!oldest) {
        return;
      }
      if (oldest === currentSocket && this.unregisteredConnections.size === 1) {
        return;
      }
      this.unregisteredConnections.delete(oldest);
      oldest.destroy();
    }
  }

  private consumeToken(connection: ConnectionState, now = Date.now()): boolean {
    const elapsedMs = now - connection.lastRefillAt;
    if (elapsedMs > 0) {
      connection.tokens = Math.min(
        RATE_LIMIT_CAPACITY,
        connection.tokens + elapsedMs * RATE_LIMIT_REFILL_PER_SECOND / 1000,
      );
      connection.lastRefillAt = now;
    }
    if (connection.tokens < 1) {
      return false;
    }
    connection.tokens -= 1;
    return true;
  }

  private scheduleShutdownCheck(delayMs = 5000): void {
    if (this.shutdownTimer) return;

    this.shutdownTimer = setTimeout(() => {
      this.shutdownTimer = null;
      if (this.sessions.size > 0) return;
      const now = Date.now();
      this.pruneMailboxMessages(now);
      // Queued mail keeps the broker up until it is delivered or expires; recheck at the next expiry.
      if (this.mailboxMessages.length > 0) {
        const oldestQueuedAt = Math.min(...this.mailboxMessages.map(entry => entry.queuedAt));
        this.scheduleShutdownCheck(Math.max(oldestQueuedAt + MAILBOX_MESSAGE_RETENTION_MS - now + 1, 1000));
        return;
      }
      console.log("No sessions connected, shutting down");
      this.shutdown();
    }, delayMs);
  }

  private handleMessage(
    socket: net.Socket,
    msg: unknown,
    currentKey: string | null,
    setKey: (key: string | null) => void,
  ): void {
    if (typeof msg !== "object" || msg === null || !("type" in msg) || typeof msg.type !== "string") {
      throw new Error("Invalid client message");
    }

    const clientMessage = msg as { type: string } & Record<string, unknown>;
    const requiresEndpointAuth = typeof LISTEN_TARGET !== "string";
    const hasEndpointAuth = clientMessage.stateId === BROKER_STATE_ID;

    if (clientMessage.type === "health") {
      if (typeof clientMessage.requestId !== "string") {
        throw new Error("Invalid health message");
      }
      if (requiresEndpointAuth && !hasEndpointAuth) {
        throw new Error("Invalid intercom TCP endpoint credentials");
      }
      writeMessage(socket, {
        type: "health_ok",
        requestId: clientMessage.requestId,
        protocol: INTERCOM_PROTOCOL_NAME,
        version: INTERCOM_PROTOCOL_VERSION,
        features: BROKER_FEATURES,
      });
      return;
    }

    if (requiresEndpointAuth && clientMessage.type === "register" && !hasEndpointAuth) {
      throw new Error("Invalid intercom TCP endpoint credentials");
    }

    if (currentKey === null && clientMessage.type !== "register") {
      throw new Error(`Received ${clientMessage.type} before register`);
    }

    switch (clientMessage.type) {
      case "register": {
        if (!isSessionRegistration(clientMessage.session)) {
          throw new Error("Invalid register message");
        }

        if (currentKey) {
          throw new Error("Received duplicate register message");
        }
        
        let id: string = randomUUID();
        if (clientMessage.sessionId !== undefined) {
          if (!isSessionId(clientMessage.sessionId)) {
            throw new Error("Invalid register sessionId");
          }
          id = clientMessage.sessionId;
        }
        const scopeId = normalizeScopeId(clientMessage.scopeId);
        const key = scopedSessionKey(scopeId, id);
        const session = clientMessage.session;
        const extensions = session.extensions;
        if (extensions !== undefined) {
          if (!Array.isArray(extensions) || extensions.length > MAX_EXTENSIONS_PER_SESSION) {
            throw new Error(`Invalid extensions field (maximum ${MAX_EXTENSIONS_PER_SESSION})`);
          }
          for (const extension of extensions) {
            if (!this.validateExtensionCapability(extension)) {
              throw new Error(`Invalid extension capability: ${JSON.stringify(extension)}`);
            }
          }
        }

        this.pruneDisconnectedSessions();
        this.pruneMailboxMessages();
        this.pruneMessageReceiptRoutes();
        const previous = this.sessions.get(key);
        if (!previous && this.sessions.size >= MAX_SESSIONS) {
          writeMessage(socket, { type: "error", error: "Too many registered intercom sessions" });
          socket.destroy();
          break;
        }
        if (previous && previous.info.pid !== session.pid && isProcessAlive(previous.info.pid)) {
          // Another live process holds this id. Keep it; handing the id over makes the
          // two processes evict each other on every reconnect (#155).
          const holder = previous.info;
          writeMessage(socket, {
            type: "error",
            code: SESSION_HELD_ERROR_CODE,
            error: `Intercom session ${id} is held by live process ${holder.pid} in ${holder.cwd}`,
            holder: { pid: holder.pid, cwd: holder.cwd, ...(holder.name !== undefined ? { name: holder.name } : {}) },
          });
          socket.end();
          break;
        }
        if (previous) {
          this.clearMessageReceiptRoutesForSession(key);
          previous.socket.end();
        }
        setKey(key);
        const info: SessionInfo = {
          id,
          endpointEpoch: randomUUID(),
          ...(session.name !== undefined ? { name: session.name } : {}),
          ...(session.runtimeFallbackAlias !== undefined ? { runtimeFallbackAlias: session.runtimeFallbackAlias } : {}),
          cwd: session.cwd,
          model: session.model,
          pid: session.pid,
          startedAt: session.startedAt,
          lastActivity: session.lastActivity,
          ...(session.status !== undefined ? { status: session.status } : {}),
          ...(session.tmuxPane !== undefined ? { tmuxPane: session.tmuxPane } : {}),
          ...(session.herdrPaneId !== undefined ? { herdrPaneId: session.herdrPaneId } : {}),
          ...(session.herdrTerminalId !== undefined ? { herdrTerminalId: session.herdrTerminalId } : {}),
          trustedLocal: typeof LISTEN_TARGET === "string" && process.platform !== "win32",
        };

        const connectedSession: ConnectedSession = {
          socket,
          info,
          mailboxCwd: normalizeCwd(info.cwd),
          key,
          ...(scopeId ? { scopeId } : {}),
          lastPresenceBroadcastAt: Date.now(),
          ownerOrder: previous?.ownerOrder ?? this.nextOwnerOrder++,
          extensions,
          ...(session.herdrSessionPath ? { herdrSessionPath: session.herdrSessionPath } : {}),
          acknowledgesReceipts: session.acknowledgesReceipts === true,
          ...(session.livenessIntervalMs !== undefined ? { livenessIntervalMs: session.livenessIntervalMs } : {}),
          lastInboundAt: Date.now(),
        };
        this.sessions.set(key, connectedSession);
        this.disconnectedSessions.delete(key);
        
        if (this.shutdownTimer) {
          clearTimeout(this.shutdownTimer);
          this.shutdownTimer = null;
        }

        // This must be the first broker message. Older clients ignore the
        // additive features field; newer clients use it to avoid sending
        // extension operations to an older broker.
        writeMessage(socket, {
          type: "registered",
          sessionId: id,
          features: BROKER_FEATURES,
        });
        this.broadcast({ type: "session_joined", session: info }, key, scopeId);

        this.recomputeNamespaceOwners();
        this.flushMailboxForSession(connectedSession);

        if (extensions) {
          for (const ext of extensions) {
            const owner = this.namespaceOwners.get(scopedExtensionKey(scopeId, ext.namespace));
            writeMessage(socket, {
              type: "extension_owner",
              namespace: ext.namespace,
              ...(owner ? { ownerId: owner.sessionId, ownerEpoch: owner.epoch } : {}),
            });
            const state = this.extensionStateManager.loadState(scopedExtensionStateNamespace(scopeId, ext.namespace));
            if (state) {
              writeMessage(socket, {
                type: "extension_state",
                namespace: ext.namespace,
                revision: state.revision,
                payload: state.payload,
              });
            }
          }
        }
        break;
      }

      case "unregister": {
        if (!currentKey) {
          throw new Error("Received unregister before register");
        }
        const existing = this.sessions.get(currentKey);
        if (existing?.socket === socket) {
          this.rememberDisconnectedSession(existing);
          this.sessions.delete(currentKey);
          this.clearMessageReceiptRoutesForSession(currentKey);
          this.broadcast({ type: "session_left", sessionId: existing.info.id }, currentKey, existing.scopeId);
          this.recomputeNamespaceOwners();
          this.scheduleShutdownCheck();
        }
        setKey(null);
        break;
      }

      case "extension_capabilities_update": {
        if (!currentKey) {
          throw new Error("Received extension_capabilities_update before register");
        }
        const session = this.sessions.get(currentKey);
        if (!session || session.socket !== socket) {
          throw new Error("Extension capability session not found");
        }
        const extensions = clientMessage.extensions;
        if (!Array.isArray(extensions) || extensions.length > MAX_EXTENSIONS_PER_SESSION) {
          throw new Error(`Invalid extensions field (maximum ${MAX_EXTENSIONS_PER_SESSION})`);
        }
        for (const extension of extensions) {
          if (!this.validateExtensionCapability(extension)) {
            throw new Error(`Invalid extension capability: ${JSON.stringify(extension)}`);
          }
        }
        session.extensions = extensions;
        this.recomputeNamespaceOwners();
        for (const extension of extensions) {
          const owner = this.namespaceOwners.get(scopedExtensionKey(session.scopeId, extension.namespace));
          writeMessage(socket, {
            type: "extension_owner",
            namespace: extension.namespace,
            ...(owner ? { ownerId: owner.sessionId, ownerEpoch: owner.epoch } : {}),
          });
          const state = this.extensionStateManager.loadState(scopedExtensionStateNamespace(session.scopeId, extension.namespace));
          if (state) {
            writeMessage(socket, {
              type: "extension_state",
              namespace: extension.namespace,
              revision: state.revision,
              payload: state.payload,
            });
          }
        }
        break;
      }

      case "list": {
        if (typeof clientMessage.requestId !== "string") {
          throw new Error("Invalid list message");
        }

        const requester = currentKey ? this.sessions.get(currentKey) : undefined;
        if (!requester || requester.socket !== socket) {
          throw new Error("List session not found");
        }
        const sessions = Array.from(this.sessions.values())
          .filter(session => sameScope(session.scopeId, requester.scopeId))
          .map(s => s.info);
        const requestId = clientMessage.requestId;
        // Resolve all hosted panes from one bounded live snapshot. Never retain
        // the result: moved panes must be re-resolved by the next list request.
        const herdrSessionPaths = new Map(
          Array.from(this.sessions.values())
            .filter(session => sameScope(session.scopeId, requester.scopeId) && session.herdrSessionPath)
            .map(session => [session.info.id, session.herdrSessionPath!] as const),
        );
        void resolveHerdrLocations(sessions, { sessionPaths: herdrSessionPaths })
          .catch((cause) => {
            const detail = cause instanceof Error ? cause.message : String(cause);
            const fallback = sessions.map((session) => {
              const paneId = session.herdrPaneId ?? session.herdrTerminalId;
              return {
                ...session,
                herdrLocation: paneId
                  ? { status: "unavailable" as const, paneId, reason: "command_failed" as const, detail }
                  : { status: "not_hosted" as const },
              };
            });
            return fallback;
          })
          .then((resolvedSessions) => {
            try {
              writeMessage(socket, { type: "sessions", requestId, sessions: resolvedSessions });
            } catch (error) {
              if (!(error instanceof IntercomFrameTooLargeError)) throw error;
              try {
                writeMessage(socket, { type: "sessions", requestId, sessions: [], error: SESSION_LIST_TOO_LARGE_REASON, code: SESSION_LIST_TOO_LARGE_CODE });
              } catch (fallbackError) {
                if (!(fallbackError instanceof IntercomFrameTooLargeError)) throw fallbackError;
                // A legal inbound request ID can itself be too large to echo.
                writeMessage(socket, { type: "error", error: SESSION_LIST_TOO_LARGE_REASON, code: SESSION_LIST_TOO_LARGE_CODE });
              }
            }
          })
          .catch((error) => socket.destroy(error instanceof Error ? error : new Error(String(error))));
        break;
      }

      case "send": {
        if (!currentKey) {
          throw new Error("Received send before register");
        }
        const message = clientMessage.message;
        const messageId = isMessage(message) ? message.id : "unknown";

        if (typeof clientMessage.to !== "string" || !isMessage(message)) {
          this.writeDeliveryFailure(socket, messageId, "Invalid message format", "E_INVALID_MESSAGE");
          break;
        }
        // lateReplyTo is broker-owned: only a late reply demoted below carries it.
        delete message.lateReplyTo;
        const fromSession = this.sessions.get(currentKey);
        if (!fromSession || fromSession.socket !== socket) {
          this.writeDeliveryFailure(socket, message.id, "Sender session not found", "E_SENDER_NOT_FOUND");
          break;
        }

        const brokerReceivedAt = Date.now();
        this.pruneMailboxMessages(brokerReceivedAt);
        this.pruneAskEdges();
        this.pruneMessageReceiptRoutes(brokerReceivedAt);
        const replyEdge = message.replyTo ? this.askEdges.get(message.replyTo) : undefined;

        const hasTargetId = clientMessage.targetId !== undefined;
        const hasTargetEpoch = clientMessage.targetEpoch !== undefined;
        if (
          hasTargetId !== hasTargetEpoch
          || (hasTargetId && (typeof clientMessage.targetId !== "string" || clientMessage.targetId.length === 0))
          || (hasTargetEpoch && (typeof clientMessage.targetEpoch !== "string" || clientMessage.targetEpoch.length === 0))
        ) {
          this.writeDeliveryFailure(socket, message.id, "Exact target requires an id and endpoint epoch", "E_INVALID_TARGET");
          break;
        }
        // An exact ID of a disconnected session wins over a live name or ID
        // prefix, including a live session the client pinned: the client cannot
        // see disconnected sessions.
        const exactId = clientMessage.exactId === true;
        if (exactId && hasTargetId && clientMessage.targetId !== clientMessage.to) {
          this.writeDeliveryFailure(socket, message.id, "Pinned target does not match the requested ID", "E_INVALID_TARGET");
          break;
        }
        const disconnectedTargets = this.findDisconnectedSessions(clientMessage.to, fromSession.scopeId, exactId);
        const disconnectedExact = disconnectedTargets.some((session) => session.info.id === clientMessage.to);
        if (hasTargetId && hasTargetEpoch && !disconnectedExact) {
          const targetId = clientMessage.targetId as string;
          const targetEpoch = clientMessage.targetEpoch as string;
          const fingerprint = messageDeliveryFingerprint(message, targetId, exactId);
          if (this.replayOrReject(socket, currentKey, message.id, fingerprint)) {
            break;
          }
          const targetKey = scopedSessionKey(fromSession.scopeId, targetId);
          const exactTarget = this.sessions.get(targetKey);
          if (!exactTarget) {
            if (this.rejectConflictingMessageId(socket, currentKey, targetKey, message.id, fingerprint)) break;
            this.recordDelivery(currentKey, message.id, fingerprint, "failed", "Session not found", "E_TARGET_NOT_FOUND");
            this.writeDeliveryFailure(socket, message.id, "Session not found", "E_TARGET_NOT_FOUND");
            break;
          }
          if (exactTarget.info.endpointEpoch !== targetEpoch) {
            if (this.rejectConflictingMessageId(socket, currentKey, targetKey, message.id, fingerprint)) break;
            this.recordDelivery(currentKey, message.id, fingerprint, "failed", "Target endpoint changed before delivery", "E_TARGET_REBOUND", true);
            this.writeDeliveryFailure(socket, message.id, "Target endpoint changed before delivery", "E_TARGET_REBOUND", true);
            break;
          }
          clientMessage.to = targetId;
        }

        const targets = disconnectedExact ? [] : this.findSessions(clientMessage.to, fromSession.scopeId, exactId);
        if (targets.length === 1) {
          const target = targets[0];
          const fingerprint = messageDeliveryFingerprint(message, target.info.id, exactId);
          if (this.replayOrReject(socket, currentKey, message.id, fingerprint)) {
            break;
          }
          if (this.rejectConflictingMessageId(socket, currentKey, target.key, message.id, fingerprint)) break;
          if (message.replyTo && !replyEdge && !this.demoteLateReply(message, currentKey, target.key)) {
            this.writeDeliveryFailure(socket, message.id, "Reply target does not match a pending ask", "E_REPLY_TARGET");
            break;
          }
          if (message.supersedes) {
            const supersededRoute = this.messageReceiptRoutes.get(message.supersedes);
            if (!supersededRoute || supersededRoute.from !== currentKey || supersededRoute.to !== target.key) {
              this.writeDeliveryFailure(socket, message.id, "Supersede target does not match a previous message from this sender to this receiver", "E_SUPERSEDE_TARGET");
              break;
            }
          }
          if (replyEdge && (replyEdge.to !== currentKey || replyEdge.from !== target.key)) {
            this.writeDeliveryFailure(socket, message.id, "Reply target does not match the pending ask", "E_REPLY_TARGET");
            break;
          }
          const existingAsk = this.askEdges.get(message.id);
          // replayOrReject above has already checked the fingerprint and handled successful or in-flight retries.
          const retryingAsk = existingAsk?.from === currentKey && existingAsk.to === target.key && message.expectsReply
            && this.deliveryRecords.get(this.deliveryRecordKey(currentKey, message.id))?.state === "unknown";
          if (existingAsk && !retryingAsk) {
            this.writeDeliveryFailure(socket, message.id, "Duplicate pending ask message ID", "E_MESSAGE_ID_REUSE");
            break;
          }
          if (!this.canAdmitReceipt(socket, target, message.id)) break;
          let reservedFor: string | undefined;
          if (message.expectsReply && !retryingAsk) {
            if (this.hasReverseAskEdge(currentKey, target.key, message.replyTo)) {
              this.writeDeliveryFailure(socket, message.id, "Mutual ask refused: target session is already waiting for a reply from this session. Answer its pending ask with reply; a question can go in that reply.", "E_MUTUAL_ASK");
              break;
            }
            const admission = this.admitAsk(currentKey, message.replyTo, target.acknowledgesReceipts);
            if ("failure" in admission) {
              this.writeDeliveryFailure(socket, message.id, admission.failure, "E_ASK_CAPACITY");
              break;
            }
            reservedFor = admission.reservedFor;
          }
          const frame = this.prepareDeliveryFrame(socket, fromSession.info, message, brokerReceivedAt);
          if (!frame) break;
          const newAsk = message.expectsReply && !retryingAsk;
          if (newAsk) {
            try {
              this.addAskEdge(message, fromSession, target, brokerReceivedAt, reservedFor);
            } catch (error) {
              console.error("Failed to persist pending ask:", error);
              this.writeDeliveryFailure(socket, message.id, "Could not save the pending ask", "E_ASK_PERSISTENCE");
              break;
            }
          }
          let written = false;
          try {
            if (message.supersedes) {
              const control: MessageControl = {
                action: "supersede",
                messageId: message.supersedes,
                supersededBy: message.id,
                timestamp: Date.now(),
              };
              writeMessage(target.socket, {
                type: "message_control",
                from: fromSession.info,
                control,
              });
              this.releaseInFlightMailboxEntry(this.messageReceiptRoutes.get(message.supersedes));
              this.updateDeliveryRecord(currentKey, message.supersedes, "failed", `Superseded by ${message.id}`, "E_DELIVERY_SUPERSEDED");
            }
            written = this.writeDeliveryFrame(socket, target.socket, message.id, frame);
          } finally {
            if (newAsk && !written) this.deleteAskEdge(message.id);
          }
          if (!written) break;
          this.setMessageReceiptRoute(message.id, currentKey, target, fingerprint, brokerReceivedAt, message.expectsReply);
          this.completeSocketDelivery(socket, currentKey, fromSession.scopeId, target, message, fingerprint, replyEdge, reservedFor !== undefined);
          break;
        }

        if (targets.length > 1) {
          this.writeDeliveryFailure(socket, message.id, `Multiple sessions named \"${clientMessage.to}\" are connected. Use the session ID instead.`, "E_AMBIGUOUS_TARGET");
          break;
        }

        if (disconnectedTargets.length === 1) {
          const disconnectedTarget = disconnectedTargets[0]!;
          const target = disconnectedTarget.info;
          const fingerprint = messageDeliveryFingerprint(message, target.id, exactId);
          if (this.replayOrReject(socket, currentKey, message.id, fingerprint)) {
            break;
          }
          const liveMailboxTarget = exactId ? null : this.findUniqueLiveSessionForDisconnectedSession(disconnectedTarget, currentKey);
          if (this.rejectConflictingMessageId(socket, currentKey, liveMailboxTarget?.key ?? disconnectedTarget.key, message.id, fingerprint)) break;
          // No late-reply demotion here: a disconnected session's receipt routes are cleared.
          if (message.replyTo && !replyEdge) {
            this.writeDeliveryFailure(socket, message.id, "Reply target does not match a pending ask", "E_REPLY_TARGET");
            break;
          }
          if (message.supersedes) {
            this.writeDeliveryFailure(socket, message.id, "Supersede target is not connected", "E_SUPERSEDE_TARGET");
            break;
          }
          if (replyEdge && (replyEdge.to !== currentKey || replyEdge.from !== disconnectedTarget.key)) {
            this.writeDeliveryFailure(socket, message.id, "Reply target does not match the pending ask", "E_REPLY_TARGET");
            break;
          }
          if (this.askEdges.has(message.id)) {
            this.writeDeliveryFailure(socket, message.id, "Duplicate pending ask message ID", "E_MESSAGE_ID_REUSE");
            break;
          }
          if (message.expectsReply) {
            this.writeDeliveryFailure(socket, message.id, "Target session is not currently connected; blocking asks are not queued", "E_TARGET_DISCONNECTED");
            break;
          }
          const frame = this.prepareDeliveryFrame(socket, fromSession.info, message, brokerReceivedAt);
          if (!frame) break;
          if (liveMailboxTarget) {
            if (!this.canAdmitReceipt(socket, liveMailboxTarget, message.id)) break;
            if (!this.writeDeliveryFrame(socket, liveMailboxTarget.socket, message.id, frame)) break;
            this.setMessageReceiptRoute(message.id, currentKey, liveMailboxTarget, fingerprint, brokerReceivedAt);
            this.completeSocketDelivery(socket, currentKey, fromSession.scopeId, liveMailboxTarget, message, fingerprint, replyEdge);
            break;
          }
          this.queueMailboxMessage(fromSession, disconnectedTarget, message, brokerReceivedAt, exactId, fingerprint);
          this.releaseReplyEdge(message.replyTo, fromSession.scopeId);
          this.recordDelivery(currentKey, message.id, fingerprint, "queued");
          this.writeDeliverySuccess(socket, message.id, "queued");
          break;
        }

        if (disconnectedTargets.length > 1) {
          this.writeDeliveryFailure(socket, message.id, `Multiple disconnected sessions named \"${clientMessage.to}\" can receive queued mail. Use the session ID instead.`, "E_AMBIGUOUS_TARGET");
          break;
        }

        this.writeDeliveryFailure(socket, message.id, "Session not found", "E_TARGET_NOT_FOUND");
        break;
      }

      case "message_receipt": {
        if (!currentKey) {
          throw new Error("Received message_receipt before register");
        }
        if (!isMessageReceipt(clientMessage.receipt)) {
          throw new Error("Invalid message_receipt message");
        }
        this.pruneMessageReceiptRoutes();
        const { receipt } = clientMessage;
        const route = this.messageReceiptRoutes.get(receipt.messageId);
        const receiver = this.sessions.get(currentKey);
        if (route?.to !== currentKey || receiver?.socket !== socket) break;
        const sender = this.sessions.get(route.from);
        const { detail, ...receiptWithoutDetail } = receipt;
        let forwardedDetail = detail;
        let frame: Buffer | undefined;
        try {
          frame = encodeFrame({ type: "message_receipt", from: receiver.info, receipt });
        } catch (error) {
          if (!(error instanceof IntercomFrameTooLargeError)) throw error;
          forwardedDetail = undefined;
          if (detail !== undefined) {
            try {
              frame = encodeFrame({ type: "message_receipt", from: receiver.info, receipt: receiptWithoutDetail });
            } catch (fallbackError) {
              // Diagnostic forwarding must not prevent the receipt from settling delivery.
              if (!(fallbackError instanceof IntercomFrameTooLargeError)) throw fallbackError;
            }
          }
        }
        if (RECEIPT_PROOF_STATUSES.has(receipt.status)) {
          this.releaseReceiptReservation(route);
          if (this.releaseInFlightMailboxEntry(route)) {
            this.updateDeliveryRecord(route.from, receipt.messageId, "socket_delivered");
          } else {
            this.confirmPendingReceipt(this.deliveryRecordKey(route.from, receipt.messageId), socket);
          }
        } else if (receipt.status === "expired") {
          this.rejectDeliveryReceipt(route, receipt.messageId, socket, forwardedDetail ?? "Receiver refused the message", "E_RECEIVER_REFUSED");
        } else if (receipt.status === "cancelled") {
          this.rejectDeliveryReceipt(route, receipt.messageId, socket, "Receiver confirmed cancellation", "E_DELIVERY_CANCELLED");
        } else if (receipt.status === "superseded") {
          this.rejectDeliveryReceipt(route, receipt.messageId, socket, "Receiver confirmed supersession", "E_DELIVERY_SUPERSEDED");
        }
        if (sender && frame) writeFrame(sender.socket, frame);
        break;
      }

      case "cancel_message": {
        if (!currentKey) {
          throw new Error("Received cancel_message before register");
        }
        if (typeof clientMessage.messageId !== "string") {
          throw new Error("Invalid cancel_message message");
        }
        this.pruneMessageReceiptRoutes();
        this.pruneMailboxMessages();
        const sender = this.sessions.get(currentKey);
        const route = this.messageReceiptRoutes.get(clientMessage.messageId);
        const queuedIndex = this.mailboxMessages.findIndex(entry => entry.message.id === clientMessage.messageId && entry.fromKey === currentKey);
        if (queuedIndex >= 0 && !route?.mailboxEntry && sender?.socket === socket) {
          this.mailboxMessages.splice(queuedIndex, 1);
          this.updateDeliveryRecord(currentKey, clientMessage.messageId, "failed", "Sender cancelled the queued delivery", "E_DELIVERY_CANCELLED");
          const edge = this.askEdges.get(clientMessage.messageId);
          if (edge?.from === currentKey) {
            this.deleteAskEdge(clientMessage.messageId);
          }
          writeMessage(socket, { type: "delivered", messageId: clientMessage.messageId });
          break;
        }
        const receiver = route ? this.sessions.get(route.to) : undefined;
        if (route?.from !== currentKey || sender?.socket !== socket || !receiver) {
          writeMessage(socket, {
            type: "delivery_failed",
            messageId: clientMessage.messageId,
            reason: "Message cannot be cancelled by this session",
          });
          break;
        }
        const controlWritten = writeFrame(receiver.socket, encodeFrame({
          type: "message_control",
          from: sender.info,
          control: {
            action: "cancel",
            messageId: clientMessage.messageId,
            timestamp: Date.now(),
          },
        }));
        const edge = this.askEdges.get(clientMessage.messageId);
        if (edge?.from === currentKey) {
          this.deleteAskEdge(clientMessage.messageId);
        }
        this.releaseInFlightMailboxEntry(route);
        this.updateDeliveryRecord(currentKey, clientMessage.messageId, "failed", "Sender cancelled the delivery", "E_DELIVERY_CANCELLED");
        if (controlWritten && !receiver.acknowledgesReceipts && !this.pendingReceipts.has(this.deliveryRecordKey(currentKey, clientMessage.messageId))) {
          this.messageReceiptRoutes.delete(clientMessage.messageId);
        }
        writeMessage(socket, { type: "delivered", messageId: clientMessage.messageId });
        break;
      }

      case "cancel_ask": {
        if (!currentKey) {
          throw new Error("Received cancel_ask before register");
        }
        if (typeof clientMessage.messageId !== "string") {
          throw new Error("Invalid cancel_ask message");
        }
        const session = this.sessions.get(currentKey);
        const edge = this.askEdges.get(clientMessage.messageId);
        if (session?.socket === socket && edge?.from === currentKey) {
          this.deleteAskEdge(clientMessage.messageId);
        }
        break;
      }

      case "presence": {
        if (!currentKey) {
          throw new Error("Received presence before register");
        }
        const session = this.sessions.get(currentKey);
        if (session?.socket === socket) {
          const info = { ...session.info };
          let changed = false;
          if (clientMessage.name !== undefined) {
            if (typeof clientMessage.name !== "string") {
              throw new Error("Invalid presence name");
            }
            if (info.name !== clientMessage.name) {
              info.name = clientMessage.name;
              changed = true;
            }
          }
          if (clientMessage.runtimeFallbackAlias !== undefined) {
            if (typeof clientMessage.runtimeFallbackAlias !== "boolean") {
              throw new Error("Invalid presence runtimeFallbackAlias");
            }
            if (info.runtimeFallbackAlias !== clientMessage.runtimeFallbackAlias) {
              info.runtimeFallbackAlias = clientMessage.runtimeFallbackAlias;
              changed = true;
            }
          }
          if (clientMessage.status !== undefined) {
            if (typeof clientMessage.status !== "string") {
              throw new Error("Invalid presence status");
            }
            if (info.status !== clientMessage.status) {
              info.status = clientMessage.status;
              changed = true;
            }
          }
          if (clientMessage.model !== undefined) {
            if (typeof clientMessage.model !== "string") {
              throw new Error("Invalid presence model");
            }
            if (info.model !== clientMessage.model) {
              info.model = clientMessage.model;
              changed = true;
            }
          }
          // Context-usage fields: a number updates, an explicit null CLEARS (the
          // value is unknown right after a compaction — delete rather than carry
          // the stale-high value forward), undefined leaves the field untouched.
          if (clientMessage.contextPct !== undefined) {
            if (clientMessage.contextPct === null) {
              if (info.contextPct !== undefined) { delete info.contextPct; changed = true; }
            } else if (!Number.isFinite(clientMessage.contextPct)) {
              throw new Error("Invalid presence contextPct");
            } else if (info.contextPct !== clientMessage.contextPct) {
              info.contextPct = clientMessage.contextPct;
              changed = true;
            }
          }
          if (clientMessage.contextTokens !== undefined) {
            if (clientMessage.contextTokens === null) {
              if (info.contextTokens !== undefined) { delete info.contextTokens; changed = true; }
            } else if (!Number.isFinite(clientMessage.contextTokens)) {
              throw new Error("Invalid presence contextTokens");
            } else if (info.contextTokens !== clientMessage.contextTokens) {
              info.contextTokens = clientMessage.contextTokens;
              changed = true;
            }
          }
          if (clientMessage.contextWindow !== undefined) {
            if (clientMessage.contextWindow === null) {
              if (info.contextWindow !== undefined) { delete info.contextWindow; changed = true; }
            } else if (!Number.isFinite(clientMessage.contextWindow)) {
              throw new Error("Invalid presence contextWindow");
            } else if (info.contextWindow !== clientMessage.contextWindow) {
              info.contextWindow = clientMessage.contextWindow;
              changed = true;
            }
          }
          const now = Date.now();
          info.lastActivity = now;
          if (changed || now - session.lastPresenceBroadcastAt >= PRESENCE_HEARTBEAT_MS) {
            if (!this.broadcast({ type: "presence_update", session: info }, currentKey, session.scopeId)) break;
            session.lastPresenceBroadcastAt = now;
          }
          session.info = info;
        }
        break;
      }

      case "extension_publish": {
        this.handleExtensionPublish(socket, currentKey, clientMessage);
        break;
      }

      case "extension_state_commit": {
        this.handleExtensionStateCommit(socket, currentKey, clientMessage);
        break;
      }

      default:
        throw new Error(`Unknown client message type: ${clientMessage.type}`);
    }
  }

  private rememberDisconnectedSession(session: ConnectedSession, now = Date.now()): void {
    this.disconnectedSessions.set(session.key, {
      info: { ...session.info },
      mailboxCwd: session.mailboxCwd,
      key: session.key,
      ...(session.scopeId ? { scopeId: session.scopeId } : {}),
      disconnectedAt: now,
    });
    this.pruneDisconnectedSessions(now);
  }

  private pruneDisconnectedSessions(now = Date.now()): void {
    for (const [sessionId, session] of this.disconnectedSessions) {
      if (now - session.disconnectedAt > DISCONNECTED_SESSION_RETENTION_MS) {
        this.disconnectedSessions.delete(sessionId);
      }
    }
  }

  private pruneMailboxMessages(now = Date.now()): void {
    for (let index = this.mailboxMessages.length - 1; index >= 0; index -= 1) {
      const entry = this.mailboxMessages[index]!;
      if (now - entry.queuedAt > MAILBOX_MESSAGE_RETENTION_MS) {
        if (entry.message.expectsReply) {
          this.deleteAskEdge(entry.message.id);
        }
        this.updateDeliveryRecord(entry.fromKey, entry.message.id, "failed", "Mailbox delivery expired", "E_DELIVERY_EXPIRED");
        if (!this.releaseInFlightMailboxEntry(this.messageReceiptRoutes.get(entry.message.id))) {
          this.mailboxMessages.splice(index, 1);
        }
      }
    }
  }

  private prepareDeliveryFrame(socket: net.Socket, from: SessionInfo, message: Message, brokerReceivedAt: number): Buffer | undefined {
    try {
      return encodeFrame({ type: "message", from, message: { ...message, brokerReceivedAt, brokerDeliveredAt: Date.now() } });
    } catch (error) {
      if (!(error instanceof IntercomFrameTooLargeError)) throw error;
      this.writeDeliveryFailure(socket, message.id, MESSAGE_TOO_LARGE_REASON, "E_MESSAGE_TOO_LARGE");
      return undefined;
    }
  }

  private writeDeliveryFrame(sender: net.Socket, target: net.Socket, messageId: string, frame: Buffer): boolean {
    try {
      if (writeFrame(target, frame)) return true;
    } catch (error) {
      target.destroy(error instanceof Error ? error : new Error(String(error)));
    }
    this.writeDeliveryFailure(sender, messageId, "Target session socket write failed", "E_TARGET_WRITE");
    return false;
  }

  private queueMailboxMessage(from: ConnectedSession, target: DisconnectedSession, message: Message, brokerReceivedAt: number, exactId: boolean, fingerprint: string): void {
    this.pruneMailboxMessages(brokerReceivedAt);
    while (this.mailboxMessages.length >= MAX_MAILBOX_MESSAGES) {
      const evicted = this.mailboxMessages[0]!;
      if (evicted.message.expectsReply) {
        this.deleteAskEdge(evicted.message.id);
      }
      this.updateDeliveryRecord(evicted.fromKey, evicted.message.id, "failed", "Mailbox capacity evicted the delivery", "E_DELIVERY_EVICTED");
      if (!this.releaseInFlightMailboxEntry(this.messageReceiptRoutes.get(evicted.message.id))) {
        this.mailboxMessages.shift();
      }
    }
    this.mailboxMessages.push({
      from: { ...from.info },
      fromMailboxCwd: from.mailboxCwd,
      fromKey: from.key,
      ...(from.scopeId ? { fromScopeId: from.scopeId } : {}),
      target: { ...target.info },
      targetMailboxCwd: target.mailboxCwd,
      targetKey: target.key,
      ...(target.scopeId ? { targetScopeId: target.scopeId } : {}),
      exactId,
      fingerprint,
      message: { ...message, brokerReceivedAt },
      queuedAt: brokerReceivedAt,
    });
  }

  private writeDeliverySuccess(socket: net.Socket, messageId: string, delivery: "socket_delivered" | "queued", demoted?: "late_reply"): void {
    writeMessage(socket, { type: "delivered", messageId, delivery, retryable: false, outcomeKnown: true, ...(demoted ? { demoted } : {}) });
  }

  private writeDeliveryFailure(socket: net.Socket, messageId: string, reason: string, code: string, retryable = false): void {
    writeMessage(socket, { type: "delivery_failed", messageId, reason, delivery: "failed", code, retryable, outcomeKnown: true });
  }

  private releaseReplyEdge(replyTo: string | undefined, scopeId: string | undefined): void {
    if (!replyTo) return;
    if (this.askEdges.has(replyTo)) this.deleteAskEdge(replyTo);
    else this.removePendingAskRecord(replyTo, scopeId);
  }

  // A reply whose ask is gone (expired, cancelled, or already answered) still carries
  // content the asker wants. When this broker delivered that ask from the target to this
  // sender, deliver the reply as a plain message. Without replyTo it cannot resolve a
  // waiter or trigger a "replies"-mode turn, so it is no stronger than a plain send.
  private demoteLateReply(message: Message, fromKey: string, targetKey: string): boolean {
    const replyTo = message.replyTo!;
    const route = this.messageReceiptRoutes.get(replyTo);
    if (!route?.expectsReply || route.from !== targetKey || route.to !== fromKey) return false;
    delete message.replyTo;
    message.lateReplyTo = replyTo;
    return true;
  }

  // A receiver that promised receipts must confirm before the sender hears "delivered":
  // a socket whose process died still accepts writes.
  private completeSocketDelivery(senderSocket: net.Socket, fromKey: string, scopeId: string | undefined, target: ConnectedSession, message: Message, fingerprint: string, replyEdge?: AskEdge, reservesAskSlot = false): void {
    const key = this.deliveryRecordKey(fromKey, message.id);
    const demoted = message.lateReplyTo ? "late_reply" : undefined;
    this.recordDelivery(fromKey, message.id, fingerprint, target.acknowledgesReceipts ? "unknown" : "socket_delivered");
    if (demoted) this.deliveryRecords.get(key)!.demoted = demoted;
    if (!target.acknowledgesReceipts) {
      this.releaseReplyEdge(message.replyTo, scopeId);
      this.writeDeliverySuccess(senderSocket, message.id, "socket_delivered", demoted);
      return;
    }
    const timer = setTimeout(() => {
      this.failPendingReceipt(key, `Receiver did not confirm receipt within ${RECEIPT_TIMEOUT_MS}ms`, "E_RECEIPT_TIMEOUT");
    }, RECEIPT_TIMEOUT_MS);
    timer.unref();
    const askEdge = message.expectsReply ? this.askEdges.get(message.id) : undefined;
    this.pendingReceipts.set(key, {
      senderSocket,
      fromKey,
      messageId: message.id,
      targetSocket: target.socket,
      ...(message.replyTo && replyEdge && !reservesAskSlot ? { answeredAsk: { messageId: message.replyTo, edge: replyEdge } } : {}),
      ...(askEdge ? { askEdge } : {}),
      ...(replyEdge && reservesAskSlot ? { reservedAsk: {
        predecessor: replyEdge,
        route: this.messageReceiptRoutes.get(message.id)!,
      } } : {}),
      ...(demoted ? { demoted } : {}),
      timer,
    });
  }

  private confirmPendingReceipt(key: string, receiverSocket: net.Socket): void {
    const pending = this.pendingReceipts.get(key);
    if (!pending || pending.targetSocket !== receiverSocket) return;
    clearTimeout(pending.timer);
    this.pendingReceipts.delete(key);
    // A cancel or supersede may already have settled the record while the receipt was in flight.
    if (this.deliveryRecords.get(key)?.state === "unknown") {
      this.updateDeliveryRecord(pending.fromKey, pending.messageId, "socket_delivered");
    }
    // Release the answered ask only now, so a retry of an unconfirmed reply still matches it.
    const { askEdge, answeredAsk, reservedAsk } = pending;
    if (!reservedAsk) {
      if (answeredAsk && this.askEdges.get(answeredAsk.messageId) === answeredAsk.edge) {
        this.deleteAskEdge(answeredAsk.messageId);
      }
    } else if (askEdge?.reservedFor !== undefined && this.askEdges.get(pending.messageId) === askEdge) {
      const predecessorId = askEdge.reservedFor;
      if (this.askEdges.get(predecessorId) !== reservedAsk.predecessor) {
        // The predecessor was removed independently. Its slot is no longer shared,
        // but only this successor's proof makes the successor chainable.
        delete askEdge.reservedFor;
      } else if (this.reservedAskSuccessors.get(predecessorId) === pending.messageId) {
        this.deleteAskEdge(predecessorId);
        delete askEdge.reservedFor;
      }
    }
    if (pending.senderSocket.writable) this.writeDeliverySuccess(pending.senderSocket, pending.messageId, "socket_delivered", pending.demoted);
  }

  // A terminal refusal or drop before receipt proof is a known failure, not a timeout.
  private rejectDeliveryReceipt(route: MessageReceiptRoute, messageId: string, receiverSocket: net.Socket, reason: string, code: string): void {
    if (this.releaseInFlightMailboxEntry(route)) {
      this.updateDeliveryRecord(route.from, messageId, "failed", reason, code);
      return;
    }
    const key = this.deliveryRecordKey(route.from, messageId);
    const pending = this.pendingReceipts.get(key);
    if (!pending || pending.targetSocket !== receiverSocket) return;
    clearTimeout(pending.timer);
    this.pendingReceipts.delete(key);
    if (this.deliveryRecords.get(key)?.state === "unknown") {
      this.updateDeliveryRecord(pending.fromKey, pending.messageId, "failed", reason, code);
    }
    this.discardPendingReceiptAsk(pending);
    if (pending.senderSocket.writable) this.writeDeliveryFailure(pending.senderSocket, pending.messageId, reason, code);
  }

  private failPendingReceipt(key: string, reason: string, code: string): void {
    const pending = this.pendingReceipts.get(key);
    if (!pending) return;
    clearTimeout(pending.timer);
    this.pendingReceipts.delete(key);
    // An ordinary unconfirmed ask remains answerable. A reserved successor must
    // release its claim instead, leaving the original question available to retry.
    if (pending.reservedAsk) this.discardPendingReceiptAsk(pending);
    if (pending.senderSocket.writable) {
      writeMessage(pending.senderSocket, { type: "delivery_failed", messageId: pending.messageId, reason, delivery: "unknown", code, retryable: true, outcomeKnown: false });
    }
  }

  private discardPendingReceiptAsk(pending: PendingReceipt): void {
    const { askEdge, reservedAsk, messageId } = pending;
    if (askEdge && this.askEdges.get(messageId) === askEdge) this.deleteAskEdge(messageId);
    if (reservedAsk && this.messageReceiptRoutes.get(messageId) === reservedAsk.route) {
      if (reservedAsk.route.unprovedFingerprint !== undefined) delete reservedAsk.route.expectsReply;
      else this.messageReceiptRoutes.delete(messageId);
    }
  }

  private settlePendingReceiptsForSocket(socket: net.Socket): void {
    for (const [key, pending] of this.pendingReceipts) {
      // A closed sender socket is unwritable, so this reason only ever reaches a live sender.
      if (pending.targetSocket === socket || pending.senderSocket === socket) {
        this.failPendingReceipt(key, "Receiver disconnected before confirming receipt", "E_RECEIVER_DISCONNECTED");
      }
    }
  }

  private deliveryRecordKey(fromSessionId: string, messageId: string): string {
    return JSON.stringify([fromSessionId, messageId]);
  }

  private rejectConflictingMessageId(socket: net.Socket, fromKey: string, targetKey: string, messageId: string, fingerprint: string): boolean {
    const route = this.messageReceiptRoutes.get(messageId);
    const key = this.deliveryRecordKey(fromKey, messageId);
    const record = this.deliveryRecords.get(key);
    const retryingUnproved = route?.unprovedFingerprint === fingerprint && record?.fingerprint === fingerprint
      && (record.state === "unknown" || (record.code === "E_TARGET_REBOUND" && record.retryable));
    // Matching replays were handled first; reserve queued ids before they acquire a receipt route.
    if (
      (route && (route.from !== fromKey || route.to !== targetKey))
      || (route?.unprovedFingerprint !== undefined && !retryingUnproved)
      || this.pendingReceipts.has(key)
      || this.mailboxMessages.some((entry) => entry.message.id === messageId)
    ) {
      this.writeDeliveryFailure(socket, messageId, "Message id is already in use by a live delivery", "E_MESSAGE_ID_REUSE");
      return true;
    }
    return false;
  }

  private replayOrReject(socket: net.Socket, fromSessionId: string, messageId: string, fingerprint: string): boolean {
    this.pruneDeliveryRecords();
    const key = this.deliveryRecordKey(fromSessionId, messageId);
    const record = this.deliveryRecords.get(key);
    if (!record) return false;
    if (record.fingerprint !== fingerprint) {
      this.writeDeliveryFailure(socket, messageId, "Message id was reused with different authored content", "E_MESSAGE_ID_REUSE");
      return true;
    }
    if (record.state === "unknown") {
      const pending = this.pendingReceipts.get(key);
      if (pending) {
        // The receipt is still in flight; its outcome answers this retry.
        pending.senderSocket = socket;
        return true;
      }
      // Receivers drop duplicate message ids, so a retry of an unconfirmed delivery is safe.
      return false;
    }
    if (record.code === "E_TARGET_REBOUND" && record.retryable) {
      return false;
    }
    if (record.state === "socket_delivered" || record.state === "queued") {
      this.writeDeliverySuccess(socket, messageId, record.state, record.demoted);
    } else {
      this.writeDeliveryFailure(socket, messageId, record.reason ?? "Previous delivery failed", record.code ?? "E_DELIVERY_FAILED", record.retryable);
    }
    return true;
  }

  private recordDelivery(fromSessionId: string, messageId: string, fingerprint: string, state: DeliveryState, reason?: string, code?: string, retryable = false): void {
    this.pruneDeliveryRecords();
    const key = this.deliveryRecordKey(fromSessionId, messageId);
    if (!this.deliveryRecords.has(key) && this.deliveryRecords.size >= MAX_DELIVERY_RECORDS) {
      // Queued records are bounded by the smaller mailbox cap and leave with their entries.
      for (const [oldest, record] of this.deliveryRecords) {
        if (record.state === "queued") continue;
        this.deliveryRecords.delete(oldest);
        break;
      }
    }
    this.deliveryRecords.set(key, {
      fingerprint,
      state,
      ...(reason ? { reason } : {}),
      ...(code ? { code } : {}),
      retryable,
      createdAt: Date.now(),
    });
  }

  private pruneDeliveryRecords(now = Date.now()): void {
    for (const [key, record] of this.deliveryRecords) {
      if (record.state !== "queued" && now - record.createdAt > DELIVERY_RECORD_RETENTION_MS) this.deliveryRecords.delete(key);
    }
  }

  private updateDeliveryRecord(fromSessionId: string, messageId: string, state: DeliveryState, reason?: string, code?: string): void {
    const record = this.deliveryRecords.get(this.deliveryRecordKey(fromSessionId, messageId));
    if (!record) return;
    if (record.state === "queued" && state !== "queued") record.createdAt = Date.now();
    record.state = state;
    record.reason = reason;
    record.code = code;
    record.retryable = false;
  }

  private releaseInFlightMailboxEntry(route: MessageReceiptRoute | undefined): boolean {
    if (!route?.mailboxEntry) return false;
    const index = this.mailboxMessages.indexOf(route.mailboxEntry);
    if (index >= 0) this.mailboxMessages.splice(index, 1);
    // Keep a normal receipt route: especially after a drop, a late receipt must not match another delivery.
    delete route.mailboxEntry;
    if (route.unprovedFingerprint === undefined) route.createdAt = Date.now();
    return true;
  }

  private flushMailboxForSession(session: ConnectedSession, now = Date.now()): void {
    this.deferredMailboxFlushes.delete(session);
    this.pruneMailboxMessages(now);
    const sessionName = session.info.name?.toLowerCase();
    const uniqueMailboxIdentity = this.findLiveSessionsSharingMailboxIdentity(session).length === 1;

    for (let index = 0; index < this.mailboxMessages.length;) {
      const entry = this.mailboxMessages[index]!;
      if (!sameScope(entry.targetScopeId, session.scopeId) || this.messageReceiptRoutes.get(entry.message.id)?.unprovedFingerprint !== undefined) {
        index += 1;
        continue;
      }
      const matchesId = entry.targetKey === session.key;
      const matchesSenderIdentity = Boolean(
        sessionName
        && sameScope(entry.fromScopeId, session.scopeId)
        && entry.from.name?.toLowerCase() === sessionName
        && entry.fromMailboxCwd === session.mailboxCwd,
      );
      const matchesUniqueName = Boolean(
        !entry.exactId
        && uniqueMailboxIdentity
        && sessionName
        && !matchesSenderIdentity
        && !entry.target.runtimeFallbackAlias
        && entry.target.name?.toLowerCase() === sessionName
        && entry.targetMailboxCwd === session.mailboxCwd,
      );
      if (!matchesId && !matchesUniqueName) {
        index += 1;
        continue;
      }
      if (session.acknowledgesReceipts && this.unprovedReceiptCount >= MAX_DELIVERY_RECORDS) {
        this.deferredMailboxFlushes.add(session);
        return;
      }
      // The only bulk write to one socket: pace it so a large mailbox cannot trip writeMessage's queue cap.
      if (session.socket.writableLength >= MAX_FRAME_BYTES) {
        session.socket.once("drain", () => {
          if (this.sessions.get(session.key) === session) this.flushMailboxForSession(session);
        });
        return;
      }

      const deliveredAt = Date.now();
      try {
        const deliveredMessage: Message = { ...entry.message, brokerDeliveredAt: deliveredAt };
        const frame = encodeFrame({ type: "message", from: entry.from, message: deliveredMessage });
        if (!writeFrame(session.socket, frame)) return;
      } catch (error) {
        if (!(error instanceof IntercomFrameTooLargeError)) throw error;
        this.mailboxMessages.splice(index, 1);
        this.updateDeliveryRecord(entry.fromKey, entry.message.id, "failed", MESSAGE_TOO_LARGE_REASON, "E_MESSAGE_TOO_LARGE");
        continue;
      }
      this.setMessageReceiptRoute(entry.message.id, entry.fromKey, session, entry.fingerprint, deliveredAt, false, entry);
      if (session.acknowledgesReceipts) {
        index += 1;
      } else {
        this.mailboxMessages.splice(index, 1);
        this.updateDeliveryRecord(entry.fromKey, entry.message.id, "socket_delivered");
      }
    }
  }

  private askPairKey(from: string, to: string): string {
    return JSON.stringify([from, to]);
  }

  private countAskEdge(counts: Map<string, number>, key: string, change: 1 | -1): void {
    const count = (counts.get(key) ?? 0) + change;
    if (count > 0) counts.set(key, count);
    else counts.delete(key);
  }

  private addAskEdge(message: Message, from: ConnectedSession, to: ConnectedSession, createdAt: number, reservedFor?: string): void {
    this.writePendingAskRecord(message, from, to.info, createdAt);
    this.askEdges.set(message.id, { from: from.key, to: to.key, scopeId: from.scopeId, createdAt, reservedFor });
    if (reservedFor !== undefined) this.reservedAskSuccessors.set(reservedFor, message.id);
    this.countAskEdge(this.askEdgesByAsker, from.key, 1);
    this.countAskEdge(this.askEdgesByPair, this.askPairKey(from.key, to.key), 1);
  }

  private deleteAskEdge(messageId: string): void {
    const edge = this.askEdges.get(messageId);
    if (!edge) return;
    this.askEdges.delete(messageId);
    if (edge.reservedFor !== undefined && this.reservedAskSuccessors.get(edge.reservedFor) === messageId) {
      this.reservedAskSuccessors.delete(edge.reservedFor);
    }
    // Stop counting the pair as sharing a slot, without promoting the successor.
    this.reservedAskSuccessors.delete(messageId);
    this.countAskEdge(this.askEdgesByAsker, edge.from, -1);
    this.countAskEdge(this.askEdgesByPair, this.askPairKey(edge.from, edge.to), -1);
    this.removePendingAskRecord(messageId, edge.scopeId);
  }

  private hasReverseAskEdge(from: string, to: string, replyTo?: string): boolean {
    const count = this.askEdgesByPair.get(this.askPairKey(to, from)) ?? 0;
    const answered = replyTo ? this.askEdges.get(replyTo) : undefined;
    return count > (answered?.from === to && answered.to === from ? 1 : 0);
  }

  private admitAsk(from: string, replyTo: string | undefined, targetAcknowledgesReceipts: boolean): { reservedFor?: string } | { failure: string } {
    const globalFailure = "Too many pending intercom asks";
    if ((this.askEdgesByAsker.get(from) ?? 0) >= MAX_PENDING_ASK_EDGES_PER_SESSION) {
      return { failure: "Too many pending intercom asks from this session" };
    }
    const answering = replyTo === undefined ? undefined : this.askEdges.get(replyTo);
    if (answering?.reservedFor !== undefined || (replyTo !== undefined && this.reservedAskSuccessors.has(replyTo))) {
      return { failure: globalFailure };
    }
    // An answered ask and its one reserved successor share a slot until receipt proof.
    // This bounds the number of live physical edges to twice the logical cap.
    if (this.askEdges.size - this.reservedAskSuccessors.size < MAX_PENDING_ASK_EDGES) return {};
    if (answering && targetAcknowledgesReceipts) return { reservedFor: replyTo };
    return { failure: globalFailure };
  }

  private pruneAskEdges(now = Date.now()): void {
    this.prunePendingAskRecords({ now });
    for (const [messageId, edge] of this.askEdges) {
      if (now - edge.createdAt > this.askTimeoutMs) {
        this.deleteAskEdge(messageId);
      }
    }
  }

  private clearAskEdgesForSession(sessionKey: string): void {
    for (const [messageId, edge] of this.askEdges) {
      if (edge.from === sessionKey || edge.to === sessionKey) {
        this.deleteAskEdge(messageId);
      }
    }
  }

  private writePendingAskRecord(message: Message, from: ConnectedSession, target: SessionInfo, createdAt: number): void {
    const record: PendingAskRecord = {
      askId: message.id,
      messageId: message.id,
      asker: { sessionId: from.info.id, name: from.info.name ?? null },
      target: { sessionId: target.id, name: target.name ?? null },
      question: message.content.text,
      createdAt,
      expiresAt: createdAt + this.askTimeoutMs,
    };
    const filePath = pendingAskRecordPath(message.id, from.scopeId);
    const dir = dirname(filePath);
    ensurePendingAskRecordDir(dir);
    const tempPath = join(dir, `.tmp.${process.pid}.${randomUUID()}`);
    try {
      writeFileSync(tempPath, `${JSON.stringify(record, null, 2)}\n`, { mode: INTERCOM_RUNTIME_FILE_MODE, flag: "wx" });
      restrictIntercomRuntimeFile(tempPath);
      renameSync(tempPath, filePath);
    } finally {
      rmSync(tempPath, { force: true });
    }
  }

  private removePendingAskRecord(messageId: string, scopeId?: string): void {
    try {
      unlinkSync(pendingAskRecordPath(messageId, scopeId));
    } catch (error) {
      if (!isRecord(error) || error.code !== "ENOENT") {
        throw error;
      }
    }
  }

  private prunePendingAskRecords({ now = Date.now(), removeOrphanedTemps = false }: { now?: number; removeOrphanedTemps?: boolean } = {}): void {
    ensurePendingAskRecordDir(PENDING_ASKS_DIR);
    this.prunePendingAskRecordDir(PENDING_ASKS_DIR, now, removeOrphanedTemps);
  }

  private prunePendingAskRecordDir(dir: string, now: number, removeOrphanedTemps: boolean): void {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      const filePath = join(dir, entry.name);
      if (filePath === SCOPED_PENDING_ASKS_DIR && entry.isDirectory()) {
        this.prunePendingAskRecordDir(filePath, now, removeOrphanedTemps);
      }
      if (!entry.isFile()) continue;
      if (!entry.name.endsWith(".json")) {
        if (removeOrphanedTemps && pendingAskTempWriterIsGone(entry.name)) rmSync(filePath, { force: true });
        continue;
      }
      let parsed: unknown;
      try {
        parsed = JSON.parse(readFileSync(filePath, "utf-8"));
      } catch {
        unlinkSync(filePath);
        continue;
      }
      if (!isPendingAskRecord(parsed) || now > parsed.expiresAt) {
        unlinkSync(filePath);
      }
    }
  }

  private canAdmitReceipt(socket: net.Socket, target: ConnectedSession, messageId: string): boolean {
    if (!target.acknowledgesReceipts || this.unprovedReceiptCount < MAX_DELIVERY_RECORDS
      || this.messageReceiptRoutes.get(messageId)?.unprovedFingerprint !== undefined) return true;
    this.writeDeliveryFailure(socket, messageId, "Too many deliveries awaiting receipt proof", "E_RECEIPT_CAPACITY");
    return false;
  }

  private setMessageReceiptRoute(messageId: string, from: string, target: ConnectedSession, fingerprint: string, now: number, expectsReply = false, mailboxEntry?: MailboxMessage): void {
    const previous = this.messageReceiptRoutes.get(messageId);
    const retrying = previous?.unprovedFingerprint !== undefined;
    if (target.acknowledgesReceipts && !retrying) this.unprovedReceiptCount += 1;
    this.messageReceiptRoutes.set(messageId, {
      from,
      to: target.key,
      ...(expectsReply ? { expectsReply: true } : {}),
      ...(target.acknowledgesReceipts ? { unprovedFingerprint: fingerprint, ...(mailboxEntry ? { mailboxEntry } : {}) } : {}),
      createdAt: retrying ? previous.createdAt : now,
    });
  }

  private releaseReceiptReservation(route: MessageReceiptRoute): void {
    if (route.unprovedFingerprint === undefined) return;
    delete route.unprovedFingerprint;
    this.unprovedReceiptCount -= 1;
    if (!this.deferredMailboxFlushes.size || this.mailboxFlushScheduled) return;
    this.mailboxFlushScheduled = true;
    queueMicrotask(() => {
      this.mailboxFlushScheduled = false;
      for (const session of [...this.deferredMailboxFlushes]) {
        if (this.unprovedReceiptCount >= MAX_DELIVERY_RECORDS) break;
        this.flushMailboxForSession(session);
      }
    });
  }

  private pruneMessageReceiptRoutes(now = Date.now()): void {
    for (const [messageId, route] of this.messageReceiptRoutes) {
      if (now - route.createdAt > MESSAGE_RECEIPT_ROUTE_RETENTION_MS) {
        this.messageReceiptRoutes.delete(messageId);
        this.releaseReceiptReservation(route);
      }
    }
  }

  private clearMessageReceiptRoutesForSession(sessionKey: string): void {
    for (const session of this.deferredMailboxFlushes) {
      if (session.key === sessionKey) this.deferredMailboxFlushes.delete(session);
    }
    for (const [messageId, route] of this.messageReceiptRoutes) {
      if (route.to === sessionKey || (route.from === sessionKey && route.unprovedFingerprint === undefined)) {
        this.messageReceiptRoutes.delete(messageId);
        this.releaseReceiptReservation(route);
      }
    }
  }

  private findSessions(nameOrId: string, scopeId: string | undefined, exactId: boolean): ConnectedSession[] {
    const byId = this.sessions.get(scopedSessionKey(scopeId, nameOrId));
    if (byId || exactId) return byId ? [byId] : [];

    const lowerName = nameOrId.toLowerCase();
    const byName = Array.from(this.sessions.values()).filter(session => sameScope(session.scopeId, scopeId) && session.info.name?.toLowerCase() === lowerName);
    if (byName.length > 0) {
      return byName;
    }

    return Array.from(this.sessions.entries())
      .filter(([, session]) => sameScope(session.scopeId, scopeId) && session.info.id.startsWith(nameOrId))
      .map(([, session]) => session);
  }

  private findDisconnectedSessions(nameOrId: string, scopeId: string | undefined, exactId: boolean): DisconnectedSession[] {
    this.pruneDisconnectedSessions();
    const byId = this.disconnectedSessions.get(scopedSessionKey(scopeId, nameOrId));
    if (byId || exactId) return byId ? [byId] : [];

    const lowerName = nameOrId.toLowerCase();
    const byName = Array.from(this.disconnectedSessions.values()).filter(session => sameScope(session.scopeId, scopeId) && session.info.name?.toLowerCase() === lowerName);
    if (byName.length > 0) {
      return byName;
    }

    return Array.from(this.disconnectedSessions.entries())
      .filter(([, session]) => sameScope(session.scopeId, scopeId) && session.info.id.startsWith(nameOrId))
      .map(([, session]) => session);
  }

  private findUniqueLiveSessionForDisconnectedSession(disconnected: DisconnectedSession, senderKey?: string): ConnectedSession | null {
    const matches = this.findLiveSessionsSharingMailboxIdentity(disconnected)
      .filter((session) => session.key !== senderKey);
    return matches.length === 1 ? matches[0]! : null;
  }

  /**
   * Mailbox identity is an explicit name plus directory, never name alone. A
   * runtime fallback alias is derived from the session id rather than chosen as
   * a durable identity, so it must not transfer mail to another process. This
   * also prevents two unnamed UUIDv7 sessions started close together from
   * inheriting each other's mailbox through a shared short alias.
   *
   * Compare registration-time resolutions so different spellings of the same
   * directory match without following a symlink moved since registration.
   */
  private findLiveSessionsSharingMailboxIdentity(sessionInfo: ConnectedSession | DisconnectedSession): ConnectedSession[] {
    const lowerName = sessionInfo.info.name?.toLowerCase();
    if (!lowerName || sessionInfo.info.runtimeFallbackAlias) {
      return [];
    }
    return Array.from(this.sessions.values()).filter(session =>
      sameScope(session.scopeId, sessionInfo.scopeId)
      && !session.info.runtimeFallbackAlias
      && session.info.name?.toLowerCase() === lowerName
      && session.mailboxCwd === sessionInfo.mailboxCwd
    );
  }

  private broadcast(msg: BrokerMessage, exclude?: string, scopeId?: string): boolean {
    let frame: Buffer;
    try {
      frame = encodeFrame(msg);
    } catch (error) {
      if (!(error instanceof IntercomFrameTooLargeError)) throw error;
      return false;
    }
    for (const [id, session] of this.sessions) {
      if (id !== exclude && sameScope(session.scopeId, scopeId)) {
        try {
          writeFrame(session.socket, frame);
        } catch (error) {
          session.socket.destroy(error instanceof Error ? error : new Error(String(error)));
        }
      }
    }
    return true;
  }

  private validateExtensionCapability(cap: unknown): cap is ExtensionCapability {
    if (typeof cap !== "object" || cap === null) {
      return false;
    }
    const c = cap as Record<string, unknown>;
    if (typeof c.namespace !== "string" || typeof c.ownerEligible !== "boolean") {
      return false;
    }
    return this.validateNamespace(c.namespace);
  }

  private validateNamespace(ns: string): boolean {
    // ^[a-z0-9][a-z0-9._/-]{0,63}$
    if (ns.length === 0 || ns.length > 64) {
      return false;
    }
    if (!/^[a-z0-9]/.test(ns)) {
      return false;
    }
    if (!/^[a-z0-9][a-z0-9._/-]*$/.test(ns)) {
      return false;
    }
    return true;
  }

  private recomputeNamespaceOwners(): void {
    const namespaces = new Map<string, { namespace: string; scopeId?: string }>();
    for (const [key, owner] of this.namespaceOwners) {
      namespaces.set(key, {
        namespace: owner.namespace,
        ...(owner.scopeId ? { scopeId: owner.scopeId } : {}),
      });
    }
    for (const session of this.sessions.values()) {
      for (const extension of session.extensions ?? []) {
        namespaces.set(scopedExtensionKey(session.scopeId, extension.namespace), {
          namespace: extension.namespace,
          ...(session.scopeId ? { scopeId: session.scopeId } : {}),
        });
      }
    }

    // For each namespace, elect owner by (startedAt, sessionId).
    for (const [namespaceKey, scopedNamespace] of namespaces) {
      const { namespace, scopeId } = scopedNamespace;
      const candidates: Array<{ sessionKey: string; session: ConnectedSession }> = [];
      for (const [sessionKey, session] of this.sessions) {
        if (session.extensions) {
          const hasNamespace = session.extensions.some(
            (ext) => sameScope(session.scopeId, scopeId) && ext.namespace === namespace && ext.ownerEligible
          );
          if (hasNamespace) {
            candidates.push({ sessionKey, session });
          }
        }
      }

      if (candidates.length === 0) {
        if (this.namespaceOwners.delete(namespaceKey)) {
          for (const session of this.sessions.values()) {
            const isCapable = sameScope(session.scopeId, scopeId)
              && session.extensions?.some((extension) => extension.namespace === namespace);
            if (isCapable) {
              writeMessage(session.socket, { type: "extension_owner", namespace });
            }
          }
        }
        continue;
      }

      // Use broker-owned registration order so clients cannot seize authority
      // by backdating their advertised session start time. Stable-ID socket
      // replacements preserve the original order.
      candidates.sort((a, b) => {
        if (a.session.ownerOrder !== b.session.ownerOrder) {
          return a.session.ownerOrder - b.session.ownerOrder;
        }
        return a.session.info.id.localeCompare(b.session.info.id);
      });

      const winner = candidates[0];
      const existing = this.namespaceOwners.get(namespaceKey);

      const ownerChanged = !existing || existing.sessionKey !== winner.sessionKey;
      const socketChanged = existing && existing.socket !== winner.session.socket;

      if (ownerChanged || socketChanged) {
        const epoch = randomUUID();
        this.namespaceOwners.set(namespaceKey, {
          namespace,
          sessionKey: winner.sessionKey,
          sessionId: winner.session.info.id,
          socket: winner.session.socket,
          epoch,
          ...(scopeId ? { scopeId } : {}),
        });

        for (const session of this.sessions.values()) {
          if (session.extensions?.length) {
            const isCapable = sameScope(session.scopeId, scopeId)
              && session.extensions.some((ext) => ext.namespace === namespace);
            if (isCapable) {
              writeMessage(session.socket, {
                type: "extension_owner",
                namespace,
                ownerId: winner.session.info.id,
                ownerEpoch: epoch,
              });
            }
          }
        }
      }
    }
  }

  private handleExtensionPublish(
    socket: net.Socket,
    currentKey: string | null,
    msg: Record<string, unknown>
  ): void {
    if (!currentKey) {
      throw new Error("Received extension_publish before register");
    }

    const session = this.sessions.get(currentKey);
    if (!session || session.socket !== socket) {
      writeMessage(socket, { type: "error", error: "Session not found" });
      return;
    }

    if (!session.extensions?.length) {
      writeMessage(socket, { type: "error", error: "Session has not advertised extension capability" });
      return;
    }

    const namespace = msg.namespace;
    const audience = msg.audience;
    const ownerOnly = msg.ownerOnly === true;
    const ownerEpoch = msg.ownerEpoch;
    const payload = msg.payload;

    if (typeof namespace !== "string" || !this.validateNamespace(namespace)) {
      writeMessage(socket, { type: "error", error: "Invalid namespace" });
      return;
    }

    if (audience !== "owner" && audience !== "capable") {
      writeMessage(socket, { type: "error", error: "Invalid audience" });
      return;
    }

    const payloadSize = serializedPayloadSize(payload);
    if (payloadSize === null || payloadSize > MAX_EXTENSION_MESSAGE_BYTES) {
      writeMessage(socket, { type: "error", error: "Invalid extension payload or payload exceeds 16 KiB limit" });
      return;
    }

    // Verify sender has capability for this namespace
    const hasCapability = session.extensions?.some((ext) => ext.namespace === namespace);
    if (!hasCapability) {
      writeMessage(socket, { type: "error", error: "Sender does not have capability for this namespace" });
      return;
    }

    const owner = this.namespaceOwners.get(scopedExtensionKey(session.scopeId, namespace));
    if ((audience === "owner" || ownerOnly) && !owner) {
      writeMessage(socket, { type: "error", error: "No owner for this namespace" });
      return;
    }

    // For owner-only messages, validate exact socket and epoch
    if (ownerOnly && owner) {
      if (typeof ownerEpoch !== "string") {
        writeMessage(socket, { type: "error", error: "ownerEpoch required for owner-only messages" });
        return;
      }
      if (currentKey !== owner.sessionKey || socket !== owner.socket || ownerEpoch !== owner.epoch) {
        writeMessage(socket, { type: "error", error: "Owner validation failed" });
        return;
      }
    }

    // Route message to appropriate audience
    for (const [recipientId, recipientSession] of this.sessions) {
      if (!sameScope(recipientSession.scopeId, session.scopeId)) {
        continue;
      }
      if (!recipientSession.extensions?.length) {
        continue;
      }

      const isCapable = recipientSession.extensions.some((ext) => ext.namespace === namespace);
      if (!isCapable) {
        continue;
      }

      const shouldReceive =
        audience === "capable" ||
        (audience === "owner" && owner !== undefined &&
          recipientId === owner.sessionKey &&
          recipientSession.socket === owner.socket);

      if (shouldReceive) {
        writeMessage(recipientSession.socket, {
          type: "extension_message",
          namespace,
          fromSessionId: session.info.id,
          ...(owner ? { ownerId: owner.sessionId, ownerEpoch: owner.epoch } : {}),
          payload,
        });
      }
    }
  }

  private handleExtensionStateCommit(
    socket: net.Socket,
    currentKey: string | null,
    msg: Record<string, unknown>
  ): void {
    if (!currentKey) {
      throw new Error("Received extension_state_commit before register");
    }

    const session = this.sessions.get(currentKey);
    if (!session || session.socket !== socket) {
      writeMessage(socket, {
        type: "extension_state_result",
        namespace: String(msg.namespace || ""),
        committed: false,
        revision: 0,
        reason: "Session not found",
      });
      return;
    }

    if (!session.extensions?.length) {
      writeMessage(socket, {
        type: "extension_state_result",
        namespace: String(msg.namespace || ""),
        committed: false,
        revision: 0,
        reason: "Session has not advertised extension capability",
      });
      return;
    }

    const namespace = msg.namespace;
    const ownerEpoch = msg.ownerEpoch;
    const expectedRevision = msg.expectedRevision;
    const payload = msg.payload;

    if (typeof namespace !== "string" || !this.validateNamespace(namespace)) {
      writeMessage(socket, {
        type: "extension_state_result",
        namespace: String(namespace),
        committed: false,
        revision: 0,
        reason: "Invalid namespace",
      });
      return;
    }
    const stateNamespace = scopedExtensionStateNamespace(session.scopeId, namespace);

    if (typeof ownerEpoch !== "string") {
      writeMessage(socket, {
        type: "extension_state_result",
        namespace,
        committed: false,
        revision: this.extensionStateManager.getCurrentRevision(stateNamespace),
        reason: "Invalid ownerEpoch",
      });
      return;
    }

    if (typeof expectedRevision !== "number" || !Number.isSafeInteger(expectedRevision) || expectedRevision < 0) {
      writeMessage(socket, {
        type: "extension_state_result",
        namespace,
        committed: false,
        revision: this.extensionStateManager.getCurrentRevision(stateNamespace),
        reason: "Invalid expectedRevision",
      });
      return;
    }

    const payloadSize = serializedPayloadSize(payload);
    if (payloadSize === null || payloadSize > MAX_EXTENSION_STATE_BYTES) {
      writeMessage(socket, {
        type: "extension_state_result",
        namespace,
        committed: false,
        revision: this.extensionStateManager.getCurrentRevision(stateNamespace),
        reason: "Invalid extension state or payload exceeds 64 KiB limit",
      });
      return;
    }

    // Verify sender has capability for this namespace
    const hasCapability = session.extensions?.some((ext) => ext.namespace === namespace);
    if (!hasCapability) {
      writeMessage(socket, {
        type: "extension_state_result",
        namespace,
        committed: false,
        revision: this.extensionStateManager.getCurrentRevision(stateNamespace),
        reason: "Sender does not have capability for this namespace",
      });
      return;
    }

    const owner = this.namespaceOwners.get(scopedExtensionKey(session.scopeId, namespace));
    if (!owner) {
      writeMessage(socket, {
        type: "extension_state_result",
        namespace,
        committed: false,
        revision: this.extensionStateManager.getCurrentRevision(stateNamespace),
        reason: "No owner for this namespace",
      });
      return;
    }

    // Validate owner, socket, and epoch
    if (currentKey !== owner.sessionKey || socket !== owner.socket || ownerEpoch !== owner.epoch) {
      writeMessage(socket, {
        type: "extension_state_result",
        namespace,
        committed: false,
        revision: this.extensionStateManager.getCurrentRevision(stateNamespace),
        reason: "Owner validation failed",
      });
      return;
    }

    const result = this.extensionStateManager.commitState(stateNamespace, expectedRevision, payload);

    // Send result to committer
    writeMessage(socket, {
      type: "extension_state_result",
      namespace,
      committed: result.committed,
      revision: result.revision,
      reason: result.reason,
    });

    // If committed, broadcast new state to all capable sessions
    if (result.committed) {
      for (const recipientSession of this.sessions.values()) {
        if (!sameScope(recipientSession.scopeId, session.scopeId)) {
          continue;
        }
        if (!recipientSession.extensions?.length) {
          continue;
        }

        const isCapable = recipientSession.extensions.some((ext) => ext.namespace === namespace);
        if (isCapable) {
          writeMessage(recipientSession.socket, {
            type: "extension_state",
            namespace,
            revision: result.revision,
            payload,
          });
        }
      }
    }
  }

  private shutdown(): void {
    console.log("Broker shutting down");
    for (const session of this.sessions.values()) {
      session.socket.end();
    }
    this.sessions.clear();
    this.askEdges.clear();
    this.askEdgesByAsker.clear();
    this.askEdgesByPair.clear();
    this.reservedAskSuccessors.clear();
    this.messageReceiptRoutes.clear();
    this.deferredMailboxFlushes.clear();
    this.disconnectedSessions.clear();
    this.mailboxMessages.length = 0;
    if (typeof LISTEN_TARGET === "string" && process.platform !== "win32") {
      try {
        unlinkSync(LISTEN_TARGET);
      } catch {
        // The socket may already be gone if shutdown started after a disconnect.
      }
    }
    try {
      unlinkSync(PORT_PATH);
    } catch {
      // The TCP endpoint file only exists when opt-in TCP transport is active.
    }
    try {
      unlinkSync(PID_PATH);
    } catch {
      // The PID file may already be gone if startup never completed.
    }
    this.server.close();
    process.exit(0);
  }
}

await assertNoLiveBroker(PID_PATH);
new IntercomBroker().start();
