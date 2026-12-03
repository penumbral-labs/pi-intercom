import test, { type TestContext } from "node:test";
import assert from "node:assert/strict";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, symlinkSync, writeFileSync } from "node:fs";
import path from "node:path";
import { tmpdir } from "node:os";
import { createHash } from "node:crypto";
import { EventEmitter, once } from "node:events";
import { createServer, Socket } from "node:net";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { fileURLToPath, pathToFileURL } from "node:url";
import type { Component, TuiMouseEvent } from "@earendil-works/pi-tui";
import type { MessageRenderer } from "@earendil-works/pi-coding-agent";
import { createMessageReader, encodeFrame, MAX_FRAME_BYTES, writeMessage } from "./broker/framing.ts";
import type { BrokerMessage, ClientMessage, Message, SessionInfo } from "./types.ts";
import type { SendResult } from "./broker/client.ts";
import {
  INTERCOM_EXTENSION_REGISTER_EVENT,
  INTERCOM_OUTBOX_REQUEST_EVENT,
  INTERCOM_OUTBOX_RESULT_EVENT,
  INTERCOM_SESSION_IDENTITY_EVENT,
  type IntercomExtensionChannel,
  type IntercomExtensionEvent,
  type IntercomOutboxResultV1,
  type IntercomSessionIdentityRequestV1,
} from "./extension-api.ts";

const repoDir = process.cwd();
const childEnvKeys = [
  "PI_SUBAGENT_ORCHESTRATOR_TARGET",
  "PI_SUBAGENT_ORCHESTRATOR_SESSION_ID",
  "PI_INTERCOM_SESSION_ID",
  "PI_INTERCOM_NAME_POLL_MS",
  "PI_SUBAGENT_RUN_ID",
  "PI_SUBAGENT_CHILD_AGENT",
  "PI_SUBAGENT_CHILD_INDEX",
  "PI_SUBAGENT_INTERCOM_SESSION_NAME",
  "PI_SUBAGENT_SUPERVISOR_CHANNEL_DIR",
] as const;
const sharedHomeDir = mkdtempSync(path.join(tmpdir(), "pi-intercom-home-"));
const fixtureAgentDir = path.join(sharedHomeDir, ".pi", "agent");
const previousHome = process.env.HOME;
const previousUserProfile = process.env.USERPROFILE;
const previousAgentDir = process.env.PI_CODING_AGENT_DIR;
const previousHerdrPaneId = process.env.HERDR_PANE_ID;
const previousHcTerminalId = process.env.HC_TERMINAL_ID;
const previousIntercomScopeId = process.env.PI_INTERCOM_SCOPE_ID;
process.env.HOME = sharedHomeDir;
process.env.USERPROFILE = sharedHomeDir;
process.env.PI_CODING_AGENT_DIR = fixtureAgentDir;
// Synthetic extension harnesses are not running in the parent test runner's
// Herdr pane or Herdr app terminal. Individual Herdr integration cases register an explicit pane id.
delete process.env.HERDR_PANE_ID;
delete process.env.HC_TERMINAL_ID;
delete process.env.PI_INTERCOM_SCOPE_ID;
const { IntercomClient, IntercomSessionHeldError } = await import("./broker/client.ts");
const { getTsxLoaderPath } = await import("./broker/spawn.ts");
const tsxImportArgs = ["--import", pathToFileURL(getTsxLoaderPath()).href];
const { getAskTimeoutMs, getConfigPath } = await import("./config.ts");
const { ReplyTracker } = await import("./reply-tracker.ts");
const { InlineMessageComponent } = await import("./ui/inline-message.ts");
process.on("exit", () => {
  process.env.HOME = previousHome;
  process.env.USERPROFILE = previousUserProfile;
  if (previousAgentDir === undefined) delete process.env.PI_CODING_AGENT_DIR;
  else process.env.PI_CODING_AGENT_DIR = previousAgentDir;
  if (previousHerdrPaneId === undefined) delete process.env.HERDR_PANE_ID;
  else process.env.HERDR_PANE_ID = previousHerdrPaneId;
  if (previousHcTerminalId === undefined) delete process.env.HC_TERMINAL_ID;
  else process.env.HC_TERMINAL_ID = previousHcTerminalId;
  if (previousIntercomScopeId === undefined) delete process.env.PI_INTERCOM_SCOPE_ID;
  else process.env.PI_INTERCOM_SCOPE_ID = previousIntercomScopeId;
  rmSync(sharedHomeDir, { recursive: true, force: true });
});

async function withIntercomConfig<T>(config: Record<string, unknown>, fn: () => T | Promise<T>): Promise<T> {
  const configPath = getConfigPath();
  const previous = existsSync(configPath) ? readFileSync(configPath, "utf-8") : undefined;
  mkdirSync(path.dirname(configPath), { recursive: true });
  writeFileSync(configPath, JSON.stringify(config));
  try {
    return await fn();
  } finally {
    if (previous === undefined) rmSync(configPath, { force: true });
    else writeFileSync(configPath, previous);
  }
}

async function withEnv<T>(name: string, value: string | undefined, fn: () => T | Promise<T>): Promise<T> {
  const previous = process.env[name];
  if (value === undefined) delete process.env[name];
  else process.env[name] = value;
  try {
    return await fn();
  } finally {
    if (previous === undefined) delete process.env[name];
    else process.env[name] = previous;
  }
}

function withIntercomScope<T>(scopeId: string | undefined, fn: () => T | Promise<T>): Promise<T> {
  return withEnv("PI_INTERCOM_SCOPE_ID", scopeId, fn);
}

function fixtureChildEnv(): NodeJS.ProcessEnv {
  return { ...process.env, HOME: sharedHomeDir, USERPROFILE: sharedHomeDir, PI_CODING_AGENT_DIR: fixtureAgentDir };
}

async function waitForBrokerReady(broker: ChildProcess): Promise<void> {
  const stdout = broker.stdout;
  if (!stdout) throw new Error("Broker stdout is unavailable");

  const ready = new Promise<void>((resolve, reject) => {
    const timeout = setTimeout(() => {
      cleanup();
      reject(new Error("Broker startup timed out"));
    }, 10000);
    const onStdout = (chunk: Buffer) => {
      if (chunk.toString().includes("Intercom broker started")) {
        cleanup();
        resolve();
      }
    };
    const onExit = (code: number | null, signal: NodeJS.Signals | null) => {
      cleanup();
      reject(new Error(`Broker exited before startup (code=${code}, signal=${signal})`));
    };
    const cleanup = () => {
      clearTimeout(timeout);
      stdout.off("data", onStdout);
      broker.off("exit", onExit);
    };

    stdout.on("data", onStdout);
    broker.once("exit", onExit);
  });

  await ready;
}

async function withChildOrchestratorEnv<T>(metadata: {
  orchestratorTarget?: string;
  orchestratorSessionId?: string;
  inheritedIntercomSessionId?: string;
  namePollMs?: string;
  runId?: string;
  agent?: string;
  index?: string;
  sessionName?: string;
  supervisorChannelDir?: string;
}, fn: () => T | Promise<T>): Promise<T> {
  const previous = new Map<string, string | undefined>();
  for (const key of childEnvKeys) {
    previous.set(key, process.env[key]);
    delete process.env[key];
  }
  if (metadata.orchestratorTarget !== undefined) process.env.PI_SUBAGENT_ORCHESTRATOR_TARGET = metadata.orchestratorTarget;
  if (metadata.orchestratorSessionId !== undefined) process.env.PI_SUBAGENT_ORCHESTRATOR_SESSION_ID = metadata.orchestratorSessionId;
  if (metadata.inheritedIntercomSessionId !== undefined) process.env.PI_INTERCOM_SESSION_ID = metadata.inheritedIntercomSessionId;
  if (metadata.namePollMs !== undefined) process.env.PI_INTERCOM_NAME_POLL_MS = metadata.namePollMs;
  if (metadata.runId !== undefined) process.env.PI_SUBAGENT_RUN_ID = metadata.runId;
  if (metadata.agent !== undefined) process.env.PI_SUBAGENT_CHILD_AGENT = metadata.agent;
  if (metadata.index !== undefined) process.env.PI_SUBAGENT_CHILD_INDEX = metadata.index;
  if (metadata.sessionName !== undefined) process.env.PI_SUBAGENT_INTERCOM_SESSION_NAME = metadata.sessionName;
  if (metadata.supervisorChannelDir !== undefined) process.env.PI_SUBAGENT_SUPERVISOR_CHANNEL_DIR = metadata.supervisorChannelDir;
  try {
    return await fn();
  } finally {
    for (const key of childEnvKeys) {
      const value = previous.get(key);
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
}

interface CapturedToolResult {
  content: Array<{ type: string; text: string }>;
  details?: Record<string, unknown>;
}

interface RenderToolResult {
  content: Array<{ type: string; text: string }>;
  details?: Record<string, unknown>;
}

interface RenderedComponent {
  render(width: number): string[];
}

interface RenderTheme {
  fg(name: string, text: string): string;
  bold(text: string): string;
}

interface CapturedTool {
  name: string;
  parameters?: unknown;
  execute: (toolCallId: string, params: Record<string, unknown>, signal: AbortSignal, onUpdate: unknown, ctx: unknown) => Promise<CapturedToolResult>;
  renderCall?: (args: Record<string, unknown>, theme: RenderTheme, context: Record<string, unknown>) => RenderedComponent;
  renderResult?: (result: RenderToolResult, options: { expanded?: boolean; isPartial?: boolean }, theme: RenderTheme, context: Record<string, unknown>) => RenderedComponent;
}

const renderTheme: RenderTheme = {
  fg: (_name, text) => text,
  bold: (text) => text,
};

function renderToText(component: RenderedComponent): string {
  return component.render(120).map((line) => line.trimEnd()).join("\n");
}

/** Pi always passes state and invalidate to tool renderers. */
function renderContext(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return { state: {}, invalidate: () => undefined, isError: false, expanded: false, ...overrides };
}

function createExtensionHarness(sessionName: string | (() => string) = "child-worker", options: {
  abort?: () => void;
  hasUI?: boolean;
  isIdle?: () => boolean;
  mode?: "tui" | "rpc" | "json" | "print";
  ui?: unknown;
  sessionId?: string | (() => string);
  activeTools?: string[];
} = {}) {
  const events = new EventEmitter();
  const lifecycleHandlers = new Map<string, Array<(event: unknown, ctx: unknown) => unknown>>();
  const commands = new Map<string, (args: string, ctx: unknown) => unknown>();
  const tools: CapturedTool[] = [];
  const messageRenderers = new Map<string, MessageRenderer>();
  let currentSessionName = typeof sessionName === "function" ? sessionName() : sessionName;
  let activeToolNames = [...(options.activeTools ?? [])];
  const entries: Array<{ type: string; data: unknown }> = [];
  const sentMessages: Array<{ message: { customType?: string; content?: string; details?: unknown }; options?: { triggerTurn?: boolean; deliverAs?: string }; activeTools: string[] }> = [];
  const userMessages: string[] = [];
  const pi = {
    getSessionName: () => typeof sessionName === "function" ? sessionName() : currentSessionName,
    setSessionName: (name: string) => { currentSessionName = name; },
    events: {
      on: (channel: string, handler: (payload: unknown) => void) => {
        events.on(channel, handler);
        return () => events.off(channel, handler);
      },
      emit: (channel: string, payload: unknown) => events.emit(channel, payload),
    },
    on: (event: string, handler: (payload: unknown, ctx: unknown) => unknown) => {
      const handlers = lifecycleHandlers.get(event) ?? [];
      handlers.push(handler);
      lifecycleHandlers.set(event, handlers);
    },
    registerMessageRenderer: (customType: string, renderer: MessageRenderer) => { messageRenderers.set(customType, renderer); },
    registerTool: (tool: CapturedTool) => {
      tools.push(tool);
      if (!activeToolNames.includes(tool.name)) activeToolNames.push(tool.name);
    },
    getActiveTools: () => [...activeToolNames],
    setActiveTools: (names: string[]) => { activeToolNames = [...names]; },
    registerCommand: (name: string, command: { handler: (args: string, ctx: unknown) => unknown }) => {
      commands.set(name, command.handler);
    },
    registerShortcut: () => undefined,
    sendMessage: (message: { customType?: string; content?: string; details?: unknown }, options?: { triggerTurn?: boolean; deliverAs?: string }) => {
      sentMessages.push({ message, options, activeTools: [...activeToolNames] });
    },
    sendUserMessage: (content: string) => { userMessages.push(content); },
    appendEntry: (type: string, data: unknown) => entries.push({ type, data }),
  };
  const ctx = {
    cwd: repoDir,
    mode: options.mode ?? (options.hasUI ? "tui" : "print"),
    model: { id: "child-model" },
    sessionManager: { getSessionId: () => typeof options.sessionId === "function" ? options.sessionId() : options.sessionId ?? "session-child-test" },
    isIdle: options.isIdle ?? (() => true),
    hasUI: options.hasUI ?? false,
    abort: options.abort ?? (() => undefined),
    ui: options.ui,
  };
  return {
    pi,
    ctx,
    tools,
    messageRenderers,
    commands,
    entries,
    sentMessages,
    userMessages,
    getActiveTools: () => pi.getActiveTools(),
    async emitLifecycle(event: string, payload: unknown = {}, eventContext: unknown = ctx) {
      for (const handler of lifecycleHandlers.get(event) ?? []) {
        await handler(payload, eventContext);
      }
    },
    async emitLifecycleResults(event: string, payload: unknown = {}, eventContext: unknown = ctx) {
      const results: unknown[] = [];
      for (const handler of lifecycleHandlers.get(event) ?? []) {
        results.push(await handler(payload, eventContext));
      }
      return results;
    },
  };
}

async function connectRawRegistered(sessionId: string, name: string, sessionOverrides: Record<string, unknown> = {}, options: { bufferFrames?: boolean } = {}) {
  const net = await import("node:net");
  const { getBrokerSocketPath } = await import("./broker/paths.ts");
  const frame = encodeFrame({
    type: "register",
    sessionId,
    session: {
      name,
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
      ...sessionOverrides,
    },
  });
  const socket = net.connect(getBrokerSocketPath());
  const bufferedWait = options.bufferFrames ? createBufferedRawFrameWaiter(socket) : undefined;
  try {
    // Node queues the write until connect, so the bounded wait covers connect and registration.
    socket.write(frame);
    const response = await (bufferedWait ?? ((types: string[]) => waitForRawFrame(socket, types)))(["registered", "error"]);
    if (response.type !== "registered") throw new Error("Broker refused raw registration", { cause: response });
    return { socket, writeMessage, waitForFrame: bufferedWait };
  } catch (error) {
    socket.destroy();
    throw error;
  }
}

async function connectRawFixture(t: TestContext, cleanup: () => Promise<void>, ...args: Parameters<typeof connectRawRegistered>) {
  let socket: Socket | undefined;
  t.after(async () => {
    socket?.destroy();
    await cleanup();
  });
  const peer = await connectRawRegistered(...args);
  socket = peer.socket;
  return peer;
}

for (const response of ["malformed", "silent"] as const) {
  test(`connectRawRegistered closes its socket after a ${response} registration response`, async () => {
    const net = await import("node:net");
    const { getBrokerSocketPath } = await import("./broker/paths.ts");
    const agentDir = mkdtempSync(path.join(tmpdir(), "pi-raw-"));
    let peer: Socket | undefined;
    let peerClosed: Promise<unknown> | undefined;
    const server = net.createServer((socket) => {
      peer = socket;
      peerClosed = once(socket, "close");
      socket.once("data", () => {
        if (response === "malformed") socket.write(Buffer.from([0, 0, 0, 1, 0xff]));
      });
    });
    try {
      await withEnv("PI_CODING_AGENT_DIR", agentDir, async () => {
        mkdirSync(path.join(agentDir, "intercom"));
        server.listen(getBrokerSocketPath());
        await once(server, "listening");
        await assert.rejects(connectRawRegistered("failed-registration", "failed-registration"));
        assert.ok(peerClosed);
        let watchdog: ReturnType<typeof setTimeout> | undefined;
        try {
          const stillOpen = new Promise<boolean>((resolve) => { watchdog = setTimeout(() => resolve(false), 250); });
          assert.equal(await Promise.race([peerClosed.then(() => true), stillOpen]), true);
        } finally {
          clearTimeout(watchdog);
        }
      });
    } finally {
      peer?.destroy();
      if (server.listening) await new Promise<void>((resolve) => server.close(() => resolve()));
      rmSync(agentDir, { recursive: true, force: true });
    }
  });
}

test("opt-in TCP broker requires endpoint state and evicts silent clients", { concurrency: false }, async () => {
  const net = await import("node:net");
  const { readFileSync } = await import("node:fs");
  const { createMessageReader, writeMessage } = await import("./broker/framing.ts");
  const agentDir = mkdtempSync(path.join(tmpdir(), "pi-intercom-tcp-agent-"));
  const broker = spawn(process.execPath, [
    ...tsxImportArgs,
    "-e",
    "Object.defineProperty(process, 'platform', { value: 'win32' }); import('./broker/broker.ts').catch((error) => { console.error(error); process.exit(1); });",
  ], {
    cwd: repoDir,
    env: {
      ...process.env,
      HOME: agentDir,
      USERPROFILE: agentDir,
      PI_CODING_AGENT_DIR: agentDir,
      PI_INTERCOM_TRANSPORT: "tcp",
      PI_INTERCOM_LIVENESS_SWEEP_MS: "50",
    },
    stdio: ["ignore", "pipe", "pipe"],
  });

  const exchange = async (message: unknown, waitForResponse: boolean): Promise<unknown[]> => {
    const socket = net.connect({ host, port });
    const messages: unknown[] = [];
    return await new Promise((resolve, reject) => {
      let settled = false;
      const finish = () => {
        if (settled) {
          return;
        }
        settled = true;
        clearTimeout(timeout);
        socket.off("data", reader);
        socket.off("close", finish);
        socket.off("error", onSocketError);
        socket.destroy();
        resolve(messages);
      };
      const onSocketError = () => finish();
      const reader = createMessageReader((received) => {
        messages.push(received);
        if (waitForResponse) {
          finish();
        }
      }, reject);
      const timeout = setTimeout(finish, 500);
      socket.once("connect", () => writeMessage(socket, message));
      socket.on("data", reader);
      socket.once("close", finish);
      socket.once("error", onSocketError);
    });
  };

  let host = "";
  let port = 0;
  let stateId = "";
  try {
    await waitForBrokerReady(broker);
    const endpoint: unknown = JSON.parse(readFileSync(path.join(agentDir, "intercom", "broker.port.json"), "utf-8"));
    if (typeof endpoint !== "object" || endpoint === null || Array.isArray(endpoint)) {
      throw new Error("Invalid TCP endpoint fixture");
    }
    const endpointRecord = endpoint as Record<string, unknown>;
    if (endpointRecord.host !== "127.0.0.1" || typeof endpointRecord.port !== "number" || typeof endpointRecord.stateId !== "string") {
      throw new Error(`Invalid TCP endpoint fixture: ${JSON.stringify(endpointRecord)}`);
    }
    host = endpointRecord.host;
    port = endpointRecord.port;
    stateId = endpointRecord.stateId;

    assert.deepEqual(await exchange({ type: "health", requestId: "unauthorized-health" }, false), []);
    assert.deepEqual(await exchange({
      type: "register",
      sessionId: "unauthorized-tcp-client",
      session: {
        name: "unauthorized",
        cwd: repoDir,
        model: "test-model",
        pid: process.pid,
        startedAt: Date.now(),
        lastActivity: Date.now(),
      },
    }, false), []);

    const healthMessages = await exchange({ type: "health", requestId: "authorized-health", stateId }, true);
    assert.deepEqual(healthMessages, [{
      type: "health_ok",
      requestId: "authorized-health",
      protocol: "pi-intercom",
      version: 1,
      features: ["extension-bus-v1", "exact-send-v1", "exact-id-send-v1"],
    }]);

    const registerMessages = await exchange({
      type: "register",
      sessionId: "authorized-tcp-client",
      stateId,
      session: {
        name: "authorized",
        cwd: repoDir,
        model: "test-model",
        pid: process.pid,
        startedAt: Date.now(),
        lastActivity: Date.now(),
      },
    }, true);
    assert.deepEqual(registerMessages, [{
      type: "registered",
      sessionId: "authorized-tcp-client",
      features: ["extension-bus-v1", "exact-send-v1", "exact-id-send-v1"],
    }]);

    // TCP retains #164's half-open-peer cleanup, unlike local pipes/Unix sockets.
    const silentSocket = net.connect({ host, port });
    try {
      await once(silentSocket, "connect");
      const registered = new Promise<void>((resolve, reject) => {
        const timeout = setTimeout(() => reject(new Error("TCP register timed out")), 2000);
        const reader = createMessageReader((msg) => {
          if (typeof msg === "object" && msg !== null && "type" in msg && msg.type === "registered") {
            clearTimeout(timeout);
            silentSocket.off("data", reader);
            resolve();
          }
        }, reject);
        silentSocket.on("data", reader);
      });
      writeMessage(silentSocket, {
        type: "register", sessionId: "silent-tcp-client", stateId,
        session: {
          name: "silent-tcp", cwd: repoDir, model: "test-model", pid: process.pid,
          startedAt: Date.now(), lastActivity: Date.now(), livenessIntervalMs: 100,
        },
      });
      await registered;
      await new Promise<void>((resolve, reject) => {
        const timeout = setTimeout(() => reject(new Error("Silent TCP client was not evicted")), 3000);
        silentSocket.once("close", () => { clearTimeout(timeout); resolve(); });
      });
    } finally {
      silentSocket.destroy();
    }
  } finally {
    if (broker.exitCode === null && broker.signalCode === null) {
      broker.kill("SIGTERM");
      await once(broker, "exit").catch(() => undefined);
    }
    rmSync(agentDir, { recursive: true, force: true });
  }
});

async function setupClients(brokerPreload?: string) {
  const preloadArgs = brokerPreload ? ["--import", pathToFileURL(brokerPreload).href] : [];
  const broker = spawn(process.execPath, [...tsxImportArgs, ...preloadArgs, path.join(repoDir, "broker", "broker.ts")], {
    cwd: repoDir,
    env: fixtureChildEnv(),
    stdio: ["ignore", "pipe", "pipe"],
  });

  const planner = new IntercomClient();
  const orchestrator = new IntercomClient();
  const cleanup = async () => {
    await planner.disconnect().catch(() => undefined);
    await orchestrator.disconnect().catch(() => undefined);
    if (broker.exitCode === null && broker.signalCode === null) {
      broker.kill("SIGTERM");
      await once(broker, "exit").catch(() => undefined);
    }
  };
  try {
    await waitForBrokerReady(broker);

    await planner.connect({
      name: "planner",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    });
    await orchestrator.connect({
      name: "orchestrator",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    });

    return { planner, orchestrator, cleanup, broker };
  } catch (error) {
    await cleanup();
    throw error;
  }
}

test("integration fixture keeps config and broker state in its own agent directory", { concurrency: false }, async () => {
  const intercomDir = path.join(fixtureAgentDir, "intercom");
  await withIntercomConfig({ status: "isolated fixture" }, async () => {
    const { cleanup } = await setupClients();
    try {
      const configPath = path.join(intercomDir, "config.json");
      assert.deepEqual({ configPath: getConfigPath(), brokerPidExists: existsSync(path.join(intercomDir, "broker.pid")) }, {
        configPath, brokerPidExists: true,
      });
      assert.deepEqual(JSON.parse(readFileSync(configPath, "utf8")), { status: "isolated fixture" });
    } finally {
      await cleanup();
    }
  });
});

async function connectClientWithScope(client: InstanceType<typeof IntercomClient>, scopeId: string | undefined, sessionId: string, name: string): Promise<void> {
  await withIntercomScope(scopeId, () => client.connect({
    name,
    cwd: repoDir,
    model: "test-model",
    pid: process.pid,
    startedAt: Date.now(),
    lastActivity: Date.now(),
  }, sessionId));
}

function waitForReply(client: InstanceType<typeof IntercomClient>, replyTo: string, timeoutMs = 5000): Promise<{ from: SessionInfo; message: Message; }> {
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      client.off("message", handler);
      reject(new Error(`Timed out waiting for reply to ${replyTo}`));
    }, timeoutMs);
    const handler = (from: SessionInfo, message: Message) => {
      if (message.replyTo !== replyTo) {
        return;
      }
      clearTimeout(timeout);
      client.off("message", handler);
      resolve({ from, message });
    };
    client.on("message", handler);
  });
}

function waitForOutboxResults(results: IntercomOutboxResultV1[], count: number, timeoutMs = 3000): Promise<IntercomOutboxResultV1[]> {
  return new Promise((resolve, reject) => {
    const deadline = Date.now() + timeoutMs;
    const check = () => {
      if (results.length >= count) {
        resolve(results.slice(0, count));
        return;
      }
      if (Date.now() >= deadline) {
        reject(new Error(`Timed out waiting for ${count} outbox result(s); saw ${JSON.stringify(results)}`));
        return;
      }
      setTimeout(check, 10);
    };
    check();
  });
}

async function waitForCondition(condition: () => boolean, description: string, timeoutMs = 3000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition() && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.ok(condition(), `Timed out waiting for ${description}`);
}

async function waitForReplyMessage(messages: Message[], messageId: string, timeoutMs = 3000): Promise<Message> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const message = messages.find((candidate) => candidate.id === messageId);
    if (message) return message;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(`Timed out waiting for message ${messageId}`);
}

function pendingAskRecordPath(messageId: string): string {
  return path.join(fixtureAgentDir, "intercom", "pending-asks", `${encodeURIComponent(messageId)}.json`);
}

function scopedPendingAskBasename(messageId: string, scopeId: string): string {
  const scopeHash = createHash("sha256").update(scopeId).digest("hex");
  return `${scopeHash}-${encodeURIComponent(messageId)}.json`;
}

function scopedPendingAskRecordPath(messageId: string, scopeId: string): string {
  return path.join(path.dirname(pendingAskRecordPath(messageId)), "scoped", scopedPendingAskBasename(messageId, scopeId));
}

function readPendingAskRecord(messageId: string, scopeId?: string): Record<string, unknown> {
  const filePath = scopeId ? scopedPendingAskRecordPath(messageId, scopeId) : pendingAskRecordPath(messageId);
  return JSON.parse(readFileSync(filePath, "utf-8")) as Record<string, unknown>;
}

async function waitForPendingAskRecordRemoved(messageId: string): Promise<void> {
  const filePath = pendingAskRecordPath(messageId);
  const deadline = Date.now() + 1000;
  while (Date.now() < deadline) {
    if (!existsSync(filePath)) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  assert.equal(existsSync(filePath), false);
}

async function waitForSessionByName(client: InstanceType<typeof IntercomClient>, name: string, timeoutMs = 2000): Promise<SessionInfo> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const session = (await client.listSessions()).find((candidate) => candidate.name === name);
    if (session) {
      return session;
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  const sessions = await client.listSessions();
  throw new Error(`Timed out waiting for ${name}; saw ${JSON.stringify(sessions.map((session) => session.name))}`);
}

async function waitForSessionStatus(client: InstanceType<typeof IntercomClient>, name: string, status: string): Promise<SessionInfo> {
  const deadline = Date.now() + 2000;
  while (Date.now() < deadline) {
    const session = (await client.listSessions()).find((candidate) => candidate.name === name);
    if (session?.status === status) {
      return session;
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  const sessions = await client.listSessions();
  throw new Error(`Timed out waiting for ${name} status ${status}; saw ${JSON.stringify(sessions.map((session) => ({ name: session.name, status: session.status })))}`);
}

async function waitForSessionModel(client: InstanceType<typeof IntercomClient>, name: string, model: string): Promise<SessionInfo> {
  const deadline = Date.now() + 2000;
  while (Date.now() < deadline) {
    const session = (await client.listSessions()).find((candidate) => candidate.name === name);
    if (session?.model === model) {
      return session;
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  const sessions = await client.listSessions();
  throw new Error(`Timed out waiting for ${name} model ${model}; saw ${JSON.stringify(sessions.map((session) => ({ name: session.name, model: session.model })))}`);
}

async function withConfirmSendEnabled<T>(fn: () => T | Promise<T>): Promise<T> {
  const { getIntercomDirPath } = await import("./broker/paths.ts");
  const { getConfigPath } = await import("./config.ts");
  const { mkdirSync, writeFileSync, existsSync, rmSync: removeSync } = await import("node:fs");
  const intercomDir = getIntercomDirPath();
  mkdirSync(intercomDir, { recursive: true });
  const configPath = getConfigPath(intercomDir);
  const existed = existsSync(configPath);
  writeFileSync(configPath, JSON.stringify({ confirmSend: true }), "utf-8");
  try {
    return await fn();
  } finally {
    if (existed) {
      writeFileSync(configPath, JSON.stringify({ confirmSend: false }), "utf-8");
    } else {
      removeSync(configPath, { force: true });
    }
  }
}

function withAskTimeoutMs<T>(timeoutMs: number, fn: () => T | Promise<T>): Promise<T> {
  return withEnv("PI_INTERCOM_ASK_TIMEOUT_MS", String(timeoutMs), fn);
}

async function waitForSessionId(client: InstanceType<typeof IntercomClient>, sessionId: string): Promise<SessionInfo> {
  const deadline = Date.now() + 2000;
  while (Date.now() < deadline) {
    const session = (await client.listSessions()).find((candidate) => candidate.id === sessionId);
    if (session) {
      return session;
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  const sessions = await client.listSessions();
  throw new Error(`Timed out waiting for ${sessionId}; saw ${JSON.stringify(sessions.map((session) => session.id))}`);
}

async function waitForNoSessionId(client: InstanceType<typeof IntercomClient>, sessionId: string): Promise<void> {
  const deadline = Date.now() + 2000;
  while (Date.now() < deadline) {
    if (!(await client.listSessions()).some((candidate) => candidate.id === sessionId)) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`Timed out waiting for ${sessionId} to leave`);
}

test("broker accepts caller supplied stable IDs across reconnect", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const worker = new IntercomClient();

  try {
    await worker.connect({
      name: "stable-worker",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    }, "stable-session-id");
    assert.equal(worker.sessionId, "stable-session-id");
    await waitForSessionId(planner, "stable-session-id");
    await worker.disconnect();
    await waitForNoSessionId(planner, "stable-session-id");

    const reconnected = new IntercomClient();
    await reconnected.connect({
      name: "stable-worker",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    }, "stable-session-id");
    assert.equal(reconnected.sessionId, "stable-session-id");
    await waitForSessionId(planner, "stable-session-id");
    await reconnected.disconnect();
  } finally {
    await worker.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("extension keeps retrying after a failed background reconnect", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("retry-worker", { sessionId: "retry-worker-session" });
  let setup: Awaited<ReturnType<typeof setupClients>> | undefined;

  try {
    // No broker runs and this command cannot start one, so the startup connect
    // and the first background retry (1 s later) both fail.
    await withIntercomConfig({ brokerCommand: path.join(sharedHomeDir, "missing-broker") }, () => {
      piIntercomExtension(harness.pi as never);
    });
    await harness.emitLifecycle("session_start");
    await new Promise((resolve) => setTimeout(resolve, 1500));
    setup = await setupClients();
    // The next retry is due 2 s after the failed one and must find the broker on its own.
    await waitForSessionByName(setup.planner, "retry-worker", 5000);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await setup?.cleanup();
  }
});

test("broker keeps a session id with its live holder and releases it from a dead one", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  // Registered pids are client-supplied; a sleeping child stands in for another live process.
  const otherProcess = spawn(process.execPath, ["-e", "setTimeout(() => {}, 30000)"], { stdio: "ignore" });
  const clients: Array<InstanceType<typeof IntercomClient>> = [];
  const connectAs = async (pid: number, sessionId: string) => {
    const client = new IntercomClient();
    clients.push(client);
    await client.connect({ name: "holder", cwd: repoDir, model: "test-model", pid, startedAt: Date.now(), lastActivity: Date.now() }, sessionId);
    return client;
  };

  try {
    const holder = await connectAs(otherProcess.pid!, "held-id");
    await assert.rejects(connectAs(process.pid, "held-id"), (error) => {
      assert.ok(error instanceof IntercomSessionHeldError);
      assert.deepEqual(error.holder, { pid: otherProcess.pid, cwd: repoDir, name: "holder" });
      return true;
    });
    assert.equal((await waitForSessionId(planner, "held-id")).pid, otherProcess.pid);
    const received = once(holder, "message") as Promise<[SessionInfo, Message]>;
    assert.equal((await planner.send("held-id", { text: "still yours" })).delivered, true);
    assert.equal((await received)[1].content.text, "still yours");

    // The holder's own process reconnecting on a new socket replaces its entry.
    const sameProcess = await connectAs(otherProcess.pid!, "held-id");
    assert.equal(sameProcess.sessionId, "held-id");
    await waitForCondition(() => !holder.isConnected(), "replaced holder disconnect");

    // A dead holder's id goes to the newcomer on the first attempt.
    await connectAs(2147483647, "dead-holder-id");
    await connectAs(process.pid, "dead-holder-id");
    assert.equal((await waitForSessionId(planner, "dead-holder-id")).pid, process.pid);
  } finally {
    for (const client of clients) await client.disconnect().catch(() => undefined);
    otherProcess.kill();
    await cleanup();
  }
});

test("a session refused for a held id stops retrying, tells the user once, and retries after reload", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const otherProcess = spawn(process.execPath, ["-e", "setTimeout(() => {}, 30000)"], { stdio: "ignore" });
  const holder = new IntercomClient();
  const notifications: string[] = [];
  const harness = createExtensionHarness("held-worker", {
    sessionId: "held-session",
    hasUI: true,
    ui: { notify: (message: string) => { notifications.push(message); } },
  });

  try {
    await holder.connect({ name: "holder", cwd: "/elsewhere", model: "test-model", pid: otherProcess.pid!, startedAt: Date.now(), lastActivity: Date.now() }, "held-session");
    const { default: piIntercomExtension } = await import("./index.ts");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await waitForCondition(() => notifications.length > 0, "held-id notification");
    assert.match(notifications[0]!, new RegExp(`held by process ${otherProcess.pid} in /elsewhere\\. Close that session and run /reload`));
    assert.deepEqual(harness.entries.filter((entry) => entry.type === "intercom_session_held").map((entry) => (entry.data as { holder?: unknown }).holder),
      [{ pid: otherProcess.pid, cwd: "/elsewhere", name: "holder" }]);

    // With the holder gone, a retrying session would register within its 1 s backoff.
    await holder.disconnect();
    await waitForNoSessionId(planner, "held-session");
    await new Promise((resolve) => setTimeout(resolve, 1500));
    assert.equal((await planner.listSessions()).some((session) => session.id === "held-session"), false);
    assert.equal(notifications.length, 1);

    await harness.emitLifecycle("session_start");
    await waitForSessionId(planner, "held-session");
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await holder.disconnect().catch(() => undefined);
    otherProcess.kill();
    await cleanup();
  }
});

test("a resolved recipient cannot capture another sender's namesake ask (PR6-T22)", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();
  const targetId = "resolved-recipient-target";
  const replierId = "resolved-recipient-replier";
  const target = createExtensionHarness(targetId, { sessionId: targetId });
  const replier = createExtensionHarness(replierId, { sessionId: replierId });
  const namesake = new IntercomClient();
  const namesakeReplies: Message[] = [];
  const controller = new AbortController();
  let targetSettled = false;
  let asking: Promise<CapturedToolResult> | undefined;
  try {
    for (const harness of [target, replier]) {
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
    }
    await namesake.connect({ name: targetId, cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "resolved-recipient-namesake");
    namesake.on("message", (_from, message) => namesakeReplies.push(message));
    await waitForSessionId(namesake, replierId);
    await waitForSessionId(namesake, targetId);
    const targetTool = target.tools.find((candidate) => candidate.name === "intercom")!;
    asking = targetTool.execute("resolved-recipient-target-ask", { action: "ask", to: replierId, message: "Target question" }, controller.signal, undefined, target.ctx)
      .then((result) => { targetSettled = true; return result; });
    assert.equal((await namesake.send(replierId, { messageId: "resolved-recipient-namesake-ask", text: "Namesake question", expectsReply: true })).delivered, true);
    await waitForCondition(() => replier.sentMessages.filter((entry) => entry.message.customType === "intercom_message").length === 2, "both pending asks");
    const replierTool = replier.tools.find((candidate) => candidate.name === "intercom")!;
    const delivery = await replierTool.execute("resolved-recipient-delivery", { action: "send", to: targetId, message: "Ordinary delivery" }, undefined, undefined, replier.ctx);
    assert.match(delivery.content[0]?.text ?? "", /reply sent|delivered/i);
    await waitForCondition(() => targetSettled || namesakeReplies.length > 0, "reply routing to settle");
    assert.equal(targetSettled, true);
    assert.match((await asking!).content[0]?.text ?? "", /Ordinary delivery/);
    assert.deepEqual(namesakeReplies, []);
  } finally {
    controller.abort();
    await asking?.catch(() => undefined);
    await Promise.all([target.emitLifecycle("session_shutdown"), replier.emitLifecycle("session_shutdown")]);
    await namesake.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("switching pools clears a held-session block so reconnect can recover (PR6-T16)", { concurrency: false, skip: process.platform === "win32" }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup, broker } = await setupClients();
  const otherProcess = spawn(process.execPath, ["-e", "setTimeout(() => {}, 30000)"], { stdio: "ignore" });
  const holder = new IntercomClient();
  const observer = new IntercomClient();
  const notifications: string[] = [];
  const harness = createExtensionHarness("pool-held-reconnect-worker", {
    sessionId: "pool-held-reconnect-session",
    hasUI: true,
    ui: { notify: (message: string) => { notifications.push(message); } },
  });
  const socketPath = path.join(fixtureAgentDir, "intercom", "broker.sock");
  let blocker: ReturnType<typeof createServer> | undefined;
  const blockerSockets = new Set<Socket>();
  let replacement: ChildProcess | undefined;
  try {
    await withIntercomScope(undefined, async () => {
      await holder.connect({ name: "holder", cwd: "/elsewhere", model: "test", pid: otherProcess.pid!, startedAt: Date.now(), lastActivity: Date.now() }, "pool-held-reconnect-session");
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      await waitForCondition(() => notifications.some((message) => message.includes("held by process")), "initial held-session notification");

      const stopped = once(broker, "exit");
      broker.kill("SIGTERM");
      await stopped;
      blocker = createServer((socket) => {
        blockerSockets.add(socket);
        socket.on("close", () => blockerSockets.delete(socket));
      });
      blocker.listen(socketPath);
      await once(blocker, "listening");
      await harness.commands.get("intercom-pool")!("pool-held-reconnect-target", harness.ctx);
      assert.ok(notifications.some((message) => message.includes("intercom is unavailable")));

      for (const socket of blockerSockets) socket.destroy();
      await new Promise<void>((resolve, reject) => blocker!.close((error) => error ? reject(error) : resolve()));
      blocker = undefined;
      rmSync(socketPath, { force: true });
      replacement = spawn(process.execPath, [...tsxImportArgs, path.join(repoDir, "broker", "broker.ts")], {
        cwd: repoDir, env: fixtureChildEnv(), stdio: ["ignore", "pipe", "pipe"],
      });
      await waitForBrokerReady(replacement);
      await observer.connect({ name: "pool-held-reconnect-observer", cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() });
      await waitForSessionId(observer, "pool-held-reconnect-session");
    });
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await Promise.all([holder.disconnect().catch(() => undefined), observer.disconnect().catch(() => undefined)]);
    if (blocker) {
      for (const socket of blockerSockets) socket.destroy();
      await new Promise<void>((resolve) => blocker.close(() => resolve()));
    }
    if (replacement && replacement.exitCode === null && replacement.signalCode === null) {
      const stopped = once(replacement, "exit");
      replacement.kill("SIGTERM");
      await stopped;
    }
    otherProcess.kill();
    await cleanup();
  }
});

test("broker scopes discovery, routing, mailbox, and presence", { concurrency: false }, async () => {
  const broker = spawn(process.execPath, [...tsxImportArgs, path.join(repoDir, "broker", "broker.ts")], {
    cwd: repoDir,
    env: fixtureChildEnv(),
    stdio: ["ignore", "pipe", "pipe"],
  });
  const clients: Array<InstanceType<typeof IntercomClient>> = [];
  try {
    await waitForBrokerReady(broker);
    const unscopedA = new IntercomClient();
    const unscopedB = new IntercomClient();
    const alphaSender = new IntercomClient();
    const alphaTarget = new IntercomClient();
    const betaTarget = new IntercomClient();
    clients.push(unscopedA, unscopedB, alphaSender, alphaTarget, betaTarget);

    const alphaEvents: BrokerMessage[] = [];
    const alphaMessages: Message[] = [];
    const betaMessages: Message[] = [];
    alphaSender.onBrokerMessage((message) => alphaEvents.push(message));
    alphaTarget.on("message", (_from: SessionInfo, message: Message) => alphaMessages.push(message));
    betaTarget.on("message", (_from: SessionInfo, message: Message) => betaMessages.push(message));

    await connectClientWithScope(unscopedA, undefined, "unscoped-a", "unscoped-a");
    await connectClientWithScope(unscopedB, undefined, "unscoped-b", "unscoped-b");
    await connectClientWithScope(alphaSender, "  alpha-scope  ", "alpha-sender", "alpha-sender");
    await connectClientWithScope(betaTarget, "beta-scope", "shared-target-id", "shared-target");
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal(alphaEvents.some((message) => message.type === "session_joined" && message.session.id === "shared-target-id"), false);

    await connectClientWithScope(alphaTarget, "alpha-scope", "shared-target-id", "shared-target");
    await waitForSessionByName(alphaSender, "shared-target");
    assert.equal((await unscopedA.listSessions()).some((session) => session.id === "shared-target-id"), false);
    assert.equal((await alphaSender.listSessions()).some((session) => session.id === "unscoped-b"), false);
    assert.equal((await unscopedA.listSessions()).some((session) => session.id === "unscoped-b"), true);
    assert.equal((await alphaSender.listSessions()).filter((session) => session.cwd === repoDir && session.name === "shared-target").length, 1);

    betaTarget.updatePresence({ status: "beta-only" });
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal(alphaEvents.some((message) => message.type === "presence_update" && message.session.status === "beta-only"), false);
    alphaTarget.updatePresence({ status: "alpha-visible" });
    await waitForSessionStatus(alphaSender, "shared-target", "alpha-visible");

    assert.equal((await unscopedA.send("shared-target-id", { text: "full id must not cross" })).delivered, false);
    assert.equal((await alphaSender.send("unscoped-b", { text: "unscoped id must not cross" })).delivered, false);
    assert.equal((await alphaSender.send("shared-target", { messageId: "alpha-name-scope", text: "name stays in scope" })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal(alphaMessages.some((message) => message.id === "alpha-name-scope"), true);
    assert.equal(betaMessages.some((message) => message.id === "alpha-name-scope"), false);

    await alphaTarget.disconnect();
    const crossScopeDisconnected = await unscopedA.send("shared-target-id", {
      messageId: "unscoped-to-scoped-disconnected",
      text: "must not queue across scope",
    });
    assert.equal(crossScopeDisconnected.delivered, false);
    assert.match(crossScopeDisconnected.reason ?? "", /Session not found/);

    const queued = await alphaSender.send("shared-target-id", {
      messageId: "alpha-scoped-mailbox",
      text: "queued only for alpha",
    });
    assert.equal(queued.delivery, "queued");
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal(betaMessages.some((message) => message.id === "alpha-scoped-mailbox"), false);

    const alphaReplacement = new IntercomClient();
    clients.push(alphaReplacement);
    const recovered: Message[] = [];
    alphaReplacement.on("message", (_from: SessionInfo, message: Message) => recovered.push(message));
    await connectClientWithScope(alphaReplacement, "alpha-scope", "shared-target-id", "shared-target");
    await waitForReplyMessage(recovered, "alpha-scoped-mailbox");
  } finally {
    await Promise.all(clients.map((client) => client.disconnect().catch(() => undefined)));
    if (broker.exitCode === null && broker.signalCode === null) {
      broker.kill("SIGTERM");
      await once(broker, "exit").catch(() => undefined);
    }
  }
});

test("broker stays up while its mailbox holds mail and exits once it is delivered", { concurrency: false }, async () => {
  const broker = spawn(process.execPath, [...tsxImportArgs, path.join(repoDir, "broker", "broker.ts")], {
    cwd: repoDir,
    env: fixtureChildEnv(),
    stdio: ["ignore", "pipe", "pipe"],
  });
  const exited = once(broker, "exit");
  const registration = { name: "idle-mailbox", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() };
  const sender = new IntercomClient();
  const offline = new IntercomClient();
  const target = new IntercomClient();
  try {
    await waitForBrokerReady(broker);
    await sender.connect({ ...registration, name: "idle-mailbox-sender" });
    await offline.connect(registration, "idle-mailbox-id");
    await offline.disconnect();
    await waitForNoSessionId(sender, "idle-mailbox-id");
    assert.equal((await sender.send("idle-mailbox-id", { messageId: "idle-mailbox-msg", text: "for later" })).delivery, "queued");
    await sender.disconnect();

    // Past the broker's 5s idle delay with no sessions connected.
    await new Promise((resolve) => setTimeout(resolve, 6500));
    assert.equal(broker.exitCode, null, "queued mail keeps the broker running");

    const received: Message[] = [];
    target.on("message", (_from: SessionInfo, message: Message) => received.push(message));
    await target.connect(registration, "idle-mailbox-id");
    await waitForReplyMessage(received, "idle-mailbox-msg");
    await target.disconnect();

    // Nothing is queued now, so the ordinary idle exit applies.
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => reject(new Error("broker did not exit when idle")), 8000);
    });
    const [code] = await Promise.race([exited, timeout]).finally(() => clearTimeout(timer));
    assert.equal(code, 0);
  } finally {
    await Promise.all([sender, offline, target].map((client) => client.disconnect().catch(() => undefined)));
    if (broker.exitCode === null && broker.signalCode === null) broker.kill("SIGTERM");
    await exited.catch(() => undefined);
  }
});

test("broker rotates endpoint epochs and replays same message ids without duplicate delivery", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const replacement = new IntercomClient();
  const received: Message[] = [];
  orchestrator.on("message", (_from: SessionInfo, message: Message) => received.push(message));

  try {
    const firstEndpoint = await waitForSessionByName(planner, "orchestrator");
    assert.equal(typeof firstEndpoint.endpointEpoch, "string");

    const messageId = "endpoint-epoch-replay";
    const first = await planner.send(orchestrator.sessionId!, { text: "deliver once", messageId });
    const replay = await planner.send(orchestrator.sessionId!, { text: "deliver once", messageId });
    assert.deepEqual([first.delivery, replay.delivery], ["socket_delivered", "socket_delivered"]);
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal(received.filter((message) => message.id === messageId).length, 1);

    await replacement.connect({
      name: "orchestrator-replacement",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    }, orchestrator.sessionId!);
    const replacedEndpoint = await waitForSessionId(planner, orchestrator.sessionId!);
    assert.notEqual(replacedEndpoint.endpointEpoch, firstEndpoint.endpointEpoch);
  } finally {
    await replacement.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("delivery records keep colon-containing sender and message IDs distinct", { concurrency: false }, async () => {
  const { orchestrator, cleanup } = await setupClients();
  const first = new IntercomClient();
  const second = new IntercomClient();
  const received: Message[] = [];
  orchestrator.on("message", (_from: SessionInfo, message: Message) => received.push(message));

  try {
    await first.connect({ name: "record-key-first", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "a:b");
    await second.connect({ name: "record-key-second", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "a");

    assert.equal((await first.send(orchestrator.sessionId!, { messageId: "c", text: "same fingerprint" })).delivered, true);
    assert.equal((await second.send(orchestrator.sessionId!, { messageId: "b:c", text: "same fingerprint" })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.deepEqual(received.map((message) => message.id).sort(), ["b:c", "c"]);
  } finally {
    await first.disconnect().catch(() => undefined);
    await second.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("client re-resolves a rebound exact target once with the same message id", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const replacement = new IntercomClient();
  const replacementReceived = once(replacement, "message") as Promise<[SessionInfo, Message]>;
  const listSessions = planner.listSessions.bind(planner);
  let listCalls = 0;

  try {
    (planner as unknown as { listSessions: () => Promise<SessionInfo[]> }).listSessions = async () => {
      const sessions = await listSessions();
      listCalls += 1;
      if (listCalls === 1) {
        await replacement.connect({
          name: "orchestrator-replacement",
          cwd: repoDir,
          model: "test-model",
          pid: process.pid,
          startedAt: Date.now(),
          lastActivity: Date.now(),
        }, orchestrator.sessionId!);
      }
      return sessions;
    };

    const result = await planner.send(orchestrator.sessionId!, { text: "retry after rebound", messageId: "endpoint-rebound-retry" });
    assert.equal(result.delivered, true);
    assert.equal(result.delivery, "socket_delivered");
    const [, message] = await replacementReceived;
    assert.equal(message.id, "endpoint-rebound-retry");
    assert.equal(listCalls, 2);
  } finally {
    await replacement.disconnect().catch(() => undefined);
    await cleanup();
  }
});

function createBufferedRawFrameWaiter(socket: Socket) {
  const frames: Record<string, unknown>[] = [];
  let failure: Error | undefined;
  const fail = (error: Error) => { failure ??= error; };
  socket.on("data", createMessageReader((received) => {
    if (typeof received === "object" && received !== null && "type" in received && typeof received.type === "string") {
      frames.push(received as Record<string, unknown>);
    }
  }, fail));
  socket.once("error", fail);
  socket.once("close", () => fail(new Error("Raw socket closed")));
  return async (types: string[], timeoutMs = 2000): Promise<Record<string, unknown>> => {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const index = frames.findIndex((frame) => typeof frame.type === "string" && types.includes(frame.type));
      if (index >= 0) return frames.splice(index, 1)[0]!;
      if (failure) throw failure;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    throw new Error(`Timed out waiting for raw ${types.join(" or ")} frame`);
  };
}

function waitForRawFrame(socket: Socket, types: string[], timeoutMs = 2000): Promise<Record<string, unknown>> {
  return new Promise((resolve, reject) => {
    const expected = types.join(" or ");
    const cleanup = () => {
      clearTimeout(timeout);
      socket.off("data", reader);
      socket.off("close", onClose);
      socket.off("error", onError);
    };
    const onError = (error: Error) => {
      cleanup();
      reject(error);
    };
    const onClose = () => onError(new Error(`Raw socket closed before ${expected}`));
    const reader = createMessageReader((received) => {
      if (typeof received === "object" && received !== null && "type" in received && typeof received.type === "string" && types.includes(received.type)) {
        cleanup();
        resolve(received as Record<string, unknown>);
      }
    }, onError);
    const timeout = setTimeout(() => onError(new Error(`Timed out waiting for raw ${expected} frame`)), timeoutMs);
    socket.on("data", reader);
    socket.once("close", onClose);
    socket.once("error", onError);
  });
}

function waitForRawClose(socket: Socket, timeoutMs = 2000): Promise<void> {
  return new Promise((resolve, reject) => {
    const cleanup = () => {
      clearTimeout(timeout);
      socket.off("close", onClose);
      socket.off("error", ignoreReset);
    };
    const onClose = () => {
      cleanup();
      resolve();
    };
    // A forced broker disconnect may reset the connection before close.
    const ignoreReset = () => undefined;
    const timeout = setTimeout(() => {
      cleanup();
      reject(new Error("Timed out waiting for raw socket close"));
    }, timeoutMs);
    socket.once("close", onClose);
    socket.on("error", ignoreReset);
  });
}

for (const [event, wait] of [
  ["delivery frame", (socket: Socket) => waitForRawFrame(socket, ["delivery_failed"], 20)],
  ["socket close", (socket: Socket) => waitForRawClose(socket, 20)],
] as const) {
  test(`raw fixture times out and cleans listeners waiting for ${event}`, async () => {
    const socket = new Socket();
    const events = ["data", "close", "error"];
    const before = events.map((name) => socket.listenerCount(name));
    let watchdog: ReturnType<typeof setTimeout> | undefined;
    try {
      // A ref'ed watchdog makes a missing fixture deadline a normal assertion failure.
      const pending = new Promise<string>((resolve) => { watchdog = setTimeout(() => resolve("pending"), 250); });
      const result = await Promise.race([wait(socket).then(() => "fulfilled", () => "rejected"), pending]);
      assert.equal(result, "rejected");
      assert.deepEqual(events.map((name) => socket.listenerCount(name)), before);
    } finally {
      clearTimeout(watchdog);
      socket.destroy();
    }
  });
}

test("broker rejects malformed exact target fields instead of falling back to name routing", { concurrency: false }, async (t) => {
  const { orchestrator, cleanup } = await setupClients();
  const raw = await connectRawFixture(t, cleanup, "malformed-exact-sender", "malformed-exact-sender");

  const delivery = waitForRawFrame(raw.socket, ["delivery_failed"]);
  raw.writeMessage(raw.socket, {
    type: "send",
    to: orchestrator.sessionId,
    targetId: "",
    targetEpoch: "",
    message: {
      id: "malformed-exact-target",
      timestamp: Date.now(),
      content: { text: "must not reach orchestrator" },
    },
  });
  const result = await delivery;
  assert.equal(result.code, "E_INVALID_TARGET");
});

test("broker rejects changed message content after a rebound exact-target failure", { concurrency: false }, async (t) => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const raw = await connectRawFixture(t, cleanup, "rebound-reuse-sender", "rebound-reuse-sender");
  const replacement = new IntercomClient();

  try {
    const targetId = orchestrator.sessionId!;
    const oldTarget = await waitForSessionId(planner, targetId);
    await replacement.connect({
      name: "rebound-reuse-replacement",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    }, targetId);
    const receiveDelivery = () => waitForRawFrame(raw.socket, ["delivered", "delivery_failed"]);
    const send = (text: string) => raw.writeMessage(raw.socket, {
      type: "send",
      to: targetId,
      targetId,
      targetEpoch: oldTarget.endpointEpoch,
      message: { id: "rebound-id-reuse", timestamp: Date.now(), content: { text } },
    });

    const firstDelivery = receiveDelivery();
    send("first content");
    assert.equal((await firstDelivery).code, "E_TARGET_REBOUND");
    const secondDelivery = receiveDelivery();
    send("changed content");
    assert.equal((await secondDelivery).code, "E_MESSAGE_ID_REUSE");
  } finally {
    await replacement.disconnect().catch(() => undefined);
  }
});

test("broker reports socket delivery only after a receipt-promising receiver confirms it", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("receipt-worker", { hasUI: true });
  const rawSockets: Socket[] = [];
  const register = async (...args: Parameters<typeof connectRawRegistered>) => {
    const raw = await connectRawRegistered(...args);
    rawSockets.push(raw.socket);
    return raw;
  };
  const outcome = ({ delivered, delivery, outcomeKnown, retryable, code }: SendResult) => ({ delivered, delivery, outcomeKnown, retryable, code });
  const { planner, orchestrator, cleanup } = await withEnv("PI_INTERCOM_RECEIPT_TIMEOUT_MS", "300", setupClients);
  try {
    const silent = await register("silent-receiver", "silent-receiver", { acknowledgesReceipts: true });
    const closing = await register("closing-receiver", "closing-receiver", { acknowledgesReceipts: true });
    const sender = await register("stalled-sender", "stalled-sender");
    assert.deepEqual(outcome(await planner.send("silent-receiver", { text: "never confirmed" })),
      { delivered: false, delivery: "unknown", outcomeKnown: false, retryable: true, code: "E_RECEIPT_TIMEOUT" });
    // An ask whose receipt timed out keeps its reply route, so a receiver that was only slow can still answer.
    assert.equal((await planner.send("silent-receiver", { messageId: "slow-ask", text: "still there?", expectsReply: true })).delivery, "unknown");
    const lateReply = waitForReply(planner, "slow-ask");
    silent.writeMessage(silent.socket, { type: "send", to: planner.sessionId, message: { id: "slow-answer", timestamp: Date.now(), replyTo: "slow-ask", content: { text: "yes" } } });
    assert.equal((await lateReply).message.content.text, "yes");
    closing.socket.on("data", createMessageReader((frame) => {
      if ((frame as { type?: string }).type === "message") closing.socket.destroy();
    }, () => undefined));
    assert.deepEqual(outcome(await planner.send("closing-receiver", { text: "dropped" })),
      { delivered: false, delivery: "unknown", outcomeKnown: false, retryable: true, code: "E_RECEIVER_DISCONNECTED" });
    // Clients that never promised receipts keep the immediate socket_delivered result.
    assert.equal((await planner.send(orchestrator.sessionId!, { text: "bare client" })).delivery, "socket_delivered");

    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(planner, "receipt-worker");
    assert.equal((await planner.send(worker.id, { text: "confirmed" })).delivery, "socket_delivered");

    const results: Array<Record<string, unknown>> = [];
    sender.socket.on("data", createMessageReader((frame) => {
      const result = frame as Record<string, unknown>;
      if ((result.type === "delivered" || result.type === "delivery_failed") && result.messageId === "stalled-receipt") results.push(result);
    }, () => undefined));
    const send = () => sender.writeMessage(sender.socket, {
      type: "send",
      to: worker.id,
      message: { id: "stalled-receipt", timestamp: Date.now(), content: { text: "inject once" } },
    });
    send();
    // The receiving extension runs in this process: stall it past the broker's receipt timeout.
    const stallUntil = Date.now() + 800;
    while (Date.now() < stallUntil) { /* stalled receiver */ }
    await waitForCondition(() => results.length === 1, "unconfirmed delivery result");
    assert.equal(results[0]?.delivery, "unknown");
    send();
    await waitForCondition(() => results.length === 2, "retried delivery result");
    assert.equal(results[1]?.delivery, "socket_delivered");
    await new Promise((resolve) => setTimeout(resolve, 100));
    const injected = harness.sentMessages.filter((sent) => (sent.message.details as { message?: Message } | undefined)?.message?.id === "stalled-receipt");
    assert.equal(injected.length, 1);
  } finally {
    try {
      await harness.emitLifecycle("session_shutdown");
    } finally {
      for (const socket of rawSockets) socket.destroy();
      await cleanup();
    }
  }
});

const legacyBrokerMissingReason = "Session not found";
const legacyBrokerReply = "The legacy peer answered";

async function withFeaturelessBroker(
  run: (peer: SessionInfo, frameTypes: string[]) => Promise<void>,
  beforeHealthReply?: () => void,
  onAsk?: (askId: string, deliver: (from: SessionInfo, message: Message) => void) => void,
  onAskTargetMiss?: (to: string, askId: string) => void,
  features?: string[],
): Promise<void> {
  const net = await import("node:net");
  const { getBrokerSocketPath, getIntercomDirPath } = await import("./broker/paths.ts");
  const { createMessageReader, writeMessage } = await import("./broker/framing.ts");
  const peer: SessionInfo = {
    id: "legacy-peer", name: "legacy-peer", cwd: repoDir, model: "test-model",
    pid: process.pid, startedAt: Date.now(), lastActivity: Date.now(),
    ...(features?.includes("exact-send-v1") ? { endpointEpoch: "listed-epoch" } : {}),
  };
  const frameTypes: string[] = [];
  const sockets = new Set<import("node:net").Socket>();
  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
    socket.on("data", createMessageReader((frame) => {
      const request = frame as ClientMessage | { type: "health"; requestId: string };
      frameTypes.push(request.type);
      // Match the pre-upgrade fork broker's registration, send results, and unknown-frame handling.
      switch (request.type) {
        case "health":
          beforeHealthReply?.();
          writeMessage(socket, { type: "health_ok", requestId: request.requestId, protocol: "pi-intercom", version: 1 });
          break;
        case "register":
          writeMessage(socket, { type: "registered", sessionId: request.sessionId ?? "legacy-client", ...(features ? { features } : {}) });
          break;
        case "list":
          writeMessage(socket, { type: "sessions", requestId: request.requestId, sessions: [peer] });
          break;
        case "send": {
          const { id: messageId, expectsReply } = request.message;
          if (request.to !== peer.id) {
            const exerciseFallback = expectsReply && onAskTargetMiss !== undefined;
            if (exerciseFallback) onAskTargetMiss(request.to, messageId);
            writeMessage(socket, {
              type: "delivery_failed", messageId, reason: legacyBrokerMissingReason,
              ...(exerciseFallback ? { code: "E_TARGET_NOT_FOUND" } : {}),
            });
            break;
          }
          writeMessage(socket, { type: "delivered", messageId, ...(features?.includes("exact-send-v1") ? { delivery: "socket_delivered" as const } : {}) });
          if (expectsReply) {
            const deliver = (from: SessionInfo, message: Message) => writeMessage(socket, { type: "message", from, message });
            if (onAsk) onAsk(messageId, deliver);
            else deliver(peer, { id: "legacy-reply", replyTo: messageId, timestamp: Date.now(), content: { text: legacyBrokerReply } });
          }
          break;
        }
        case "unregister":
        case "presence":
        case "cancel_ask":
          break;
        case "message_receipt":
          if (!onAsk) socket.destroy();
          break;
        default:
          socket.destroy();
      }
    }, () => socket.destroy()));
  });
  const agentDir = mkdtempSync(path.join(tmpdir(), "pi-intercom-legacy-"));
  try {
    await withEnv("PI_CODING_AGENT_DIR", agentDir, async () => {
      mkdirSync(getIntercomDirPath(), { recursive: true });
      server.listen(getBrokerSocketPath());
      await once(server, "listening");
      try {
        await run(peer, frameTypes);
      } finally {
        const closed = once(server, "close");
        server.close();
        for (const socket of sockets) socket.destroy();
        await closed;
      }
    });
  } finally {
    rmSync(agentDir, { recursive: true, force: true });
  }
}

for (const delivered of [true, false]) {
  test(`IntercomClient settles a ${delivered ? "delivered" : "failed"} send on a featureless broker`, { concurrency: false }, async () => {
    await withFeaturelessBroker(async (peer) => {
      const client = new IntercomClient();
      try {
        await connectClientWithScope(client, undefined, "legacy-sender", "legacy-sender");
        const id = "legacy-send";
        const result = await client.send(delivered ? peer.id : "missing-peer", { messageId: id, text: "Legacy send" });
        assert.deepEqual(result, {
          id, delivered, delivery: delivered ? "socket_delivered" : "failed", retryable: false, outcomeKnown: true,
          ...(delivered ? {} : { reason: legacyBrokerMissingReason }),
        });
      } finally {
        await client.disconnect();
      }
    });
  });
}

test("intercom ask resolves on a featureless broker", { concurrency: false }, async () => {
  await withIntercomScope(undefined, () => withFeaturelessBroker(async (peer) => {
    const { default: piIntercomExtension } = await import("./index.ts");
    const harness = createExtensionHarness("legacy-asker");
    try {
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      const tool = harness.tools.find(candidate => candidate.name === "intercom")!;
      const result = await tool.execute("legacy-ask", { action: "ask", to: peer.id, message: "Can you reply?" }, new AbortController().signal, undefined, harness.ctx);
      assert.equal(result.details?.recipientLabel, peer.name, result.content[0]?.text);
      assert.ok(result.content[0]?.text.includes(legacyBrokerReply));
    } finally {
      await harness.emitLifecycle("session_shutdown");
    }
  }));
});

test("only replies to live own asks may wake an idle session from a relay", { concurrency: false }, async (t) => {
  const { default: piIntercomExtension } = await import("./index.ts");
  for (const inboundTrigger of ["always", "replies", "never"] as const) {
    await t.test(inboundTrigger, async () => {
      type Deliver = (from: SessionInfo, message: Message) => void;
      let pending: { id: string; deliver: Deliver } | undefined;
      await withIntercomScope(undefined, () => withFeaturelessBroker(async (peer) => {
        await withIntercomConfig({ inboundTrigger }, async () => {
          const harness = createExtensionHarness("relay-wake-asker", { hasUI: true });
          const controller = new AbortController();
          let ask: Promise<CapturedToolResult> | undefined;
          try {
            piIntercomExtension(harness.pi as never, "1.2.0");
            await harness.emitLifecycle("session_start");
            const tool = harness.tools.find((candidate) => candidate.name === "intercom")!;
            ask = tool.execute("relay-wake-ask", { action: "ask", to: peer.id, message: "Can you reply?" }, controller.signal, undefined, harness.ctx);
            await waitForCondition(() => pending !== undefined, "outgoing ask frame");
            const { id: askId, deliver } = pending!;
            const bridge = { ...peer, id: "relay-bridge", name: "reviewer@workstation" };
            const relay: Message["crossMachine"] = {
              type: "ssh-relay", version: 1, trust: "ssh-asserted",
              origin: { name: "reviewer", machine: "workstation", sessionId: "remote-reviewer" },
            };
            const inject = (id: string, extra: Partial<Message> = {}) => deliver(extra.crossMachine ? bridge : peer, {
              id, timestamp: Date.now(), content: { text: id }, ...extra,
            });
            inject("relay-unsolicited", { crossMachine: relay });
            inject("relay-unrelated", { crossMachine: relay, replyTo: "not-our-ask" });
            inject("relay-pending", { crossMachine: relay, replyTo: askId });
            inject("relay-no-wake", { crossMachine: relay, replyTo: askId, noWake: true });
            inject("local-unsolicited");
            inject("local-reply", { replyTo: "other-local-message" });
            inject("local-no-wake", { noWake: true });
            await waitForCondition(() => harness.sentMessages.length === 7, "initial relay and local messages");

            controller.abort();
            assert.equal((await ask).details?.error, true);
            inject("relay-stale", { crossMachine: relay, replyTo: askId });
            inject("after-stale", { noWake: true });
            await waitForCondition(() => harness.sentMessages.some((item) =>
              (item.message.details as { message: Message }).message.id === "after-stale"), "post-stale barrier");
            const injected = Object.fromEntries(harness.sentMessages.map(({ message, options }) => [
              (message.details as { message: Message }).message.id, options?.triggerTurn === true,
            ]));
            assert.deepEqual(injected, {
              "relay-unsolicited": false,
              "relay-unrelated": false,
              "relay-pending": inboundTrigger !== "never",
              "relay-no-wake": false,
              "local-unsolicited": inboundTrigger === "always",
              "local-reply": inboundTrigger !== "never",
              "local-no-wake": false,
              "after-stale": false,
            });
          } finally {
            controller.abort();
            await ask;
            await harness.emitLifecycle("session_shutdown");
          }
        });
      }, undefined, (id, deliver) => { pending = { id, deliver }; }));
    });
  }
  await t.test("a relay reply may wake only for the current name-prefix fallback attempt", async () => {
    type Deliver = (from: SessionInfo, message: Message) => void;
    let pending: { id: string; deliver: Deliver } | undefined;
    const misses: { to: string; id: string }[] = [];
    // ID prefixes are case-sensitive; this matches only as a case-insensitive name prefix.
    const target = "LEGAC";
    await withIntercomScope(undefined, () => withFeaturelessBroker(async (peer) => {
      await withIntercomConfig({ inboundTrigger: "always" }, async () => {
        const harness = createExtensionHarness("relay-fallback-asker", { hasUI: true });
        const controller = new AbortController();
        let ask: Promise<CapturedToolResult> | undefined;
        try {
          piIntercomExtension(harness.pi as never, "1.2.0");
          await harness.emitLifecycle("session_start");
          const tool = harness.tools.find((candidate) => candidate.name === "intercom")!;
          ask = tool.execute("relay-fallback-ask", { action: "ask", to: target, message: "Can you reply?" }, controller.signal, undefined, harness.ctx);
          await waitForCondition(() => pending !== undefined, "outgoing fallback ask frame");
          assert.equal(misses.length, 1);
          assert.equal(misses[0]!.to, target);
          const { id: askId, deliver } = pending!;
          assert.notEqual(misses[0]!.id, askId);
          const bridge = { ...peer, id: "relay-bridge", name: "reviewer@workstation" };
          const relay: Message["crossMachine"] = {
            type: "ssh-relay", version: 1, trust: "ssh-asserted",
            origin: { name: "reviewer", machine: "workstation", sessionId: "remote-reviewer" },
          };
          const inject = (id: string, replyTo: string) => deliver(bridge, {
            id, replyTo, crossMachine: relay, timestamp: Date.now(), content: { text: id },
          });
          inject("relay-first-attempt", misses[0]!.id);
          inject("relay-fallback-attempt", askId);
          await waitForCondition(() => harness.sentMessages.length === 2, "relay replies to both fallback attempts");
          assert.deepEqual(harness.sentMessages.map(({ message, options }) => [
            (message.details as { message: Message }).message.id, options?.triggerTurn === true,
          ]), [["relay-first-attempt", false], ["relay-fallback-attempt", true]]);
        } finally {
          controller.abort();
          await ask;
          await harness.emitLifecycle("session_shutdown");
        }
      });
    }, undefined, (id, deliver) => { pending = { id, deliver }; }, (to, id) => { misses.push({ to, id }); }));
  });
});

test("IntercomClient refuses cancelMessage without writing a frame on a featureless broker", { concurrency: false }, async () => {
  await withFeaturelessBroker(async (peer, frameTypes) => {
    const client = new IntercomClient();
    try {
      await connectClientWithScope(client, undefined, "legacy-sender", "legacy-sender");
      const frameCount = frameTypes.length;
      const { delivered, code } = await client.cancelMessage("legacy-cancel");
      assert.deepEqual({ delivered, code }, { delivered: false, code: "E_CANCEL_UNSUPPORTED" });
      // The round trip flushes any earlier writes and proves the broker kept the connection open.
      assert.deepEqual(await client.listSessions(), [peer]);
      assert.deepEqual(frameTypes.slice(frameCount), ["list"]);
    } finally {
      await client.disconnect();
    }
  });
});

test("IntercomClient refuses scoped registration before writing a register frame to a featureless broker", { concurrency: false }, async () => {
  await withFeaturelessBroker(async (_peer, frameTypes) => {
    const client = new IntercomClient();
    try {
      await assert.rejects(connectClientWithScope(client, "legacy-isolated", "scoped-client", "scoped-client"), { code: "E_SCOPE_UNSUPPORTED" });
      assert.equal(client.isConnected(), false);
      assert.deepEqual(frameTypes, ["health"]);
    } finally {
      await client.disconnect();
    }
  });
});

test("IntercomClient can send after disconnect overlaps a scoped refusal from a featureless broker", { concurrency: false }, async () => {
  const client = new IntercomClient();
  let disconnecting: Promise<void> | undefined;
  await withFeaturelessBroker(async (peer) => {
    try {
      await assert.rejects(connectClientWithScope(client, "legacy-isolated", "reused-client", "reused-client"), { code: "E_SCOPE_UNSUPPORTED" });
      assert.ok(disconnecting);
      await disconnecting;
      assert.equal(client.isConnected(), false);

      await connectClientWithScope(client, undefined, "reused-client", "reused-client");
      assert.equal((await client.send(peer.id, { text: "Send after reconnect" })).delivered, true);
      assert.equal(client.isConnected(), true);
    } finally {
      await client.disconnect();
    }
  }, () => { disconnecting = client.disconnect(); });
});

test("IntercomClient registers in the default scope without a health preflight on a featureless broker", { concurrency: false }, async () => {
  await withFeaturelessBroker(async (peer, frameTypes) => {
    const client = new IntercomClient();
    try {
      await connectClientWithScope(client, undefined, "default-client", "default-client");
      assert.equal(client.sessionId, "default-client");
      assert.deepEqual(await client.listSessions(), [peer]);
      assert.deepEqual(frameTypes, ["register", "list"]);
    } finally {
      await client.disconnect();
    }
  });
});

test("IntercomClient registers in a named scope on the fork broker", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const client = new IntercomClient();
  try {
    await connectClientWithScope(client, "isolated-scope", "scoped-client", "scoped-client");
    assert.deepEqual((await client.listSessions()).map(({ id }) => id), ["scoped-client"]);
    assert.equal((await planner.listSessions()).some(({ id }) => id === "scoped-client"), false);
  } finally {
    await client.disconnect();
    await cleanup();
  }
});

test("intercom status reports unsupported scope without registering on a featureless broker", { concurrency: false }, async () => {
  await withFeaturelessBroker(async (_peer, frameTypes) => {
    await withIntercomScope("legacy-isolated", async () => {
      const { default: piIntercomExtension } = await import("./index.ts");
      const harness = createExtensionHarness("legacy-scoped");
      try {
        piIntercomExtension(harness.pi as never);
        await harness.emitLifecycle("session_start");
        const tool = harness.tools.find((candidate) => candidate.name === "intercom")!;
        const result = await tool.execute("legacy-status", { action: "status" }, new AbortController().signal, undefined, harness.ctx);
        assert.deepEqual(result.details, { error: true, code: "E_SCOPE_UNSUPPORTED" });
        assert.equal(frameTypes.includes("register"), false);
      } finally {
        await harness.emitLifecycle("session_shutdown");
      }
    });
  });
});

test("IntercomClient settles an in-flight send and cancellation of the same message independently", { concurrency: false }, async (t) => {
  const { createMessageReader } = await import("./broker/framing.ts");
  const { planner, cleanup } = await setupClients();
  const receiver = await connectRawFixture(t, cleanup, "send-cancel-receiver", "send-cancel-receiver", { acknowledgesReceipts: true });
  const messageId = "in-flight-send-and-cancel";
  let received = false;
  receiver.socket.on("data", createMessageReader((frame) => {
    const message = frame as BrokerMessage;
    if (message.type === "message" && message.message.id === messageId) received = true;
  }, (error) => { throw error; }));
  let sendResult: SendResult | undefined;
  const send = planner.send("send-cancel-receiver", { messageId, text: "Confirm receipt after cancellation" });
  void send.then((result) => { sendResult = result; }, () => undefined);
  await waitForCondition(() => received, "receiver to get the message without acknowledging it");
  const cancelResult = await planner.cancelMessage(messageId);
  assert.equal(cancelResult.delivered, true);

  // The receiver had already taken the message and still sends receipt proof.
  receiver.writeMessage(receiver.socket, { type: "message_receipt", receipt: { messageId, status: "receiver_received", timestamp: Date.now() } });
  await waitForCondition(() => sendResult !== undefined, "original IntercomClient.send result");
  assert.equal((await send).delivered, true);
});

for (const scenario of ["duplicate", "late"] as const) {
  test(`IntercomClient ignores ${scenario} cancel acknowledgements while a send awaits receipt`, { concurrency: false }, async (t) => {
    const messageId = `send-with-${scenario}-cancel-ack`;
    const preload = path.join(sharedHomeDir, `${messageId}.mjs`);
    const release = path.join(sharedHomeDir, `${messageId}.release`);
    writeFileSync(preload, `
      import { existsSync, writeFileSync } from "node:fs";
      import { Socket } from "node:net";
      const write = Socket.prototype.write;
      const held = new WeakMap();
      Socket.prototype.write = function (chunk, ...args) {
        if (Buffer.isBuffer(chunk) && chunk.length >= 4 && chunk.readUInt32BE() === chunk.length - 4) {
          const frame = JSON.parse(chunk.toString("utf8", 4));
          if (frame.type === "delivered" && frame.delivery === undefined && frame.messageId === ${JSON.stringify(messageId)}) {
            const frames = held.get(this) ?? [];
            frames.push(chunk);
            held.set(this, frames);
            return true;
          }
          if (frame.type === "sessions" && held.has(this) && existsSync(${JSON.stringify(release)})) {
            const frames = held.get(this);
            held.delete(this);
            // The fixed client sends only one cancel. Still deliver two acknowledgements to exercise routing.
            if (${scenario === "duplicate"} && frames.length === 1) frames.push(frames[0]);
            for (const reply of frames) write.call(this, reply);
            writeFileSync(${JSON.stringify(release)}, String(frames.length));
          }
        }
        return write.call(this, chunk, ...args);
      };
    `);
    const { planner, cleanup } = await setupClients(preload);
    const receiver = new IntercomClient();
    try {
      await receiver.connect({
        name: "cancel-ack-receiver", cwd: repoDir, model: "test", pid: process.pid,
        startedAt: Date.now(), lastActivity: Date.now(), acknowledgesReceipts: true,
      });
      let controls = 0;
      receiver.on("message_control", () => { controls++; });
      const received = once(receiver, "message", { signal: AbortSignal.timeout(3000) });
      let sendSettled = false;
      const send = planner.send(receiver.sessionId!, { messageId, text: "Await a real receipt" });
      void send.then(() => { sendSettled = true; }, () => { sendSettled = true; });
      await received;

      let firstResult: SendResult | undefined;
      let duplicateResult: SendResult | undefined;
      if (scenario === "duplicate") {
        void planner.cancelMessage(messageId).then((result) => { firstResult = result; }, () => undefined);
        void planner.cancelMessage(messageId).then((result) => { duplicateResult = result; }, () => undefined);
      } else {
        // Expire only the cancel timer; the send is already in flight on its real timer.
        t.mock.timers.enable({ apis: ["setTimeout"] });
        try {
          const timedOut = assert.rejects(planner.cancelMessage(messageId));
          t.mock.timers.tick(10_000);
          await timedOut;
        } finally {
          t.mock.timers.reset();
        }
      }
      writeFileSync(release, "");
      await planner.listSessions(); // The broker flushes the held acknowledgements before this list result.
      await receiver.listSessions(); // Receiver-side barrier for the number of cancel frames sent.
      assert.equal(readFileSync(release, "utf8"), scenario === "duplicate" ? "2" : "1");
      assert.equal(sendSettled, false, "cancel acknowledgements cannot settle the send");
      assert.equal(controls, 1);
      if (scenario === "duplicate") {
        assert.equal(firstResult?.delivered, true);
        assert.deepEqual({ delivered: duplicateResult?.delivered, code: duplicateResult?.code }, { delivered: false, code: "E_CANCEL_PENDING" });
      }

      receiver.sendMessageReceipt({ messageId, status: "expired", timestamp: Date.now() });
      const { delivered, code } = await send;
      assert.deepEqual({ delivered, code }, { delivered: false, code: "E_RECEIVER_REFUSED" });
    } finally {
      await receiver.disconnect().catch(() => undefined);
      await cleanup();
      rmSync(preload, { force: true });
      rmSync(release, { force: true });
    }
  });
}

async function withHeartbeatPeers<T>(
  run: (planner: IntercomClient, silent: Awaited<ReturnType<typeof connectRawRegistered>>) => Promise<T>,
  connect: typeof connectRawRegistered = connectRawRegistered,
): Promise<T> {
  const { planner, cleanup } = await withEnv("PI_INTERCOM_LIVENESS_SWEEP_MS", "50", setupClients);
  const peers: Socket[] = [];
  const register = async (...args: Parameters<typeof connectRawRegistered>) => {
    const peer = await connect(...args);
    peers.push(peer.socket);
    return peer;
  };
  try {
    const silent = await register("silent-heartbeat", "silent-heartbeat", { livenessIntervalMs: 100 });
    await register("no-heartbeat-promise", "no-heartbeat-promise");
    return await run(planner, silent);
  } finally {
    for (const socket of peers) socket.destroy();
    await cleanup();
  }
}

test("two failed raw registrations leave no peer or broker behind (CR-23)", { concurrency: false }, async () => {
  const pidPath = path.join(fixtureAgentDir, "intercom", "broker.pid");
  for (let attempt = 0; attempt < 2; attempt += 1) {
    let first: Awaited<ReturnType<typeof connectRawRegistered>> | undefined;
    let brokerPid: number | undefined;
    try {
      await assert.rejects(withHeartbeatPeers(async () => assert.fail("registration unexpectedly succeeded"), async (id, name, overrides) => {
        if (first) return connectRawRegistered(id, name, { livenessIntervalMs: "invalid" });
        brokerPid = Number(readFileSync(pidPath, "utf8"));
        first = await connectRawRegistered(id, name, overrides);
        return first;
      }));
      assert.ok(brokerPid && first);
      assert.deepEqual({ socketClosed: first.socket.destroyed, pidFilePresent: existsSync(pidPath) }, {
        socketClosed: true, pidFilePresent: false,
      });
      assert.throws(() => process.kill(brokerPid!, 0), { code: "ESRCH" });
    } finally {
      first?.socket.destroy();
      if (brokerPid && existsSync(pidPath)) {
        process.kill(brokerPid, "SIGTERM");
        await waitForCondition(() => !existsSync(pidPath), "failed fixture broker to exit");
      }
    }
  }
});

test("broker keeps a silent local socket registered until it closes", { concurrency: false }, async () => {
  const heartbeating = new IntercomClient();
  await withHeartbeatPeers(async (planner, silent) => {
    try {
      await withEnv("PI_INTERCOM_LIVENESS_INTERVAL_MS", "200", () => heartbeating.connect({
        name: "heartbeating", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now(),
      }));
      // Simulate an event-loop-blocked client: its socket stays open but sends no
      // frames for six times its advertised three-interval deadline.
      await new Promise((resolve) => setTimeout(resolve, 1800));
      const roster = (await planner.listSessions()).map((session) => session.id);
      assert.ok(roster.includes("silent-heartbeat"), "a blocked local client stays registered");
      assert.ok(roster.includes(heartbeating.sessionId!), "a heartbeating client stays registered");
      assert.ok(roster.includes("no-heartbeat-promise"), "a client that never promised a heartbeat is not dropped");
      // The same connection can resume traffic without reconnecting/re-registering.
      const { createMessageReader } = await import("./broker/framing.ts");
      await new Promise<void>((resolve, reject) => {
        const timeout = setTimeout(() => reject(new Error("Resumed list timed out")), 2000);
        const reader = createMessageReader((msg) => {
          if (typeof msg === "object" && msg !== null && "type" in msg && msg.type === "sessions") {
            clearTimeout(timeout);
            silent.socket.off("data", reader);
            resolve();
          }
        }, reject);
        silent.socket.on("data", reader);
        silent.writeMessage(silent.socket, { type: "list", requestId: "resumed-list" });
      });
      silent.socket.destroy();
      await waitForNoSessionId(planner, "silent-heartbeat");
      assert.equal((await planner.send("silent-heartbeat", { text: "for later" })).delivery, "queued");
    } finally {
      await heartbeating.disconnect().catch(() => undefined);
    }
  });
});

test("broker removes a local client killed without disconnecting and queues its mail", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const child = spawn(process.execPath, [...tsxImportArgs, "--input-type=module", "-e", `
    import { IntercomClient } from './broker/client.ts';
    const client = new IntercomClient();
    await client.connect({
      name: 'killed-local-client', cwd: process.cwd(), model: 'test-model',
      pid: process.pid, startedAt: Date.now(), lastActivity: Date.now(),
    }, 'killed-local-client');
    setInterval(() => {}, 1000);
  `], {
    cwd: repoDir,
    env: fixtureChildEnv(),
    stdio: ["ignore", "pipe", "pipe"],
  });
  try {
    await waitForSessionByName(planner, "killed-local-client");
    const exited = once(child, "exit");
    child.kill("SIGKILL");
    await exited;
    await waitForNoSessionId(planner, "killed-local-client");
    assert.equal((await planner.send("killed-local-client", { text: "after exit" })).delivery, "queued");
  } finally {
    if (child.exitCode === null && child.signalCode === null) {
      const exited = once(child, "exit");
      child.kill("SIGKILL");
      await exited;
    }
    await cleanup();
  }
});

for (const pressure of ["replay TTL", "replay capacity"] as const) {
  test(`broker keeps queued replay identity past ${pressure} until cancellation`, { concurrency: false }, async () => {
    const clockDir = mkdtempSync(path.join(tmpdir(), "pi-intercom-mailbox-clock-"));
    const clockPath = path.join(clockDir, "clock.mjs");
    const advancePath = path.join(clockDir, "advance");
    writeFileSync(clockPath, pressure === "replay TTL" ? `
      import { existsSync } from "node:fs";
      const now = Date.now;
      Date.now = () => now() + (existsSync(${JSON.stringify(advancePath)}) ? 2 * 60 * 60 * 1000 : 0);
    ` : `
      const now = Date.now;
      let offset = 0;
      Date.now = () => now() + (offset += 10); // Refill the rate limiter without a real-time delay.
    `);
    const target = new IntercomClient();
    let setup: Awaited<ReturnType<typeof setupClients>> | undefined;
    const registration = { name: "queued-replay-worker", cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() };
    const targetId = "queued-replay-target";
    const mail = { messageId: "queued-replay-mail", text: "Deliver at most once" };
    const received: Message[] = [];
    target.on("message", (_from, message: Message) => received.push(message));
    try {
      setup = await setupClients(clockPath);
      const { planner, orchestrator } = setup;
      await target.connect(registration, targetId);
      await target.disconnect();
      await waitForNoSessionId(planner, targetId);
      assert.equal((await planner.send(targetId, mail)).delivery, "queued");

      if (pressure === "replay TTL") {
        writeFileSync(advancePath, "");
      } else {
        for (let i = 0; i < 4096; i += 1) {
          assert.equal((await planner.send(orchestrator.sessionId!, { text: "Fill replay history" })).delivery, "socket_delivered");
        }
      }
      assert.equal((await planner.send(targetId, mail)).delivery, "queued");
      assert.equal((await planner.cancelMessage(mail.messageId)).delivered, true);
      await target.connect(registration, targetId);
      await target.listSessions();
      assert.deepEqual(received.map(({ id }) => id), []);
      assert.equal((await planner.send(targetId, mail)).code, "E_DELIVERY_CANCELLED");
    } finally {
      await target.disconnect();
      await setup?.cleanup();
      rmSync(clockDir, { recursive: true, force: true });
    }
  });
}

test("broker keeps flushed mail queued until the receiving socket proves receipt, even across reconnects", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const sender = new IntercomClient();
  const target = new IntercomClient();
  const senderId = "mailbox-proof-sender";
  const targetId = "mailbox-proof-target";
  const registration = { cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() };
  const connectSender = () => sender.connect({ ...registration, name: senderId }, senderId);
  const connectTarget = () => target.connect({ ...registration, name: targetId, acknowledgesReceipts: true }, targetId);
  const mail = { messageId: "mailbox-receipt-proof", text: "Keep this until received" };
  const received: Message[] = [];
  target.on("message", (_from, message: Message) => received.push(message));
  const send = () => sender.send(targetId, mail);
  const prove = (client: IntercomClient) => client.sendMessageReceipt({ messageId: mail.messageId, status: "receiver_received", timestamp: Date.now() });
  try {
    await connectSender();
    await connectTarget();
    await target.disconnect();
    await waitForNoSessionId(planner, targetId);
    assert.equal((await send()).delivery, "queued");

    await connectTarget();
    await waitForReplyMessage(received, mail.messageId);
    prove(orchestrator);
    await orchestrator.listSessions();
    assert.equal((await send()).delivery, "queued");

    await target.disconnect();
    await waitForNoSessionId(planner, targetId);
    assert.equal((await send()).delivery, "queued");

    await connectTarget();
    await waitForCondition(() => received.length === 2, "redelivery of unconfirmed queued mail");
    assert.equal((await send()).delivery, "queued");
    assert.deepEqual(received.map(({ id }) => id), [mail.messageId, mail.messageId]);
    await sender.disconnect();
    await waitForNoSessionId(planner, senderId);
    prove(target);
    await target.listSessions();
    await connectSender();
    assert.equal((await send()).delivery, "socket_delivered");

    await target.disconnect();
    await waitForNoSessionId(planner, targetId);
    await connectTarget();
    await target.listSessions();
    assert.equal(received.length, 2);
  } finally {
    await Promise.all([sender.disconnect(), target.disconnect()]);
    await cleanup();
  }
});

for (const operation of ["supersede", "cancel"] as const) {
  test(`an unwritten ${operation} control preserves unproven mailbox delivery (PR6-${operation === "cancel" ? "B1" : "T3-B2"})`, { concurrency: false }, async (t) => {
    const messageId = `unwritten-${operation}-original`;
    const preload = path.join(sharedHomeDir, `${messageId}.mjs`);
    writeFileSync(preload, `
      import { Socket } from "node:net";
      const write = Socket.prototype.write;
      let receiver;
      Socket.prototype.write = function (chunk, ...args) {
        if (Buffer.isBuffer(chunk) && chunk.length >= 4 && chunk.readUInt32BE() === chunk.length - 4) {
          const frame = JSON.parse(chunk.toString("utf8", 4));
          if (frame.type === "message" && frame.message?.id === ${JSON.stringify(messageId)}) {
            const accepted = write.call(this, chunk, ...args);
            receiver = this;
            Object.defineProperty(this, "writableEnded", { configurable: true, get: () => true });
            return accepted;
          }
          if ((frame.type === "delivery_failed" || frame.type === "delivered")
            && (frame.messageId === ${JSON.stringify(messageId)} || frame.messageId === ${JSON.stringify(messageId + "-replacement")}) && receiver) {
            const accepted = write.call(this, chunk, ...args);
            const closing = receiver;
            queueMicrotask(() => {
              Object.defineProperty(closing, "writableEnded", { configurable: true, get: () => false });
              closing.destroy();
            });
            return accepted;
          }
        }
        return write.call(this, chunk, ...args);
      };
    `);
    const { planner, cleanup } = await setupClients(preload);
    const targetId = `${messageId}-target`;
    const registration = { acknowledgesReceipts: true };
    const readerOptions = { bufferFrames: true };
    let target = await connectRawFixture(t, cleanup, targetId, targetId, registration, readerOptions);
    try {
      target.socket.destroy();
      await waitForNoSessionId(planner, targetId);
      assert.equal((await planner.send(targetId, { messageId, text: "Keep the original" })).delivery, "queued");
      target = await connectRawFixture(t, cleanup, targetId, targetId, registration, readerOptions);
      const delivered = await target.waitForFrame!(["message"]);
      assert.equal((delivered.message as Message).id, messageId);

      if (operation === "supersede") {
        const replacement = await planner.send(targetId, { messageId: `${messageId}-replacement`, text: "Replacement", supersedes: messageId });
        assert.deepEqual({ delivered: replacement.delivered, code: replacement.code }, { delivered: false, code: "E_TARGET_WRITE" });
      } else {
        const cancelled = await planner.cancelMessage(messageId);
        assert.deepEqual({ delivered: cancelled.delivered, code: cancelled.code }, { delivered: false, code: "E_TARGET_WRITE" });
      }

      target.socket.destroy();
      await waitForNoSessionId(planner, targetId);
      target = await connectRawFixture(t, cleanup, targetId, targetId, registration, readerOptions);
      const redelivered = await target.waitForFrame!(["message"]);
      assert.equal((redelivered.message as Message).id, messageId);
    } finally {
      target.socket.destroy();
      await cleanup();
      rmSync(preload, { force: true });
    }
  });
}

for (const disposition of ["refused", "cancelled", "superseded"] as const) {
  test(`broker does not redeliver unconfirmed queued mail once ${disposition}`, { concurrency: false }, async () => {
    const { planner, cleanup } = await setupClients();
    const target = new IntercomClient();
    const id = "mailbox-terminal-target";
    const registration = { name: id, cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now(), acknowledgesReceipts: true };
    const mail = { messageId: "mailbox-terminal-message", text: "Original" };
    const received: Message[] = [];
    const controls: string[] = [];
    target.on("message", (_from, message: Message) => received.push(message));
    target.onMessageControl((_from, control) => controls.push(`${control.action}:${control.messageId}`));
    const prove = (messageId: string, status: "expired" | "receiver_received") => target.sendMessageReceipt({ messageId, status, timestamp: Date.now() });
    try {
      await target.connect(registration, id);
      await target.disconnect();
      await waitForNoSessionId(planner, id);
      assert.equal((await planner.send(id, mail)).delivery, "queued");
      await target.connect(registration, id);
      await waitForReplyMessage(received, mail.messageId);
      if (disposition === "refused") {
        prove(mail.messageId, "expired");
      } else if (disposition === "cancelled") {
        assert.equal((await planner.cancelMessage(mail.messageId)).delivered, true);
        prove(mail.messageId, "receiver_received"); // A late proof cannot undo cancellation.
      } else {
        const superseding = planner.send(id, { text: "Replacement", messageId: "mailbox-replacement", supersedes: mail.messageId });
        void superseding.catch(() => undefined);
        await waitForReplyMessage(received, "mailbox-replacement");
        prove("mailbox-replacement", "receiver_received");
        assert.equal((await superseding).delivery, "socket_delivered");
      }
      await target.listSessions();
      const replay = await planner.send(id, mail);
      const codes = { refused: "E_RECEIVER_REFUSED", cancelled: "E_DELIVERY_CANCELLED", superseded: "E_DELIVERY_SUPERSEDED" };
      assert.equal(replay.code, codes[disposition]);
      const actions = { refused: [], cancelled: [`cancel:${mail.messageId}`], superseded: [`supersede:${mail.messageId}`] };
      assert.deepEqual(controls, actions[disposition]);
      await target.disconnect();
      await waitForNoSessionId(planner, id);
      await target.connect(registration, id);
      await target.listSessions();
      assert.equal(received.filter(({ id: receivedId }) => receivedId === mail.messageId).length, 1);
    } finally {
      await target.disconnect();
      await cleanup();
    }
  });
}

test("broker reserves an evicted mailbox id while its receiver can still send receipts", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await withEnv("PI_INTERCOM_RECEIPT_TIMEOUT_MS", "1000", setupClients);
  const target = new IntercomClient();
  const offline = new IntercomClient();
  const registration = { cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() };
  const targetId = "mailbox-eviction-target";
  const offlineId = "mailbox-filler-target";
  const connectTarget = () => target.connect({ ...registration, name: targetId, acknowledgesReceipts: true }, targetId);
  const mail = { messageId: "evicted-in-flight-mail", text: "Original" };
  const received: Message[] = [];
  target.on("message", (_from, message: Message) => received.push(message));
  try {
    await connectTarget();
    await offline.connect({ ...registration, name: offlineId }, offlineId);
    await Promise.all([target.disconnect(), offline.disconnect()]);
    await Promise.all([waitForNoSessionId(planner, targetId), waitForNoSessionId(planner, offlineId)]);
    assert.equal((await planner.send(targetId, mail)).delivery, "queued");
    await connectTarget();
    await waitForReplyMessage(received, mail.messageId);
    await offline.connect({ ...registration, name: "mailbox-extra-sender" }, "mailbox-extra-sender");
    for (const sender of [planner, orchestrator, offline]) {
      for (let i = 0; i < 86; i++) assert.equal((await sender.send(offlineId, { text: "Filler" })).delivery, "queued");
    }
    assert.equal((await planner.send(targetId, mail)).code, "E_DELIVERY_EVICTED");
    const conflict = await orchestrator.send(targetId, { ...mail, text: "Conflict" });
    assert.equal(conflict.code, "E_MESSAGE_ID_REUSE");
    target.sendMessageReceipt({ messageId: mail.messageId, status: "receiver_received", timestamp: Date.now() });
    await target.listSessions();
    assert.deepEqual(received.map(({ content }) => content.text), [mail.text]);
    assert.equal((await planner.send(targetId, mail)).code, "E_DELIVERY_EVICTED");
  } finally {
    await Promise.all([target.disconnect(), offline.disconnect()]);
    await cleanup();
  }
});

test("mailbox flush and offline handoff use the cwd from registration when a symlink moves (I2H-reviewer-1)", { concurrency: false, skip: process.platform === "win32" }, async () => {
  const root = mkdtempSync(path.join(tmpdir(), "pi-intercom-mailbox-cwd-"));
  const projectA = path.join(root, "a");
  const projectB = path.join(root, "b");
  const link = path.join(root, "project");
  const original = new IntercomClient();
  const inA = new IntercomClient();
  const inB = new IntercomClient();
  let cleanup: (() => Promise<void>) | undefined;
  const originalId = "mailbox-cwd-original";
  const registration = { name: "mailbox-cwd-name", model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() };
  const receivedInA: string[] = [];
  const receivedInB: string[] = [];
  inA.on("message", (_from, message: Message) => receivedInA.push(message.id));
  inB.on("message", (_from, message: Message) => receivedInB.push(message.id));
  try {
    mkdirSync(projectA);
    mkdirSync(projectB);
    symlinkSync(projectA, link, "dir");
    const clients = await setupClients();
    cleanup = clients.cleanup;
    const { planner } = clients;
    await original.connect({ ...registration, cwd: link }, originalId);
    await original.disconnect();
    await waitForNoSessionId(planner, originalId);
    const flush = await planner.send(originalId, { text: "Queued before the link moved" });
    assert.equal(flush.delivery, "queued");

    rmSync(link);
    symlinkSync(projectB, link, "dir");
    await inB.connect({ ...registration, cwd: projectB }, "mailbox-cwd-b");
    const handoff = await planner.send(originalId, { text: "Sent with the wrong namesake live" });
    await inB.listSessions();
    await inA.connect({ ...registration, cwd: projectA }, "mailbox-cwd-a");
    await inA.listSessions();
    const liveHandoff = await planner.send(originalId, { text: "Sent with the right namesake live" });
    await Promise.all([inA.listSessions(), inB.listSessions()]);
    assert.deepEqual({ handoff: handoff.delivery, liveHandoff: liveHandoff.delivery, receivedInA, receivedInB }, {
      handoff: "queued", liveHandoff: "socket_delivered", receivedInA: [flush.id, handoff.id, liveHandoff.id], receivedInB: [],
    });
  } finally {
    await Promise.all([original.disconnect(), inA.disconnect(), inB.disconnect()]);
    await cleanup?.();
    rmSync(root, { recursive: true, force: true });
  }
});

// Keep both sends and their roster lookups below the per-socket frame burst limit.
async function sendDeliveryPressure(count: number, targetId: string, prefix: string): Promise<SendResult[]> {
  const batchSize = 90;
  const senders = Array.from({ length: Math.ceil(count / batchSize) }, () => new IntercomClient());
  try {
    for (const [i, sender] of senders.entries()) {
      const id = `${prefix}-sender-${i}`;
      await connectClientWithScope(sender, undefined, id, id);
    }
    return (await Promise.all(senders.map((sender, i) => Promise.all(
      Array.from({ length: Math.min(batchSize, count - i * batchSize) }, (_, j) => {
        const id = `${prefix}-${i * batchSize + j}`;
        return sender.send(targetId, { messageId: id, text: id });
      }),
    )))).flat();
  } finally {
    await Promise.all(senders.map((sender) => sender.disconnect()));
  }
}

for (const scenario of ["sender disconnect", "replay cache pressure"] as const) {
  test(`an evicted mailbox delivery keeps its receipt reservation after ${scenario} (I2H-reviewer-4)`, { concurrency: false }, async () => {
    const { planner, orchestrator, cleanup } = await withEnv("PI_INTERCOM_RECEIPT_TIMEOUT_MS", "750", setupClients);
    const target = new IntercomClient();
    const filler = new IntercomClient();
    const registration = { cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() };
    const targetId = "evicted-reservation-target";
    const fillerId = "evicted-reservation-filler";
    const senderId = planner.sessionId!;
    const connectTarget = () => target.connect({ ...registration, name: targetId, acknowledgesReceipts: true }, targetId);
    const mail = { messageId: "evicted-reservation-mail", text: "Original" };
    const received: Message[] = [];
    const originalReceipts: string[] = [];
    const otherReceipts: string[] = [];
    const unsubscribeOriginal = planner.onMessageReceipt((_from, receipt) => { if (receipt.messageId === mail.messageId) originalReceipts.push(receipt.status); });
    const unsubscribeOther = orchestrator.onMessageReceipt((_from, receipt) => { if (receipt.messageId === mail.messageId) otherReceipts.push(receipt.status); });
    target.on("message", (_from, message: Message) => received.push(message));
    try {
      await connectTarget();
      await filler.connect({ ...registration, name: fillerId }, fillerId);
      await Promise.all([target.disconnect(), filler.disconnect()]);
      await Promise.all([waitForNoSessionId(planner, targetId), waitForNoSessionId(planner, fillerId)]);
      assert.equal((await planner.send(targetId, mail)).delivery, "queued");
      await connectTarget();
      await waitForReplyMessage(received, mail.messageId);
      const fill = await sendDeliveryPressure(256, fillerId, "mailbox-reservation-filler");
      assert.ok(fill.every((result) => result.delivery === "queued"));
      assert.equal((await planner.send(targetId, mail)).code, "E_DELIVERY_EVICTED");

      let conflictingSender = planner;
      if (scenario === "sender disconnect") {
        await planner.disconnect();
        await waitForNoSessionId(orchestrator, senderId);
        conflictingSender = orchestrator;
      } else {
        const pressure = await sendDeliveryPressure(4096, orchestrator.sessionId!, "replay-reservation-filler");
        assert.ok(pressure.every((result) => result.delivery === "socket_delivered"));
      }

      const conflict = conflictingSender.send(targetId, { ...mail, text: "Conflict" });
      // On the broken broker the late receipt can make the conflicting delivery succeed.
      await waitForCondition(() => received.length > 1, "conflicting write", 100).catch(() => undefined);
      if (scenario === "sender disconnect") {
        await connectClientWithScope(planner, undefined, senderId, "planner");
      }
      target.sendMessageReceipt({ messageId: mail.messageId, status: "receiver_received", timestamp: Date.now() });
      const result = await conflict;
      await target.listSessions();
      await Promise.all([planner.listSessions(), orchestrator.listSessions()]);
      assert.deepEqual({ code: result.code, received: received.map(({ content }) => content.text), originalReceipts, otherReceipts }, {
        code: "E_MESSAGE_ID_REUSE", received: [mail.text], originalReceipts: ["receiver_received"], otherReceipts: [],
      });
    } finally {
      unsubscribeOriginal();
      unsubscribeOther();
      await Promise.all([target.disconnect(), filler.disconnect()]);
      await cleanup();
    }
  });
}

test("a retry keeps its receipt reservation for its own receipt window (I2J-reviewer-1)", { concurrency: false }, async () => {
  const clockDir = mkdtempSync(path.join(tmpdir(), "pi-intercom-receipt-retry-clock-"));
  const clockPath = path.join(clockDir, "clock.mjs");
  const advancePath = path.join(clockDir, "advance");
  writeFileSync(clockPath, `
    import { existsSync, readFileSync } from "node:fs";
    const now = Date.now;
    Date.now = () => now() + (existsSync(${JSON.stringify(advancePath)}) ? Number(readFileSync(${JSON.stringify(advancePath)}, "utf8")) : 0);
  `);
  const { planner, orchestrator, cleanup } = await withEnv("PI_INTERCOM_RECEIPT_TIMEOUT_MS", "100", () => setupClients(clockPath));
  const target = new IntercomClient();
  const registration = { cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() };
  const targetId = "receipt-retry-window-target";
  const mail = { messageId: "receipt-retry-window-mail", text: "Original" };
  const received: Message[] = [];
  const originalReceipts: string[] = [];
  const conflictingReceipts: string[] = [];
  const unsubscribeOriginal = planner.onMessageReceipt((_from, receipt) => { if (receipt.messageId === mail.messageId) originalReceipts.push(receipt.status); });
  const unsubscribeConflicting = orchestrator.onMessageReceipt((_from, receipt) => { if (receipt.messageId === mail.messageId) conflictingReceipts.push(receipt.status); });
  target.on("message", (_from, message: Message) => received.push(message));
  try {
    await target.connect({ ...registration, name: targetId, acknowledgesReceipts: true }, targetId);
    const initial = await planner.send(targetId, mail);
    writeFileSync(advancePath, String(3590_000));
    const retry = await planner.send(targetId, mail);
    writeFileSync(advancePath, String(3602_000));

    const conflict = orchestrator.send(targetId, { ...mail, text: "Conflict" });
    // Let the broken broker write the conflicting delivery before R proves A's retry.
    await waitForCondition(() => received.length > 2, "conflicting write", 100).catch(() => undefined);
    target.sendMessageReceipt({ messageId: mail.messageId, status: "receiver_received", timestamp: Date.now() });
    const conflictResult = await conflict;
    await Promise.all([target.listSessions(), planner.listSessions(), orchestrator.listSessions()]);
    assert.deepEqual({
      initial: [initial.delivery, initial.code, initial.retryable],
      retry: [retry.delivery, retry.code, retry.retryable],
      conflict: [conflictResult.delivery, conflictResult.code],
      received: received.map(({ content }) => content.text),
      originalReceipts,
      conflictingReceipts,
    }, {
      initial: ["unknown", "E_RECEIPT_TIMEOUT", true],
      retry: ["unknown", "E_RECEIPT_TIMEOUT", true],
      conflict: ["failed", "E_MESSAGE_ID_REUSE"],
      received: [mail.text, mail.text],
      originalReceipts: ["receiver_received"],
      conflictingReceipts: [],
    });
  } finally {
    unsubscribeOriginal();
    unsubscribeConflicting();
    await target.disconnect();
    await cleanup();
    rmSync(clockDir, { recursive: true, force: true });
  }
});

test("an allowed retry survives replay history pressure without weakening terminal refusals (I2J-reviewer-2)", { concurrency: false }, async () => {
  const { planner, cleanup } = await withEnv("PI_INTERCOM_RECEIPT_TIMEOUT_MS", "100", setupClients);
  const target = new IntercomClient();
  const filler = new IntercomClient();
  const registration = { cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() };
  const targetId = "receipt-replay-pressure-target";
  const fillerId = "receipt-replay-pressure-filler";
  const mail = { messageId: "receipt-replay-pressure-mail", text: "Original" };
  const finalMail = { messageId: "receipt-replay-pressure-refused", text: "Refuse this" };
  const cancelMail = { messageId: "receipt-replay-pressure-cancel", text: "Cancel this" };
  const supersededMail = { messageId: "receipt-replay-pressure-superseded", text: "Supersede this" };
  const supersedingMail = { messageId: "receipt-replay-pressure-superseding", text: "Replacement", supersedes: supersededMail.messageId };
  const received: Message[] = [];
  target.on("message", (_from, message: Message) => received.push(message));
  try {
    await target.connect({ ...registration, name: targetId, acknowledgesReceipts: true }, targetId);
    await filler.connect({ ...registration, name: fillerId }, fillerId);
    const initial = await planner.send(targetId, mail);
    const pressure = await sendDeliveryPressure(4096, fillerId, "receipt-replay-history-filler");
    assert.ok(pressure.every((result) => result.delivery === "socket_delivered"));

    const changed = await planner.send(targetId, { ...mail, text: "Changed" });
    const identicalRetry = planner.send(targetId, mail);
    await waitForCondition(() => received.filter(({ id }) => id === mail.messageId).length > 1, "identical retry", 1000);
    target.sendMessageReceipt({ messageId: mail.messageId, status: "receiver_received", timestamp: Date.now() });
    const identical = await identicalRetry;

    const finalInitial = await planner.send(targetId, finalMail);
    const finalSend = planner.send(targetId, finalMail);
    await waitForCondition(() => received.filter(({ id }) => id === finalMail.messageId).length > 1, "final retry", 1000);
    target.sendMessageReceipt({ messageId: finalMail.messageId, status: "expired", timestamp: Date.now() });
    const finalResult = await finalSend;

    const cancelInitial = await planner.send(targetId, cancelMail);
    const cancelResult = await planner.cancelMessage(cancelMail.messageId);
    const supersededInitial = await planner.send(targetId, supersededMail);
    const supersedingResult = await planner.send(targetId, supersedingMail);

    const terminalPressure = await sendDeliveryPressure(4096, fillerId, "receipt-replay-terminal-filler");
    assert.ok(terminalPressure.every((result) => result.delivery === "socket_delivered"));
    const finalRetry = await planner.send(targetId, finalMail);
    const cancelRetry = await planner.send(targetId, cancelMail);
    const supersededRetry = await planner.send(targetId, supersededMail);
    await target.listSessions();
    assert.deepEqual({
      initial: [initial.delivery, initial.code, initial.retryable],
      identical: [identical.delivery, identical.code],
      changed: [changed.delivery, changed.code],
      finalInitial: [finalInitial.delivery, finalInitial.code, finalInitial.retryable],
      final: [finalResult.delivery, finalResult.code],
      cancelInitial: [cancelInitial.delivery, cancelInitial.code, cancelInitial.retryable],
      cancel: [cancelResult.delivered, cancelResult.code],
      supersededInitial: [supersededInitial.delivery, supersededInitial.code, supersededInitial.retryable],
      superseding: [supersedingResult.delivery, supersedingResult.code, supersedingResult.retryable],
      finalRetry: [finalRetry.delivery, finalRetry.code],
      cancelRetry: [cancelRetry.delivery, cancelRetry.code],
      supersededRetry: [supersededRetry.delivery, supersededRetry.code],
      received: received.map(({ content }) => content.text),
    }, {
      initial: ["unknown", "E_RECEIPT_TIMEOUT", true],
      identical: ["socket_delivered", undefined],
      changed: ["failed", "E_MESSAGE_ID_REUSE"],
      finalInitial: ["unknown", "E_RECEIPT_TIMEOUT", true],
      final: ["failed", "E_RECEIVER_REFUSED"],
      cancelInitial: ["unknown", "E_RECEIPT_TIMEOUT", true],
      cancel: [true, undefined],
      supersededInitial: ["unknown", "E_RECEIPT_TIMEOUT", true],
      superseding: ["unknown", "E_RECEIPT_TIMEOUT", true],
      finalRetry: ["failed", "E_MESSAGE_ID_REUSE"],
      cancelRetry: ["failed", "E_MESSAGE_ID_REUSE"],
      supersededRetry: ["failed", "E_MESSAGE_ID_REUSE"],
      received: [mail.text, mail.text, finalMail.text, finalMail.text, cancelMail.text, supersededMail.text, supersedingMail.text],
    });
  } finally {
    await Promise.all([target.disconnect(), filler.disconnect()]);
    await cleanup();
  }
});

test("broker delivers a mailbox larger than its write cap without dropping the reconnecting session", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const registration = { name: "big-mailbox", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() };
  const offline = new IntercomClient();
  const target = new IntercomClient();

  try {
    await offline.connect(registration, "big-mailbox-id");
    await offline.disconnect();
    await waitForNoSessionId(planner, "big-mailbox-id");
    const text = "x".repeat(900 * 1024);
    for (let index = 0; index < 12; index += 1) {
      assert.equal((await planner.send("big-mailbox-id", { text })).delivery, "queued");
    }

    let received = 0;
    target.on("message", () => { received += 1; });
    await target.connect(registration, "big-mailbox-id");
    await waitForCondition(() => received === 12, "all 12 mailbox messages");
    assert.equal(target.isConnected(), true);
  } finally {
    await target.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("send and ask name the missing field and list what arrived", { concurrency: false }, async () => {
  const setup = await setupClients();
  const harness = createExtensionHarness("missing-field-worker", { sessionId: "missing-field-worker-session" });

  try {
    const { default: piIntercomExtension } = await import("./index.ts");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await waitForSessionByName(setup.planner, "missing-field-worker");
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const run = async (id: string, params: Record<string, unknown>) => {
      const result = await intercomTool.execute(id, params, new AbortController().signal, undefined, harness.ctx);
      assert.equal(result.details?.error, true);
      return result.content.map((part) => part.text).join("\n");
    };

    const noTarget = await run("send-no-target", { action: "send", message: "status?", focus: false });
    assert.match(noTarget, /^send is missing a target: pass to \(a session name or ID\) or cwd\./);
    assert.match(noTarget, /Received: action, message, focus\./);
    assert.match(noTarget, /Received: action, message, focus\. To answer a message, pass its sender as to\.$/);

    const noMessage = await run("send-no-message", { action: "send", to: "planner" });
    assert.match(noMessage, /^send is missing message\. Received: action, to\.$/);

    const askNothing = await run("ask-nothing", { action: "ask" });
    assert.match(askNothing, /^ask is missing message and a target: pass to \(a session name or ID\) or cwd\. Received: action\.$/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await setup.cleanup();
  }
});

test("all-non-Herdr rosters preserve upstream structured and text output without invoking Herdr", { concurrency: false }, async () => {
  const fixtureDir = mkdtempSync(path.join(tmpdir(), "pi-intercom-no-herdr-"));
  const marker = path.join(fixtureDir, "invoked");
  const fixtureBin = path.join(fixtureDir, "herdr-must-not-run");
  writeFileSync(fixtureBin, `#!/bin/sh\ntouch ${JSON.stringify(marker)}\nexit 99\n`);
  chmodSync(fixtureBin, 0o755);
  const previousHerdrBin = process.env.HERDR_BIN;
  process.env.HERDR_BIN = fixtureBin;
  let setup: Awaited<ReturnType<typeof setupClients>>;
  try {
    setup = await setupClients();
  } finally {
    if (previousHerdrBin === undefined) delete process.env.HERDR_BIN;
    else process.env.HERDR_BIN = previousHerdrBin;
  }
  const harness = createExtensionHarness("plain-worker", { sessionId: "plain-worker-session" });

  try {
    const structured = await setup.planner.listSessions();
    assert.equal(structured.every((session) => !("herdrLocation" in session)), true);
    assert.equal(existsSync(marker), false);

    const { default: piIntercomExtension } = await import("./index.ts");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await waitForSessionByName(setup.planner, "plain-worker");
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const result = await intercomTool.execute("plain-list", { action: "list" }, new AbortController().signal, undefined, harness.ctx);
    const text = result.content.map((part) => part.text).join("\n");
    assert.match(text, /Current session:/);
    assert.match(text, /Other sessions:/);
    assert.doesNotMatch(text, /Herdr|not under/);
    assert.equal(existsSync(marker), false);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await setup.cleanup();
    rmSync(fixtureDir, { recursive: true, force: true });
  }
});

test("broker resolves a registered Herdr pane through one live snapshot", { concurrency: false }, async () => {
  const fixtureDir = mkdtempSync(path.join(tmpdir(), "pi-intercom-herdr-"));
  const fixtureBin = path.join(fixtureDir, "herdr-fixture");
  writeFileSync(fixtureBin, `#!/usr/bin/env node
console.log(JSON.stringify({ result: { snapshot: {
  panes: [{ pane_id: "pane-current", tab_id: "tab-current", workspace_id: "workspace-current", agent_session: { kind: "path", source: "herdr:pi", value: "/sessions/worker.jsonl" } }],
  tabs: [{ tab_id: "tab-current", workspace_id: "workspace-current", label: "Review" }],
  workspaces: [{ workspace_id: "workspace-current", label: "Research" }]
} } }));
`);
  chmodSync(fixtureBin, 0o755);
  const previousHerdrBin = process.env.HERDR_BIN;
  process.env.HERDR_BIN = fixtureBin;
  let setup: Awaited<ReturnType<typeof setupClients>>;
  try {
    setup = await setupClients();
  } finally {
    if (previousHerdrBin === undefined) delete process.env.HERDR_BIN;
    else process.env.HERDR_BIN = previousHerdrBin;
  }
  const worker = new IntercomClient();

  try {
    await worker.connect({
      name: "herdr-worker",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
      herdrPaneId: "pane-at-launch",
      herdrSessionPath: "/sessions/worker.jsonl",
    });
    const session = await waitForSessionByName(setup.planner, "herdr-worker");
    assert.deepEqual(session.herdrLocation && { ...session.herdrLocation, refreshedAt: 0 }, {
      status: "current",
      workspace: { id: "workspace-current", label: "Research" },
      tab: { id: "tab-current", label: "Review" },
      paneId: "pane-current",
      refreshedAt: 0,
    });
  } finally {
    await worker.disconnect().catch(() => undefined);
    await setup.cleanup();
    rmSync(fixtureDir, { recursive: true, force: true });
  }
});

test("list workspaceId and tabId filters show only peers in that Herdr location", { concurrency: false }, async () => {
  const fixtureDir = mkdtempSync(path.join(tmpdir(), "pi-intercom-herdr-filter-"));
  const fixtureBin = path.join(fixtureDir, "herdr-fixture");
  writeFileSync(fixtureBin, `#!/usr/bin/env node
console.log(JSON.stringify({ result: { snapshot: {
  panes: [
    { pane_id: "pane-a", tab_id: "tab-a", workspace_id: "ws-a" },
    { pane_id: "pane-b", tab_id: "tab-b", workspace_id: "ws-b" }
  ],
  tabs: [{ tab_id: "tab-a", workspace_id: "ws-a", label: "A" }, { tab_id: "tab-b", workspace_id: "ws-b", label: "B" }],
  workspaces: [{ workspace_id: "ws-a", label: "Alpha" }, { workspace_id: "ws-b", label: "Beta" }]
} } }));
`);
  chmodSync(fixtureBin, 0o755);
  const previousHerdrBin = process.env.HERDR_BIN;
  process.env.HERDR_BIN = fixtureBin;
  let setup: Awaited<ReturnType<typeof setupClients>>;
  try {
    setup = await setupClients();
  } finally {
    if (previousHerdrBin === undefined) delete process.env.HERDR_BIN;
    else process.env.HERDR_BIN = previousHerdrBin;
  }
  const workerA = new IntercomClient();
  const workerB = new IntercomClient();
  const harness = createExtensionHarness("filter-caller", { sessionId: "filter-caller-session" });

  try {
    for (const [client, name, herdrPaneId] of [[workerA, "worker-a", "pane-a"], [workerB, "worker-b", "pane-b"]] as const) {
      await client.connect({ name, cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now(), herdrPaneId });
    }
    const { default: piIntercomExtension } = await import("./index.ts");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await waitForSessionByName(setup.planner, "filter-caller");
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const list = async (params: Record<string, string>) => {
      const result = await intercomTool.execute("filter-list", { action: "list", ...params }, new AbortController().signal, undefined, harness.ctx);
      return result.content.map((part) => part.text).join("\n").split("\n\n")[1];
    };

    const byWorkspace = await list({ workspaceId: "ws-a" });
    assert.match(byWorkspace, /^\*\*Other sessions \(workspace: ws-a\):\*\*\n• worker-a /);
    assert.doesNotMatch(byWorkspace, /worker-b|planner|orchestrator/);
    const byTab = await list({ tabId: "tab-b" });
    assert.match(byTab, /^\*\*Other sessions \(tab: tab-b\):\*\*\n• worker-b /);
    assert.doesNotMatch(byTab, /worker-a|planner|orchestrator/);
    assert.equal(await list({ workspaceId: "ws-a", tabId: "tab-b" }), "**Other sessions (workspace: ws-a, tab: tab-b):**\nNo other sessions in this Herdr location.");
    assert.match(await list({}), /worker-a[\s\S]*worker-b|worker-b[\s\S]*worker-a/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await workerA.disconnect().catch(() => undefined);
    await workerB.disconnect().catch(() => undefined);
    await setup.cleanup();
    rmSync(fixtureDir, { recursive: true, force: true });
  }
});

test("broker propagates a session's tmux pane id into the roster", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const worker = new IntercomClient();

  try {
    await worker.connect({
      name: "tmux-worker",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
      tmuxPane: "%212",
    });
    const session = await waitForSessionByName(planner, "tmux-worker");
    assert.equal(session.tmuxPane, "%212");
  } finally {
    await worker.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("broker omits tmux pane id for sessions outside tmux", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const worker = new IntercomClient();

  try {
    await worker.connect({
      name: "paneless-worker",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    });
    const session = await waitForSessionByName(planner, "paneless-worker");
    assert.equal(session.tmuxPane, undefined);
  } finally {
    await worker.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("broker owns local trust metadata instead of trusting registration payloads", { concurrency: false }, async (t) => {
  const { planner, cleanup } = await setupClients();
  const raw = await connectRawFixture(t, cleanup, "trust-metadata-worker-id", "trust-metadata-worker", {
    peerUid: 0,
    trustedLocal: false,
  });

  const session = await waitForSessionId(planner, "trust-metadata-worker-id");
  assert.equal(session.trustedLocal, process.platform !== "win32");
  assert.equal(session.peerUid, undefined);
});

test("broker rejects unknown replyTo values instead of delivering forged replies", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();

  try {
    const result = await planner.send(orchestrator.sessionId!, {
      text: "This is not a real reply.",
      replyTo: "not-a-pending-ask",
    });
    assert.equal(result.delivered, false);
    assert.match(result.reason ?? "", /pending ask/i);
  } finally {
    await cleanup();
  }
});

test("broker delivers a reply to an ask that is no longer open as a plain message", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  // Like the Pi extension, this asker confirms receipts, so the broker reports delivery only after one.
  const asker = new IntercomClient();
  const received: Message[] = [];
  asker.on("message", (_from: SessionInfo, message: Message) => {
    received.push(message);
    asker.sendMessageReceipt({ messageId: message.id, status: "receiver_received", timestamp: Date.now() });
  });
  let raw: Awaited<ReturnType<typeof connectRawRegistered>> | undefined;

  try {
    await asker.connect({ name: "asker", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now(), acknowledgesReceipts: true });
    assert.equal((await asker.send(orchestrator.sessionId!, { messageId: "cancelled-ask", text: "Question?", expectsReply: true })).delivered, true);
    asker.cancelAsk("cancelled-ask");
    await asker.listSessions(); // the broker handles one connection's frames in order

    const lateReply = { messageId: "late-reply", text: "Answer.", replyTo: "cancelled-ask" };
    const late = await orchestrator.send(asker.sessionId!, lateReply);
    assert.equal(late.delivered, true);
    assert.equal(late.demoted, "late_reply");
    const message = await waitForReplyMessage(received, "late-reply");
    assert.equal(message.replyTo, undefined);
    assert.equal(message.lateReplyTo, "cancelled-ask");

    const retried = await orchestrator.send(asker.sessionId!, lateReply);
    assert.equal(retried.delivered, true);
    assert.equal(retried.demoted, "late_reply");
    assert.equal(received.filter((candidate) => candidate.id === "late-reply").length, 1);

    const outsider = await planner.send(asker.sessionId!, { text: "Not my ask.", replyTo: "cancelled-ask" });
    assert.equal(outsider.code, "E_REPLY_TARGET");

    assert.equal((await asker.send(orchestrator.sessionId!, { messageId: "open-ask", text: "Question?", expectsReply: true })).delivered, true);
    const wrongReplier = await planner.send(asker.sessionId!, { text: "Not my ask either.", replyTo: "open-ask" });
    assert.match(wrongReplier.reason ?? "", /does not match the pending ask/);

    assert.equal((await asker.send(orchestrator.sessionId!, { messageId: "plain-note", text: "FYI." })).delivered, true);
    const notAnAsk = await orchestrator.send(asker.sessionId!, { text: "Re: FYI.", replyTo: "plain-note" });
    assert.equal(notAnAsk.code, "E_REPLY_TARGET");

    assert.equal((await planner.send(orchestrator.sessionId!, { messageId: "answered-ask", text: "Question?", expectsReply: true })).delivered, true);
    const first = await orchestrator.send(planner.sessionId!, { text: "First answer.", replyTo: "answered-ask" });
    assert.equal(first.delivered, true);
    assert.equal(first.demoted, undefined);
    const second = await orchestrator.send(planner.sessionId!, { text: "Second answer.", replyTo: "answered-ask" });
    assert.equal(second.delivered, true);
    assert.equal(second.demoted, "late_reply");

    raw = await connectRawRegistered("forger-id", "forger");
    raw.writeMessage(raw.socket, { type: "send", to: asker.sessionId, message: { id: "forged-late", timestamp: Date.now(), lateReplyTo: "cancelled-ask", content: { text: "Forged." } } });
    assert.equal((await waitForReplyMessage(received, "forged-late")).lateReplyTo, undefined);
  } finally {
    raw?.socket.destroy();
    await asker.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("broker disconnects a connection that exceeds the local rate limit", { concurrency: false }, async (t) => {
  const { cleanup } = await setupClients();
  const raw = await connectRawFixture(t, cleanup, "rate-limit-worker-id", "rate-limit-worker");

  const closed = waitForRawClose(raw.socket);
  for (let i = 0; i < 300; i += 1) {
    raw.writeMessage(raw.socket, { type: "list", requestId: `flood-${i}` });
  }
  await closed;
  assert.equal(raw.socket.destroyed, true);
});

test("broker idle raw connections cannot block legitimate registration", { concurrency: false }, async () => {
  const net = await import("node:net");
  const { getBrokerSocketPath } = await import("./broker/paths.ts");
  const { cleanup } = await setupClients();
  const sockets: ReturnType<typeof net.connect>[] = [];
  const legitimate = new IntercomClient();

  try {
    for (let i = 0; i < 140; i += 1) {
      const socket = net.connect(getBrokerSocketPath());
      socket.on("error", () => undefined);
      sockets.push(socket);
      await Promise.race([
        once(socket, "connect").catch(() => undefined),
        once(socket, "close").catch(() => undefined),
        new Promise((resolve) => setTimeout(resolve, 200)),
      ]);
    }

    await legitimate.connect({
      name: "legitimate-after-idle-flood",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    });
    assert.equal(legitimate.isConnected(), true);
  } finally {
    for (const socket of sockets) {
      socket.destroy();
    }
    await legitimate.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("broker times out sockets that unregister and go idle", { concurrency: false }, async () => {
  const { cleanup } = await setupClients();
  const raws: Array<Awaited<ReturnType<typeof connectRawRegistered>>> = [];
  const legitimate = new IntercomClient();

  try {
    for (let i = 0; i < 40; i += 1) {
      const raw = await connectRawRegistered(`unregister-idle-${i}`, `unregister-idle-${i}`);
      raw.socket.on("error", () => undefined);
      raw.writeMessage(raw.socket, { type: "unregister" });
      raws.push(raw);
    }
    await new Promise((resolve) => setTimeout(resolve, 1200));

    await legitimate.connect({
      name: "legitimate-after-unregister-idle-flood",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    });
    assert.equal(legitimate.isConnected(), true);
  } finally {
    for (const raw of raws) {
      raw.socket.destroy();
    }
    await legitimate.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("unnamed sessions use a collision-resistant runtime alias", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const firstSessionId = "019fe418-248e-7447-9379-fdce6e91dcba";
  const secondSessionId = "019fe418-248e-7abc-8123-111111111111";
  const firstHarness = createExtensionHarness("", { sessionId: firstSessionId });
  const secondHarness = createExtensionHarness("", { sessionId: secondSessionId });

  try {
    piIntercomExtension(firstHarness.pi as never);
    piIntercomExtension(secondHarness.pi as never);
    await firstHarness.emitLifecycle("session_start");
    await secondHarness.emitLifecycle("session_start");
    const first = await waitForSessionId(planner, firstSessionId);
    const second = await waitForSessionId(planner, secondSessionId);
    assert.equal(first.name, "subagent-chat-019fe418-248e-7447");
    assert.equal(second.name, "subagent-chat-019fe418-248e-7abc");
    assert.equal(first.runtimeFallbackAlias, true);
    assert.equal(second.runtimeFallbackAlias, true);
    assert.notEqual(first.name, second.name);
  } finally {
    await firstHarness.emitLifecycle("session_shutdown");
    await secondHarness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("broker coalesces no-op presence floods", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const worker = new IntercomClient();
  const updates: SessionInfo[] = [];
  planner.on("presence_update", (session: SessionInfo) => {
    if (session.name === "presence-worker") {
      updates.push(session);
    }
  });

  try {
    await worker.connect({
      name: "presence-worker",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    });
    worker.updatePresence({ status: "idle" });
    for (let i = 0; i < 20; i += 1) {
      worker.updatePresence({ status: "idle" });
    }
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert.equal(updates.length, 1);
  } finally {
    await worker.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("broker refuses oversized wrapped sends before tracking an ask", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  try {
    const from = await waitForSessionId(orchestrator, planner.sessionId!);
    const target = await waitForSessionId(planner, orchestrator.sessionId!);
    const message = { id: "oversized-wrapped-ask", timestamp: Date.now(), expectsReply: true, content: { text: "" } };
    const send = { type: "send", to: target.id, targetId: target.id, targetEpoch: target.endpointEpoch, message };
    const wrapped = { type: "message", from, message: { ...message, brokerReceivedAt: Date.now(), brokerDeliveredAt: Date.now() } };
    const text = "x".repeat(MAX_FRAME_BYTES - Buffer.byteLength(JSON.stringify(wrapped)) + 1);
    message.content.text = text;
    assert.ok(Buffer.byteLength(JSON.stringify(send)) <= MAX_FRAME_BYTES);
    const oversized = await planner.send(target.id, { messageId: message.id, text, expectsReply: true });
    assert.equal(oversized.delivered, false);
    assert.equal(oversized.code, "E_MESSAGE_TOO_LARGE");
    assert.equal(planner.isConnected(), true);
    assert.equal(orchestrator.isConnected(), true);
    const reverse = await orchestrator.send(from.id, { text: "No undelivered ask blocks this", expectsReply: true });
    assert.equal(reverse.delivered, true);
    const normal = await planner.send(target.id, { text: "still connected" });
    assert.equal(normal.delivered, true);
  } finally {
    await cleanup();
  }
});

test("broker refuses an ask it cannot persist without delivering it or disconnecting either peer", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const blocked = "unpersistable-ask";
  const received: Message[] = [];
  orchestrator.on("message", (_from, message) => received.push(message));
  try {
    mkdirSync(pendingAskRecordPath(blocked)); // A directory cannot be replaced by an ask file.
    const outcome = await planner.send(orchestrator.sessionId!, { messageId: blocked, text: "Must not reach the recipient", expectsReply: true })
      .then((result) => ({ delivered: result.delivered, code: result.code }), () => null);
    await orchestrator.listSessions();
    assert.deepEqual({ outcome, received: received.map(({ id }) => id), connected: [planner.isConnected(), orchestrator.isConnected()] }, {
      outcome: { delivered: false, code: "E_ASK_PERSISTENCE" }, received: [], connected: [true, true],
    });

    rmSync(pendingAskRecordPath(blocked), { recursive: true });
    assert.equal((await planner.send(orchestrator.sessionId!, { messageId: "persistable-ask", text: "Can you answer?", expectsReply: true })).delivered, true);
    await waitForReplyMessage(received, "persistable-ask");
    const reply = waitForReply(planner, "persistable-ask");
    assert.equal((await orchestrator.send(planner.sessionId!, { text: "Yes", replyTo: "persistable-ask" })).delivered, true);
    await reply;
  } finally {
    rmSync(pendingAskRecordPath(blocked), { recursive: true, force: true });
    await cleanup();
  }
});

test("broker leaves no pending ask record when persistence fails after writing bytes", { concurrency: false }, async () => {
  const askId = "post-write-failure";
  const preload = path.join(sharedHomeDir, "fail-pending-ask-write.mjs");
  const written = path.join(sharedHomeDir, "failed-ask-write.json");
  writeFileSync(preload, `
    import fs from "node:fs";
    import { syncBuiltinESMExports } from "node:module";
    const writeFileSync = fs.writeFileSync;
    fs.writeFileSync = (file, data, options) => {
      writeFileSync(file, data, options);
      if (typeof data === "string" && data.includes(${JSON.stringify(`"askId": "${askId}"`)})) {
        writeFileSync(${JSON.stringify(written)}, JSON.stringify({ mode: fs.statSync(file).mode & 0o777 }));
        throw Object.assign(new Error("Injected error after writing ask bytes"), { code: "EIO" });
      }
    };
    syncBuiltinESMExports();
  `);
  const { planner, orchestrator, cleanup } = await setupClients(preload);
  const received: Message[] = [];
  orchestrator.on("message", (_from, message) => received.push(message));
  try {
    const askDir = path.dirname(pendingAskRecordPath(askId));
    const entriesBefore = readdirSync(askDir).sort();
    const { delivered, code } = await planner.send(orchestrator.sessionId!, {
      messageId: askId, text: "This question was never sent", expectsReply: true,
    });
    await orchestrator.listSessions();
    assert.deepEqual({ delivered, code }, { delivered: false, code: "E_ASK_PERSISTENCE" });
    const { mode } = JSON.parse(readFileSync(written, "utf-8"));
    if (process.platform !== "win32") assert.equal(mode, 0o600);
    assert.deepEqual(received, []);
    assert.deepEqual(readdirSync(askDir).sort(), entriesBefore, "no final or temporary record remains");
  } finally {
    await cleanup();
    rmSync(pendingAskRecordPath(askId), { force: true });
    rmSync(preload, { force: true });
    rmSync(written, { force: true });
  }
});

for (const scenario of ["different receivers", "cancel while awaiting proof"] as const) {
  test(`broker refuses a conflicting live receipt id with ${scenario}`, { concurrency: false }, async () => {
    const { planner, orchestrator, cleanup } = await withEnv("PI_INTERCOM_RECEIPT_TIMEOUT_MS", "1000", setupClients);
    const receiver = new IntercomClient();
    const otherSender = new IntercomClient();
    const received: Message[] = [];
    const otherReceived: Message[] = [];
    receiver.on("message", (_from, message: Message) => received.push(message));
    orchestrator.on("message", (_from, message: Message) => otherReceived.push(message));
    const registration = { name: "receipt-id-test", cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() };
    const messageId = "conflicting-live-receipt-id";
    const cancelled = scenario === "cancel while awaiting proof";
    try {
      await receiver.connect({ ...registration, acknowledgesReceipts: true });
      await otherSender.connect(registration);
      const first = planner.send(receiver.sessionId!, { messageId, text: "First send" });
      void first.catch(() => undefined);
      await waitForReplyMessage(received, messageId);
      if (cancelled) assert.equal((await planner.cancelMessage(messageId)).delivered, true);

      const conflict = await otherSender.send(cancelled ? receiver.sessionId! : orchestrator.sessionId!, {
        messageId, text: "Conflicting send", expectsReply: cancelled,
      });
      receiver.sendMessageReceipt({ messageId, status: "receiver_received", timestamp: Date.now() });
      const original = await first;
      await Promise.all([receiver.listSessions(), orchestrator.listSessions()]);
      assert.deepEqual({ conflict: conflict.code, original: original.delivery, received: received.map(({ content }) => content.text), otherReceived: otherReceived.length, persisted: existsSync(pendingAskRecordPath(messageId)) }, {
        conflict: "E_MESSAGE_ID_REUSE", original: "socket_delivered", received: ["First send"], otherReceived: 0, persisted: false,
      });
    } finally {
      await Promise.all([receiver.disconnect(), otherSender.disconnect()]);
      await cleanup();
      rmSync(pendingAskRecordPath(messageId), { force: true });
    }
  });
}

test("broker refuses a conflicting receipt id before writing to a mailbox or a live socket", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const target = new IntercomClient();
  const otherSender = new IntercomClient();
  const registration = { name: "receipt-id-mailbox", cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() };
  const targetId = "receipt-id-mailbox-target";
  const live = { messageId: "live-id-reservation", text: "First seen live" };
  const queued = { messageId: "queued-id-reservation", text: "First seen queued" };
  const targetMail: Message[] = [];
  const liveMail: Message[] = [];
  target.on("message", (_from, message: Message) => targetMail.push(message));
  orchestrator.on("message", (_from, message: Message) => liveMail.push(message));
  try {
    await target.connect(registration, targetId);
    await target.disconnect();
    await waitForNoSessionId(planner, targetId);
    await otherSender.connect({ ...registration, name: "receipt-id-mailbox-other-sender" });

    assert.equal((await planner.send(orchestrator.sessionId!, live)).delivery, "socket_delivered");
    const queueConflict = await otherSender.send(targetId, live);
    assert.equal((await planner.send(targetId, queued)).delivery, "queued");
    const socketConflict = await otherSender.send(orchestrator.sessionId!, queued);

    await target.connect(registration, targetId);
    await Promise.all([target.listSessions(), orchestrator.listSessions()]);
    assert.deepEqual({ codes: [queueConflict.code, socketConflict.code], live: liveMail.map(({ id }) => id), queued: targetMail.map(({ id }) => id) }, {
      codes: ["E_MESSAGE_ID_REUSE", "E_MESSAGE_ID_REUSE"], live: [live.messageId], queued: [queued.messageId],
    });
  } finally {
    await Promise.all([target.disconnect(), otherSender.disconnect()]);
    await cleanup();
  }
});

for (const status of ["receiver_received", "expired"] as const) {
  test(`broker forwards near-limit ${status} receipts without disconnecting either peer`, { concurrency: false }, async () => {
    const { planner, cleanup } = await setupClients();
    const receiver = new IntercomClient();
    const received: Message[] = [];
    receiver.on("message", (_from, message) => received.push(message));
    try {
      await receiver.connect({ name: "large-receipt", cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now(), acknowledgesReceipts: true });
      const messageId = `large-receipt-${status}`;
      const sent = planner.send(receiver.sessionId!, { messageId, text: "Requires a receipt" });
      void sent.catch(() => undefined);
      await waitForReplyMessage(received, messageId);
      const receipt = { messageId, status, timestamp: Date.now(), detail: "" };
      receipt.detail = "x".repeat(MAX_FRAME_BYTES - Buffer.byteLength(JSON.stringify({ type: "message_receipt", receipt })));
      assert.equal(Buffer.byteLength(JSON.stringify({ type: "message_receipt", receipt })), MAX_FRAME_BYTES);
      const controller = new AbortController();
      const forwarded = once(planner, "message_receipt", { signal: AbortSignal.any([controller.signal, AbortSignal.timeout(1000)]) });
      void forwarded.catch(() => undefined);
      try {
        receiver.sendMessageReceipt(receipt);
        assert.equal(await receiver.listSessions({ timeoutMs: 1000 }).then(() => true, () => false), true);
        const result = await sent;
        assert.equal(result.delivered, status === "receiver_received");
        assert.equal(result.code, status === "expired" ? "E_RECEIVER_REFUSED" : undefined);
        const [from, observed] = await forwarded;
        assert.equal(from.id, receiver.sessionId);
        assert.equal(observed.messageId, messageId);
        assert.equal(observed.status, status);
      } finally {
        controller.abort();
      }
      assert.equal((await receiver.send(planner.sessionId!, { text: "Still connected after sending a receipt" })).delivered, true);
    } finally {
      await receiver.disconnect();
      await cleanup();
    }
  });
}

test("broker contains an oversized presence broadcast without poisoning list or disconnecting peers", { concurrency: false }, async (t) => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const raw = await connectRawFixture(t, cleanup, "large-presence", "large-presence");
  const status = "x".repeat(MAX_FRAME_BYTES - Buffer.byteLength(JSON.stringify({ type: "presence", status: "" })));
  const presence = once(planner, "presence_update", { signal: AbortSignal.timeout(1000) }) as Promise<[SessionInfo]>;
  raw.writeMessage(raw.socket, { type: "presence", status });
  raw.writeMessage(raw.socket, { type: "presence", status: "normal" });
  assert.equal((await presence)[0].status, "normal");
  assert.equal((await waitForSessionId(orchestrator, "large-presence")).status, "normal");
  assert.equal(planner.isConnected(), true);
  assert.equal(orchestrator.isConnected(), true);
});

for (const [type, fields] of [
  ["register", ["pid", "startedAt", "lastActivity"]],
  ["presence", ["contextPct", "contextTokens", "contextWindow"]],
] as const) {
  for (const field of fields) {
    test(`broker rejects nonfinite ${type} ${field} without poisoning the roster`, { concurrency: false }, async () => {
      const net = await import("node:net");
      const { getBrokerSocketPath } = await import("./broker/paths.ts");
      const { planner, orchestrator, cleanup } = await setupClients();
      // A regression sends invalid roster frames; keep those peer errors observable as disconnects.
      planner.on("error", () => {});
      orchestrator.on("error", () => {});
      const sessionId = "nonfinite-number-client";
      let socket: import("node:net").Socket | undefined;
      try {
        socket = type === "register"
          ? net.connect(getBrokerSocketPath())
          : (await connectRawRegistered(sessionId, sessionId)).socket;
        if (type === "register") await once(socket, "connect", { signal: AbortSignal.timeout(1000) });
        socket.resume();
        const malformed = type === "register" ? {
          type, sessionId, session: { cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now(), [field]: "overflow" },
        } : { type, [field]: "overflow" };
        // JSON.stringify would turn Infinity into null; send a JSON number that decodes to Infinity.
        const payload = Buffer.from(JSON.stringify(malformed).replace('"overflow"', "1e400"));
        const header = Buffer.alloc(4);
        header.writeUInt32BE(payload.length);
        const closed = once(socket, "close", { signal: AbortSignal.timeout(1000) }).then(() => true, () => false);
        socket.write(Buffer.concat([header, payload]));
        assert.equal(await closed, true);
        const roster = await planner.listSessions();
        assert.equal(roster.some(({ id }) => id === sessionId), false);
        assert.equal(roster.some(({ id }) => id === orchestrator.sessionId), true);
      } finally {
        socket?.destroy();
        await cleanup();
      }
    });
  }
}

test("broker returns an oversized list error without disconnecting clients", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  try {
    const status = "x".repeat(550_000);
    const plannerUpdate = once(orchestrator, "presence_update", { signal: AbortSignal.timeout(1000) });
    planner.updatePresence({ status });
    await plannerUpdate;
    const orchestratorUpdate = once(planner, "presence_update", { signal: AbortSignal.timeout(1000) });
    orchestrator.updatePresence({ status });
    await orchestratorUpdate;
    await assert.rejects(planner.listSessions({ timeoutMs: 1000 }), { code: "E_SESSION_LIST_TOO_LARGE" });
    // Exact-ID delivery must not depend on the oversized roster that just failed (PR6-T7).
    const delivered = once(orchestrator, "message", { signal: AbortSignal.timeout(1000) });
    assert.equal((await planner.send(orchestrator.sessionId!, { text: "Exact ID still routes", exactId: true })).delivered, true);
    await delivered;
    const recovered = once(planner, "presence_update", { signal: AbortSignal.timeout(1000) });
    orchestrator.updatePresence({ status: "normal" });
    const [recoveredPresence] = await recovered as [SessionInfo];
    assert.equal(recoveredPresence.status, "normal");
    assert.equal(orchestrator.isConnected(), true);
  } finally {
    await cleanup();
  }
});

test("broker keeps the requester connected when an exact-limit list request cannot echo its ID", { concurrency: false }, async (t) => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const { createMessageReader } = await import("./broker/framing.ts");
  const status = "x".repeat(550_000);
  const raw = await connectRawFixture(t, cleanup, "large-list-request", "large-list-request", { status });
  const responses: BrokerMessage[] = [];
  raw.socket.on("data", createMessageReader((value) => {
    const frame = value as BrokerMessage;
    if (frame.type === "sessions" || frame.type === "error") responses.push(frame);
  }, (error) => { throw error; }));
  async function list(requestId: string) {
    raw.writeMessage(raw.socket, { type: "list", requestId });
    await waitForCondition(() => responses.length > 0 || raw.socket.destroyed, "raw list response");
    return responses.shift() ?? null;
  }
  const plannerUpdate = once(orchestrator, "presence_update", { signal: AbortSignal.timeout(1000) });
  planner.updatePresence({ status });
  await plannerUpdate;
  const overflow = await list("overflow");
  assert.equal(overflow?.type, "sessions");
  assert.equal(overflow.requestId, "overflow");
  assert.deepEqual(overflow.sessions, []);
  assert.equal(typeof overflow.error, "string");

  const requestId = "x".repeat(MAX_FRAME_BYTES - Buffer.byteLength(JSON.stringify({ type: "list", requestId: "" })));
  assert.equal(Buffer.byteLength(JSON.stringify({ type: "list", requestId })), MAX_FRAME_BYTES);
  const fallback = await list(requestId);
  assert.equal(fallback?.type, "error");
  assert.equal(fallback.code, "E_SESSION_LIST_TOO_LARGE");

  const plannerRecovered = once(orchestrator, "presence_update", { signal: AbortSignal.timeout(1000) });
  planner.updatePresence({ status: "normal" });
  await plannerRecovered;
  const recovered = await list("recovered");
  assert.equal(recovered?.type, "sessions");
  assert.equal(recovered.requestId, "recovered");
  assert.ok(recovered.sessions.some(({ id }) => id === "large-list-request"));
});

test("old stable-ID socket cannot mutate the replacement session", { concurrency: false }, async (t) => {
  const { planner, cleanup } = await setupClients();
  const first = await connectRawFixture(t, cleanup, "replaceable-session-id", "replaceable-worker-old");
  const replacement = new IntercomClient();

  try {
    await replacement.connect({
      name: "replaceable-worker-new",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    }, "replaceable-session-id");

    first.writeMessage(first.socket, { type: "presence", name: "stale-name" });
    first.writeMessage(first.socket, { type: "unregister" });
    await new Promise((resolve) => setTimeout(resolve, 50));
    const replacementSession = await waitForSessionId(planner, "replaceable-session-id");
    assert.equal(replacementSession.name, "replaceable-worker-new");

    const received = once(replacement, "message") as Promise<[SessionInfo, Message]>;
    const sent = await planner.send("replaceable-session-id", { text: "still there" });
    assert.equal(sent.delivered, true);
    const [, message] = await received;
    assert.equal(message.content.text, "still there");
  } finally {
    await replacement.disconnect().catch(() => undefined);
  }
});

test("stable-ID replacement preserves old ask edges and ignores stale cancels", { concurrency: false }, async (t) => {
  const { orchestrator, cleanup } = await setupClients();
  const first = await connectRawFixture(t, cleanup, "replaceable-asker-id", "replaceable-asker-old");
  const replacement = new IntercomClient();

  try {
    first.writeMessage(first.socket, {
      type: "send",
      to: orchestrator.sessionId,
      message: { id: "old-ask-edge", timestamp: Date.now(), expectsReply: true, content: { text: "Old ask" } },
    });
    await new Promise((resolve) => setTimeout(resolve, 50));

    await replacement.connect({
      name: "replaceable-asker-new",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    }, "replaceable-asker-id");

    const oldReply = once(replacement, "message") as Promise<[SessionInfo, Message]>;
    assert.equal((await orchestrator.send("replaceable-asker-id", {
      text: "Old ask answered after replacement.",
      replyTo: "old-ask-edge",
    })).delivered, true);
    assert.equal((await oldReply)[1].replyTo, "old-ask-edge");

    const reverseAfterReplace = await orchestrator.send("replaceable-asker-id", {
      messageId: "reverse-after-replace",
      text: "Can I ask the replacement?",
      expectsReply: true,
    });
    assert.equal(reverseAfterReplace.delivered, true);
    assert.equal((await replacement.send(orchestrator.sessionId!, {
      text: "Replacement answered.",
      replyTo: "reverse-after-replace",
    })).delivered, true);

    const replacementAsk = await replacement.send(orchestrator.sessionId!, {
      messageId: "replacement-ask-edge",
      text: "Replacement ask",
      expectsReply: true,
    });
    assert.equal(replacementAsk.delivered, true);
    first.writeMessage(first.socket, { type: "cancel_ask", messageId: "replacement-ask-edge" });
    await new Promise((resolve) => setTimeout(resolve, 50));

    const reverseWhileReplacementWaits = await orchestrator.send("replaceable-asker-id", {
      messageId: "reverse-while-replacement-waits",
      text: "Can I ask while replacement waits?",
      expectsReply: true,
    });
    assert.equal(reverseWhileReplacementWaits.delivered, false);
    assert.match(reverseWhileReplacementWaits.reason ?? "", /Mutual ask refused/);
  } finally {
    await replacement.disconnect().catch(() => undefined);
  }
});

test("broker resolves unique short IDs and rejects ambiguous prefixes", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const first = new IntercomClient();
  const second = new IntercomClient();
  const evilPrefix = new IntercomClient();

  try {
    await first.connect({ name: "short-id-one", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "abcdef12-session");
    await second.connect({ name: "short-id-two", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "abcdef99-session");
    await evilPrefix.connect({ name: "evil-prefix", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "orchestrator-evil");

    const received = once(first, "message") as Promise<[SessionInfo, Message]>;
    const unique = await planner.send("abcdef12", { text: "prefix works" });
    assert.equal(unique.delivered, true);
    const [, message] = await received;
    assert.equal(message.content.text, "prefix works");

    const ambiguous = await planner.send("abcdef", { text: "ambiguous" });
    assert.equal(ambiguous.delivered, false);
    assert.match(ambiguous.reason ?? "", /Multiple sessions/);

    const exactNameReceived = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
    const exactName = await planner.send("orchestrator", { text: "exact name wins" });
    assert.equal(exactName.delivered, true);
    const [, exactNameMessage] = await exactNameReceived;
    assert.equal(exactNameMessage.content.text, "exact name wins");
  } finally {
    await first.disconnect().catch(() => undefined);
    await second.disconnect().catch(() => undefined);
    await evilPrefix.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("intercom tool prefers exact names over ID prefixes", { concurrency: false }, async () => {
  const { orchestrator, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const evilPrefix = new IntercomClient();
  const harness = createExtensionHarness("exact-name-worker");

  try {
    await evilPrefix.connect({ name: "evil-prefix", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "orchestrator-evil");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");

    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const exactNameReceived = Promise.race([
      once(orchestrator, "message") as Promise<[SessionInfo, Message]>,
      new Promise<null>((resolve) => setTimeout(() => resolve(null), 500)),
    ]);
    const result = await intercomTool.execute("send-exact-name", { action: "send", to: "orchestrator", message: "exact name wins" }, new AbortController().signal, undefined, harness.ctx);
    assert.notEqual(result.details?.error, true);
    assert.equal(result.details?.delivery, "socket_delivered");
    assert.equal(result.details?.retryable, false);
    assert.equal(result.details?.outcomeKnown, true);

    const received = await exactNameReceived;
    assert.notEqual(received, null);
    assert.equal(received![1].content.text, "exact name wins");
    await harness.emitLifecycle("session_shutdown");
  } finally {
    await evilPrefix.disconnect().catch(() => undefined);
    await cleanup();
  }
});


test("intercom tool resolves a unique name prefix for send and ask", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { orchestrator, cleanup } = await setupClients();
  const supervisor = new IntercomClient();
  const harness = createExtensionHarness("prefix-worker");

  try {
    await supervisor.connect({ name: "subagent-chat-01a14a54-663b-722b", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "01a14a54-663b-722b-1111-supervisor");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await waitForSessionByName(orchestrator, "prefix-worker");
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;

    const received = once(supervisor, "message") as Promise<[SessionInfo, Message]>;
    const sendResult = await intercomTool.execute("send-name-prefix", { action: "send", to: "subagent-chat-01a14a54-663b", message: "truncated but unique" }, new AbortController().signal, undefined, harness.ctx);
    assert.notEqual(sendResult.details?.error, true);
    assert.equal(sendResult.details?.delivery, "socket_delivered");
    assert.match(sendResult.content[0]?.text ?? "", /"subagent-chat-01a14a54-663b" resolved to "subagent-chat-01a14a54-663b-722b"/);
    const [asker, sentMessage] = await received;
    assert.equal(sentMessage.content.text, "truncated but unique");

    const askReceived = once(supervisor, "message") as Promise<[SessionInfo, Message]>;
    const askPromise = intercomTool.execute("ask-name-prefix", { action: "ask", to: "subagent-chat-01a14a54-663b", message: "truncated ask" }, new AbortController().signal, undefined, harness.ctx);
    const [, askMessage] = await askReceived;
    assert.equal(askMessage.content.text, "truncated ask");
    await supervisor.send(asker.id, { text: "yes", replyTo: askMessage.id });
    const askResult = await askPromise;
    assert.notEqual(askResult.details?.error, true);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await supervisor.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("intercom tool rejects an ambiguous name prefix with both candidate ids", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();
  const first = new IntercomClient();
  const second = new IntercomClient();
  const harness = createExtensionHarness("ambiguity-worker");

  try {
    await first.connect({ name: "worker-alpha", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "amb-alpha-1111-1111");
    await second.connect({ name: "worker-beta", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "amb-beta-2222-2222");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;

    const result = await intercomTool.execute("send-ambiguous-prefix", { action: "send", to: "worker-", message: "which one?" }, new AbortController().signal, undefined, harness.ctx);
    assert.equal(result.details?.error, true);
    assert.match(result.content[0]?.text ?? "", /Multiple session names start with "worker-"/);
    assert.match(result.content[0]?.text ?? "", /amb-alpha/);
    assert.match(result.content[0]?.text ?? "", /amb-beta/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await first.disconnect().catch(() => undefined);
    await second.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("intercom tool send to an unknown target suggests the nearest name", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();
  const supervisor = new IntercomClient();
  const harness = createExtensionHarness("typo-worker");

  try {
    await supervisor.connect({ name: "subagent-chat-01a14a54-663b-722b", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "01a14a54-663b-722b-2222-supervisor");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;

    const result = await intercomTool.execute("send-typo-target", { action: "send", to: "subagent-chat-01a14a54-633b", message: "one char off" }, new AbortController().signal, undefined, harness.ctx);
    assert.equal(result.details?.error, true);
    assert.match(result.content[0]?.text ?? "", /No connected session matches "subagent-chat-01a14a54-633b"/);
    assert.match(result.content[0]?.text ?? "", /Nearest name: "subagent-chat-01a14a54-663b-722b" \(01a14a54\)/);
    assert.match(result.content[0]?.text ?? "", /intercom list/);
    assert.doesNotMatch(result.content[0]?.text ?? "", /Session not found/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await supervisor.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("intercom tool send to an unknown target without a near match points at list", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();
  const harness = createExtensionHarness("void-worker");

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;

    const result = await intercomTool.execute("send-void-target", { action: "send", to: "zzz-void-target", message: "nothing near" }, new AbortController().signal, undefined, harness.ctx);
    assert.equal(result.details?.error, true);
    assert.match(result.content[0]?.text ?? "", /No connected session matches "zzz-void-target"\. Run intercom list for connected sessions\./);
    assert.doesNotMatch(result.content[0]?.text ?? "", /Nearest/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("intercom ask to an unknown target reports the diagnostic and keeps queueing guidance", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();
  const harness = createExtensionHarness("void-ask-worker");

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;

    const result = await intercomTool.execute("ask-void-target", { action: "ask", to: "zzz-void-target", message: "nobody home" }, new AbortController().signal, undefined, harness.ctx);
    assert.equal(result.details?.error, true);
    assert.match(result.content[0]?.text ?? "", /No connected session matches "zzz-void-target"/);
    assert.match(result.content[0]?.text ?? "", /Blocking asks are not queued/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("intercom status lists the session name and short id", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();
  const harness = createExtensionHarness("status-probe", { sessionId: "statusprobe-1111-2222-3333" });

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;

    const result = await intercomTool.execute("status-named", { action: "status" }, new AbortController().signal, undefined, harness.ctx);
    assert.notEqual(result.details?.error, true);
    assert.match(result.content[0]?.text ?? "", /Session ID: statusprobe-1111-2222-3333/);
    assert.match(result.content[0]?.text ?? "", /Session name: status-probe \(short id: statuspr\)/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});
async function withExactOfflineNameAndLongerOnlineName(run: (harness: ReturnType<typeof createExtensionHarness>, onlineMessages: Message[]) => Promise<void>): Promise<void> {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { orchestrator, cleanup } = await setupClients();
  const offline = new IntercomClient();
  const online = new IntercomClient();
  const harness = createExtensionHarness("prefix-sender");
  try {
    // "worker" connects and then goes away: the broker keeps a mailbox for it.
    await offline.connect({ name: "worker", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "offline-worker-1111-1111");
    await waitForSessionByName(orchestrator, "worker");
    await offline.disconnect();
    const onlineMessages: Message[] = [];
    online.on("message", (_from: SessionInfo, message: Message) => onlineMessages.push(message));
    await online.connect({ name: "worker-2", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "online-worker2-2222-2222");
    await waitForSessionByName(orchestrator, "worker-2");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await waitForSessionByName(orchestrator, "prefix-sender");
    await run(harness, onlineMessages);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await offline.disconnect().catch(() => undefined);
    await online.disconnect().catch(() => undefined);
    await cleanup();
  }
}

test("send to an exact disconnected name is not hijacked by a longer connected name", { concurrency: false }, async () => {
  await withExactOfflineNameAndLongerOnlineName(async (harness, onlineMessages) => {
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const result = await intercomTool.execute("send-exact-offline-name", { action: "send", to: "worker", message: "for the offline worker only" }, new AbortController().signal, undefined, harness.ctx);
    await new Promise((resolve) => setTimeout(resolve, 200));
    assert.deepEqual(onlineMessages.map((m) => m.content.text), []);
    assert.equal(result.details?.delivery, "queued");
  });
});

test("ask to an exact disconnected name is not hijacked by a longer connected name", { concurrency: false }, async () => {
  await withExactOfflineNameAndLongerOnlineName(async (harness, onlineMessages) => {
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 1000);
    const result = await intercomTool.execute("ask-exact-offline-name", { action: "ask", to: "worker", message: "offline worker, answer?" }, controller.signal, undefined, harness.ctx);
    clearTimeout(timeout);
    await new Promise((resolve) => setTimeout(resolve, 200));
    assert.deepEqual(onlineMessages.map((m) => m.content.text), []);
    assert.equal(result.details?.error, true);
    assert.match(result.content[0]?.text ?? "", /not currently connected/);
  });
});

test("extension can pin a restart-stable intercom session id", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const previousStableId = process.env.PI_INTERCOM_STABLE_ID;
  const previousPublishedId = process.env.PI_INTERCOM_SESSION_ID;
  process.env.PI_INTERCOM_STABLE_ID = "pinned-worker-session";
  const harness = createExtensionHarness("pinned-worker", { sessionId: "transient-pi-session" });

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const session = await waitForSessionId(planner, "pinned-worker-session");
    assert.equal(session.name, "pinned-worker");
    assert.equal(process.env.PI_INTERCOM_SESSION_ID, "pinned-worker-session");
    await harness.emitLifecycle("session_shutdown");
  } finally {
    if (previousStableId === undefined) delete process.env.PI_INTERCOM_STABLE_ID;
    else process.env.PI_INTERCOM_STABLE_ID = previousStableId;
    if (previousPublishedId === undefined) delete process.env.PI_INTERCOM_SESSION_ID;
    else process.env.PI_INTERCOM_SESSION_ID = previousPublishedId;
    await cleanup();
  }
});

test("a session identity claim sets the intercom id and keeps the readable session name", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const previousStableId = process.env.PI_INTERCOM_STABLE_ID;
  const previousPublishedId = process.env.PI_INTERCOM_SESSION_ID;
  process.env.PI_INTERCOM_STABLE_ID = "process-wide-id";
  const harness = createExtensionHarness("worker: fix auth refresh", { sessionId: "transient-pi-session" });
  harness.pi.events.on(INTERCOM_SESSION_IDENTITY_EVENT, (request) => {
    (request as IntercomSessionIdentityRequestV1).claim(" subagent-worker-run1-1 ");
  });

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const session = await waitForSessionId(planner, "subagent-worker-run1-1");
    assert.equal(session.name, "worker: fix auth refresh");
    await harness.emitLifecycle("session_shutdown");
  } finally {
    if (previousStableId === undefined) delete process.env.PI_INTERCOM_STABLE_ID;
    else process.env.PI_INTERCOM_STABLE_ID = previousStableId;
    if (previousPublishedId === undefined) delete process.env.PI_INTERCOM_SESSION_ID;
    else process.env.PI_INTERCOM_SESSION_ID = previousPublishedId;
    await cleanup();
  }
});

test("intercom handover summarizes the session and delivers it to the target", { concurrency: false }, async () => {
  const { orchestrator, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("handover-sender");
  const modelRequests: Array<{ systemPrompt?: string; messages: Array<{ content: Array<{ text: string }> }> }> = [];
  const ctx = {
    ...harness.ctx,
    sessionManager: {
      ...harness.ctx.sessionManager,
      getSessionFile: () => "/sessions/handover-sender.jsonl",
      getBranch: () => [{ type: "message", id: "a", parentId: null, timestamp: "2026-09-30T00:00:00.000Z", message: { role: "user", content: "fix the adapter", timestamp: 0 } }],
    },
    modelRegistry: {
      streamSimple: (_model: unknown, context: (typeof modelRequests)[number]) => {
        modelRequests.push(context);
        return { result: async () => ({ stopReason: "stop", content: [{ type: "text", text: "## Next task\nPort the fix" }] }) };
      },
    },
  };

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;

    const rejected = await intercomTool.execute("handover-reply", { action: "handover", to: "orchestrator", replyTo: "m1" }, new AbortController().signal, undefined, ctx);
    assert.equal(rejected.details?.error, true);
    const withAttachment = await intercomTool.execute("handover-attach", { action: "handover", to: "orchestrator", attachments: [{ type: "file", name: "a", content: "b" }] }, new AbortController().signal, undefined, ctx);
    assert.equal(withAttachment.details?.error, true);
    assert.equal(modelRequests.length, 0);

    const sender = await waitForSessionByName(orchestrator, "handover-sender");
    assert.equal((await orchestrator.send(sender.id, { messageId: "handover-pending-ask", text: "What's next?", expectsReply: true })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));
    const received = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
    const result = await intercomTool.execute("handover", { action: "handover", to: "orchestrator", message: "continue in pi-mcp-adapter" }, new AbortController().signal, undefined, ctx);
    assert.notEqual(result.details?.error, true);
    assert.equal(result.details?.delivery, "socket_delivered");
    assert.equal(result.details?.replyTo, undefined);

    const [, message] = await received;
    assert.match(message.content.text, /^# Handover from handover-sender\n/);
    assert.equal(message.replyTo, undefined);
    assert.match(message.content.text, /Sender session file: \/sessions\/handover-sender\.jsonl/);
    assert.ok(message.content.text.endsWith("## Next task\nPort the fix"));
    assert.match(modelRequests[0]!.messages[0]!.content[0]!.text, /fix the adapter[\s\S]*continue in pi-mcp-adapter/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("abort during client target lookup prevents the handover from being published (PR5-CR3-C7)", { concurrency: false }, async () => {
  const { orchestrator, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const senderId = "abort-handover-target-lookup-worker";
  const harness = createExtensionHarness(senderId, { sessionId: senderId });
  const ctx = {
    ...harness.ctx,
    sessionManager: {
      ...harness.ctx.sessionManager,
      getSessionFile: () => "/sessions/abort-handover.jsonl",
      getBranch: () => [{ type: "message", id: "a", parentId: null, timestamp: "2026-09-30T00:00:00.000Z", message: { role: "user", content: "Continue the adapter fix", timestamp: 0 } }],
    },
    modelRegistry: {
      streamSimple: () => ({ result: async () => ({ stopReason: "stop", content: [{ type: "text", text: "Continue the cancelled handover" }] }) }),
    },
  };
  const originalList = IntercomClient.prototype.listSessions;
  const originalSend = IntercomClient.prototype.send;
  const roster = Promise.withResolvers<void>();
  const controller = new AbortController();
  const received: Message[] = [];
  let sender: IntercomClient | undefined;
  let blockNextList = false;
  let rosterEntered = false;
  let outcome: CapturedToolResult | undefined;
  const collectMessage = (_from: SessionInfo, message: Message) => { received.push(message); };
  orchestrator.on("message", collectMessage);
  IntercomClient.prototype.send = async function (to, options) {
    if (this.sessionId === senderId && !sender) {
      sender = this;
      blockNextList = true;
    }
    return originalSend.call(this, to, options);
  };
  IntercomClient.prototype.listSessions = async function (options) {
    if (this.sessionId === senderId && blockNextList) {
      blockNextList = false;
      rosterEntered = true;
      await roster.promise;
    }
    return originalList.call(this, options);
  };
  let handingOver: Promise<CapturedToolResult> | undefined;
  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const tool = harness.tools.find((candidate) => candidate.name === "intercom")!;
    handingOver = tool.execute("abort-handover-target-lookup", { action: "handover", to: orchestrator.sessionId!, message: "Continue elsewhere" }, controller.signal, undefined, ctx)
      .then((result) => { outcome = result; return result; });
    await waitForCondition(() => rosterEntered, "handover to enter its roster lookup");
    controller.abort();
    roster.resolve();
    await waitForCondition(() => outcome !== undefined, "aborted handover to settle");
    assert.ok(sender);
    assert.equal((await sender.send(orchestrator.sessionId!, { text: "Handover abort barrier" })).delivered, true);
    await waitForCondition(() => received.some((message) => message.content.text === "Handover abort barrier"), "handover abort barrier delivery");
    assert.equal(received.some((message) => message.content.text.startsWith("# Handover from")), false);
    assert.equal((await handingOver).details?.error, true);
  } finally {
    controller.abort();
    roster.resolve();
    await handingOver?.catch(() => undefined);
    IntercomClient.prototype.send = originalSend;
    IntercomClient.prototype.listSessions = originalList;
    orchestrator.off("message", collectMessage);
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("intercom-id inserts a stable handoff snippet into the editor", { concurrency: false }, async () => {
  const { cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  let editorText = "Existing note";
  const notifications: string[] = [];
  const harness = createExtensionHarness("handoff-worker", {
    hasUI: true,
    ui: {
      getEditorText: () => editorText,
      setEditorText: (text: string) => { editorText = text; },
      notify: (message: string) => { notifications.push(message); },
    },
  });

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await harness.commands.get("intercom-id")!("", harness.ctx);
    assert.match(editorText, /Existing note\n\nUse pi-intercom: intercom\(\{ action: "send", to: "session-child-test", message: "\.\.\." \}\)/);
    assert.match(notifications.at(-1) ?? "", /Inserted intercom contact target: session-child-test/);
    await harness.emitLifecycle("session_shutdown");
  } finally {
    await cleanup();
  }
});

test("intercom-pool moves a running session between pools", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const poolPeer = new IntercomClient();
  const notifications: string[] = [];
  const harness = createExtensionHarness("pool-worker", {
    hasUI: true,
    ui: { notify: (message: string) => { notifications.push(message); } },
  });

  try {
    await withIntercomScope(undefined, async () => {
      await connectClientWithScope(poolPeer, "review", "pool-peer", "pool-peer");
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      const worker = await waitForSessionByName(planner, "pool-worker");
      const poolCommand = harness.commands.get("intercom-pool")!;
      const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
      const run = (id: string, params: Record<string, unknown>) => intercomTool.execute(id, params, new AbortController().signal, undefined, harness.ctx);

      await poolCommand("review", harness.ctx);
      assert.equal(notifications.at(-1), "Joined intercom pool: review");
      await waitForSessionId(poolPeer, worker.id);
      await waitForNoSessionId(planner, worker.id);
      assert.match((await run("pool-status", { action: "status" })).content[0]?.text ?? "", /Pool: review/);

      const askReceived = once(poolPeer, "message") as Promise<[SessionInfo, Message]>;
      const ask = run("pool-ask", { action: "ask", to: "pool-peer", message: "Ready?" });
      const [, askMessage] = await askReceived;
      await poolCommand("default", harness.ctx);
      assert.match(notifications.at(-1) ?? "", /Cannot switch intercom pool while waiting for a reply/);
      assert.equal((await poolPeer.send(worker.id, { text: "Yes.", replyTo: askMessage.id })).delivered, true);
      assert.match((await ask).content[0]?.text ?? "", /Yes\./);

      await poolCommand("default", harness.ctx);
      await waitForSessionId(planner, worker.id);
      await waitForNoSessionId(poolPeer, worker.id);
      await poolCommand("", harness.ctx);
      assert.equal(notifications.at(-1), "Intercom pool: default");
      assert.doesNotMatch((await run("pool-status-default", { action: "status" })).content[0]?.text ?? "", /Pool:/);
    });
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await poolPeer.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("switching pools expires held inbound work on its original connection (PR5-CR-10)", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  const otherPool = new IntercomClient();
  let idle = false;
  const harness = createExtensionHarness("pool-held-worker", { hasUI: true, isIdle: () => idle, ui: { notify: () => undefined } });
  const messageId = "held-before-pool-switch";
  const nextMessageId = "received-after-pool-switch";
  const oldReceipts: string[] = [];
  const newReceipts: string[] = [];
  const unsubscribeOld = planner.onMessageReceipt((_from, receipt) => { if (receipt.messageId === messageId) oldReceipts.push(receipt.status); });
  const unsubscribeNew = otherPool.onMessageReceipt((_from, receipt) => { if (receipt.messageId === nextMessageId) newReceipts.push(receipt.status); });
  try {
    await withIntercomScope(undefined, async () => {
      await connectClientWithScope(otherPool, "held-test", planner.sessionId!, "planner");
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      const worker = await waitForSessionByName(planner, "pool-held-worker");
      assert.equal((await planner.send(worker.id, { messageId, text: "Old pool message", expectsReply: true })).delivered, true);
      await waitForCondition(() => oldReceipts.includes("queued"), "old pool held receipt");

      await harness.commands.get("intercom-pool")!("held-test", harness.ctx);
      idle = true;
      await harness.emitLifecycle("agent_start");
      assert.deepEqual(harness.sentMessages, []);
      await waitForCondition(() => oldReceipts.includes("expired"), "old pool expired receipt");
      assert.deepEqual(oldReceipts, ["receiver_received", "acknowledged", "queued", "expired"]);

      const tool = harness.tools.find((candidate) => candidate.name === "intercom")!;
      const pending = await tool.execute("pool-held-pending", { action: "pending" }, new AbortController().signal, undefined, harness.ctx);
      assert.ok(!pending.content[0]?.text.includes(messageId));
      assert.equal((await otherPool.send(worker.id, { messageId: nextMessageId, text: "New pool message" })).delivered, true);
      await waitForCondition(() => newReceipts.includes("injected"), "new pool injected receipt");
      assert.deepEqual(newReceipts, ["receiver_received", "acknowledged", "injected"]);
      assert.deepEqual(harness.sentMessages.map(({ message }) => (message.details as { message: Message }).message.content.text), ["New pool message"]);
    });
  } finally {
    unsubscribeOld();
    unsubscribeNew();
    await harness.emitLifecycle("session_shutdown");
    await otherPool.disconnect();
    await cleanup();
  }
});

test("switching A to B to A acknowledges redelivery without injecting again (I2H-reviewer-5)", { concurrency: false }, async (t) => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, orchestrator, cleanup } = await setupClients();
  const otherPool = new IntercomClient();
  const workerId = "pool-redelivery-worker-id";
  const worker = createExtensionHarness("pool-redelivery-worker", { sessionId: workerId, hasUI: true, ui: { notify: () => undefined } });
  const offline = new IntercomClient();
  const senderId = planner.sessionId!;
  const messageId = "pool-redelivery-id";
  const otherMessageId = "pool-redelivery-other-id";
  const receiptsA: string[] = [];
  const receiptsB: string[] = [];
  const sharedIdReceiptsB: string[] = [];
  const unsubscribeA = planner.onMessageReceipt((_from, receipt) => { if (receipt.messageId === messageId) receiptsA.push(receipt.status); });
  const unsubscribeB = otherPool.onMessageReceipt((_from, receipt) => {
    if (receipt.messageId === otherMessageId) receiptsB.push(receipt.status);
    if (receipt.messageId === messageId) sharedIdReceiptsB.push(receipt.status);
  });
  try {
    await withIntercomScope(undefined, async () => {
      await connectClientWithScope(otherPool, "redelivery-b", senderId, "planner");
      await connectClientWithScope(offline, undefined, workerId, "pool-redelivery-worker");
      await offline.disconnect();
      await waitForNoSessionId(planner, workerId);
      assert.equal((await planner.send(workerId, { messageId, text: "Accepted in A" })).delivery, "queued");
      piIntercomExtension(worker.pi as never);

      const sendMessageReceipt = IntercomClient.prototype.sendMessageReceipt;
      const dropProof = t.mock.method(IntercomClient.prototype, "sendMessageReceipt", function (this: IntercomClient, receipt: Parameters<IntercomClient["sendMessageReceipt"]>[0]) {
        if (receipt.messageId !== messageId) sendMessageReceipt.call(this, receipt);
      });
      try {
        await worker.emitLifecycle("session_start");
        await waitForCondition(() => worker.sentMessages.length > 0, "original A delivery injected");
        assert.deepEqual(receiptsA, []);
      } finally {
        dropProof.mock.restore();
      }

      const switchPool = worker.commands.get("intercom-pool")!;
      await switchPool("redelivery-b", worker.ctx);
      assert.equal((await otherPool.send(workerId, { messageId: otherMessageId, text: "Distinct delivery in B" })).delivery, "socket_delivered");
      await waitForCondition(() => receiptsB.includes("injected"), "B delivery injected");
      await switchPool("default", worker.ctx);
      await waitForCondition(() => receiptsA.includes("acknowledged"), "A redelivery acknowledged");
      await planner.listSessions();
      assert.deepEqual({
        accepted: worker.sentMessages.map(({ message }) => (message.details as { message: Message }).message.content.text),
        receiptsA,
      }, { accepted: ["Accepted in A", "Distinct delivery in B"], receiptsA: ["acknowledged"] });

      // A's redelivery proved receipt; retiring its sender also retires the broker's route.
      // B can now independently deliver the same sender ID and message ID (I2J-reviewer-5).
      await planner.disconnect();
      await waitForNoSessionId(orchestrator, senderId);
      await switchPool("redelivery-b", worker.ctx);
      assert.equal((await otherPool.send(workerId, { messageId, text: "Same ID accepted in B" })).delivery, "socket_delivered");
      await waitForCondition(() => sharedIdReceiptsB.length > 0, "shared ID receipt in B");
      assert.equal(sharedIdReceiptsB[0], "receiver_received", "B must accept the shared ID, not acknowledge it as a duplicate");
      await waitForCondition(() => sharedIdReceiptsB.includes("injected"), "shared ID injected in B");
      const sharedIdInjections = worker.sentMessages
        .map(({ message }) => (message.details as { message: Message }).message)
        .filter(({ id }) => id === messageId)
        .map(({ content }) => content.text);
      assert.deepEqual(sharedIdInjections, ["Accepted in A", "Same ID accepted in B"]);
    });
  } finally {
    unsubscribeA();
    unsubscribeB();
    await worker.emitLifecycle("session_shutdown");
    await Promise.all([offline.disconnect(), otherPool.disconnect()]);
    await cleanup();
  }
});

test("alias names the current session, opens the local input menu, and appears in intercom displays", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const inputCalls: Array<[string, string | undefined]> = [];
  const inputValues = ["menu-worker", "no-arg-worker"];
  const harness = createExtensionHarness("alias-worker", {
    hasUI: true,
    ui: {
      input: async (title: string, placeholder?: string) => {
        inputCalls.push([title, placeholder]);
        return inputValues.shift();
      },
      notify: () => undefined,
    },
  });

  try {
    // Disable the background name poll for this test so the broker update
    // proves that /alias synchronizes presence directly.
    await withChildOrchestratorEnv({ namePollMs: "60000" }, async () => {
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      const initial = await waitForSessionByName(planner, "alias-worker");
      const aliasCommand = harness.commands.get("alias")!;

      await aliasCommand("direct-worker", harness.ctx);
      const direct = await waitForSessionByName(planner, "direct-worker");
      assert.equal(direct.id, initial.id);
      assert.equal(harness.pi.getSessionName(), "direct-worker");
      assert.equal(inputCalls.length, 0);

      await aliasCommand("menu", harness.ctx);
      await waitForSessionByName(planner, "menu-worker");
      await aliasCommand("", harness.ctx);
      const current = await waitForSessionByName(planner, "no-arg-worker");
      assert.equal(current.id, initial.id);
      assert.deepEqual(inputCalls, [
        ["Set session alias", "Current alias: direct-worker"],
        ["Set session alias", "Current alias: menu-worker"],
      ]);

      const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
      const listed = await intercomTool.execute("alias-list", { action: "list" }, new AbortController().signal, undefined, harness.ctx);
      assert.match(listed.content[0]?.text ?? "", /no-arg-worker/);

      orchestrator.updatePresence({ name: "alias-orchestrator" });
      await waitForSessionByName(planner, "alias-orchestrator");
      const outgoing = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
      const sendResult = await intercomTool.execute("alias-send", {
        action: "send",
        to: "alias-orchestrator",
        message: "Alias display check.",
      }, new AbortController().signal, undefined, harness.ctx);
      assert.equal(sendResult.content[0]?.text, "Message sent to alias-orchestrator");
      assert.equal((await outgoing)[1].content.text, "Alias display check.");

      const askId = "alias-reply-ask";
      assert.equal((await orchestrator.send(initial.id, {
        messageId: askId,
        text: "Reply using the alias.",
        expectsReply: true,
      })).delivered, true);
      await new Promise((resolve) => setTimeout(resolve, 25));
      const replyReceived = waitForReply(orchestrator, askId);
      const replyResult = await intercomTool.execute("alias-reply", {
        action: "reply",
        replyTo: askId,
        message: "Alias reply display check.",
      }, new AbortController().signal, undefined, harness.ctx);
      assert.equal(replyResult.content[0]?.text, "Reply sent to alias-orchestrator");
      assert.equal((await replyReceived).message.content.text, "Alias reply display check.");
    });
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("alias reports no-UI usage and current alias without hanging", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const output: string[] = [];
  const previousConsoleError = console.error;
  console.error = (...args: unknown[]) => {
    output.push(args.map((value) => String(value)).join(" "));
  };
  const harness = createExtensionHarness("no-ui-worker");

  try {
    await withChildOrchestratorEnv({ namePollMs: "60000" }, async () => {
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      const initial = await waitForSessionByName(planner, "no-ui-worker");
      const aliasCommand = harness.commands.get("alias")!;

      await aliasCommand("no-ui-renamed", harness.ctx);
      const renamed = await waitForSessionByName(planner, "no-ui-renamed");
      assert.equal(renamed.id, initial.id);
      assert.equal(harness.pi.getSessionName(), "no-ui-renamed");
      assert.deepEqual(output, ["Session alias set: no-ui-renamed"]);

      output.length = 0;
      await aliasCommand("", harness.ctx);
      assert.deepEqual(output, ["Session alias: no-ui-renamed"]);

      output.length = 0;
      await aliasCommand("menu", harness.ctx);
      assert.deepEqual(output, ["The alias menu requires an interactive UI; use /alias <name>."]);
      assert.equal(harness.pi.getSessionName(), "no-ui-renamed");
    });
  } finally {
    console.error = previousConsoleError;
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("intercom tool shows unique ID prefixes when names collide", { concurrency: false }, async () => {
  const { cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const twinA = new IntercomClient();
  const twinB = new IntercomClient();
  const harness = createExtensionHarness("collision-sender");

  try {
    await twinA.connect({ name: "twin", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "019fc92c-066f-755e-95d8-50ebb030d40d");
    await twinB.connect({ name: "twin", cwd: `${repoDir}/other`, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "019fc92c-b5f7-7536-b715-e41a4a6e9eb5");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");

    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const listed = await intercomTool.execute("list-twin", { action: "list" }, new AbortController().signal, undefined, harness.ctx);
    const listText = listed.content.map((part) => (part as { text?: string }).text ?? "").join("");
    assert.match(listText, /019fc92c-066f/);
    assert.match(listText, /019fc92c-b5f7/);

    const listedCwd = await intercomTool.execute("list-cwd-twin", { action: "list-cwd" }, new AbortController().signal, undefined, harness.ctx);
    const listCwdText = listedCwd.content.map((part) => (part as { text?: string }).text ?? "").join("");
    assert.match(listCwdText, /019fc92c-066f/);
    assert.doesNotMatch(listCwdText, /019fc92c-b5f7/);

    const result = await intercomTool.execute("send-twin", { action: "send", to: "twin", message: "which one?" }, new AbortController().signal, undefined, harness.ctx);

    assert.equal(result.details?.error, true);
    const text = result.content.map((part) => (part as { text?: string }).text ?? "").join("");
    assert.match(text, /parentheses/);
    assert.match(text, /019fc92c-066f/);
    assert.match(text, /019fc92c-b5f7/);
    await harness.emitLifecycle("session_shutdown");
  } finally {
    await twinA.disconnect().catch(() => undefined);
    await twinB.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("list addresses route to the listed IDs even when another session uses the prefix as its name (PR5-CR-13)", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();
  const target = new IntercomClient();
  const namesake = new IntercomClient();
  const harness = createExtensionHarness("prefix-collision-sender");
  const deliveries: string[] = [];
  for (const recipient of [target, namesake]) {
    recipient.on("message", () => deliveries.push(recipient.sessionId!));
  }
  try {
    await connectClientWithScope(target, undefined, "abcdefgh-1234", "review-target");
    await connectClientWithScope(namesake, undefined, "prefix-namesake", "ABCDEFGH");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const tool = harness.tools.find((candidate) => candidate.name === "intercom")!;
    const signal = new AbortController().signal;
    const list = await tool.execute("list-prefix-collision", { action: "list" }, signal, undefined, harness.ctx);
    const address = /• review-target \(([^)]+)\)/.exec(list.content[0]?.text ?? "")?.[1];
    assert.ok(address);
    const send = await tool.execute("send-listed-address", { action: "send", to: address, message: "Use the listed address." }, signal, undefined, harness.ctx);
    assert.equal(send.details?.delivered, true);
    await waitForCondition(() => deliveries.length > 0, "send to listed address");
    assert.deepEqual(deliveries, [target.sessionId]);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await Promise.all([target.disconnect(), namesake.disconnect()]);
    await cleanup();
  }
});

test("list-cwd refreshes retargeted and previously missing symlinks", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();
  const harness = createExtensionHarness("mutable-cwd-lister");
  const left = new IntercomClient();
  const right = new IntercomClient();
  const base = mkdtempSync(path.join(tmpdir(), "intercom-mutable-cwd-"));
  try {
    for (const [peer, name] of [[left, "cwd-left"], [right, "cwd-rght"]] as const) {
      const cwd = path.join(base, name);
      mkdirSync(cwd);
      await peer.connect({ name, cwd, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, name);
    }
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const tool = harness.tools.find((candidate) => candidate.name === "intercom")!;
    const current = path.join(base, "current");
    const missing = path.join(base, "missing");
    const list = (cwd: string) => tool.execute("list-mutable-cwd", { action: "list-cwd", cwd }, undefined, undefined, harness.ctx);
    const includesPeer = (result: Awaited<ReturnType<typeof list>>, peer: IntercomClient) =>
      result.content.some((part) => part.type === "text" && part.text.includes(`(${peer.sessionId})`));

    symlinkSync(path.join(base, "cwd-left"), current, "junction");
    assert.equal(includesPeer(await list(current), left), true);
    rmSync(current, { recursive: true });
    symlinkSync(path.join(base, "cwd-rght"), current, "junction");
    const retargeted = await list(current);
    const beforeCreation = await list(missing);
    symlinkSync(path.join(base, "cwd-rght"), missing, "junction");
    const afterCreation = await list(missing);
    assert.deepEqual({
      retargeted: [includesPeer(retargeted, left), includesPeer(retargeted, right)],
      created: [includesPeer(beforeCreation, right), includesPeer(afterCreation, right)],
    }, { retargeted: [false, true], created: [false, true] });
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await left.disconnect();
    await right.disconnect();
    await cleanup();
    rmSync(base, { recursive: true, force: true });
  }
});

test("cwd-targeted tools follow a directory symlink before walking to its parent", { concurrency: false, skip: process.platform === "win32" }, async (t) => {
  const base = mkdtempSync(path.join(tmpdir(), "intercom-cwd-parent-"));
  t.after(() => rmSync(base, { recursive: true, force: true }));
  const parent = path.join(base, "physical");
  const child = path.join(parent, "child");
  const link = path.join(base, "link");
  mkdirSync(child, { recursive: true });
  symlinkSync(child, link, "junction");
  const { cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("cwd-parent-sender");
  const peer = new IntercomClient();
  try {
    await peer.connect({ name: "physical-parent", cwd: parent, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() });
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const tool = harness.tools.find((candidate) => candidate.name === "intercom")!;
    const cwd = `${path.relative(harness.ctx.cwd, link) || link}${path.sep}..`;
    const execute = (action: string) => tool.execute(`cwd-parent-${action}`, {
      action, cwd: action === "list-cwd" ? `${link}${path.sep}..` : cwd, message: action,
    }, AbortSignal.timeout(3000), undefined, harness.ctx);
    const received: Message[] = [];
    let sentReply: Promise<SendResult> | undefined;
    peer.on("message", (from: SessionInfo, message: Message) => {
      received.push(message);
      if (message.expectsReply) sentReply = peer.send(from.id, { text: "answer", replyTo: message.id });
    });

    await t.test("list-cwd", async () => {
      const result = await execute("list-cwd");
      assert.equal((result.details?.roster as { peers: number } | undefined)?.peers, 1);
    });
    await t.test("send", async () => {
      assert.equal((await execute("send")).details?.delivered, true);
      await waitForCondition(() => received.some((msg) => msg.content.text === "send"), "cwd-targeted send");
    });
    await t.test("ask", async () => {
      assert.equal((await execute("ask")).details?.recipientLabel, "physical-parent");
      assert.equal((await sentReply)?.delivered, true);
      assert.equal(received.find((msg) => msg.expectsReply)?.content.text, "ask");
    });
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await peer.disconnect();
    await cleanup();
  }
});

test("extension channels register locally without creating conversation messages", async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness();
  let channel: IntercomExtensionChannel | undefined;
  const extensionEvents: unknown[] = [];

  piIntercomExtension(harness.pi as never);
  harness.pi.events.emit(INTERCOM_EXTENSION_REGISTER_EVENT, {
    namespace: "test-extension/v1",
    ownerEligible: true,
    onReady: (value: IntercomExtensionChannel) => { channel = value; },
    onEvent: (event: unknown) => extensionEvents.push(event),
  });

  assert.equal(channel?.namespace, "test-extension/v1");
  assert.deepEqual(channel?.snapshot(), {
    connected: false,
    supported: false,
  });
  assert.deepEqual(extensionEvents, []);
  assert.deepEqual(harness.sentMessages, []);
  assert.deepEqual(harness.entries, []);
});

test("exceeding the namespace cap leaves the active connection and registry intact (PR5-CR-11)", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  const harness = createExtensionHarness("extension-limit-worker");
  const register = (index: number) => {
    let channel!: IntercomExtensionChannel;
    harness.pi.events.emit(INTERCOM_EXTENSION_REGISTER_EVENT, {
      namespace: `limit-${index}/v1`, ownerEligible: false,
      onReady: (value: IntercomExtensionChannel) => { channel = value; }, onEvent: () => undefined,
    });
    return channel;
  };
  try {
    piIntercomExtension(harness.pi as never);
    const channels = Array.from({ length: 32 }, (_, index) => register(index));
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(planner, "extension-limit-worker");

    assert.throws(() => register(32), { code: "E_EXTENSION_LIMIT" });
    assert.equal(channels[0]!.snapshot().connected, true);
    channels[31]!.unregister();
    assert.equal(register(32).snapshot().connected, true);
    assert.equal((await planner.send(worker.id, { text: "Connection stays usable" })).delivered, true);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("a pool switch clears every extension snapshot before notifying consumers (PR5-CR-12)", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  const harness = createExtensionHarness("extension-pool-worker", { hasUI: true, ui: { notify: () => undefined } });
  const channels: IntercomExtensionChannel[] = [];
  const disconnectedSnapshots: Array<ReturnType<IntercomExtensionChannel["snapshot"]>[]> = [];
  try {
    await withIntercomScope(undefined, async () => {
      piIntercomExtension(harness.pi as never);
      for (const namespace of ["pool-state-a/v1", "pool-state-b/v1"]) {
        harness.pi.events.emit(INTERCOM_EXTENSION_REGISTER_EVENT, {
          namespace, ownerEligible: true,
          onReady: (value: IntercomExtensionChannel) => channels.push(value),
          onEvent: (event: IntercomExtensionEvent) => {
            if (event.type === "connection" && !event.connected) {
              disconnectedSnapshots.push(channels.map((channel) => channel.snapshot()));
            }
          },
        });
      }
      await harness.emitLifecycle("session_start");
      const worker = await waitForSessionByName(planner, "extension-pool-worker");
      await waitForCondition(() => channels.every((channel) => channel.snapshot().owner?.sessionId === worker.id), "old pool ownership");
      for (const channel of channels) channel.commitState({ pool: "old" });
      await waitForCondition(() => channels.every((channel) => channel.snapshot().state?.revision === 1), "old pool state");

      await harness.commands.get("intercom-pool")!("extension-state-test", harness.ctx);
      assert.deepEqual(disconnectedSnapshots, Array.from({ length: 2 }, () => [
        { connected: false, supported: false }, { connected: false, supported: false },
      ]));
      await waitForCondition(() => channels.every((channel) => channel.snapshot().owner?.sessionId === worker.id), "new pool ownership");
      assert.ok(channels.every((channel) => channel.snapshot().state === undefined));
      for (const channel of channels) channel.commitState({ pool: "new" });
      await waitForCondition(() => channels.every((channel) => channel.snapshot().state?.revision === 1), "new pool first commit");
      for (const channel of channels) assert.deepEqual(channel.snapshot().state?.payload, { pool: "new" });
    });
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("late extension registration advertises before an onReady publish", { concurrency: false }, async () => {
  const { cleanup } = await setupClients();
  const observer = new IntercomClient();
  const observerMessages: BrokerMessage[] = [];
  const harness = createExtensionHarness("late-extension-worker");
  const extensionEvents: unknown[] = [];

  try {
    observer.onBrokerMessage((message) => observerMessages.push(message));
    observer.on("error", () => {});
    await observer.connect({
      name: "extension-observer",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
      extensions: [{ namespace: "late-extension/v1", ownerEligible: false }],
    });

    const { default: piIntercomExtension } = await import("./index.ts");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await waitForSessionByName(observer, "late-extension-worker");

    harness.pi.events.emit(INTERCOM_EXTENSION_REGISTER_EVENT, {
      namespace: "late-extension/v1",
      ownerEligible: true,
      onReady: (channel: IntercomExtensionChannel) => {
        channel.publish({ probe: "onReady" }, { audience: "capable" });
      },
      onEvent: (event: unknown) => extensionEvents.push(event),
    });

    const deadline = Date.now() + 3000;
    while (
      Date.now() < deadline
      && !observerMessages.some((message) => message.type === "extension_message"
        && (message.payload as { probe?: string }).probe === "onReady")
    ) {
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    assert.equal(
      observerMessages.some((message) => message.type === "extension_message"
        && (message.payload as { probe?: string }).probe === "onReady"),
      true,
    );
    assert.equal(
      extensionEvents.some((event) => typeof event === "object" && event !== null
        && (event as { type?: string }).type === "connection"
        && (event as { connected?: boolean }).connected === true),
      true,
    );
    assert.deepEqual(harness.sentMessages, []);
    assert.deepEqual(harness.entries, []);
    await harness.emitLifecycle("session_shutdown");
  } finally {
    await observer.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("extension channel unregister withdraws the namespace and hands ownership to the next member", { concurrency: false }, async () => {
  const { cleanup } = await setupClients();
  const successor = new IntercomClient();
  const successorMessages: BrokerMessage[] = [];
  const harness = createExtensionHarness("unregister-worker");
  const extensionEvents: unknown[] = [];
  let channel: IntercomExtensionChannel | undefined;
  const register = () => harness.pi.events.emit(INTERCOM_EXTENSION_REGISTER_EVENT, {
    namespace: "unregister/v1",
    ownerEligible: true,
    onReady: (value: IntercomExtensionChannel) => { channel = value; },
    onEvent: (event: unknown) => extensionEvents.push(event),
  });
  const lastOwner = () => successorMessages.filter((message) => message.type === "extension_owner").at(-1);
  const waitForOwner = (ownerId: string | undefined) => waitForCondition(() => { const last = lastOwner(); return last?.type === "extension_owner" && last.ownerId === ownerId; }, `owner ${ownerId}`);

  try {
    successor.onBrokerMessage((message) => successorMessages.push(message));
    successor.on("error", () => {});
    const { default: piIntercomExtension } = await import("./index.ts");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    register();
    const first = channel;
    assert.ok(first);
    // Owners are elected in registration order, so the worker must own the
    // namespace before the successor joins.
    await waitForCondition(() => Boolean(first.snapshot().owner), "worker owner");
    const workerOwner = first.snapshot().owner;
    assert.ok(workerOwner);

    await successor.connect({
      name: "unregister-successor",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
      extensions: [{ namespace: "unregister/v1", ownerEligible: true }],
    });
    await waitForOwner(workerOwner.sessionId);

    first.unregister();
    await waitForOwner(successor.sessionId);

    // The stale registration's onEvent must not fire.
    const events = extensionEvents.length;
    successor.sendExtensionMessage({
      type: "extension_publish",
      namespace: "unregister/v1",
      audience: "capable",
      payload: { after: "unregister" },
    });
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert.equal(extensionEvents.length, events);

    assert.throws(() => first.publish({}), /unregistered/);
    assert.throws(() => first.commitState({}), /unregistered/);
    assert.equal(first.snapshot().owner, undefined);
    first.unregister();

    // The namespace can be registered again; the stale handle stays dead.
    register();
    assert.notEqual(channel, first);
    assert.throws(() => first.publish({}), /unregistered/);
    await harness.emitLifecycle("session_shutdown");
  } finally {
    await successor.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("extension channel unregister during the connect handshake still withdraws the namespace", { concurrency: false }, async () => {
  const { cleanup } = await setupClients();
  const observer = new IntercomClient();
  const observerMessages: BrokerMessage[] = [];
  const harness = createExtensionHarness("unregister-handshake-worker");
  let channel: IntercomExtensionChannel | undefined;
  const originalConnect = IntercomClient.prototype.connect;

  try {
    observer.onBrokerMessage((message) => observerMessages.push(message));
    observer.on("error", () => {});
    await observer.connect({
      name: "unregister-handshake-observer",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
      extensions: [{ namespace: "handshake/v1", ownerEligible: false }],
    });
    const { default: piIntercomExtension } = await import("./index.ts");
    piIntercomExtension(harness.pi as never);
    harness.pi.events.emit(INTERCOM_EXTENSION_REGISTER_EVENT, {
      namespace: "handshake/v1",
      ownerEligible: true,
      onReady: (value: IntercomExtensionChannel) => { channel = value; },
      onEvent: () => {},
    });
    // The register frame is built with the namespace; it is unregistered before the broker answers.
    IntercomClient.prototype.connect = function (this: IntercomClient, ...args: Parameters<IntercomClient["connect"]>) {
      IntercomClient.prototype.connect = originalConnect;
      assert.ok(args[0].extensions?.some((extension) => extension.namespace === "handshake/v1"));
      channel?.unregister();
      return originalConnect.apply(this, args);
    };
    await harness.emitLifecycle("session_start");
    await waitForSessionByName(observer, "unregister-handshake-worker");

    const lastOwner = () => observerMessages.filter((message) => message.type === "extension_owner").at(-1);
    await waitForCondition(() => { const last = lastOwner(); return last?.type === "extension_owner" && last.ownerId === undefined; }, "an owner election without an owner");
    await harness.emitLifecycle("session_shutdown");
  } finally {
    IntercomClient.prototype.connect = originalConnect;
    await observer.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("extension outbox sends notify-only messages with trace and provenance", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("outbox-worker");
  const results: IntercomOutboxResultV1[] = [];

  try {
    harness.pi.events.on(INTERCOM_OUTBOX_RESULT_EVENT, (payload) => results.push(payload as IntercomOutboxResultV1));
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const delivered = once(planner, "message") as Promise<[SessionInfo, Message]>;

    harness.pi.events.emit(INTERCOM_OUTBOX_REQUEST_EVENT, {
      version: 1,
      requestId: "outbox-success-1",
      extensionId: "example-extension",
      extensionName: "Example Extension",
      to: "planner",
      message: "Outbox hello.",
    });

    const [result] = await waitForOutboxResults(results, 1);
    assert.equal(result?.status, "sent");
    assert.equal(result?.messageId, "outbox-success-1");
    const [, message] = await Promise.race([
      delivered,
      new Promise<never>((_resolve, reject) => setTimeout(() => reject(new Error("Timed out waiting for outbox delivery")), 3000)),
    ]);
    assert.equal(message.id, "outbox-success-1");
    assert.equal(message.content.text, "Outbox hello.");
    assert.deepEqual(message.provenance, {
      type: "extension_outbox",
      extensionId: "example-extension",
      extensionName: "Example Extension",
      requestId: "outbox-success-1",
    });
    assert.equal(harness.entries.some((entry) => entry.type === "intercom_sent"
      && (entry.data as { extension?: { requestId?: string } }).extension?.requestId === "outbox-success-1"), true);
    assert.equal(harness.entries.some((entry) => entry.type === "intercom_outbox_result"
      && (entry.data as { requestId?: string; status?: string }).requestId === "outbox-success-1"
      && (entry.data as { requestId?: string; status?: string }).status === "sent"), true);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("extension outbox rejects duplicate request ids without duplicate delivery", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("outbox-duplicate-worker");
  const results: IntercomOutboxResultV1[] = [];
  const deliveredMessages: Message[] = [];

  try {
    planner.on("message", (_from: SessionInfo, message: Message) => deliveredMessages.push(message));
    harness.pi.events.on(INTERCOM_OUTBOX_RESULT_EVENT, (payload) => results.push(payload as IntercomOutboxResultV1));
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");

    const request = {
      version: 1,
      requestId: "outbox-duplicate-1",
      extensionId: "example-extension",
      extensionName: "Example Extension",
      to: "planner",
      message: "Deliver once.",
    };
    harness.pi.events.emit(INTERCOM_OUTBOX_REQUEST_EVENT, request);
    await waitForOutboxResults(results, 1);
    harness.pi.events.emit(INTERCOM_OUTBOX_REQUEST_EVENT, request);

    const [, duplicate] = await waitForOutboxResults(results, 2);
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal(duplicate?.status, "rejected");
    assert.equal(duplicate?.code, "duplicate_request");
    assert.equal(deliveredMessages.filter((message) => message.id === "outbox-duplicate-1").length, 1);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("extension outbox fails closed when confirmation needs unavailable UI", async () => {
  await withConfirmSendEnabled(async () => {
    const { default: piIntercomExtension } = await import("./index.ts");
    const harness = createExtensionHarness("outbox-no-ui", { hasUI: false });
    const results: IntercomOutboxResultV1[] = [];

    harness.pi.events.on(INTERCOM_OUTBOX_RESULT_EVENT, (payload) => results.push(payload as IntercomOutboxResultV1));
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    harness.pi.events.emit(INTERCOM_OUTBOX_REQUEST_EVENT, {
      version: 1,
      requestId: "outbox-no-ui-1",
      extensionId: "example-extension",
      extensionName: "Example Extension",
      to: "planner",
      message: "Needs confirmation.",
    });

    const [result] = await waitForOutboxResults(results, 1);
    assert.equal(result?.status, "blocked");
    assert.equal(result?.code, "confirmation_unavailable");
    assert.equal(harness.entries.some((entry) => entry.type === "intercom_outbox_result"
      && (entry.data as { code?: string }).code === "confirmation_unavailable"), true);
    await harness.emitLifecycle("session_shutdown");
  });
});

test("extension outbox settles pending confirmation on session shutdown", async () => {
  await withConfirmSendEnabled(async () => {
    const { cleanup } = await setupClients();
    const { default: piIntercomExtension } = await import("./index.ts");
    const confirmCalls: string[] = [];
    const harness = createExtensionHarness("outbox-shutdown", {
      hasUI: true,
      ui: {
        confirm: (title: string) => {
          confirmCalls.push(title);
          return new Promise<boolean>(() => undefined);
        },
      },
    });
    const results: IntercomOutboxResultV1[] = [];

    try {
      harness.pi.events.on(INTERCOM_OUTBOX_RESULT_EVENT, (payload) => results.push(payload as IntercomOutboxResultV1));
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      harness.pi.events.emit(INTERCOM_OUTBOX_REQUEST_EVENT, {
        version: 1,
        requestId: "outbox-shutdown-1",
        extensionId: "example-extension",
        extensionName: "Example Extension",
        to: "planner",
        message: "Will shut down.",
      });
      const deadline = Date.now() + 3000;
      while (confirmCalls.length === 0 && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      assert.equal(confirmCalls.length, 1);
      await harness.emitLifecycle("session_shutdown");

      const [result] = await waitForOutboxResults(results, 1);
      assert.equal(result?.status, "failed");
      assert.equal(result?.code, "session_ended");
    } finally {
      await harness.emitLifecycle("session_shutdown");
      await cleanup();
    }
  });
});

test("an old outbox confirmation cannot settle a reused request ID (PR5-CR-15)", { concurrency: false }, async () => {
  await withConfirmSendEnabled(async () => {
    const { planner, cleanup } = await setupClients();
    const { default: piIntercomExtension } = await import("./index.ts");
    const confirmations: Array<(confirmed: boolean) => void> = [];
    let sessionId = "outbox-replacement-old";
    const harness = createExtensionHarness("outbox-replacement", {
      sessionId: () => sessionId,
      hasUI: true,
      ui: { confirm: () => new Promise<boolean>((resolve) => confirmations.push(resolve)) },
    });
    const results: IntercomOutboxResultV1[] = [];
    const received: Message[] = [];
    planner.on("message", (_from: SessionInfo, message: Message) => received.push(message));
    const request = (message: string) => harness.pi.events.emit(INTERCOM_OUTBOX_REQUEST_EVENT, {
      version: 1, requestId: "outbox-reused-id", extensionId: "example-extension",
      extensionName: "Example Extension", to: "planner", message,
    });
    try {
      harness.pi.events.on(INTERCOM_OUTBOX_RESULT_EVENT, (payload) => results.push(payload as IntercomOutboxResultV1));
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      request("Old request");
      await waitForCondition(() => confirmations.length === 1, "first outbox confirmation");
      sessionId = "outbox-replacement-new";
      await harness.emitLifecycle("session_start");
      request("New request");
      await waitForCondition(() => confirmations.length === 2, "replacement outbox confirmation");

      confirmations[0]!(true);
      await Promise.resolve();
      assert.deepEqual(results.map(({ status, code }) => [status, code]), [["failed", "session_ended"]]);
      confirmations[1]!(true);
      await waitForOutboxResults(results, 2);
      await waitForCondition(() => received.length === 1, "replacement outbox delivery");
      assert.deepEqual(received.map((message) => message.content.text), ["New request"]);
      assert.deepEqual(results.map(({ status, code }) => [status, code]), [["failed", "session_ended"], ["sent", undefined]]);
    } finally {
      for (const resolve of confirmations) resolve(false);
      await harness.emitLifecycle("session_shutdown");
      await cleanup();
    }
  });
});

test("recipient labels replace ID targets in confirmations, progress, results, and headings", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, orchestrator, cleanup } = await setupClients();
  const confirmations: string[] = [];
  const harness = createExtensionHarness("label-sender", {
    hasUI: true,
    ui: { notify: () => undefined, confirm: async (_title: string, message: string) => { confirmations.push(message); return true; } },
  });
  try {
    await withIntercomConfig({ confirmSend: true }, async () => {
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      const recipient = (await planner.listSessions()).find(session => session.name === "orchestrator")!;
      const tool = harness.tools.find(candidate => candidate.name === "intercom")!;
      const progress: CapturedToolResult[] = [];
      const received = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
      const args = { action: "send", to: recipient.id, message: "Review the checkpoint" };
      const result = await tool.execute("named-recipient", args, new AbortController().signal, (update: CapturedToolResult) => progress.push(update), harness.ctx);
      assert.equal((await received)[1].content.text, args.message);
      assert.equal(args.to, recipient.id, "the routing argument must remain unchanged");
      assert.match(confirmations[0]!, /Send to "orchestrator"/);
      assert.equal(result.content[0]?.text, "Message sent to orchestrator");
      assert.equal(result.details?.recipientLabel, "orchestrator");
      assert.ok(progress.some(update => update.details?.recipientLabel === "orchestrator"));
      const state: Record<string, unknown> = {};
      let invalidations = 0;
      const context = renderContext({ state, invalidate: () => { invalidations += 1; } });
      tool.renderResult!(progress[0]!, { isPartial: true }, renderTheme, context);
      assert.match(renderToText(tool.renderCall!(args, renderTheme, context)), /intercom send → orchestrator/);
      assert.equal(invalidations, 0, "invalidation must wait until the current render finishes");
      await Promise.resolve();
      assert.equal(invalidations, 1);
      tool.renderResult!(result, { isPartial: false }, renderTheme, context);
      await Promise.resolve();
      assert.equal(invalidations, 1, "unchanged labels must not cause render loops");
    });
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("ID-prefix asks show names while retaining exact reply routing", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, orchestrator, cleanup } = await setupClients();
  const harness = createExtensionHarness("label-asker");
  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const recipient = (await planner.listSessions()).find(session => session.name === "orchestrator")!;
    const tool = harness.tools.find(candidate => candidate.name === "intercom")!;
    const progress: CapturedToolResult[] = [];
    const received = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
    const asking = tool.execute("named-ask", { action: "ask", to: recipient.id.slice(0, 8), message: "Which option?" }, new AbortController().signal, (update: CapturedToolResult) => progress.push(update), harness.ctx);
    const [from, message] = await received;
    assert.ok(progress.some(update => update.details?.recipientLabel === "orchestrator"));
    await orchestrator.send(from.id, { text: "Use the first option", replyTo: message.id });
    const result = await asking;
    assert.match(result.content[0]?.text ?? "", /Reply from orchestrator/);
    assert.equal(result.details?.recipientLabel, "orchestrator");
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("duplicate recipient names use distinguishing ID prefixes and never change destinations", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();
  const first = new IntercomClient();
  const second = new IntercomClient();
  const harness = createExtensionHarness("duplicate-label-sender");
  try {
    const registration = { name: "reviewer", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() };
    await first.connect(registration, "01a12345-1111-7000-8000-000000000001");
    await second.connect(registration, "01a12345-2222-7000-8000-000000000002");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const tool = harness.tools.find(candidate => candidate.name === "intercom")!;
    for (const [recipient, prefix] of [[first, "01a12345-1111"], [second, "01a12345-2222"]] as const) {
      const received = once(recipient, "message") as Promise<[SessionInfo, Message]>;
      const result = await tool.execute(`duplicate-${prefix}`, { action: "send", to: recipient.sessionId, message: prefix }, new AbortController().signal, undefined, harness.ctx);
      assert.equal((await received)[1].content.text, prefix);
      assert.equal(result.details?.recipientLabel, `reviewer (${prefix})`);
      assert.equal(result.content[0]?.text, `Message sent to reviewer (${prefix})`);
    }
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await first.disconnect();
    await second.disconnect();
    await cleanup();
  }
});

test("recipient labels refresh after renames, including cwd-scoped sends", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, orchestrator, cleanup } = await setupClients();
  const harness = createExtensionHarness("rename-label-sender");
  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const recipient = (await planner.listSessions()).find(session => session.name === "orchestrator")!;
    const tool = harness.tools.find(candidate => candidate.name === "intercom")!;
    orchestrator.updatePresence({ name: "renamed-reviewer" });
    await waitForSessionByName(planner, "renamed-reviewer");
    for (const extra of [{}, { cwd: repoDir }]) {
      const received = once(orchestrator, "message");
      const result = await tool.execute("renamed-label", { action: "send", to: recipient.id, message: "Renamed recipient", ...extra }, new AbortController().signal, undefined, harness.ctx);
      await received;
      assert.equal(result.details?.recipientLabel, "renamed-reviewer");
    }
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("reply headings show the sender name even when no to argument is supplied", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, orchestrator, cleanup } = await setupClients();
  const harness = createExtensionHarness("label-replier", { hasUI: true });
  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const recipient = await waitForSessionByName(planner, "label-replier");
    await orchestrator.send(recipient.id, { text: "Please confirm", expectsReply: true });
    await waitForCondition(() => harness.sentMessages.length > 0, "incoming ask");
    const tool = harness.tools.find(candidate => candidate.name === "intercom")!;
    const received = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
    const result = await tool.execute("reply-label", { action: "reply", message: "Confirmed" }, new AbortController().signal, undefined, harness.ctx);
    assert.equal((await received)[1].content.text, "Confirmed");
    assert.equal(result.details?.recipientLabel, "orchestrator");
    const context = renderContext();
    tool.renderResult!(result, { isPartial: false }, renderTheme, context);
    assert.match(renderToText(tool.renderCall!({ action: "reply", message: "Confirmed" }, renderTheme, context)), /intercom reply → orchestrator/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("unnamed and unavailable recipient labels preserve the addressed ID", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();
  const unnamed = new IntercomClient();
  const harness = createExtensionHarness("fallback-label-sender");
  try {
    await unnamed.connect({ cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "unnamed-recipient-id");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const tool = harness.tools.find(candidate => candidate.name === "intercom")!;
    const received = once(unnamed, "message");
    const result = await tool.execute("unnamed-label", { action: "send", to: "unnamed-recipient-id", message: "Unnamed checkpoint" }, new AbortController().signal, undefined, harness.ctx);
    await received;
    assert.equal(result.details?.recipientLabel, "unnamed-recipient-id");
    const missing = await tool.execute("unavailable-label", { action: "send", to: "unavailable-recipient-id", message: "Unknown checkpoint" }, new AbortController().signal, undefined, harness.ctx);
    assert.equal(missing.details?.recipientLabel, "unavailable-recipient-id");
    assert.equal(missing.details?.delivered, false);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await unnamed.disconnect();
    await cleanup();
  }
});

test("recipient headings restore from persisted details without a live name lookup", async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness();
  piIntercomExtension(harness.pi as never);
  const tool = harness.tools.find(candidate => candidate.name === "intercom")!;
  const context = renderContext();
  const args = { action: "send", to: "old-session-id", message: "Historical checkpoint" };
  tool.renderResult!({ content: [{ type: "text", text: "Message sent to previous-reviewer" }], details: { recipientLabel: "previous-reviewer", delivered: true } }, { isPartial: false }, renderTheme, context);
  assert.match(renderToText(tool.renderCall!(args, renderTheme, context)), /intercom send → previous-reviewer/);
  assert.match(renderToText(tool.renderCall!({ ...args, action: "reply", to: undefined }, renderTheme, context)), /intercom reply → previous-reviewer/);
  assert.match(renderToText(tool.renderCall!({ ...args, to: "unknown-session-id" }, renderTheme, renderContext())), /unknown-session-id/);
});

test("Pi's tool row shows the recipient label without duplicating the result row", async (t) => {
  const { ToolExecutionComponent, Theme } = await import("@earendil-works/pi-coding-agent");
  const sdkDist = path.dirname(fileURLToPath(import.meta.resolve("@earendil-works/pi-coding-agent")));
  const { setThemeInstance } = await import(pathToFileURL(path.join(sdkDist, "modes/interactive/theme/theme.js")).href);
  // The CLI registers the built-in theme's color resolver; this test runs without the CLI.
  for (const name of ["@earendil-works/pi-coding-agent:theme", "@mariozechner/pi-coding-agent:theme"]) {
    const key = Symbol.for(name);
    const previous = Object.getOwnPropertyDescriptor(globalThis, key);
    t.after(() => {
      if (previous) Object.defineProperty(globalThis, key, previous);
      else Reflect.deleteProperty(globalThis, key);
    });
  }
  const fg = { toolTitle: 32, toolOutput: 33, text: 33, muted: 34, dim: 35, thinkingXhigh: 36, accent: 37, warning: 38, success: 39, error: 40 };
  const bg = { toolPendingBg: 0, toolErrorBg: 1, toolSuccessBg: 2, selectedBg: 0 };
  setThemeInstance(new Theme(fg as never, bg as never, "256color"));
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness();
  piIntercomExtension(harness.pi as never);
  const tool = harness.tools.find(candidate => candidate.name === "intercom")!;
  const ui = { requestRender: () => undefined };
  const rowText = (row: RenderedComponent) => row.render(120)
    .map(line => line.replace(/\x1b\[[0-9;?]*[A-Za-z]|\x1b\][^\x07]*\x07/g, "").trim())
    .filter(Boolean)
    .join("\n");

  // Session resume: a fresh row receives the final result with an empty renderer state.
  const restored = new ToolExecutionComponent("intercom", "restored-row", { action: "send", to: "old-session-id", message: "Checkpoint" }, {}, tool as never, ui as never, repoDir);
  restored.updateResult({ content: [{ type: "text", text: "Message sent to previous-reviewer" }], details: { recipientLabel: "previous-reviewer", delivered: true }, isError: false });
  await Promise.resolve();
  const restoredText = rowText(restored);
  assert.match(restoredText, /intercom send → previous-reviewer/);
  assert.equal(restoredText.match(/Message sent to previous-reviewer/g)?.length, 1, restoredText);

  // Live ask: the partial update that carries the label must not double the working line.
  const live = new ToolExecutionComponent("intercom", "live-row", { action: "ask", to: "01a12345", message: "Which option?" }, {}, tool as never, ui as never, repoDir);
  live.updateResult({ content: [{ type: "text", text: "Recipient: orchestrator" }], details: { recipientLabel: "orchestrator" }, isError: false }, true);
  await Promise.resolve();
  const liveText = rowText(live);
  assert.match(liveText, /intercom ask → orchestrator/);
  assert.equal(liveText.match(/Intercom working\.\.\./g)?.length, 1, liveText);
});

test("cancelled sends retain the resolved recipient label without delivering", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, orchestrator, cleanup } = await setupClients();
  const harness = createExtensionHarness("cancel-label-sender", { hasUI: true, ui: { notify: () => undefined, confirm: async () => false } });
  let delivered = false;
  orchestrator.on("message", () => { delivered = true; });
  try {
    await withIntercomConfig({ confirmSend: true }, async () => {
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      const recipient = (await planner.listSessions()).find(session => session.name === "orchestrator")!;
      const tool = harness.tools.find(candidate => candidate.name === "intercom")!;
      const result = await tool.execute("cancel-label", { action: "send", to: recipient.id, message: "Do not deliver" }, new AbortController().signal, undefined, harness.ctx);
      assert.equal(result.details?.recipientLabel, "orchestrator");
      assert.match(result.content[0]?.text ?? "", /cancelled/);
      assert.equal(delivered, false);
    });
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("intercom tool renders compact call and result rows", async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness();

  piIntercomExtension(harness.pi as never);
  const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;

  assert.ok(intercomTool.renderCall);
  assert.ok(intercomTool.renderResult);
  assert.match(renderToText(intercomTool.renderCall({
    action: "ask",
    to: "planner",
    message: "Need a decision before I continue with this implementation.",
    attachments: [{ type: "snippet", name: "note.ts", content: "const ok = true;" }],
  }, renderTheme, renderContext())), /intercom ask → planner \(1 attachment\)\n {2}Need a decision/);

  const resultText = renderToText(intercomTool.renderResult({
    content: [{ type: "text", text: "Message sent to planner" }],
    details: { delivered: true, messageId: "abcdef123456" },
  }, { isPartial: false, expanded: false }, renderTheme, renderContext()));
  assert.match(resultText, /✓ Message sent to planner \(abcdef12\)/);

  const errorText = renderToText(intercomTool.renderResult({
    content: [{ type: "text", text: "Missing 'to' or 'message' parameter" }],
    details: { error: true, reason: "Missing target" },
  }, { isPartial: false, expanded: true }, renderTheme, renderContext({ expanded: true })));
  assert.match(errorText, /✗ Missing 'to' or 'message' parameter/);
  assert.match(errorText, /Reason: Missing target/);

  const roster = {
    content: [{ type: "text", text: "**Current session:**\n• me\n\n**Other sessions (cwd: /repo):**\n• peer-a\n• peer-b" }],
    details: { roster: { peers: 2, total: 3, cwd: "/repo" } },
  };
  const collapsedRoster = renderToText(intercomTool.renderResult(roster, { isPartial: false, expanded: false }, renderTheme, renderContext()));
  assert.equal(collapsedRoster, "✓ 2 other sessions in /repo (3 connected)");
  const expandedRoster = renderToText(intercomTool.renderResult(roster, { isPartial: false, expanded: true }, renderTheme, renderContext({ expanded: true })));
  assert.match(expandedRoster, /peer-a\n• peer-b/);
});

test("outgoing tool calls preserve full messages when expanded", async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  await withChildOrchestratorEnv({
    orchestratorTarget: "orchestrator", runId: "expanded-call-test", agent: "worker", index: "0",
  }, () => {
    const harness = createExtensionHarness();
    piIntercomExtension(harness.pi as never);
    const message = `  ${"a".repeat(100)}\n\n    中文🧪 tail`;
    for (const [name, args, title] of [
      ["intercom", { action: "send", to: "planner", message }, "intercom send → planner"],
      ["contact_supervisor", { reason: "progress_update", message }, "contact_supervisor progress_update"],
    ] as const) {
      const tool = harness.tools.find((candidate) => candidate.name === name)!;
      assert.ok(tool.renderCall);
      assert.equal(renderToText(tool.renderCall(args, renderTheme, renderContext({ expanded: true }))), `${title}\n  ${message}`);
      assert.equal(renderToText(tool.renderCall(args, renderTheme, renderContext())), `${title}\n  ${"a".repeat(95)}…`);
      assert.equal(args.message, message);
    }
  });
});

test("intercom tool result hook marks failed details as errors", async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness();
  piIntercomExtension(harness.pi as never);

  const errorResults = await harness.emitLifecycleResults("tool_result", {
    toolName: "intercom",
    details: { error: true },
  });
  assert.deepEqual(errorResults.filter(Boolean), [{ isError: true }]);

  const deliveryResults = await harness.emitLifecycleResults("tool_result", {
    toolName: "contact_supervisor",
    details: { delivered: false },
  });
  assert.deepEqual(deliveryResults.filter(Boolean), [{ isError: true }]);

  const okResults = await harness.emitLifecycleResults("tool_result", {
    toolName: "intercom",
    details: { delivered: true },
  });
  assert.deepEqual(okResults.filter(Boolean), []);
});

test("obsolete toolVisibility config never hides or reveals the intercom tool", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");

  await withIntercomConfig({ toolVisibility: "after-first-use" }, async () => {
    const { planner, cleanup } = await setupClients();
    let selectedSession: SessionInfo | undefined;
    let overlayStep = 0;
    const overlayHarness = createExtensionHarness("lazy-overlay-worker", {
      hasUI: true,
      activeTools: ["read"],
      ui: {
        notify: () => undefined,
        custom: async () => {
          overlayStep += 1;
          return overlayStep === 1
            ? { session: selectedSession, action: "message" }
            : { sent: true, messageId: "overlay-message", text: "Hello from the overlay" };
        },
      },
    });
    const inboundHarness = createExtensionHarness("lazy-inbound-worker", {
      hasUI: true,
      activeTools: ["read"],
    });

    try {
      piIntercomExtension(overlayHarness.pi as never);
      piIntercomExtension(inboundHarness.pi as never);
      await overlayHarness.emitLifecycle("session_start");
      await inboundHarness.emitLifecycle("session_start");
      assert.equal(overlayHarness.getActiveTools().includes("intercom"), true);
      assert.equal(inboundHarness.getActiveTools().includes("intercom"), true);

      selectedSession = await waitForSessionByName(planner, "planner");
      const inboundSession = await waitForSessionByName(planner, "lazy-inbound-worker");
      const delivered = await planner.send(inboundSession.id, {
        messageId: "stable-inbound-message",
        text: "Keep intercom active before injecting this message.",
      });
      assert.equal(delivered.delivered, true);
      const deadline = Date.now() + 1000;
      while (inboundHarness.sentMessages.length === 0 && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      assert.equal(inboundHarness.sentMessages[0]?.activeTools.includes("intercom"), true);

      await inboundHarness.emitLifecycle("tool_result", {
        toolName: "read",
        input: { path: path.join(repoDir, "skills", "pi-intercom", "SKILL.md") },
        isError: false,
      });
      assert.equal(inboundHarness.getActiveTools().includes("intercom"), true);

      await overlayHarness.commands.get("intercom")!("", overlayHarness.ctx);
      assert.equal(overlayStep, 2);
      assert.equal(overlayHarness.getActiveTools().includes("intercom"), true);
    } finally {
      await overlayHarness.emitLifecycle("session_shutdown");
      await inboundHarness.emitLifecycle("session_shutdown");
      await cleanup();
    }
  });
});

test("contact supervisor tool renders reason and reply state", async () => {
  const { default: piIntercomExtension } = await import("./index.ts");

  await withChildOrchestratorEnv({
    orchestratorTarget: "orchestrator",
    runId: "78f659a3",
    agent: "worker",
    index: "0",
  }, () => {
    const harness = createExtensionHarness();
    piIntercomExtension(harness.pi as never);
    const supervisorTool = harness.tools.find((tool) => tool.name === "contact_supervisor")!;

    assert.ok(supervisorTool.renderCall);
    assert.ok(supervisorTool.renderResult);
    assert.match(renderToText(supervisorTool.renderCall({
      reason: "interview_request",
      message: "Please answer these before I continue.",
      interview: { title: "API migration", questions: [] },
    }, renderTheme, {})), /contact_supervisor interview_request API migration\n {2}Please answer/);

    const warningText = renderToText(supervisorTool.renderResult({
      content: [{ type: "text", text: "Reply from supervisor:\nUse stable API" }],
      details: { structuredReplyParseError: "reply JSON must include a responses array" },
    }, { isPartial: false }, renderTheme, { isError: false }));
    assert.match(warningText, /⚠ Reply from supervisor:\nUse stable API/);
    assert.match(warningText, /Structured reply parse issue: reply JSON must include a responses array/);

    const failureText = renderToText(supervisorTool.renderResult({
      content: [{ type: "text", text: "Invalid reason" }],
      details: { error: true },
    }, { isPartial: false }, renderTheme, { isError: false }));
    assert.match(failureText, /✗ Invalid reason/);
  });
});

test("sessions publish automatic lifecycle status", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  const harness = createExtensionHarness("status-worker", { hasUI: true });

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");

    await waitForSessionStatus(planner, "status-worker", "idle");

    const freshEventContext = {
      ...harness.ctx,
      model: { id: "fresh-model" },
      sessionManager: { getSessionId: () => "session-child-test" },
    };
    await harness.emitLifecycle("model_select", { model: { id: "fresh-model" } }, freshEventContext);
    await waitForSessionModel(planner, "status-worker", "fresh-model");

    await harness.emitLifecycle("agent_start");
    await waitForSessionStatus(planner, "status-worker", "thinking");

    await harness.emitLifecycle("tool_execution_start", { toolCallId: "tool-1", toolName: "bash" });
    await waitForSessionStatus(planner, "status-worker", "tool:bash");
    await harness.emitLifecycle("tool_execution_start", { toolCallId: "tool-2", toolName: "read" });

    await harness.emitLifecycle("tool_execution_end", { toolCallId: "tool-1", toolName: "bash" });
    await waitForSessionStatus(planner, "status-worker", "tool:read");

    await harness.emitLifecycle("tool_execution_end", { toolCallId: "tool-2", toolName: "read" });
    await waitForSessionStatus(planner, "status-worker", "thinking");

    await harness.emitLifecycle("agent_end");
    await waitForSessionStatus(planner, "status-worker", "idle");
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("idle name poll propagates /name changes without other activity", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  let sessionName = "idle-name-before";
  const harness = createExtensionHarness(() => sessionName, { hasUI: true });

  try {
    await withChildOrchestratorEnv({ namePollMs: "25" }, async () => {
      const { default: piIntercomExtension } = await import("./index.ts");
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      await waitForSessionByName(planner, "idle-name-before");
      sessionName = "idle-name-after";
      await waitForSessionByName(planner, "idle-name-after");
    });
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("turn_start re-registers when Pi replaces the session context", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  let sessionName = "fork-before";
  let sessionId = "session-fork-before";
  const harness = createExtensionHarness(() => sessionName, { hasUI: true, sessionId: () => sessionId });

  try {
    const { default: piIntercomExtension } = await import("./index.ts");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await waitForSessionId(planner, "session-fork-before");

    sessionName = "fork-after";
    sessionId = "session-fork-after";
    await harness.emitLifecycle("turn_start");
    const replaced = await waitForSessionId(planner, "session-fork-after");
    assert.equal(replaced.name, "fork-after");
    await waitForNoSessionId(planner, "session-fork-before");
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("busy interactive sessions steer top-level asks without aborting", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  let abortCount = 0;
  let idle = false;
  const harness = createExtensionHarness("interactive-worker", {
    abort: () => { abortCount += 1; },
    hasUI: true,
    isIdle: () => idle,
  });

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");

    const target = await waitForSessionByName(planner, "interactive-worker");
    await harness.emitLifecycle("agent_start");

    const delivered = await planner.send(target.id, {
      messageId: 'interactive-busy-"ask',
      text: "Can you respond after your current turn?",
      expectsReply: true,
    });
    assert.equal(delivered.delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(abortCount, 0);
    assert.equal(harness.sentMessages.length, 1);
    assert.equal(harness.sentMessages[0]?.message.customType, "intercom_message");
    assert.equal(harness.sentMessages[0]?.options?.deliverAs, "steer");
    assert.match(harness.sentMessages[0]?.message.content ?? "", /Can you respond after your current turn/);
    assert.match(harness.sentMessages[0]?.message.content ?? "", /replyTo: "interactive-busy-\\"ask"/);

    await harness.emitLifecycle("turn_end");
    assert.equal(harness.sentMessages.length, 1, "turn end must not inject the steered message again");

    idle = true;
    await harness.emitLifecycle("agent_end");
    await new Promise((resolve) => setTimeout(resolve, 20));

    assert.equal(abortCount, 0);
    assert.equal(harness.sentMessages.length, 1, "agent end must not inject the steered message again");
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("idle interactive sessions wake through a user prompt instead of triggerTurn", { concurrency: false }, async () => {
	const { default: piIntercomExtension } = await import("./index.ts");
	const { planner, cleanup } = await setupClients();
	const harness = createExtensionHarness("idle-trigger-worker", {
		hasUI: true,
		isIdle: () => true,
	});

	try {
		piIntercomExtension(harness.pi as never, "1.1.0");
		await harness.emitLifecycle("session_start");
		const worker = await waitForSessionByName(planner, "idle-trigger-worker");

		assert.equal((await planner.send(worker.id, { messageId: "idle-trigger", text: "Handle this now" })).delivered, true);
		await new Promise((resolve) => setTimeout(resolve, 20));

		assert.equal(harness.sentMessages.length, 1);
		assert.equal(harness.sentMessages[0]?.options, undefined, "triggerTurn would bypass before_agent_start");
		assert.deepEqual(harness.userMessages, ["New intercom message above."]);

		await harness.emitLifecycle("agent_start");
		await harness.emitLifecycle("agent_end");
		assert.equal((await planner.send(worker.id, { messageId: "idle-trigger-2", text: "And this" })).delivered, true);
		await waitForCondition(() => harness.sentMessages.length === 2, "second injected message");
		assert.equal(harness.userMessages.length, 2, "a started run re-arms the wake");
	} finally {
		await harness.emitLifecycle("session_shutdown");
		await cleanup();
	}
});

test("on Pi 1.2.0 and newer, idle sessions wake through triggerTurn without a wake line", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  const harness = createExtensionHarness("trigger-turn-worker", { hasUI: true, isIdle: () => true });

  try {
    piIntercomExtension(harness.pi as never, "1.2.0");
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(planner, "trigger-turn-worker");

    assert.equal((await planner.send(worker.id, { messageId: "trigger-turn", text: "Handle this now" })).delivered, true);
    await waitForCondition(() => harness.sentMessages.length === 1, "injected message");
    assert.deepEqual(harness.sentMessages[0]?.options, { triggerTurn: true });
    assert.deepEqual(harness.userMessages, []);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("a noWake send reaches an idle session without starting a turn", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, orchestrator, cleanup } = await setupClients();
  // The noWake check runs before the version-specific wake paths; Pi 1.1.0's extra wake prompt makes a stray wake visible.
  const harness = createExtensionHarness("no-wake-worker", { hasUI: true, isIdle: () => true, sessionId: "session-no-wake-worker" });

  try {
    piIntercomExtension(harness.pi as never, "1.1.0");
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(planner, "no-wake-worker");

    assert.equal((await planner.send(worker.id, { text: "Paused the job, no reply needed", noWake: true })).delivered, true);
    await waitForCondition(() => harness.sentMessages.length === 1, "no-wake message");
    assert.deepEqual(harness.sentMessages[0]?.options, { deliverAs: "steer" });
    assert.match(harness.sentMessages[0]?.message.content ?? "", /sent without waking you/);
    assert.deepEqual(harness.userMessages, []);

    assert.equal((await planner.send(worker.id, { text: "Handle this now" })).delivered, true);
    await waitForCondition(() => harness.userMessages.length === 1, "a normal message still wakes");

    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    for (const noWake of [true, false]) {
      const received = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
      const result = await intercomTool.execute(`no-wake-${noWake}`, { action: "send", to: "orchestrator", message: "fyi", noWake }, new AbortController().signal, undefined, harness.ctx);
      assert.notEqual(result.details?.error, true);
      assert.equal((await received)[1].noWake, noWake ? true : undefined);
    }
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("an idle wake sent by another extension covers intercom messages, and intercom's wake blocks theirs", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  const harness = createExtensionHarness("shared-wake-worker", { hasUI: true, isIdle: () => true });
  // The cross-extension contract that pi-subagents' parent wake reads and writes.
  const reservations = (globalThis as Record<symbol, WeakMap<object, { sessionId: string; sentAt?: number }>>)[Symbol.for("pi.idle-wake.v1")];
  const sessionManager = harness.ctx.sessionManager;

  try {
    piIntercomExtension(harness.pi as never, "1.1.0");
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(planner, "shared-wake-worker");
    reservations.set(sessionManager, { sessionId: sessionManager.getSessionId(), sentAt: Date.now() });

    assert.equal((await planner.send(worker.id, { messageId: "shared-wake-1", text: "First" })).delivered, true);
    await waitForCondition(() => harness.sentMessages.length === 1, "first injected message");
    assert.deepEqual(harness.userMessages, [], "a second wake prompt during the other wake's preflight throws in Pi");

    await harness.emitLifecycle("agent_start");
    await harness.emitLifecycle("agent_end");
    assert.equal(reservations.get(sessionManager)?.sentAt, undefined, "a started run releases the shared wake");
    assert.equal((await planner.send(worker.id, { messageId: "shared-wake-2", text: "Second" })).delivered, true);
    await waitForCondition(() => harness.sentMessages.length === 2, "second injected message");
    assert.deepEqual(harness.userMessages, ["New intercom message above."]);
    assert.notEqual(reservations.get(sessionManager)?.sentAt, undefined, "other extensions see intercom's wake");
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("broker replays equivalent nested fields but keeps attachment order and authored values significant", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const received: Message[] = [];
  orchestrator.on("message", (_from, message: Message) => received.push(message));
  const file = { type: "file" as const, name: "notes.txt", content: "/tmp/notes.txt", sha256: "example-hash" };
  const snippet = { type: "snippet" as const, name: "sample", content: "example", language: "text" };
  const provenance = { type: "extension_outbox" as const, extensionId: "source", extensionName: "Source", requestId: "request" };
  const origin = { name: "worker", sessionId: "origin-session", machine: "laptop" };
  const crossMachine = { type: "ssh-relay" as const, version: 1 as const, origin, trust: "ssh-asserted" as const };
  const original = { messageId: "nested-replay-id", text: "Authored content", attachments: [file, snippet], provenance, crossMachine };
  try {
    const send = (message: typeof original) => planner.send(orchestrator.sessionId!, message);
    assert.equal((await send(original)).delivery, "socket_delivered");
    const equivalent = await send({
      ...original,
      attachments: [{ sha256: file.sha256, content: file.content, name: file.name, type: file.type }, { language: snippet.language, content: snippet.content, name: snippet.name, type: snippet.type }],
      provenance: { requestId: provenance.requestId, extensionName: provenance.extensionName, extensionId: provenance.extensionId, type: provenance.type },
      crossMachine: { trust: crossMachine.trust, origin: { machine: origin.machine, sessionId: origin.sessionId, name: origin.name }, version: crossMachine.version, type: crossMachine.type },
    });
    assert.deepEqual([equivalent.delivery, equivalent.code], ["socket_delivered", undefined]);
    for (const changed of [
      { ...original, attachments: [snippet, file] },
      { ...original, attachments: [{ ...file, sha256: "other-hash" }, snippet] },
      { ...original, attachments: [file, { ...snippet, language: "other-language" }] },
      { ...original, provenance: { ...provenance, requestId: "new-request" } },
      { ...original, crossMachine: { ...crossMachine, origin: { ...origin, machine: "other-machine" } } },
    ]) {
      assert.equal((await send(changed)).code, "E_MESSAGE_ID_REUSE");
    }
    await orchestrator.listSessions();
    assert.deepEqual(received.map(({ id }) => id), [original.messageId]);
  } finally {
    await cleanup();
  }
});

test("broker rejects changed duplicate message IDs and replays identical sends without reinjection", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  const harness = createExtensionHarness("dedupe-worker", { hasUI: true });

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(planner, "dedupe-worker");
    const receipts: string[] = [];
    const unsubscribeReceipts = planner.onMessageReceipt((_from, receipt) => {
      if (receipt.messageId === "duplicate-inbound") receipts.push(receipt.detail ? `${receipt.status}:${receipt.detail}` : receipt.status);
    });

    try {
      const first = await planner.send(worker.id, { messageId: "duplicate-inbound", text: "First copy" });
      const changed = await planner.send(worker.id, { messageId: "duplicate-inbound", text: "Second copy" });
      const replay = await planner.send(worker.id, { messageId: "duplicate-inbound", text: "First copy" });
      assert.equal(first.delivered, true);
      assert.equal(changed.delivered, false);
      assert.equal(changed.code, "E_MESSAGE_ID_REUSE");
      assert.equal(replay.delivered, true);
      await new Promise((resolve) => setTimeout(resolve, 100));
    } finally {
      unsubscribeReceipts();
    }

    assert.equal(harness.sentMessages.length, 1);
    assert.ok(receipts.includes("receiver_received"));
    assert.ok(receipts.includes("acknowledged:accepted by receiver"));
    assert.ok(receipts.includes("injected"));
    const sent = harness.sentMessages[0]!;
    assert.match(sent.message.content ?? "", /id duplicate-inbound/);
    assert.match(sent.message.content ?? "", /seq 1/);
    assert.match(sent.message.content ?? "", /broker delivered/);
    assert.match(sent.message.content ?? "", /receiver received/);
    assert.match(sent.message.content ?? "", /injected/);
    const details = sent.message.details as { message?: Message };
    assert.equal(details.message?.id, "duplicate-inbound");
    assert.equal(details.message?.senderSequence, 1);
    assert.equal(typeof details.message?.brokerReceivedAt, "number");
    assert.equal(typeof details.message?.brokerDeliveredAt, "number");
    assert.equal(typeof details.message?.receiverReceivedAt, "number");
    assert.equal(typeof details.message?.injectedAt, "number");
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("busy interactive sessions steer same-sender messages in sequence order", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  let idle = false;
  const harness = createExtensionHarness("sequence-worker", {
    hasUI: true,
    isIdle: () => idle,
  });

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(planner, "sequence-worker");
    await harness.emitLifecycle("agent_start");
    const receipts = new Map<string, string[]>();
    const unsubscribeReceipts = planner.onMessageReceipt((_from, receipt) => {
      const statuses = receipts.get(receipt.messageId) ?? [];
      statuses.push(receipt.status);
      receipts.set(receipt.messageId, statuses);
    });

    assert.equal((await planner.send(worker.id, { messageId: "sequence-1", text: "First steered message" })).delivered, true);
    assert.equal((await planner.send(worker.id, { messageId: "sequence-2", text: "Second steered message" })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(harness.sentMessages.length, 2);
    assert.match(harness.sentMessages[0]?.message.content ?? "", /First steered message/);
    assert.match(harness.sentMessages[1]?.message.content ?? "", /Second steered message/);
    assert.equal(harness.sentMessages[0]?.options?.deliverAs, "steer");
    assert.equal(harness.sentMessages[1]?.options?.deliverAs, "steer");

    idle = true;
    await harness.emitLifecycle("agent_end");
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(harness.sentMessages.length, 2, "steered messages must not be injected again at idle");
    const firstDetails = harness.sentMessages[0]?.message.details as { message?: Message } | undefined;
    const secondDetails = harness.sentMessages[1]?.message.details as { message?: Message } | undefined;
    assert.equal(firstDetails?.message?.senderSequence, 1);
    assert.equal(secondDetails?.message?.senderSequence, 2);
    assert.deepEqual(receipts.get("sequence-1"), ["receiver_received", "acknowledged", "injected"]);
    assert.deepEqual(receipts.get("sequence-2"), ["receiver_received", "acknowledged", "injected"]);
    unsubscribeReceipts();
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

for (const outcome of ["success", "failure", "abort", "cancel"]) {
  test(`busy without an agent run holds inbound messages through compaction ${outcome}`, { concurrency: false }, async () => {
    const { default: piIntercomExtension } = await import("./index.ts");
    const { planner, cleanup } = await setupClients();
    let idle = false;
    const harness = createExtensionHarness(`compact-${outcome}`, { hasUI: true, isIdle: () => idle });
    try {
      piIntercomExtension(harness.pi as never, "1.1.0");
      await harness.emitLifecycle("session_start");
      const target = await waitForSessionByName(planner, `compact-${outcome}`);
      const receipts = new Map<string, string[]>();
      const unsubscribe = planner.onMessageReceipt((_from, receipt) => {
        const statuses = receipts.get(receipt.messageId) ?? [];
        statuses.push(receipt.status);
        receipts.set(receipt.messageId, statuses);
      });
      assert.equal((await planner.send(target.id, { messageId: `${outcome}-1`, text: "First held" })).delivered, true);
      assert.equal((await planner.send(target.id, { messageId: `${outcome}-2`, text: "Second held" })).delivered, true);
      await waitForCondition(() => receipts.get(`${outcome}-1`)?.includes("queued") === true, "first queued receipt");
      await waitForCondition(() => receipts.get(`${outcome}-2`)?.includes("queued") === true, "second queued receipt");
      assert.equal(harness.sentMessages.length, 0);
      assert.deepEqual(receipts.get(`${outcome}-1`), ["receiver_received", "acknowledged", "queued"]);
      assert.deepEqual(receipts.get(`${outcome}-2`), ["receiver_received", "acknowledged", "queued"]);
      // No lifecycle event is needed: Pi becomes idle after success, failure, abort or cancellation.
      idle = true;
      await waitForCondition(() => harness.sentMessages.length === 2, "two injected messages");
      assert.equal(harness.sentMessages.length, 2);
      assert.match(harness.sentMessages[0]?.message.content ?? "", /First held/);
      assert.match(harness.sentMessages[1]?.message.content ?? "", /Second held/);
      assert.deepEqual(harness.sentMessages.map(({ options }) => options), [undefined, undefined]);
      assert.deepEqual(harness.userMessages, ["New intercom message above."], "one wake covers both messages");
      await waitForCondition(() => receipts.get(`${outcome}-1`)?.includes("injected") === true, "first injected receipt");
      await waitForCondition(() => receipts.get(`${outcome}-2`)?.includes("injected") === true, "second injected receipt");
      assert.deepEqual(receipts.get(`${outcome}-1`), ["receiver_received", "acknowledged", "queued", "injected"]);
      assert.deepEqual(receipts.get(`${outcome}-2`), ["receiver_received", "acknowledged", "queued", "injected"]);
      unsubscribe();
    } finally {
      await harness.emitLifecycle("session_shutdown");
      await cleanup();
    }
  });
}

test("shutdown discards inbound messages held during compaction", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  let idle = false;
  const harness = createExtensionHarness("compact-shutdown", { hasUI: true, isIdle: () => idle });
  const receipts: string[] = [];
  const unsubscribe = planner.onMessageReceipt((_from, receipt) => {
    if (receipt.messageId === "compact-shutdown-message") receipts.push(receipt.status);
  });
  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const target = await waitForSessionByName(planner, "compact-shutdown");
    assert.equal((await planner.send(target.id, { messageId: "compact-shutdown-message", text: "Held" })).delivered, true);
    await waitForCondition(() => receipts.includes("queued"), "compaction queued receipt");
    assert.equal(harness.sentMessages.length, 0);
    await harness.emitLifecycle("session_shutdown");
    await waitForCondition(() => receipts.includes("expired"), "shutdown expired receipt");
    idle = true;
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert.equal(harness.sentMessages.length, 0);
    assert.deepEqual(receipts, ["receiver_received", "acknowledged", "queued", "expired"]);
  } finally {
    unsubscribe();
    await cleanup();
  }
});

test("cancelling a compaction-held message drops it before injection", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  let idle = false;
  const harness = createExtensionHarness("compact-cancel", { hasUI: true, isIdle: () => idle });
  const receipts: string[] = [];
  const unsubscribe = planner.onMessageReceipt((_from, receipt) => {
    if (receipt.messageId === "compact-cancel-message") receipts.push(receipt.status);
  });
  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const target = await waitForSessionByName(planner, "compact-cancel");
    assert.equal((await planner.send(target.id, { messageId: "compact-cancel-message", text: "Held" })).delivered, true);
    await waitForCondition(() => receipts.includes("queued"), "compaction queued receipt");
    assert.equal((await planner.cancelMessage("compact-cancel-message")).delivered, true);
    await waitForCondition(() => receipts.includes("cancelled"), "compaction cancelled receipt");
    idle = true;
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert.equal(harness.sentMessages.length, 0);
    assert.deepEqual(receipts, ["receiver_received", "acknowledged", "queued", "cancelled"]);
  } finally {
    unsubscribe();
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("runtime replacement discards held inbound messages", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  let idle = false;
  const harness = createExtensionHarness("compact-replacement", { hasUI: true, isIdle: () => idle });
  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const target = await waitForSessionByName(planner, "compact-replacement");
    assert.equal((await planner.send(target.id, { messageId: "compact-replacement-message", text: "Old runtime" })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(harness.sentMessages.length, 0);
    await harness.emitLifecycle("session_start");
    idle = true;
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert.equal(harness.sentMessages.length, 0);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("held inbound messages steer when an agent run is busy after compaction", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  const harness = createExtensionHarness("compact-busy", { hasUI: true, isIdle: () => false });
  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const target = await waitForSessionByName(planner, "compact-busy");
    assert.equal((await planner.send(target.id, { messageId: "compact-busy-message", text: "Steer later" })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(harness.sentMessages.length, 0);
    await harness.emitLifecycle("agent_start");
    assert.equal(harness.sentMessages.length, 1);
    assert.equal(harness.sentMessages[0]?.options?.deliverAs, "steer");
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("human-first leaves non-UI sessions on the busy auto-reply path after compaction", { concurrency: false }, async () => {
  await withIntercomConfig({ busyDelivery: "human-first" }, async () => {
    const { default: piIntercomExtension } = await import("./index.ts");
    const { planner, cleanup } = await setupClients();
    const harness = createExtensionHarness("human-first-pipe", { hasUI: false, isIdle: () => false });
    try {
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      const target = await waitForSessionByName(planner, "human-first-pipe");
      const askId = "human-first-pipe-ask";
      const replyPromise = waitForReply(planner, askId, 1000);
      assert.equal((await planner.send(target.id, { messageId: askId, text: "Still there?", expectsReply: true })).delivered, true);
      await new Promise((resolve) => setTimeout(resolve, 20));
      await harness.emitLifecycle("agent_start");
      const reply = await replyPromise;
      assert.match(reply.message.content.text, /non-interactive|cannot respond/i);
      assert.equal(harness.sentMessages.length, 0);
    } finally {
      await harness.emitLifecycle("session_shutdown");
      await cleanup();
    }
  });
});

test("human-first releases the next held peer only after the woken run starts", { concurrency: false }, async () => {
  await withIntercomConfig({ busyDelivery: "human-first" }, async () => {
    const { default: piIntercomExtension } = await import("./index.ts");
    const { planner, cleanup } = await setupClients();
    let idle = false;
    const harness = createExtensionHarness("human-first-wake", { hasUI: true, isIdle: () => idle });
    try {
      piIntercomExtension(harness.pi as never, "1.1.0");
      await harness.emitLifecycle("session_start");
      const target = await waitForSessionByName(planner, "human-first-wake");
      await harness.emitLifecycle("agent_start");
      const queued = new Set<string>();
      const unsubscribe = planner.onMessageReceipt((_from, receipt) => {
        if (receipt.status === "queued") queued.add(receipt.messageId);
      });
      assert.equal((await planner.send(target.id, { messageId: "peer-a", text: "Peer A" })).delivered, true);
      assert.equal((await planner.send(target.id, { messageId: "peer-b", text: "Peer B" })).delivered, true);
      await waitForCondition(() => queued.has("peer-a") && queued.has("peer-b"), "both peers held");
      unsubscribe();

      // The run ends; the wake prompt's preflight keeps Pi idle across several flush ticks.
      idle = true;
      await waitForCondition(() => harness.sentMessages.length === 1, "peer A injected");
      await new Promise((resolve) => setTimeout(resolve, 350));
      assert.equal(harness.sentMessages.length, 1, "peer B must wait for a later turn");
      assert.deepEqual(harness.userMessages, ["New intercom message above."]);

      await harness.emitLifecycle("agent_start");
      await waitForCondition(() => harness.sentMessages.length === 2, "peer B injected");
      assert.match(harness.sentMessages[1]?.message.content ?? "", /Peer B/);
    } finally {
      await harness.emitLifecycle("session_shutdown");
      await cleanup();
    }
  });
});

test("explicit cancel acknowledges that a steered inbound message may already be processed", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  let idle = false;
  const harness = createExtensionHarness("cancel-worker", {
    hasUI: true,
    isIdle: () => idle,
  });

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(planner, "cancel-worker");
    await harness.emitLifecycle("agent_start");
    const receipts: string[] = [];
    const unsubscribeReceipts = planner.onMessageReceipt((_from, receipt) => {
      if (receipt.messageId === "cancel-steered") receipts.push(receipt.status);
    });

    assert.equal((await planner.send(worker.id, { messageId: "cancel-steered", text: "Cancel after steering", expectsReply: true })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(harness.sentMessages.length, 1);
    assert.equal(harness.sentMessages[0]?.options?.deliverAs, "steer");
    assert.equal((await planner.cancelMessage("cancel-steered")).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 20));

    idle = true;
    await harness.emitLifecycle("agent_end");
    await new Promise((resolve) => setTimeout(resolve, 20));

    assert.equal(harness.sentMessages.length, 1);
    assert.deepEqual(receipts, ["receiver_received", "acknowledged", "injected", "cancellation_requested"]);
    unsubscribeReceipts();
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("intercom cancel action requests cancellation for a sent message", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  let idle = false;
  const senderHarness = createExtensionHarness("cancel-sender", { sessionId: "session-cancel-sender" });
  const receiverHarness = createExtensionHarness("cancel-tool-worker", {
    hasUI: true,
    isIdle: () => idle,
    sessionId: "session-cancel-tool-worker",
  });

  try {
    piIntercomExtension(senderHarness.pi as never);
    piIntercomExtension(receiverHarness.pi as never);
    await senderHarness.emitLifecycle("session_start");
    await receiverHarness.emitLifecycle("session_start");
    await waitForSessionByName(planner, "cancel-tool-worker");
    await receiverHarness.emitLifecycle("agent_start");
    const intercomTool = senderHarness.tools.find((tool) => tool.name === "intercom")!;

    const sendResult = await intercomTool.execute("send-before-cancel", { action: "send", to: "cancel-tool-worker", message: "Cancel this through the tool" }, new AbortController().signal, undefined, senderHarness.ctx);
    const messageId = String(sendResult.details?.messageId);
    assert.equal(sendResult.details?.delivered, true);
    assert.notEqual(messageId, "undefined");
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(receiverHarness.sentMessages.length, 1);
    assert.equal(receiverHarness.sentMessages[0]?.options?.deliverAs, "steer");

    const cancelResult = await intercomTool.execute("cancel-message", { action: "cancel", messageId }, new AbortController().signal, undefined, senderHarness.ctx);
    assert.equal(cancelResult.details?.delivered, true);
    assert.match(cancelResult.content[0]?.text ?? "", /Cancellation requested/);

    idle = true;
    await receiverHarness.emitLifecycle("agent_end");
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(receiverHarness.sentMessages.length, 1);
  } finally {
    await senderHarness.emitLifecycle("session_shutdown");
    await receiverHarness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("same-sender supersede reports an already-steered inbound message", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  let idle = false;
  const harness = createExtensionHarness("supersede-worker", {
    hasUI: true,
    isIdle: () => idle,
  });

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(planner, "supersede-worker");
    await harness.emitLifecycle("agent_start");
    const receipts = new Map<string, string[]>();
    const unsubscribeReceipts = planner.onMessageReceipt((_from, receipt) => {
      const statuses = receipts.get(receipt.messageId) ?? [];
      statuses.push(receipt.status);
      receipts.set(receipt.messageId, statuses);
    });

    assert.equal((await planner.send(worker.id, { messageId: "superseded-message", text: "Old steered message", expectsReply: true })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 20));
    const replacement = await planner.send(worker.id, { messageId: "replacement-message", text: "Replacement message", supersedes: "superseded-message" });
    assert.equal(replacement.delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 20));

    assert.equal(harness.sentMessages.length, 2);
    assert.match(harness.sentMessages[0]?.message.content ?? "", /Old steered message/);
    assert.match(harness.sentMessages[1]?.message.content ?? "", /Replacement message/);
    assert.equal(harness.sentMessages[0]?.options?.deliverAs, "steer");
    assert.equal(harness.sentMessages[1]?.options?.deliverAs, "steer");
    const details = harness.sentMessages[1]?.message.details as { message?: Message } | undefined;
    assert.equal(details?.message?.supersedes, "superseded-message");

    idle = true;
    await harness.emitLifecycle("agent_end");
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(harness.sentMessages.length, 2);
    assert.deepEqual(receipts.get("superseded-message"), ["receiver_received", "acknowledged", "injected", "superseded"]);
    assert.deepEqual(receipts.get("replacement-message"), ["receiver_received", "acknowledged", "injected"]);
    unsubscribeReceipts();
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("supersede is scoped to the same sender and receiver", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, orchestrator, cleanup } = await setupClients();
  const idle = false;
  const firstHarness = createExtensionHarness("supersede-first", {
    hasUI: true,
    isIdle: () => idle,
  });
  const secondHarness = createExtensionHarness("supersede-second", {
    hasUI: true,
    isIdle: () => idle,
    sessionId: "session-supersede-second",
  });

  try {
    piIntercomExtension(firstHarness.pi as never);
    piIntercomExtension(secondHarness.pi as never);
    await firstHarness.emitLifecycle("session_start");
    await secondHarness.emitLifecycle("session_start");
    const first = await waitForSessionByName(planner, "supersede-first");
    const second = await waitForSessionByName(planner, "supersede-second");
    await firstHarness.emitLifecycle("agent_start");
    await secondHarness.emitLifecycle("agent_start");

    assert.equal((await planner.send(first.id, { messageId: "wrong-target-old", text: "Old target" })).delivered, true);
    const wrongReceiver = await planner.send(second.id, { messageId: "wrong-target-new", text: "Wrong receiver", supersedes: "wrong-target-old" });
    assert.equal(wrongReceiver.delivered, false);
    assert.match(wrongReceiver.reason ?? "", /same sender and receiver|previous message/);

    const wrongSender = await orchestrator.send(first.id, { messageId: "wrong-sender-new", text: "Wrong sender", supersedes: "wrong-target-old" });
    assert.equal(wrongSender.delivered, false);
    assert.match(wrongSender.reason ?? "", /same sender and receiver|previous message/);
  } finally {
    await firstHarness.emitLifecycle("session_shutdown");
    await secondHarness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("replied steered asks are not injected again after the current turn", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  let idle = false;
  const harness = createExtensionHarness("reply-while-busy-worker", {
    hasUI: true,
    isIdle: () => idle,
  });

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(planner, "reply-while-busy-worker");
    await harness.emitLifecycle("agent_start");

    const askId = "reply-while-busy-ask";
    const replyReceived = waitForReply(planner, askId);
    assert.equal((await planner.send(worker.id, {
      messageId: askId,
      text: "Can you answer before this turn ends?",
      expectsReply: true,
    })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(harness.sentMessages.length, 1);
    assert.equal(harness.sentMessages[0]?.options?.deliverAs, "steer");

    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const result = await intercomTool.execute("reply-while-busy", {
      action: "reply",
      message: "Answered during the current turn.",
      replyTo: askId,
    }, new AbortController().signal, undefined, harness.ctx);
    assert.equal(result.details?.delivered, true);
    assert.equal((await replyReceived).message.replyTo, askId);

    idle = true;
    await harness.emitLifecycle("agent_end");
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(harness.sentMessages.length, 1);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("deferred startup connect is cancelled on shutdown", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  const harness = createExtensionHarness("shutdown-before-start", { hasUI: true });

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await harness.emitLifecycle("session_shutdown");
    await new Promise((resolve) => setTimeout(resolve, 50));

    const sessions = await planner.listSessions();
    assert.equal(sessions.some((session) => session.name === "shutdown-before-start"), false);
  } finally {
    await cleanup();
  }
});

test("stale overlay work stops after same-session restart", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  let customCalls = 0;
  let resolveFirstCustom: ((value: unknown) => void) | undefined;
  const ui = {
    notify: () => undefined,
    custom: async () => {
      customCalls += 1;
      if (customCalls > 1) {
        return { sent: false };
      }
      return new Promise((resolve) => {
        resolveFirstCustom = resolve;
      });
    },
  };
  const harness = createExtensionHarness("overlay-worker", { hasUI: true, ui });

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await waitForSessionByName(planner, "overlay-worker");

    const overlayPromise = Promise.resolve(harness.commands.get("intercom")!("", harness.ctx));
    const deadline = Date.now() + 2000;
    while (!resolveFirstCustom && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    assert.ok(resolveFirstCustom, "overlay should reach the session picker");

    const plannerSession = await waitForSessionByName(planner, "planner");
    await harness.emitLifecycle("session_shutdown");
    await harness.emitLifecycle("session_start");
    resolveFirstCustom({ session: plannerSession, action: "message" });
    await overlayPromise;

    assert.equal(customCalls, 1);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("steered inbound messages are not reinjected after shutdown", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  let idle = false;
  const harness = createExtensionHarness("disposed-worker", {
    hasUI: true,
    isIdle: () => idle,
  });

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const target = await waitForSessionByName(planner, "disposed-worker");
    await harness.emitLifecycle("agent_start");
    const receipts: string[] = [];
    const unsubscribeReceipts = planner.onMessageReceipt((_from, receipt) => {
      if (receipt.messageId === "disposed-ask") receipts.push(receipt.status);
    });

    const delivered = await planner.send(target.id, {
      messageId: "disposed-ask",
      text: "This should be steered before shutdown.",
      expectsReply: true,
    });
    assert.equal(delivered.delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(harness.sentMessages.length, 1);
    assert.equal(harness.sentMessages[0]?.options?.deliverAs, "steer");

    await harness.emitLifecycle("session_shutdown");
    idle = true;
    await harness.emitLifecycle("agent_end");
    await new Promise((resolve) => setTimeout(resolve, 20));

    assert.equal(harness.sentMessages.length, 1);
    assert.deepEqual(receipts, ["receiver_received", "acknowledged", "injected"]);
    unsubscribeReceipts();
  } finally {
    await cleanup();
  }
});

test("busy non-interactive sessions auto-reply to top-level asks without aborting", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  let abortCount = 0;
  const harness = createExtensionHarness("pipe-worker", {
    abort: () => { abortCount += 1; },
    hasUI: false,
    isIdle: () => false,
  });

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");

    const target = await waitForSessionByName(planner, "pipe-worker");
    await harness.emitLifecycle("agent_start");

    const askId = "pipe-mode-ask";
    const replyPromise = waitForReply(planner, askId, 1000);
    const delivered = await planner.send(target.id, {
      messageId: askId,
      text: "Can you respond while busy?",
      expectsReply: true,
    });
    assert.equal(delivered.delivered, true);

    const reply = await replyPromise;
    assert.equal(reply.message.replyTo, askId);
    assert.match(reply.message.content.text, /non-interactive|cannot respond/i);
    assert.equal(abortCount, 0);

  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("busy non-interactive sessions report a plain send as not delivered and send no canned reply", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  let abortCount = 0;
  const harness = createExtensionHarness("pipe-send-worker", {
    abort: () => { abortCount += 1; },
    hasUI: false,
    isIdle: () => false,
  });
  const repliesToSend: Message[] = [];
  const onMessage = (_from: SessionInfo, message: Message) => {
    if (message.replyTo === "pipe-mode-send") repliesToSend.push(message);
  };
  planner.on("message", onMessage);

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const target = await waitForSessionByName(planner, "pipe-send-worker");
    await harness.emitLifecycle("agent_start");

    const result = await planner.send(target.id, { messageId: "pipe-mode-send", text: "FYI while you work." });
    assert.deepEqual(
      { delivered: result.delivered, delivery: result.delivery, outcomeKnown: result.outcomeKnown, code: result.code },
      { delivered: false, delivery: "failed", outcomeKnown: true, code: "E_RECEIVER_REFUSED" },
    );
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert.equal(repliesToSend.length, 0);
    assert.equal(harness.sentMessages.length, 0);
    assert.equal(abortCount, 0);
  } finally {
    planner.off("message", onMessage);
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("supervisor tool registers only when child metadata is present", async () => {
  const { default: piIntercomExtension } = await import("./index.ts");

  await withChildOrchestratorEnv({}, () => {
    const harness = createExtensionHarness();
    piIntercomExtension(harness.pi as never);
    assert.deepEqual(harness.tools.map((tool) => tool.name), ["intercom"]);
  });

  await withChildOrchestratorEnv({
    orchestratorTarget: "orchestrator",
    runId: "78f659a3",
    agent: "worker",
    index: "0",
    sessionName: "subagent-worker-78f659a3-1",
  }, () => {
    const harness = createExtensionHarness();
    piIntercomExtension(harness.pi as never);
    assert.deepEqual(new Set(harness.tools.map((tool) => tool.name)), new Set(["contact_supervisor", "intercom"]));
    const supervisorTool = harness.tools.find((tool) => tool.name === "contact_supervisor");
    assert.match(JSON.stringify(supervisorTool?.parameters), /interview_request/);
    assert.match(JSON.stringify(supervisorTool?.parameters), /questions/);
  });

  await withChildOrchestratorEnv({
    orchestratorTarget: "orchestrator",
    runId: "78f659a3",
    agent: "worker",
    index: "0",
    orchestratorSessionId: "supervisor-id",
    supervisorChannelDir: path.join(sharedHomeDir, "native-supervisor-channel"),
  }, () => {
    const harness = createExtensionHarness();
    piIntercomExtension(harness.pi as never);
    assert.deepEqual(harness.tools.map((tool) => tool.name), ["intercom"]);
  });
});

test("partial native supervisor metadata leaves the legacy supervisor tool available", async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  await withChildOrchestratorEnv({
    orchestratorTarget: "orchestrator", runId: "legacy-run", agent: "worker", index: "0",
    supervisorChannelDir: path.join(sharedHomeDir, "native-supervisor-channel"),
  }, () => {
    const harness = createExtensionHarness();
    piIntercomExtension(harness.pi as never);
    assert.deepEqual(new Set(harness.tools.map((tool) => tool.name)), new Set(["contact_supervisor", "intercom"]));
  });
});

for (const index of ["not-a-number", "-1", "1.0", "1e0", "+1", "0x1", "9007199254740992"]) {
  test(`malformed native supervisor index ${index} does not mask the fallback tool`, async () => {
    const { default: piIntercomExtension } = await import("./index.ts");
    await withChildOrchestratorEnv({
      orchestratorTarget: "orchestrator", orchestratorSessionId: "supervisor-id", runId: "legacy-run", agent: "worker", index,
      supervisorChannelDir: path.join(sharedHomeDir, "native-supervisor-channel"),
    }, () => {
      const harness = createExtensionHarness();
      piIntercomExtension(harness.pi as never);
      assert.deepEqual(new Set(harness.tools.map((tool) => tool.name)), new Set(["contact_supervisor", "intercom"]));
    });
  });
}

test("child supervisor tool resolves target and includes run metadata", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { orchestrator, cleanup } = await setupClients();

  try {
    await withChildOrchestratorEnv({
      orchestratorTarget: "orchestrator",
      runId: "78f659a3",
      agent: "worker",
      index: "0",
      sessionName: "subagent-worker-78f659a3-1",
    }, async () => {
      const harness = createExtensionHarness("subagent-worker-78f659a3-1");
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");

      const supervisorTool = harness.tools.find((tool) => tool.name === "contact_supervisor")!;

      const askReceived = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
      const askResultPromise = supervisorTool.execute("ask-1", { reason: "need_decision", message: "Which API should I use?" }, new AbortController().signal, undefined, harness.ctx);
      const [askFrom, askMessage] = await askReceived;
      assert.equal(askMessage.expectsReply, true);
      assert.match(askMessage.content.text, /Subagent needs a supervisor decision/);
      assert.match(askMessage.content.text, /Run: 78f659a3/);
      assert.match(askMessage.content.text, /Agent: worker/);
      assert.match(askMessage.content.text, /Child index: 0/);
      assert.match(askMessage.content.text, /Which API should I use\?/);

      const reply = await orchestrator.send(askFrom.id, { text: "Use the stable API.", replyTo: askMessage.id });
      assert.equal(reply.delivered, true);
      const askResult = await askResultPromise;
      assert.notEqual(askResult.details?.error, true);
      assert.match(askResult.content[0]?.text ?? "", /Use the stable API/);

      const updateReceived = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
      const updateResult = await supervisorTool.execute("update-1", { reason: "progress_update", message: "Found a schema mismatch." }, new AbortController().signal, undefined, harness.ctx);
      const [_updateFrom, updateMessage] = await updateReceived;
      assert.equal(updateMessage.expectsReply, undefined);
      assert.match(updateMessage.content.text, /Subagent progress update/);
      assert.match(updateMessage.content.text, /Run: 78f659a3/);
      assert.match(updateMessage.content.text, /Agent: worker/);
      assert.match(updateMessage.content.text, /Found a schema mismatch/);
      assert.notEqual(updateResult.details?.error, true);

      const interviewReceived = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
      const interview = {
        title: "API migration choices",
        description: "Choose the implementation path before edits continue.",
        questions: [
          { id: "context", type: "info", question: "Migration context", context: "Use the existing auth boundary." },
          { id: "api", type: "single", question: "Which API should I target?", options: [" Stable API ", "Experimental API"] },
          { id: "notes", type: "text", question: "Any constraints to preserve?" },
        ],
      };
      const interviewResultPromise = supervisorTool.execute("interview-1", {
        reason: "interview_request",
        message: "Please answer both so I can continue safely.",
        interview,
      }, new AbortController().signal, undefined, harness.ctx);
      const [interviewFrom, interviewMessage] = await interviewReceived;
      assert.equal(interviewMessage.expectsReply, true);
      assert.match(interviewMessage.content.text, /Subagent requests a structured supervisor interview/);
      assert.match(interviewMessage.content.text, /Interview: API migration choices/);
      assert.match(interviewMessage.content.text, /\[context\] \(info\) Migration context/);
      assert.match(interviewMessage.content.text, /Info questions are context-only/);
      assert.match(interviewMessage.content.text, /\[api\] \(single\) Which API should I target\?/);
      assert.match(interviewMessage.content.text, / {3}- Stable API/);
      assert.match(interviewMessage.content.text, /\[notes\] \(text\) Any constraints to preserve\?/);
      assert.match(interviewMessage.content.text, /"responses"/);
      assert.doesNotMatch(interviewMessage.content.text, /"id": "context"/);

      const structuredReply = {
        responses: [
          { id: "api", value: "Stable API" },
          { id: "notes", value: "Keep the public error shape unchanged." },
        ],
      };
      const interviewReply = await orchestrator.send(interviewFrom.id, {
        text: `\`\`\`json\n${JSON.stringify(structuredReply, null, 2)}\n\`\`\``,
        replyTo: interviewMessage.id,
      });
      assert.equal(interviewReply.delivered, true);
      const interviewResult = await interviewResultPromise;
      assert.notEqual(interviewResult.details?.error, true);
      assert.match(interviewResult.content[0]?.text ?? "", /Stable API/);
      assert.deepEqual(interviewResult.details?.structuredReply, structuredReply);

      const invalidReplyReceived = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
      const invalidReplyResultPromise = supervisorTool.execute("interview-invalid-reply", {
        reason: "interview_request",
        interview,
      }, new AbortController().signal, undefined, harness.ctx);
      const [invalidReplyFrom, invalidReplyMessage] = await invalidReplyReceived;
      const invalidReply = await orchestrator.send(invalidReplyFrom.id, {
        text: '{"responses":[{"id":"api","value":"Removed API"}]}',
        replyTo: invalidReplyMessage.id,
      });
      assert.equal(invalidReply.delivered, true);
      const invalidReplyResult = await invalidReplyResultPromise;
      assert.notEqual(invalidReplyResult.details?.error, true);
      assert.equal(invalidReplyResult.details?.structuredReply, undefined);
      assert.match(String(invalidReplyResult.details?.structuredReplyParseError), /must match one of the question options/);

      await harness.emitLifecycle("session_shutdown");
    });
  } finally {
    await cleanup();
  }
});

test("child supervisor tool uses stable supervisor ID when names are duplicated", { concurrency: false }, async () => {
  const { orchestrator, cleanup } = await setupClients();
  const duplicate = new IntercomClient();

  try {
    await duplicate.connect({
      name: "orchestrator",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    }, "duplicate-orchestrator-id");

    await withChildOrchestratorEnv({
      orchestratorTarget: "orchestrator",
      orchestratorSessionId: orchestrator.sessionId!,
      runId: "78f659a3",
      agent: "worker",
      index: "0",
    }, async () => {
      const { default: piIntercomExtension } = await import("./index.ts");
      const harness = createExtensionHarness("duplicate-name-child");
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      const supervisorTool = harness.tools.find((tool) => tool.name === "contact_supervisor")!;

      const received = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
      const result = await supervisorTool.execute("update-duplicate", { reason: "progress_update", message: "Stable ID route." }, new AbortController().signal, undefined, harness.ctx);
      const [, message] = await received;
      assert.notEqual(result.details?.error, true);
      assert.match(message.content.text, /Stable ID route/);
      await harness.emitLifecycle("session_shutdown");
    });
  } finally {
    await duplicate.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("legacy supervisor progress queues for its offline stable ID, not a live namesake (PR5-CR-14)", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();
  const supervisor = new IntercomClient();
  const namesake = new IntercomClient();
  const supervisorId = "offline-supervisor-id";
  const harness = createExtensionHarness("offline-supervisor-child");
  const wrongMessages: Message[] = [];
  namesake.on("message", (_from, message) => wrongMessages.push(message));
  try {
    await connectClientWithScope(supervisor, undefined, supervisorId, "old-supervisor-name");
    await supervisor.disconnect();
    await connectClientWithScope(namesake, undefined, "supervisor-namesake", supervisorId);
    await withChildOrchestratorEnv({
      orchestratorTarget: supervisorId, orchestratorSessionId: supervisorId, runId: "offline-run", agent: "worker", index: "0",
    }, async () => {
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      const tool = harness.tools.find(({ name }) => name === "contact_supervisor")!;
      const result = await tool.execute("offline-supervisor-update", { reason: "progress_update", message: "Progress" }, new AbortController().signal, undefined, harness.ctx);
      assert.equal(result.details?.delivered, true);
      // Wait for the live recipient's socket to process frames that preceded this request.
      await namesake.listSessions();
      assert.deepEqual(wrongMessages.map(({ id }) => id), []);
      const blocking = await tool.execute("offline-supervisor-ask", { reason: "need_decision", message: "Decision?" }, new AbortController().signal, undefined, harness.ctx);
      assert.equal(blocking.details?.code, "E_TARGET_DISCONNECTED");
      await namesake.disconnect();
      // A matching name in a different directory does not establish mailbox continuity.
      await namesake.connect({
        name: "old-supervisor-name", cwd: tmpdir(), model: "test-model", pid: process.pid,
        startedAt: Date.now(), lastActivity: Date.now(),
      }, "another-session-id");
      await namesake.listSessions();
      assert.deepEqual(wrongMessages.map(({ id }) => id), []);
      const restored: Message[] = [];
      supervisor.on("message", (_from, message) => restored.push(message));
      await connectClientWithScope(supervisor, undefined, supervisorId, "old-supervisor-name");
      await waitForCondition(() => restored.length === 1, "explicit offline supervisor received queued update");
      assert.equal(restored[0]!.id, result.details?.messageId);
    });
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await supervisor.disconnect();
    await namesake.disconnect();
    await cleanup();
  }
});

test("exact sends reject live name and offline ID prefix matches, without changing ordinary routing (PR5-CR-14)", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const peer = new IntercomClient();
  const controller = new AbortController();
  try {
    await connectClientWithScope(peer, undefined, "exact-miss-offline", "exact-miss-live-name");
    const received = once(peer, "message", { signal: controller.signal });
    void received.catch(() => undefined);
    const address = "exact-miss-live-name";
    const send = (to: string, exactId: boolean) => planner.send(to, { text: "Test", ...(exactId ? { exactId } : {}) });
    assert.equal((await send(address, false)).delivered, true);
    await received;
    assert.equal((await send(address, true)).code, "E_TARGET_NOT_FOUND");
    await peer.disconnect();
    assert.equal((await send("exact-miss-off", true)).code, "E_TARGET_NOT_FOUND");
    assert.equal((await send("exact-miss-off", false)).delivery, "queued");
  } finally {
    controller.abort();
    await peer.disconnect();
    await cleanup();
  }
});

test("queued exact-id mail waits for the same ID while ordinary mail follows the same-name, same-cwd successor (PR5-CR-14)", { concurrency: false }, async () => {
  const { orchestrator, cleanup } = await setupClients();
  const target = new IntercomClient();
  const successor = new IntercomClient();
  const targetId = "exact-mailbox-target";
  const name = "exact-mailbox-name";
  const successorMessages: string[] = [];
  const targetMessages: string[] = [];
  successor.on("message", (_from, message: Message) => successorMessages.push(message.id));
  target.on("message", (_from, message: Message) => targetMessages.push(message.id));
  try {
    await connectClientWithScope(target, undefined, targetId, name);
    const previousEpoch = (await orchestrator.listSessions()).find(({ id }) => id === targetId)?.endpointEpoch;
    assert.ok(previousEpoch);
    await target.disconnect();

    const exact = await orchestrator.send(targetId, { text: "Exact mailbox mail", exactId: true });
    const ordinary = await orchestrator.send(targetId, { text: "Ordinary mailbox mail" });
    assert.deepEqual([exact.delivery, ordinary.delivery], ["queued", "queued"]);

    await connectClientWithScope(successor, undefined, `${targetId}-successor`, name);
    // The list reply follows any registration-time delivery on this socket.
    await successor.listSessions();
    assert.deepEqual(successorMessages, [ordinary.id]);

    await connectClientWithScope(target, undefined, targetId, "renamed-exact-target");
    const newEpoch = (await target.listSessions()).find(({ id }) => id === targetId)?.endpointEpoch;
    assert.ok(newEpoch);
    assert.notEqual(newEpoch, previousEpoch);
    assert.deepEqual(targetMessages, [exact.id]);
  } finally {
    await Promise.all([target.disconnect(), successor.disconnect()]);
    await cleanup();
  }
});

test("exact-id mail skips immediate handoff to a live same-name, same-cwd successor (PR5-CR-14)", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const successor = new IntercomClient();
  const successorMessages: string[] = [];
  successor.on("message", (_from, message: Message) => successorMessages.push(message.id));
  try {
    const targetId = planner.sessionId!;
    await planner.disconnect();
    await connectClientWithScope(successor, undefined, "live-mailbox-successor", "planner");

    const exact = await orchestrator.send(targetId, { text: "Exact mail with a live namesake", exactId: true });
    const ordinary = await orchestrator.send(targetId, { text: "Ordinary mail with a live namesake" });
    await successor.listSessions();
    assert.deepEqual({ exact: exact.delivery, ordinary: ordinary.delivery, received: successorMessages }, {
      exact: "queued", ordinary: "socket_delivered", received: [ordinary.id],
    });
  } finally {
    await successor.disconnect();
    await cleanup();
  }
});

for (const features of [undefined, ["exact-send-v1"]]) {
  test(`exact-ID sends refuse a ${features ? "pin-only" : "featureless"} broker without writing (I2H-reviewer-2)`, { concurrency: false }, async () => {
    await withFeaturelessBroker(async (peer, frames) => {
      const client = new IntercomClient();
      try {
        await connectClientWithScope(client, undefined, "legacy-exact-sender", "legacy-exact-sender");
        const beforeExact = frames.length;
        const exact = await client.send(peer.id, { text: "Exact", exactId: true });
        const duringExact = frames.slice(beforeExact);
        const ordinary = await client.send(peer.id, { text: "Ordinary" });
        assert.deepEqual({ exact: exact.code, duringExact, ordinary: ordinary.delivery, sends: frames.filter((type) => type === "send").length }, {
          exact: "E_EXACT_ID_UNSUPPORTED", duringExact: [], ordinary: "socket_delivered", sends: 1,
        });
      } finally {
        await client.disconnect();
      }
    }, undefined, undefined, undefined, features);
  });
}

test("replaying queued mail cannot switch between exact and ordinary routing (I2H-reviewer-3)", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const original = new IntercomClient();
  const namesake = new IntercomClient();
  const originalId = "mode-original";
  const name = "mode-name";
  const receivedByNamesake: string[] = [];
  const receivedByOriginal: string[] = [];
  namesake.on("message", (_from, message: Message) => receivedByNamesake.push(message.id));
  original.on("message", (_from, message: Message) => receivedByOriginal.push(message.id));
  try {
    await connectClientWithScope(original, undefined, originalId, name);
    await original.disconnect();
    await waitForNoSessionId(planner, originalId);
    const ordinary = { messageId: "mode-ordinary", text: "Ordinary mail" };
    const exact = { messageId: "mode-exact", text: "Exact mail" };
    assert.equal((await planner.send(originalId, ordinary)).delivery, "queued");
    assert.equal((await planner.send(originalId, { ...exact, exactId: true })).delivery, "queued");
    const ordinaryRetry = await planner.send(originalId, { ...ordinary, exactId: true });
    const exactRetry = await planner.send(originalId, exact);
    await connectClientWithScope(namesake, undefined, "mode-namesake", name);
    await namesake.listSessions();
    await connectClientWithScope(original, undefined, originalId, "mode-renamed");
    await original.listSessions();
    assert.deepEqual({ ordinaryRetry: ordinaryRetry.code, exactRetry: exactRetry.code, receivedByNamesake, receivedByOriginal }, {
      ordinaryRetry: "E_MESSAGE_ID_REUSE", exactRetry: "E_MESSAGE_ID_REUSE", receivedByNamesake: [ordinary.messageId], receivedByOriginal: [exact.messageId],
    });
  } finally {
    await Promise.all([original.disconnect(), namesake.disconnect()]);
    await cleanup();
  }
});

test("explicit offline supervisor ID refuses to send on a featureless broker (PR5-CR-14)", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  await withIntercomScope(undefined, () => withFeaturelessBroker(async (peer, frames) => {
    const harness = createExtensionHarness("featureless-supervisor-child");
    try {
      await withChildOrchestratorEnv({
        orchestratorTarget: peer.name!, orchestratorSessionId: "absent-supervisor-id", runId: "legacy-run", agent: "worker", index: "0",
      }, async () => {
        piIntercomExtension(harness.pi as never);
        await harness.emitLifecycle("session_start");
        const tool = harness.tools.find(({ name }) => name === "contact_supervisor")!;
        const result = await tool.execute("legacy-supervisor-update", { reason: "progress_update", message: "Progress" }, new AbortController().signal, undefined, harness.ctx);
        assert.deepEqual([result.details?.code, frames.includes("send")], ["E_EXACT_ID_UNSUPPORTED", false]);
        const ordinary = harness.tools.find(({ name }) => name === "intercom")!;
        const sent = await ordinary.execute("legacy-ordinary-send", { action: "send", to: peer.name!, message: "Ordinary send" }, new AbortController().signal, undefined, harness.ctx);
        assert.deepEqual([sent.details?.delivered, frames.filter((type) => type === "send").length], [true, 1]);
      });
    } finally {
      await harness.emitLifecycle("session_shutdown");
    }
  }));
});

test("child supervisor tool rejects invalid reasons and interview payloads", async () => {
  const { default: piIntercomExtension } = await import("./index.ts");

  await withChildOrchestratorEnv({
    orchestratorTarget: "orchestrator",
    runId: "78f659a3",
    agent: "worker",
    index: "0",
  }, async () => {
    const harness = createExtensionHarness();
    piIntercomExtension(harness.pi as never);
    const supervisorTool = harness.tools.find((tool) => tool.name === "contact_supervisor")!;
    const result = await supervisorTool.execute("invalid-1", { reason: "done", message: "Finished." }, new AbortController().signal, undefined, harness.ctx);
    assert.equal(result.details?.error, true);
    assert.match(result.content[0]?.text ?? "", /Invalid reason/);

    const missingMessageResult = await supervisorTool.execute("invalid-message", { reason: "need_decision" }, new AbortController().signal, undefined, harness.ctx);
    assert.equal(missingMessageResult.details?.error, true);
    assert.match(missingMessageResult.content[0]?.text ?? "", /Missing 'message'/);

    const invalidInterviewResult = await supervisorTool.execute("invalid-interview", { reason: "interview_request", interview: { title: "Bad" } }, new AbortController().signal, undefined, harness.ctx);
    assert.equal(invalidInterviewResult.details?.error, true);
    assert.match(invalidInterviewResult.content[0]?.text ?? "", /interview\.questions must be a non-empty array/);

    const invalidInfoOptionsResult = await supervisorTool.execute("invalid-info-options", {
      reason: "interview_request",
      interview: {
        questions: [{ id: "context", type: "info", question: "Context", options: ["Not an answer"] }],
      },
    }, new AbortController().signal, undefined, harness.ctx);
    assert.equal(invalidInfoOptionsResult.details?.error, true);
    assert.match(invalidInfoOptionsResult.content[0]?.text ?? "", /options is only valid for single and multi questions/);
  });
});

test("child supervisor blocking requests fail fast when the supervisor is disconnected", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();

  try {
    await withChildOrchestratorEnv({
      orchestratorTarget: "missing-orchestrator",
      runId: "78f659a3",
      agent: "worker",
      index: "0",
    }, async () => {
      const harness = createExtensionHarness();
      try {
        piIntercomExtension(harness.pi as never);
        await harness.emitLifecycle("session_start");
        const supervisorTool = harness.tools.find((tool) => tool.name === "contact_supervisor")!;
        const updateResult = await supervisorTool.execute("update-1", { reason: "progress_update", message: "Blocked." }, new AbortController().signal, undefined, harness.ctx);
        assert.equal(updateResult.details?.delivered, false);
        assert.match(updateResult.content[0]?.text ?? "", /No connected session matches "missing-orchestrator"\. Run intercom list/);
        assert.equal(updateResult.details?.reason, "Session not found");

        const askResult = await supervisorTool.execute("ask-1", { reason: "need_decision", message: "Which path?" }, new AbortController().signal, undefined, harness.ctx);
        assert.equal(askResult.details?.error, true);
        assert.match(askResult.content[0]?.text ?? "", /No connected session matches "missing-orchestrator".*Blocking requests are not queued/);

        const secondAskResult = await supervisorTool.execute("ask-2", { reason: "need_decision", message: "Still blocked." }, new AbortController().signal, undefined, harness.ctx);
        assert.equal(secondAskResult.details?.error, true);
        assert.match(secondAskResult.content[0]?.text ?? "", /Blocking requests are not queued/);
        assert.doesNotMatch(secondAskResult.content[0]?.text ?? "", /Already waiting/);
      } finally {
        await harness.emitLifecycle("session_shutdown");
      }
    });
  } finally {
    await cleanup();
  }
});

test("child supervisor tool resolves a truncated unique supervisor name on the first call", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { orchestrator, cleanup } = await setupClients();

  try {
    await withChildOrchestratorEnv({ orchestratorTarget: "orchestr", runId: "78f659a3", agent: "worker", index: "0" }, async () => {
      const harness = createExtensionHarness("truncated-supervisor-worker");
      try {
        piIntercomExtension(harness.pi as never);
        await harness.emitLifecycle("session_start");
        const supervisorTool = harness.tools.find((tool) => tool.name === "contact_supervisor")!;

        const askReceived = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
        const askResultPromise = supervisorTool.execute("ask-truncated", { reason: "need_decision", message: "Which path?" }, new AbortController().signal, undefined, harness.ctx);
        const [askFrom, askMessage] = await askReceived;
        await orchestrator.send(askFrom.id, { text: "Take the short path.", replyTo: askMessage.id });
        const askResult = await askResultPromise;
        assert.notEqual(askResult.details?.error, true);
        assert.match(askResult.content[0]?.text ?? "", /"orchestr" resolved to "orchestrator"[\s\S]*Take the short path/);

        const updateResult = await supervisorTool.execute("update-truncated", { reason: "progress_update", message: "Done." }, new AbortController().signal, undefined, harness.ctx);
        assert.equal(updateResult.details?.delivered, true);
        assert.match(updateResult.content[0]?.text ?? "", /"orchestr" resolved to "orchestrator"/);
      } finally {
        await harness.emitLifecycle("session_shutdown");
      }
    });
  } finally {
    await cleanup();
  }
});

test("child supervisor blocking request to an offline stable supervisor id is not captured by a longer live name", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { orchestrator, cleanup } = await setupClients();
  const offlineSupervisor = new IntercomClient();
  const live = new IntercomClient();
  const liveMessages: Message[] = [];
  live.on("message", (_from: SessionInfo, message: Message) => liveMessages.push(message));

  try {
    await offlineSupervisor.connect({ name: "subagent-chat-01a14a54-663b-722b", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "01a14a54-663b-722b-3333-supervisor");
    await waitForSessionByName(orchestrator, "subagent-chat-01a14a54-663b-722b");
    await offlineSupervisor.disconnect();
    await live.connect({ name: "subagent-chat-01a14a54-663b-722b-2", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "live-extends-4444-4444");
    await waitForSessionByName(orchestrator, "subagent-chat-01a14a54-663b-722b-2");
    await withChildOrchestratorEnv({ orchestratorTarget: "subagent-chat-01a14a54-663b", orchestratorSessionId: "01a14a54-663b-722b-3333-supervisor", runId: "78f659a3", agent: "worker", index: "0" }, async () => {
      const harness = createExtensionHarness("stable-id-child");
      try {
        piIntercomExtension(harness.pi as never);
        await harness.emitLifecycle("session_start");
        const supervisorTool = harness.tools.find((tool) => tool.name === "contact_supervisor")!;
        const controller = new AbortController();
        const timeout = setTimeout(() => controller.abort(), 1000);
        const result = await supervisorTool.execute("ask-offline-stable-id", { reason: "need_decision", message: "Which path?" }, controller.signal, undefined, harness.ctx);
        clearTimeout(timeout);
        await new Promise((resolve) => setTimeout(resolve, 200));
        assert.deepEqual(liveMessages.map((m) => m.content.text), []);
        assert.equal(result.details?.error, true);
        assert.match(result.content[0]?.text ?? "", /not currently connected/);
      } finally {
        await harness.emitLifecycle("session_shutdown");
      }
    });
  } finally {
    await offlineSupervisor.disconnect().catch(() => undefined);
    await live.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("a blocking ask owns the reply slot during name-prefix fallback (PR5-CR-17)", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { orchestrator, cleanup } = await setupClients();
  const senderId = "fallback-ask-worker";
  const harness = createExtensionHarness(senderId, { sessionId: senderId });
  const originalList = IntercomClient.prototype.listSessions;
  const originalSend = IntercomClient.prototype.send;
  const fallback = Promise.withResolvers<void>();
  const controller = new AbortController();
  const questions: Message[] = [];
  let blockNextList = false;
  let fallbackEntered = false;
  let secondResult: CapturedToolResult | undefined;
  const collectQuestion = (_from: SessionInfo, message: Message) => { questions.push(message); };
  orchestrator.on("message", collectQuestion);
  IntercomClient.prototype.send = async function (to, options) {
    const result = await originalSend.call(this, to, options);
    if (this.sessionId === senderId && to === "orche" && result.code === "E_TARGET_NOT_FOUND") blockNextList = true;
    return result;
  };
  IntercomClient.prototype.listSessions = async function (options) {
    if (this.sessionId === senderId && blockNextList) {
      blockNextList = false;
      fallbackEntered = true;
      await fallback.promise;
    }
    return originalList.call(this, options);
  };
  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const tool = harness.tools.find((candidate) => candidate.name === "intercom")!;
    const ask = (to: string, message: string) => tool.execute(message, { action: "ask", to, message }, controller.signal, undefined, harness.ctx);
    const first = ask("orche", "First question");
    await waitForCondition(() => fallbackEntered, "first ask's fallback roster request");
    const second = ask("orchestrator", "Second question").then((result) => { secondResult = result; return result; });
    await waitForCondition(() => secondResult !== undefined || questions.length > 0, "second ask rejected or delivered");
    fallback.resolve();
    await waitForCondition(() => questions.some((message) => message.content.text === "First question"), "first question delivered after fallback");
    const question = questions.find((message) => message.content.text === "First question")!;
    assert.equal((await orchestrator.send(senderId, { text: "First answer", replyTo: question.id })).delivered, true);
    assert.equal((await second).details?.error, true);
    assert.equal((await first).details?.recipientLabel, "orchestrator");
    assert.deepEqual(questions.map((message) => message.content.text), ["First question"]);
  } finally {
    controller.abort();
    fallback.resolve();
    IntercomClient.prototype.send = originalSend;
    IntercomClient.prototype.listSessions = originalList;
    orchestrator.off("message", collectQuestion);
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("abort during client target lookup prevents the ask from being published (PR6-T14)", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { orchestrator, cleanup } = await setupClients();
  const senderId = "abort-target-lookup-worker";
  const harness = createExtensionHarness(senderId, { sessionId: senderId });
  const originalList = IntercomClient.prototype.listSessions;
  const originalSend = IntercomClient.prototype.send;
  const roster = Promise.withResolvers<void>();
  const controller = new AbortController();
  const questions: Message[] = [];
  const received: Message[] = [];
  let sender: IntercomClient | undefined;
  let blockNextList = false;
  let rosterEntered = false;
  const collectQuestion = (_from: SessionInfo, message: Message) => {
    received.push(message);
    if (message.expectsReply) questions.push(message);
  };
  orchestrator.on("message", collectQuestion);
  IntercomClient.prototype.send = async function (to, options) {
    if (this.sessionId === senderId && !sender) {
      sender = this;
      blockNextList = true;
    }
    return originalSend.call(this, to, options);
  };
  IntercomClient.prototype.listSessions = async function (options) {
    if (this.sessionId === senderId && blockNextList) {
      blockNextList = false;
      rosterEntered = true;
      await roster.promise;
    }
    return originalList.call(this, options);
  };
  let asking: Promise<CapturedToolResult> | undefined;
  let settled = false;
  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const tool = harness.tools.find((candidate) => candidate.name === "intercom")!;
    asking = tool.execute("abort-target-lookup-ask", { action: "ask", to: orchestrator.sessionId!, message: "Cancel before routing" }, controller.signal, undefined, harness.ctx)
      .then((result) => { settled = true; return result; });
    await waitForCondition(() => rosterEntered, "client send to enter its roster lookup");
    controller.abort();
    roster.resolve();
    await waitForCondition(() => settled || questions.length > 0, "aborted ask to settle or reach the recipient");
    const question = questions[0];
    if (question) await orchestrator.send(senderId, { text: "Late answer", replyTo: question.id });
    const firstOutcome = await asking;
    assert.match(firstOutcome.content[0]?.text ?? "", /Cancelled/);
    assert.ok(sender);
    assert.equal((await sender.send(orchestrator.sessionId!, { text: "Aborted ask barrier" })).delivered, true);
    await waitForCondition(() => received.some((message) => message.content.text === "Aborted ask barrier"), "aborted ask barrier delivery");
    assert.deepEqual(questions, []);
  } finally {
    controller.abort();
    roster.resolve();
    await asking?.catch(() => undefined);
    IntercomClient.prototype.send = originalSend;
    IntercomClient.prototype.listSessions = originalList;
    orchestrator.off("message", collectQuestion);
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("regular intercom asks fail safely when started concurrently", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { orchestrator, cleanup } = await setupClients();

  try {
    const harness = createExtensionHarness("regular-ask-worker");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await waitForSessionByName(orchestrator, "regular-ask-worker");
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;

    const firstMessage = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
    const firstAsk = intercomTool.execute("ask-1", { action: "ask", to: "orchestrator", message: "First?" }, new AbortController().signal, undefined, harness.ctx);
    const secondAsk = intercomTool.execute("ask-2", { action: "ask", to: "orchestrator", message: "Second?" }, new AbortController().signal, undefined, harness.ctx);
    const [from, askMessage] = await firstMessage;
    assert.equal(askMessage.expectsReply, true);

    const earlyResults = await Promise.race([
      Promise.all([firstAsk, secondAsk]),
      new Promise<null>((resolve) => setTimeout(() => resolve(null), 100)),
    ]);
    assert.equal(earlyResults, null);

    const pendingResult = await Promise.race([firstAsk, secondAsk]);
    assert.equal(pendingResult.details?.error, true);
    assert.match(pendingResult.content[0]?.text ?? "", /Already waiting/);

    const reply = await orchestrator.send(from.id, { text: "First answer.", replyTo: askMessage.id });
    assert.equal(reply.delivered, true);

    const results = await Promise.all([firstAsk, secondAsk]);
    assert.equal(results.filter((result) => result.details?.error === true).length, 1);
    assert.equal(results.filter((result) => /First answer/.test(result.content[0]?.text ?? "")).length, 1);
    await harness.emitLifecycle("session_shutdown");
  } finally {
    await cleanup();
  }
});

test("broker writes a local pending ask record for delivered blocking asks", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const askId = "pending-record-live-ask";

  try {
    const result = await planner.send(orchestrator.sessionId!, {
      messageId: askId,
      text: "Can you decide?",
      expectsReply: true,
    });

    assert.equal(result.delivered, true);
    const record = readPendingAskRecord(askId);
    assert.equal(record.askId, askId);
    assert.equal(record.messageId, askId);
    assert.deepEqual(record.asker, { sessionId: planner.sessionId, name: "planner" });
    assert.deepEqual(record.target, { sessionId: orchestrator.sessionId, name: "orchestrator" });
    assert.equal(record.question, "Can you decide?");
    assert.equal(Number(record.expiresAt) - Number(record.createdAt), getAskTimeoutMs());
    if (process.platform !== "win32") {
      assert.equal(statSync(pendingAskRecordPath(askId)).mode & 0o777, 0o600);
    }
  } finally {
    await cleanup();
  }
});

test("broker keeps default and scoped pending asks in disjoint files", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const asker = new IntercomClient();
  const target = new IntercomClient();
  const scope = "pending-record-scope";
  const scopedId = "scoped-ask-id";
  // In the old layout this default id names the same file as the scoped id.
  const defaultId = scopedPendingAskBasename(scopedId, scope).slice(0, -".json".length);
  try {
    await connectClientWithScope(asker, scope, "scoped-record-asker", "scoped-asker");
    await connectClientWithScope(target, scope, "scoped-record-target", "scoped-target");
    assert.equal((await planner.send(orchestrator.sessionId!, { messageId: defaultId, text: "Default question", expectsReply: true })).delivered, true);
    const defaultRecord = readPendingAskRecord(defaultId);
    assert.equal((await asker.send(target.sessionId!, { messageId: scopedId, text: "Scoped question", expectsReply: true })).delivered, true);

    assert.deepEqual(readPendingAskRecord(defaultId), defaultRecord);
    const scopedRecord = readPendingAskRecord(scopedId, scope);
    assert.equal(scopedRecord.askId, scopedId);
    assert.equal(scopedRecord.question, "Scoped question");
    assert.equal((await planner.cancelMessage(defaultId)).delivered, true);
    assert.equal(existsSync(pendingAskRecordPath(defaultId)), false);
    assert.deepEqual(readPendingAskRecord(scopedId, scope), scopedRecord);
    assert.equal((await target.send(asker.sessionId!, { text: "Scoped answer", replyTo: scopedId })).delivered, true);
    assert.equal(existsSync(scopedPendingAskRecordPath(scopedId, scope)), false);
  } finally {
    await Promise.all([asker.disconnect(), target.disconnect()]);
    await cleanup();
    rmSync(pendingAskRecordPath(defaultId), { force: true });
    rmSync(scopedPendingAskRecordPath(scopedId, scope), { force: true });
  }
});

function seedPendingAskRecord(askId: string) {
  return {
    askId, messageId: askId, asker: { sessionId: "before-asker", name: null },
    target: { sessionId: "before-target", name: null }, question: "Persisted question",
    createdAt: Date.now(), expiresAt: Date.now() + 60_000,
  };
}

test("broker prunes expired scoped and legacy pending ask files on startup", { concurrency: false }, async () => {
  const scope = "prune-record-scope";
  const scopedPath = scopedPendingAskRecordPath("expired-scoped", scope);
  const legacyPath = path.join(path.dirname(pendingAskRecordPath("unused")), scopedPendingAskBasename("expired-legacy", scope));
  const validPath = scopedPendingAskRecordPath("live-scoped", scope);
  const valid = seedPendingAskRecord("live-scoped");
  const expired = (id: string) => ({ ...seedPendingAskRecord(id), createdAt: 1, expiresAt: 2 });
  mkdirSync(path.dirname(scopedPath), { recursive: true });
  writeFileSync(scopedPath, JSON.stringify(expired("expired-scoped")));
  writeFileSync(legacyPath, JSON.stringify(expired("expired-legacy")));
  writeFileSync(validPath, JSON.stringify(valid));
  let setup: Awaited<ReturnType<typeof setupClients>> | undefined;
  try {
    setup = await setupClients();
    assert.deepEqual([existsSync(scopedPath), existsSync(legacyPath)], [false, false]);
    assert.deepEqual(readPendingAskRecord("live-scoped", scope), valid);
  } finally {
    await setup?.cleanup();
    for (const filePath of [scopedPath, legacyPath, validPath]) rmSync(filePath, { force: true });
  }
});

test("broker removes only orphaned pending ask temp files on restart", { concurrency: false }, async () => {
  const writer = spawn(process.execPath, ["-e", ""], { stdio: "ignore" });
  const [exitCode] = await once(writer, "exit");
  assert.equal(exitCode, 0);
  const writerPid = writer.pid!;
  assert.throws(() => process.kill(writerPid, 0), { code: "ESRCH" });

  const validId = "restart-saved-ask";
  const tempId = "restart-staged-ask";
  const validPath = pendingAskRecordPath(validId);
  const askDir = path.dirname(validPath);
  const tempPath = path.join(askDir, `.tmp.${writerPid}.12345678-1234-4abc-8def-0123456789ab`);
  const unrelatedPath = path.join(askDir, `.tmp.${writerPid}.unrelated`);
  const valid = seedPendingAskRecord(validId);
  const unrelated = "Not an ask record";
  mkdirSync(askDir, { recursive: true });
  writeFileSync(validPath, JSON.stringify(valid), { mode: 0o600 });
  writeFileSync(tempPath, JSON.stringify(seedPendingAskRecord(tempId)), { mode: 0o600 });
  writeFileSync(unrelatedPath, unrelated);

  let broker: Awaited<ReturnType<typeof setupClients>> | undefined;
  try {
    broker = await setupClients();
    assert.deepEqual(readPendingAskRecord(validId), valid);
    assert.equal(readFileSync(unrelatedPath, "utf-8"), unrelated);
    assert.equal(existsSync(tempPath), false, "the orphan must be removed at startup");
    assert.equal(existsSync(pendingAskRecordPath(tempId)), false, "the staged record must not be published");
    const outcome = await broker.planner.send(broker.orchestrator.sessionId!, {
      messageId: tempId, text: "This is a fresh ask", expectsReply: true,
    });
    assert.equal(outcome.delivered, true);
  } finally {
    await broker?.cleanup();
    for (const file of [validPath, tempPath, unrelatedPath, pendingAskRecordPath(tempId)]) rmSync(file, { force: true });
  }
});

test("broker startup preserves pending ask temp files from live writers", { concurrency: false }, async () => {
  const validId = "live-writer-saved-ask";
  const stagedId = "live-writer-staged-ask";
  const inFlightId = "live-writer-in-flight-ask";
  const validPath = pendingAskRecordPath(validId);
  const inFlightPath = pendingAskRecordPath(inFlightId);
  const askDir = path.dirname(validPath);
  const stagedPath = path.join(askDir, `.tmp.${process.pid}.12345678-1234-4abc-8def-0123456789ab`);
  const preload = path.join(sharedHomeDir, "pause-pending-ask-rename.mjs");
  const paused = path.join(sharedHomeDir, "pending-ask-rename-paused");
  const release = path.join(sharedHomeDir, "release-pending-ask-rename");
  writeFileSync(preload, `
    import fs from "node:fs";
    import { syncBuiltinESMExports } from "node:module";
    const renameSync = fs.renameSync;
    fs.renameSync = (from, to) => {
      if (to === ${JSON.stringify(inFlightPath)}) {
        fs.writeFileSync(${JSON.stringify(paused)}, from);
        const wait = new Int32Array(new SharedArrayBuffer(4));
        const deadline = Date.now() + 60_000;
        while (!fs.existsSync(${JSON.stringify(release)})) {
          if (Date.now() >= deadline) throw new Error("Timed out waiting for the pending ask rename release");
          Atomics.wait(wait, 0, 0, 10);
        }
      }
      renameSync(from, to);
    };
    syncBuiltinESMExports();
  `);

  const { planner, orchestrator, cleanup } = await setupClients(preload);
  let secondBroker: ChildProcess | undefined;
  try {
    const valid = seedPendingAskRecord(validId);
    const staged = JSON.stringify(seedPendingAskRecord(stagedId));
    writeFileSync(validPath, JSON.stringify(valid), { mode: 0o600 });
    writeFileSync(stagedPath, staged, { mode: 0o600 });
    const sent = planner.send(orchestrator.sessionId!, {
      messageId: inFlightId, text: "Finish saving after the second broker starts", expectsReply: true,
    });
    void sent.catch(() => undefined);
    await waitForCondition(() => existsSync(paused), "the first broker to reach rename");
    const inFlightTempName = readFileSync(paused, "utf-8");
    assert.equal(existsSync(inFlightTempName), true);

    // Use the other transport so the second startup shares the directory without claiming the first endpoint.
    secondBroker = spawn(process.execPath, [...tsxImportArgs, "-e",
      "Object.defineProperty(process, 'platform', { value: 'win32' }); import('./broker/broker.ts').catch((error) => { console.error(error); process.exit(1); });",
    ], {
      cwd: repoDir,
      env: { ...fixtureChildEnv(), PI_INTERCOM_TRANSPORT: "tcp" },
      stdio: ["ignore", "pipe", "pipe"],
    });
    await waitForBrokerReady(secondBroker);
    const survived = existsSync(stagedPath) ? readFileSync(stagedPath, "utf-8") : undefined;
    assert.deepEqual(readPendingAskRecord(validId), valid);
    assert.equal(existsSync(pendingAskRecordPath(stagedId)), false);
    assert.equal(existsSync(inFlightPath), false);
    writeFileSync(release, "");
    const { delivered, code } = await sent;
    assert.deepEqual({ stagedPreserved: survived === staged, delivered, code }, { stagedPreserved: true, delivered: true, code: undefined });
    assert.equal(readPendingAskRecord(inFlightId).askId, inFlightId);
  } finally {
    writeFileSync(release, "");
    if (secondBroker && secondBroker.exitCode === null && secondBroker.signalCode === null) {
      secondBroker.kill("SIGTERM");
      await once(secondBroker, "exit");
    }
    await cleanup();
    for (const file of [validPath, stagedPath, inFlightPath, preload, paused, release]) rmSync(file, { force: true });
  }
});

test("broker removes a pending ask record after a delivered reply", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const askId = "pending-record-replied-ask";

  try {
    assert.equal((await planner.send(orchestrator.sessionId!, {
      messageId: askId,
      text: "Can you answer?",
      expectsReply: true,
    })).delivered, true);
    assert.equal(existsSync(pendingAskRecordPath(askId)), true);

    assert.equal((await orchestrator.send(planner.sessionId!, {
      text: "Answered.",
      replyTo: askId,
    })).delivered, true);

    assert.equal(existsSync(pendingAskRecordPath(askId)), false);
  } finally {
    await cleanup();
  }
});

test("broker removes a pending ask record after asker cancellation", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const askId = "pending-record-cancelled-ask";

  try {
    assert.equal((await planner.send(orchestrator.sessionId!, {
      messageId: askId,
      text: "Should I stop?",
      expectsReply: true,
    })).delivered, true);
    assert.equal(existsSync(pendingAskRecordPath(askId)), true);

    planner.cancelAsk(askId);
    await waitForPendingAskRecordRemoved(askId);
  } finally {
    await cleanup();
  }
});

test("broker removes a pending ask record during timeout pruning", { concurrency: false }, async () => {
  const previousTimeout = process.env.PI_INTERCOM_ASK_TIMEOUT_MS;
  process.env.PI_INTERCOM_ASK_TIMEOUT_MS = "50";
  const { planner, orchestrator, cleanup } = await setupClients();
  const askId = "pending-record-timeout-ask";

  try {
    assert.equal((await planner.send(orchestrator.sessionId!, {
      messageId: askId,
      text: "Will this expire?",
      expectsReply: true,
    })).delivered, true);
    assert.equal(existsSync(pendingAskRecordPath(askId)), true);

    await new Promise((resolve) => setTimeout(resolve, 80));
    assert.equal((await planner.send(orchestrator.sessionId!, { text: "Prune asks." })).delivered, true);

    assert.equal(existsSync(pendingAskRecordPath(askId)), false);
  } finally {
    if (previousTimeout === undefined) {
      delete process.env.PI_INTERCOM_ASK_TIMEOUT_MS;
    } else {
      process.env.PI_INTERCOM_ASK_TIMEOUT_MS = previousTimeout;
    }
    await cleanup();
  }
});

test("broker bounds pending asks per session and frees capacity after cancellation", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  try {
    for (let i = 0; i < 16; i++) {
      const received = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
      const messageId = `capped-ask-${i}`;
      assert.equal((await planner.send(orchestrator.sessionId!, { messageId, text: "Question?", expectsReply: true })).delivered, true);
      assert.equal((await received)[1].id, messageId);
    }
    const limited = await planner.send(orchestrator.sessionId!, { text: "One too many?", expectsReply: true });
    assert.equal(limited.delivered, false);
    assert.equal(limited.code, "E_ASK_CAPACITY");
    await planner.cancelMessage("capped-ask-0");
    assert.equal((await planner.send(orchestrator.sessionId!, { text: "Capacity restored?", expectsReply: true })).delivered, true);
  } finally {
    await cleanup();
  }
});

test("broker bounds pending asks globally", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const askers: IntercomClient[] = [];
  try {
    for (let i = 0; i < 32; i++) {
      const asker = new IntercomClient();
      askers.push(asker);
      await asker.connect({ name: `global-asker-${i}`, cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() });
    }
    for (let round = 0; round < 16; round++) {
      for (const asker of askers) {
        assert.equal((await asker.send(orchestrator.sessionId!, { text: "Global question?", expectsReply: true })).delivered, true);
      }
    }
    const limited = await planner.send(orchestrator.sessionId!, { text: "One too many globally?", expectsReply: true });
    assert.equal(limited.delivered, false);
    assert.equal(limited.code, "E_ASK_CAPACITY");
  } finally {
    await Promise.all(askers.map((asker) => asker.disconnect()));
    await cleanup();
  }
});

test("broker rejects duplicate pending ask IDs without replacing the original edge", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const duplicate = new IntercomClient();
  const received: Message[] = [];
  orchestrator.on("message", (_from, message) => received.push(message));
  try {
    await duplicate.connect({ name: "duplicate-ask-sender", cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() });
    const original = { messageId: "duplicate-pending-ask-id", text: "Original ask?", expectsReply: true };
    assert.equal((await planner.send(orchestrator.sessionId!, original)).delivered, true);
    assert.equal((await planner.send(orchestrator.sessionId!, original)).delivered, true);
    for (const expectsReply of [true, false]) {
      const collision = await duplicate.send(orchestrator.sessionId!, { ...original, text: "Replacement", expectsReply });
      assert.equal(collision.code, "E_MESSAGE_ID_REUSE");
    }
    duplicate.cancelAsk(original.messageId);
    await duplicate.listSessions();
    assert.deepEqual(readPendingAskRecord(original.messageId).asker, { sessionId: planner.sessionId, name: "planner" });
    const reply = waitForReply(planner, original.messageId);
    assert.equal((await orchestrator.send(planner.sessionId!, { text: "Answer", replyTo: original.messageId })).delivered, true);
    assert.equal((await reply).message.content.text, "Answer");
    assert.deepEqual(received.map((message) => message.content.text), [original.text]);
  } finally {
    await duplicate.disconnect();
    await cleanup();
  }
});

test("broker preserves a replacement ask when an older reply proves receipt", { concurrency: false }, async () => {
  const { planner: replacement, orchestrator: responder, cleanup } = await setupClients();
  const asker = new IntercomClient();
  const askId = "reused-ask-before-receipt";
  const replyId = "reply-before-ask-reuse";
  const received: Message[] = [];
  asker.on("message", (_from, message) => received.push(message));
  try {
    await asker.connect({ name: "original-asker", cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now(), acknowledgesReceipts: true });
    assert.equal((await asker.send(responder.sessionId!, { messageId: askId, text: "Original question", expectsReply: true })).delivered, true);
    const reply = responder.send(asker.sessionId!, { messageId: replyId, text: "Answer and new question", replyTo: askId, expectsReply: true });
    void reply.catch(() => undefined);
    await Promise.race([waitForReplyMessage(received, replyId), reply.then((result) => assert.fail(`Reply settled without receipt: ${result.code}`))]);

    assert.equal((await asker.cancelMessage(askId)).delivered, true);
    assert.equal(existsSync(pendingAskRecordPath(askId)), false);
    assert.equal((await replacement.send(responder.sessionId!, { messageId: askId, text: "Replacement question", expectsReply: true })).delivered, true);
    const record = readPendingAskRecord(askId);
    assert.deepEqual(record.asker, { sessionId: replacement.sessionId, name: "planner" });

    asker.sendMessageReceipt({ messageId: replyId, status: "receiver_received", timestamp: Date.now() });
    assert.equal((await reply).delivered, true);
    assert.equal(existsSync(pendingAskRecordPath(askId)), true);
    assert.deepEqual(readPendingAskRecord(askId), record);

    const answered = await responder.send(replacement.sessionId!, { text: "Answer to replacement", replyTo: askId });
    assert.equal(answered.delivered, true);
    assert.equal(answered.demoted, undefined);
    assert.equal(existsSync(pendingAskRecordPath(askId)), false);
  } finally {
    await asker.disconnect();
    await cleanup();
  }
});

test("broker reserves one reply-and-ask handoff per slot until receipt proof at global capacity", { concurrency: false }, async () => {
  const { planner: responder, orchestrator: fillerTarget, cleanup } = await withEnv("PI_INTERCOM_RECEIPT_TIMEOUT_MS", "2000", setupClients);
  const askers: IntercomClient[] = [];
  const received: Message[][] = [];
  const askId = (i: number, j: number) => `handoff-test-ask-${i}-${j}`;
  const nextId = (i: number) => `handoff-test-next-${i}`;
  const physicalCount = () => readdirSync(path.dirname(pendingAskRecordPath("unused"))).filter((file) => file.startsWith("handoff-test-")).length;
  const startHandoff = (i: number) => responder.send(askers[i].sessionId!, { messageId: nextId(i), text: "Answer and new question", replyTo: askId(i, 0), expectsReply: true });
  const proof = (i: number, status: "receiver_received" | "expired") => askers[i].sendMessageReceipt({ messageId: nextId(i), status, timestamp: Date.now() });
  const seeHandoff = async (i: number, result: Promise<SendResult>) => {
    // Surface an immediate send refusal on the red path, rather than waiting for a message that will not arrive.
    await Promise.race([waitForReplyMessage(received[i], nextId(i)), result.then((outcome) => assert.fail(`Handoff settled without receipt: ${outcome.code}`))]);
  };
  try {
    for (let i = 0; i < 32; i++) {
      const asker = new IntercomClient();
      askers.push(asker);
      received.push([]);
      asker.on("message", (_from, message) => received[i].push(message));
      await asker.connect({ name: `handoff-asker-${i}`, cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now(), acknowledgesReceipts: true });
      const count = i < 4 ? 15 : i === 31 ? 7 : 16;
      for (let j = 0; j < count; j++) {
        const target = i < 4 && j === 0 ? responder : fillerTarget;
        assert.equal((await asker.send(target.sessionId!, { messageId: askId(i, j), text: "Original question", expectsReply: true })).delivered, true);
      }
    }
    for (let j = 0; j < 13; j++) {
      assert.equal((await responder.send(fillerTarget.sessionId!, { messageId: askId(32, j), text: "Filler question", expectsReply: true })).delivered, true);
    }
    assert.equal(physicalCount(), 512);
    assert.equal((await askers[3].send(fillerTarget.sessionId!, { text: "No free slot", expectsReply: true })).code, "E_ASK_CAPACITY");

    const proven = startHandoff(0);
    await seeHandoff(0, proven);
    assert.equal(physicalCount(), 513);
    const second = await responder.send(askers[0].sessionId!, { messageId: "handoff-test-second", text: "Second successor", replyTo: askId(0, 0), expectsReply: true });
    assert.equal(second.code, "E_ASK_CAPACITY");
    const chain = await askers[0].send(responder.sessionId!, { messageId: "handoff-test-chain", text: "Chain the unproven successor", replyTo: nextId(0), expectsReply: true });
    assert.equal(chain.code, "E_ASK_CAPACITY");

    const refused = startHandoff(1);
    await seeHandoff(1, refused);
    const timedOut = startHandoff(2);
    await seeHandoff(2, timedOut);
    assert.equal(physicalCount(), 515);
    assert.ok(physicalCount() <= 2 * 512);
    assert.equal((await startHandoff(3)).code, "E_ASK_CAPACITY", "reservations count against the responder's 16 slots");

    proof(0, "receiver_received");
    assert.equal((await proven).delivered, true);
    assert.equal(existsSync(pendingAskRecordPath(askId(0, 0))), false);
    assert.equal(existsSync(pendingAskRecordPath(nextId(0))), true);
    assert.equal(physicalCount(), 514);
    proof(1, "expired");
    assert.equal((await refused).code, "E_RECEIVER_REFUSED");
    assert.equal(physicalCount(), 513);
    assert.equal((await timedOut).code, "E_RECEIPT_TIMEOUT");
    assert.equal(physicalCount(), 512);
    for (const i of [1, 2]) {
      assert.equal(existsSync(pendingAskRecordPath(askId(i, 0))), true);
      assert.equal(existsSync(pendingAskRecordPath(nextId(i))), false);
      assert.equal((await askers[i].send(responder.sessionId!, { text: "No orphan successor", replyTo: nextId(i) })).code, "E_REPLY_TARGET");
    }
    assert.equal((await askers[0].send(responder.sessionId!, { text: "Answer promoted ask", replyTo: nextId(0) })).delivered, true);
    assert.equal(existsSync(pendingAskRecordPath(nextId(0))), false);
    for (const i of [1, 2]) {
      const messageId = `handoff-test-retry-${i}`;
      const retry = responder.send(askers[i].sessionId!, { messageId, text: "Answer the still-open ask", replyTo: askId(i, 0) });
      await waitForReplyMessage(received[i], messageId);
      askers[i].sendMessageReceipt({ messageId, status: "receiver_received", timestamp: Date.now() });
      assert.equal((await retry).delivered, true);
      assert.equal(existsSync(pendingAskRecordPath(askId(i, 0))), false);
    }
  } finally {
    await Promise.all(askers.map((asker) => asker.disconnect()));
    await cleanup();
  }
});

async function setupFullAskHandoff(prefix: string, acknowledgesReceipts = true) {
  const { orchestrator: fillerTarget, cleanup } = await setupClients();
  const asker = new IntercomClient();
  const responder = new IntercomClient();
  const askerMessages: Message[] = [];
  const responderMessages: Message[] = [];
  asker.on("message", (_from, message) => askerMessages.push(message));
  responder.on("message", (_from, message) => responderMessages.push(message));
  const close = async () => {
    await Promise.all([asker.disconnect(), responder.disconnect()]);
    await cleanup();
  };
  const connect = (client: IntercomClient, name: string, receipts = false) => client.connect({
    name, cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now(), acknowledgesReceipts: receipts,
  });
  const predecessor = `${prefix}-original`;
  const count = () => readdirSync(path.dirname(pendingAskRecordPath(predecessor))).filter((file) => file.startsWith(`${prefix}-`)).length;
  const prove = (client: IntercomClient, messageId: string) => client.sendMessageReceipt({ messageId, status: "receiver_received", timestamp: Date.now() });
  const ask = async (messageId: string) => {
    const sent = asker.send(responder.sessionId!, { messageId, text: "Original question", expectsReply: true });
    await waitForReplyMessage(responderMessages, messageId);
    prove(responder, messageId);
    assert.equal((await sent).delivered, true);
  };
  const handoff = (messageId: string, replyTo = predecessor) => responder.send(asker.sessionId!, { messageId, text: "Answer and new question", replyTo, expectsReply: true });
  const chain = (messageId: string, replyTo: string) => asker.send(responder.sessionId!, { messageId, text: "Chain the successor", replyTo, expectsReply: true });
  try {
    await connect(asker, `${prefix}-asker`, acknowledgesReceipts);
    await connect(responder, `${prefix}-responder`, true);
    for (let i = 0; i < 32; i++) {
      const filler = new IntercomClient();
      try {
        await connect(filler, `${prefix}-filler-${i}`);
        for (let j = 0; j < (i === 31 ? 15 : 16); j++) {
          const sent = await filler.send(fillerTarget.sessionId!, { messageId: `${prefix}-filler-${i}-${j}`, text: "Filler question", expectsReply: true });
          assert.equal(sent.delivered, true);
        }
      } finally {
        await filler.disconnect();
      }
    }
    await ask(predecessor);
    assert.equal(count(), 512);
    assert.equal((await asker.send(fillerTarget.sessionId!, { text: "No free slot", expectsReply: true })).code, "E_ASK_CAPACITY");
    return { asker, responder, askerMessages, responderMessages, predecessor, count, prove, handoff, chain, close };
  } catch (error) {
    await close();
    throw error;
  }
}

async function attemptUnprovenChain(responder: IntercomClient, send: () => Promise<SendResult>): Promise<string | undefined> {
  const controller = new AbortController();
  try {
    return await Promise.race([
      send().then((outcome) => outcome.code),
      once(responder, "message", { signal: controller.signal }).then(() => "delivered before proof"),
    ]);
  } finally {
    controller.abort();
  }
}

test("broker keeps a successor unchainable after cancelling its predecessor until the successor proves receipt", { concurrency: false }, async () => {
  const { asker, responder, askerMessages, responderMessages, predecessor, count, prove, handoff, chain, close } = await setupFullAskHandoff("cancelled-predecessor");
  try {
    const successor = "cancelled-predecessor-successor";
    const first = handoff(successor);
    void first.catch(() => undefined);
    await waitForReplyMessage(askerMessages, successor);
    assert.equal(count(), 513);
    assert.equal((await asker.cancelMessage(predecessor)).delivered, true);
    assert.equal(count(), 512);

    const earlyChain = "cancelled-predecessor-early-chain";
    const refusal = await attemptUnprovenChain(responder, () => chain(earlyChain, successor));
    assert.ok(count() <= 2 * 512);
    assert.equal(refusal, "E_ASK_CAPACITY");

    prove(asker, successor);
    assert.equal((await first).delivered, true);
    const provenChain = "cancelled-predecessor-proven-chain";
    const chained = chain(provenChain, successor);
    await waitForReplyMessage(responderMessages, provenChain);
    assert.ok(count() <= 2 * 512);
    prove(responder, provenChain);
    assert.equal((await chained).delivered, true);
    assert.equal(count(), 512);
  } finally {
    await close();
  }
});

test("broker ignores a cancelled successor's late proof when a replacement reserves the same predecessor", { concurrency: false }, async () => {
  const { asker, responder, askerMessages, predecessor, count, prove, handoff, chain, close } = await setupFullAskHandoff("late-successor");
  try {
    const firstId = "late-successor-first";
    const first = handoff(firstId);
    void first.catch(() => undefined);
    await waitForReplyMessage(askerMessages, firstId);
    responder.cancelAsk(firstId);
    await responder.listSessions();
    assert.equal(count(), 512);

    const replacementId = "late-successor-replacement";
    const replacement = handoff(replacementId);
    void replacement.catch(() => undefined);
    await waitForReplyMessage(askerMessages, replacementId);
    assert.equal(count(), 513);

    prove(asker, firstId);
    await first;
    assert.equal(existsSync(pendingAskRecordPath(predecessor)), true);
    assert.equal(await attemptUnprovenChain(responder, () => chain("late-successor-early-chain", replacementId)), "E_ASK_CAPACITY");
    assert.equal(count(), 513);

    prove(asker, replacementId);
    assert.equal((await replacement).delivered, true);
    assert.equal(existsSync(pendingAskRecordPath(predecessor)), false);
    assert.equal(existsSync(pendingAskRecordPath(replacementId)), true);
    assert.equal(count(), 512);
  } finally {
    await close();
  }
});

test("broker rolls back only the superseded successor after a terminal receipt at the ask cap", { concurrency: false }, async () => {
  const { asker, responder, askerMessages, predecessor, count, prove, handoff, close } = await setupFullAskHandoff("superseded-handoff");
  try {
    const successor = "superseded-handoff-successor";
    const original = handoff(successor);
    void original.catch(() => undefined);
    await waitForReplyMessage(askerMessages, successor);
    assert.equal(count(), 513);

    const control = "superseded-handoff-control";
    const supersede = responder.send(asker.sessionId!, { messageId: control, text: "Withdraw my question", supersedes: successor });
    void supersede.catch(() => undefined);
    await waitForReplyMessage(askerMessages, control);
    asker.sendMessageReceipt({ messageId: successor, status: "superseded", timestamp: Date.now() });
    prove(asker, control);
    assert.equal((await supersede).delivered, true);
    assert.equal((await original).code, "E_DELIVERY_SUPERSEDED");
    assert.equal(existsSync(pendingAskRecordPath(predecessor)), true);
    assert.equal(existsSync(pendingAskRecordPath(successor)), false);
    assert.equal(count(), 512);

    const replacement = "superseded-handoff-replacement";
    const next = handoff(replacement);
    void next.catch(() => undefined);
    await waitForReplyMessage(askerMessages, replacement);
    prove(asker, successor);
    await asker.listSessions();
    assert.equal(existsSync(pendingAskRecordPath(predecessor)), true);
    prove(asker, replacement);
    assert.equal((await next).delivered, true);
    assert.equal(existsSync(pendingAskRecordPath(predecessor)), false);
    assert.equal(count(), 512);
  } finally {
    await close();
  }
});

test("broker requires a receipt-capable target only for reply-and-ask handoffs at the global cap", { concurrency: false }, async () => {
  const { asker, responder, askerMessages, responderMessages, predecessor, count, prove, handoff, chain, close } = await setupFullAskHandoff("plain-handoff", false);
  try {
    const refused = await handoff("plain-handoff-refused");
    assert.equal(refused.code, "E_ASK_CAPACITY");
    assert.equal(existsSync(pendingAskRecordPath(predecessor)), true);
    assert.equal(count(), 512);

    assert.equal((await responder.send(asker.sessionId!, { text: "Answer without a new ask", replyTo: predecessor })).delivered, true);
    assert.equal(count(), 511);
    const plainAsk = "plain-handoff-below-cap";
    assert.equal((await responder.send(asker.sessionId!, { messageId: plainAsk, text: "Question for a plain client", expectsReply: true })).delivered, true);
    await waitForReplyMessage(askerMessages, plainAsk);
    assert.equal(askerMessages.some((message) => message.id === "plain-handoff-refused"), false);
    assert.equal(count(), 512);

    const successor = "plain-handoff-receipt-capable";
    const sent = chain(successor, plainAsk);
    void sent.catch(() => undefined);
    await waitForReplyMessage(responderMessages, successor);
    assert.equal(count(), 513);
    prove(responder, successor);
    assert.equal((await sent).delivered, true);
    assert.equal(count(), 512);
  } finally {
    await close();
  }
});

test("broker restart retains prior ask files without counting them against live capacity", { concurrency: false }, async () => {
  const before = await setupClients();
  const priorAskerId = before.planner.sessionId!;
  try {
    for (let i = 0; i < 16; i++) {
      assert.equal((await before.planner.send(before.orchestrator.sessionId!, { messageId: `retained-ask-${i}`, text: "Old question", expectsReply: true })).delivered, true);
    }
  } finally {
    await before.cleanup();
  }
  const { planner, orchestrator, cleanup } = await setupClients();
  const askers: IntercomClient[] = [];
  try {
    for (let i = 0; i < 16; i++) assert.equal(existsSync(pendingAskRecordPath(`retained-ask-${i}`)), true);
    for (let i = 0; i < 32; i++) {
      const asker = new IntercomClient();
      askers.push(asker);
      await asker.connect({ name: `restart-cap-asker-${i}`, cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, i === 0 ? priorAskerId : undefined);
      for (let j = 0; j < 16; j++) {
        assert.equal((await asker.send(orchestrator.sessionId!, { text: "New question", expectsReply: true })).delivered, true);
      }
    }
    assert.equal((await planner.send(orchestrator.sessionId!, { text: "Only live asks exhaust capacity", expectsReply: true })).code, "E_ASK_CAPACITY");
  } finally {
    await Promise.all(askers.map((asker) => asker.disconnect()));
    await cleanup();
  }
});

test("broker refuses reverse mutual asks until the original ask is answered", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();

  try {
    const askToOrchestrator = await planner.send(orchestrator.sessionId!, {
      messageId: "planner-to-orchestrator",
      text: "Can you decide?",
      expectsReply: true,
    });
    assert.equal(askToOrchestrator.delivered, true);

    const reverseAsk = await orchestrator.send(planner.sessionId!, {
      messageId: "orchestrator-to-planner",
      text: "Can you decide instead?",
      expectsReply: true,
    });
    assert.equal(reverseAsk.delivered, false);
    assert.match(reverseAsk.reason ?? "", /Mutual ask refused/);

    const plainSend = await orchestrator.send(planner.sessionId!, { text: "Plain update still works." });
    assert.equal(plainSend.delivered, true);

    const reply = await orchestrator.send(planner.sessionId!, {
      text: "Answered.",
      replyTo: "planner-to-orchestrator",
    });
    assert.equal(reply.delivered, true);

    const nextAsk = await orchestrator.send(planner.sessionId!, {
      messageId: "orchestrator-to-planner-after-reply",
      text: "Now can I ask?",
      expectsReply: true,
    });
    assert.equal(nextAsk.delivered, true);
  } finally {
    await cleanup();
  }
});

test("a reply can start a new reverse ask", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();

  try {
    const askToOrchestrator = await planner.send(orchestrator.sessionId!, {
      messageId: "planner-to-orchestrator-transition",
      text: "Can you decide?",
      expectsReply: true,
    });
    assert.equal(askToOrchestrator.delivered, true);

    const replyAndAsk = await orchestrator.send(planner.sessionId!, {
      messageId: "orchestrator-reply-and-ask",
      text: "I answered; can you decide the next thing?",
      replyTo: "planner-to-orchestrator-transition",
      expectsReply: true,
    });
    assert.equal(replyAndAsk.delivered, true);

    const duplicateReverseAsk = await orchestrator.send(planner.sessionId!, {
      messageId: "orchestrator-duplicate-reverse-ask",
      text: "Can I ask another before the first is answered?",
      expectsReply: true,
    });
    assert.equal(duplicateReverseAsk.delivered, true);

    const plannerReverseAsk = await planner.send(orchestrator.sessionId!, {
      messageId: "planner-reverse-while-orchestrator-waits",
      text: "Can I ask while you wait?",
      expectsReply: true,
    });
    assert.equal(plannerReverseAsk.delivered, false);
    assert.match(plannerReverseAsk.reason ?? "", /Mutual ask refused/);
  } finally {
    await cleanup();
  }
});

test("failed replies do not clear broker mutual-ask edges", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();

  try {
    const askToOrchestrator = await planner.send(orchestrator.sessionId!, {
      messageId: "planner-to-orchestrator-missing-reply",
      text: "Can you decide?",
      expectsReply: true,
    });
    assert.equal(askToOrchestrator.delivered, true);

    const missingReply = await orchestrator.send("missing-session", {
      messageId: "reply-to-missing-session",
      text: "Answered, maybe?",
      replyTo: "planner-to-orchestrator-missing-reply",
    });
    assert.equal(missingReply.delivered, false);
    assert.match(missingReply.reason ?? "", /Session not found/);

    const reverseAsk = await orchestrator.send(planner.sessionId!, {
      messageId: "reverse-after-missing-reply",
      text: "Can I ask now?",
      expectsReply: true,
    });
    assert.equal(reverseAsk.delivered, false);
    assert.match(reverseAsk.reason ?? "", /Mutual ask refused/);

    const deliveredReply = await orchestrator.send(planner.sessionId!, {
      messageId: "reply-to-planner",
      text: "Actually answered.",
      replyTo: "planner-to-orchestrator-missing-reply",
    });
    assert.equal(deliveredReply.delivered, true);

    const nextAsk = await orchestrator.send(planner.sessionId!, {
      messageId: "reverse-after-delivered-reply",
      text: "Now can I ask?",
      expectsReply: true,
    });
    assert.equal(nextAsk.delivered, true);
  } finally {
    await cleanup();
  }
});

test("regular intercom ask timeout reports message id and delivery state", { concurrency: false }, async () => {
  const previousTimeout = process.env.PI_INTERCOM_ASK_TIMEOUT_MS;
  process.env.PI_INTERCOM_ASK_TIMEOUT_MS = "50";
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  const senderHarness = createExtensionHarness("timeout-worker", { sessionId: "session-timeout-worker" });
  const receiverHarness = createExtensionHarness("timeout-target", { sessionId: "session-timeout-target", hasUI: true });

  try {
    piIntercomExtension(senderHarness.pi as never);
    piIntercomExtension(receiverHarness.pi as never);
    await senderHarness.emitLifecycle("session_start");
    await receiverHarness.emitLifecycle("session_start");
    await waitForSessionByName(planner, "timeout-target");
    const intercomTool = senderHarness.tools.find((tool) => tool.name === "intercom")!;

    const result = await intercomTool.execute("ask-timeout", { action: "ask", to: "timeout-target", message: "Will this time out?" }, new AbortController().signal, undefined, senderHarness.ctx);

    assert.equal(result.details?.error, true);
    assert.equal(result.details?.deliveryState, "injected");
    assert.match(result.content[0]?.text ?? "", new RegExp(String(result.details?.messageId)));
    assert.match(result.content[0]?.text ?? "", /Last known delivery state: injected/);
    assert.match(result.content[0]?.text ?? "", /not cancellation/);
    assert.equal(receiverHarness.sentMessages.length, 1);
  } finally {
    if (previousTimeout === undefined) {
      delete process.env.PI_INTERCOM_ASK_TIMEOUT_MS;
    } else {
      process.env.PI_INTERCOM_ASK_TIMEOUT_MS = previousTimeout;
    }
    await senderHarness.emitLifecycle("session_shutdown");
    await receiverHarness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("regular intercom ask cancellation clears broker mutual-ask edge", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { orchestrator, cleanup } = await setupClients();

  try {
    const harness = createExtensionHarness("cancel-cleanup-worker");
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(orchestrator, "cancel-cleanup-worker");
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;

    const controller = new AbortController();
    const cancelledMessage = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
    const cancelledResultPromise = intercomTool.execute("ask-cancelled", { action: "ask", to: "orchestrator", message: "Should I continue?" }, controller.signal, undefined, harness.ctx);
    await cancelledMessage;
    controller.abort();
    const cancelledResult = await cancelledResultPromise;
    assert.equal(cancelledResult.details?.error, true);
    assert.match(cancelledResult.content[0]?.text ?? "", /Cancelled/);

    const reverseAsk = await orchestrator.send(worker.id, {
      messageId: "reverse-after-cancel",
      text: "Can I ask after your cancellation?",
      expectsReply: true,
    });
    assert.equal(reverseAsk.delivered, true);
    await harness.emitLifecycle("session_shutdown");
  } finally {
    await cleanup();
  }
});

test("child supervisor tool clears reply waiter when cancelled", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { orchestrator, cleanup } = await setupClients();

  try {
    await withChildOrchestratorEnv({
      orchestratorTarget: "orchestrator",
      runId: "78f659a3",
      agent: "worker",
      index: "0",
      sessionName: "subagent-worker-78f659a3-1",
    }, async () => {
      const harness = createExtensionHarness("subagent-worker-78f659a3-1");
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      const supervisorTool = harness.tools.find((tool) => tool.name === "contact_supervisor")!;

      const controller = new AbortController();
      const cancelledMessage = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
      const cancelledResultPromise = supervisorTool.execute("ask-cancelled", { reason: "need_decision", message: "Should I continue?" }, controller.signal, undefined, harness.ctx);
      const [worker, cancelledAsk] = await cancelledMessage;
      controller.abort();
      const cancelledResult = await cancelledResultPromise;
      assert.equal(cancelledResult.details?.error, true);
      assert.match(cancelledResult.content[0]?.text ?? "", /Cancelled/);

      const answer = await orchestrator.send(worker.id, { text: "Obsolete decision.", replyTo: cancelledAsk.id });
      assert.equal(answer.demoted, "late_reply");
      assert.equal(answer.delivered, true);
      assert.deepEqual(harness.sentMessages, []);
      assert.deepEqual(harness.userMessages, []);

      const nextMessage = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
      const nextResultPromise = supervisorTool.execute("ask-next", { reason: "need_decision", message: "Can I ask again?" }, new AbortController().signal, undefined, harness.ctx);
      const [from, message] = await nextMessage;
      assert.match(message.content.text, /Can I ask again/);
      const reply = await orchestrator.send(from.id, { text: "Yes.", replyTo: message.id });
      assert.equal(reply.delivered, true);
      const nextResult = await nextResultPromise;
      assert.notEqual(nextResult.details?.error, true);
      assert.match(nextResult.content[0]?.text ?? "", /Yes\./);
      await harness.emitLifecycle("session_shutdown");
    });
  } finally {
    await cleanup();
  }
});

for (const abandonment of ["cancelled", "timed-out"] as const) {
  test(`late replies to a ${abandonment} intercom ask are acknowledged without injection`, { concurrency: false }, async () => {
    const { default: piIntercomExtension } = await import("./index.ts");
    const { planner, cleanup } = await setupClients();
    const harness = createExtensionHarness(`stale-${abandonment}`);
    try {
      await withEnv("PI_INTERCOM_ASK_TIMEOUT_MS", "200", async () => {
        piIntercomExtension(harness.pi as never);
        await harness.emitLifecycle("session_start");
        const tool = harness.tools.find(({ name }) => name === "intercom")!;
        const ask = once(planner, "message") as Promise<[SessionInfo, Message]>;
        const controller = new AbortController();
        const result = tool.execute("stale-ask", { action: "ask", to: "planner", message: "Need a decision?" }, controller.signal, undefined, harness.ctx);
        const [asker, message] = await ask;
        if (abandonment === "cancelled") controller.abort();
        assert.equal((await result).details?.error, true);
        for (let i = 0; i < 2; i++) {
          assert.equal((await planner.send(asker.id, { text: `Obsolete reply ${i}`, replyTo: message.id })).delivered, true);
        }
        assert.deepEqual(harness.sentMessages, []);
        assert.deepEqual(harness.userMessages, []);
      });
    } finally {
      await harness.emitLifecycle("session_shutdown");
      await cleanup();
    }
  });
}

test("full ask/reply round-trip works with reply target resolved from current turn context", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const replyTracker = new ReplyTracker();

  try {
    const askId = "ask-current-turn";
    const askPromise = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
    const replyPromise = waitForReply(planner, askId);

    const delivered = await planner.send(orchestrator.sessionId!, {
      messageId: askId,
      text: "What should I do next?",
      expectsReply: true,
    });
    assert.equal(delivered.delivered, true);

    const [from, message] = await askPromise;
    const context = replyTracker.recordIncomingMessage(from, message, Date.now());
    replyTracker.queueTurnContext(context);
    replyTracker.beginTurn(Date.now());

    const target = replyTracker.resolveReplyTarget({}, Date.now());
    const sent = await orchestrator.send(target.from.id, {
      text: "Ship it.",
      replyTo: target.message.id,
    });
    assert.equal(sent.delivered, true);
    replyTracker.markReplied(target.message.id);

    const reply = await replyPromise;
    assert.equal(reply.message.content.text, "Ship it.");
    assert.equal(reply.message.replyTo, askId);
    assert.deepEqual(replyTracker.listPending(Date.now()), []);
  } finally {
    await cleanup();
  }
});

test("intercom reply targets exact replyTo when multiple asks are pending", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("reply-target-worker");

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(planner, "reply-target-worker");

    assert.equal((await planner.send(worker.id, { messageId: "reply-target-1", text: "First?", expectsReply: true })).delivered, true);
    assert.equal((await orchestrator.send(worker.id, { messageId: "reply-target-2", text: "Second?", expectsReply: true })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));

    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const replyReceived = waitForReply(orchestrator, "reply-target-2");
    const result = await intercomTool.execute("reply-exact", {
      action: "reply",
      message: "Second answer.",
      replyTo: "reply-target-2",
    }, new AbortController().signal, undefined, harness.ctx);
    assert.notEqual(result.details?.error, true);
    const reply = await replyReceived;
    assert.equal(reply.message.content.text, "Second answer.");

    const pending = await intercomTool.execute("pending-after-exact", { action: "pending" }, new AbortController().signal, undefined, harness.ctx);
    assert.match(pending.content[0]?.text ?? "", /reply-target-1/);
    assert.doesNotMatch(pending.content[0]?.text ?? "", /reply-target-2/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("intercom reply to an ask that is no longer open delivers it or explains how to send it", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("late-reply-worker");

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(planner, "late-reply-worker");
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const pendingText = async () => (await intercomTool.execute("pending", { action: "pending" }, new AbortController().signal, undefined, harness.ctx)).content[0]?.text ?? "";

    assert.equal((await planner.send(worker.id, { messageId: "cancelled-late-ask", text: "Still there?", expectsReply: true })).delivered, true);
    planner.cancelAsk("cancelled-late-ask");
    await planner.listSessions();
    const late = await intercomTool.execute("late-reply", { action: "reply", message: "Late answer.", replyTo: "cancelled-late-ask" }, new AbortController().signal, undefined, harness.ctx);
    assert.notEqual(late.details?.error, true);
    assert.equal(late.details?.demoted, "late_reply");
    assert.match(late.content[0]?.text ?? "", /no longer open, so the reply was delivered as a regular message/);
    assert.doesNotMatch(await pendingText(), /cancelled-late-ask/);

    // A disconnected asker's delivery routes are gone, so the broker cannot prove the ask and refuses the reply.
    assert.equal((await orchestrator.send(worker.id, { messageId: "abandoned-ask", text: "Anyone?", expectsReply: true })).delivered, true);
    orchestrator.cancelAsk("abandoned-ask");
    await orchestrator.disconnect();
    const refused = await intercomTool.execute("refused-reply", { action: "reply", message: "Too late.", replyTo: "abandoned-ask" }, new AbortController().signal, undefined, harness.ctx);
    assert.equal(refused.details?.error, true);
    assert.equal(refused.details?.code, "E_REPLY_TARGET");
    assert.match(refused.content[0]?.text ?? "", /no longer match it to an open ask.*intercom\(\{ action: "send"/);
    assert.doesNotMatch(await pendingText(), /abandoned-ask/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("a late reply is labelled in the asker's inbound message metadata", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("late-asker");

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const askReceived = once(planner, "message") as Promise<[SessionInfo, Message]>;
    const askResult = intercomTool.execute("late-ask", { action: "ask", to: "planner", message: "Question?" }, new AbortController().signal, undefined, harness.ctx);
    const [asker, askMessage] = await askReceived;
    assert.equal((await planner.send(asker.id, { text: "Answer.", replyTo: askMessage.id })).delivered, true);
    assert.notEqual((await askResult).details?.error, true);

    assert.equal((await planner.send(asker.id, { messageId: "late-answer", text: "Additional context.", replyTo: askMessage.id })).demoted, "late_reply");
    await waitForCondition(() => harness.sentMessages.some((entry) => entry.message.content?.includes(`late reply to ${askMessage.id}`)), "late reply label");
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("file attachments pinned on send are tagged when they changed on disk before receipt", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const sender = createExtensionHarness("pin-sender", { sessionId: "pin-sender-session" });
  const receiver = createExtensionHarness("pin-receiver", { sessionId: "pin-receiver-session" });
  const dir = mkdtempSync(path.join(tmpdir(), "pi-intercom-pin-"));
  const files = { kept: path.join(dir, "kept.txt"), edited: path.join(dir, "edited.txt"), removed: path.join(dir, "removed.txt") };
  for (const file of Object.values(files)) writeFileSync(file, "original");

  try {
    piIntercomExtension(sender.pi as never);
    piIntercomExtension(receiver.pi as never);
    await sender.emitLifecycle("session_start");
    await receiver.emitLifecycle("session_start");
    const receiverSession = await waitForSessionByName(planner, "pin-receiver");

    const received = new Promise<Message>((resolve) => planner.on("message", (_from: SessionInfo, message: Message) => resolve(message)));
    const intercomTool = sender.tools.find((tool) => tool.name === "intercom")!;
    const result = await intercomTool.execute("pin-send", {
      action: "send",
      to: "planner",
      message: "Files attached.",
      attachments: [
        ...Object.values(files).map((file) => ({ type: "file" as const, name: file, content: "original" })),
        { type: "file" as const, name: "relative.txt", content: "original" },
      ],
    }, new AbortController().signal, undefined, sender.ctx);
    assert.equal(result.details?.delivered, true);
    const attachments = (await received).content.attachments!;
    assert.deepEqual(attachments.map((attachment) => attachment.sha256 !== undefined), [true, true, true, false]);

    writeFileSync(files.edited, "edited");
    rmSync(files.removed);
    assert.equal((await planner.send(receiverSession.id, { text: "Forwarded.", attachments })).delivered, true);
    await waitForCondition(() => receiver.sentMessages.length > 0, "receiver injection");
    const content = receiver.sentMessages[0]!.message.content!;
    assert.match(content, new RegExp(`Attachment: ${files.kept}\n`));
    assert.match(content, new RegExp(`Attachment: ${files.edited} \\(changed on disk since it was sent\\)\n`));
    assert.match(content, new RegExp(`Attachment: ${files.removed} \\(no longer on disk\\)\n`));
    assert.match(content, /Attachment: relative\.txt\n/);
  } finally {
    await sender.emitLifecycle("session_shutdown");
    await receiver.emitLifecycle("session_shutdown");
    await cleanup();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("attachment pinning and freshness return without waiting on a FIFO", { skip: process.platform === "win32" }, async (t) => {
  const dir = mkdtempSync(path.join(tmpdir(), "pi-intercom-attachment-fifo-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const fifo = path.join(dir, "replaced.txt");
  execFileSync("mkfifo", [fifo]);
  const run = (body: string) => execFileSync(process.execPath, [...tsxImportArgs, "--input-type=module", "-e", `
    import { attachmentFreshnessTag, pinFileAttachments } from ${JSON.stringify(new URL("./attachment-freshness.ts", import.meta.url).href)};
    const attachment = { type: "file", name: process.argv[1], content: "original" };
    ${body}
  `, fifo], { timeout: 3000, encoding: "utf8" });

  await t.test("pinning rejects a FIFO without a writer", () => {
    assert.equal(run(`
      try { pinFileAttachments([attachment]); }
      catch (error) { console.log(error.code); }
    `).trim(), "E_ATTACHMENT_NOT_REGULAR");
  });
  await t.test("freshness returns when a pinned file has become a FIFO", () => {
    assert.equal(JSON.parse(run(`
      const tag = attachmentFreshnessTag({ ...attachment, sha256: "0".repeat(64) });
      console.log(JSON.stringify(Boolean(tag)));
    `)), true);
  });
});

test("pinning refuses a socket that appeared between stat and open (I2H-reviewer-6)", { skip: process.platform === "win32" }, (t) => {
  const dir = mkdtempSync(path.join(tmpdir(), "pi-intercom-attachment-socket-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const result = execFileSync(process.execPath, [...tsxImportArgs, "--input-type=module", "-e", `
    import assert from "node:assert/strict";
    import fs from "node:fs";
    import { syncBuiltinESMExports } from "node:module";
    import { createServer } from "node:net";
    import { once } from "node:events";
    const file = process.argv[1];
    fs.writeFileSync(file, "regular before open");
    const socket = createServer();
    const originalOpen = fs.openSync;
    let replaced = false;
    fs.openSync = (filename, ...options) => {
      if (filename === file && !replaced) {
        replaced = true;
        fs.unlinkSync(file);
        socket.listen(file);
        assert.ok(fs.statSync(file).isSocket());
      }
      return originalOpen(filename, ...options);
    };
    syncBuiltinESMExports();
    const { pinFileAttachments } = await import(${JSON.stringify(new URL("./attachment-freshness.ts", import.meta.url).href)});
    try { pinFileAttachments([{ type: "file", name: file, content: "" }]); }
    catch (error) { console.log(error.code); }
    assert.ok(replaced);
    await once(socket, "listening");
    socket.close();
    await once(socket, "close");
  `, path.join(dir, "file")], { timeout: 3000, encoding: "utf8" });
  assert.equal(result.trim(), "E_ATTACHMENT_NOT_REGULAR");
});

test("the send tool refuses a non-regular file attachment", { concurrency: false }, async (t) => {
  const { planner, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("non-regular-attachment-sender");
  const dir = mkdtempSync(path.join(tmpdir(), "pi-intercom-attachment-directory-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const received: Message[] = [];
  planner.on("message", (_from: SessionInfo, message: Message) => received.push(message));
  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const tool = harness.tools.find((candidate) => candidate.name === "intercom")!;
    const result = await tool.execute("send-non-regular-attachment", {
      action: "send", to: "planner", message: "Attached.", attachments: [{ type: "file", name: dir, content: "" }],
    }, new AbortController().signal, undefined, harness.ctx);
    assert.deepEqual(result.details, { error: true, code: "E_ATTACHMENT_NOT_REGULAR" });
    assert.deepEqual(received, []);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("intercom reply sends attachments", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("reply-attachment-worker");

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(planner, "reply-attachment-worker");

    const askId = "reply-attachment-ask";
    assert.equal((await planner.send(worker.id, { messageId: askId, text: "Send details?", expectsReply: true })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));

    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const attachments = [{ type: "snippet" as const, name: "details.md", content: "attached details", language: "md" }];
    const replyReceived = waitForReply(planner, askId);
    const result = await intercomTool.execute("reply-with-attachment", {
      action: "reply",
      message: "Here are details.",
      attachments,
    }, new AbortController().signal, undefined, harness.ctx);

    assert.equal(result.details?.delivered, true);
    const reply = await replyReceived;
    assert.equal(reply.message.content.text, "Here are details.");
    assert.deepEqual(reply.message.content.attachments, attachments);

    const sentEntry = harness.entries.find((entry) => entry.type === "intercom_sent");
    assert.deepEqual((sentEntry?.data as { message?: { attachments?: unknown } }).message?.attachments, attachments);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("intercom send refuses a different target during an active inbound ask turn", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("cwd-reply-worker");

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(planner, "cwd-reply-worker");

    assert.equal((await planner.send(worker.id, {
      messageId: "cwd-hierarchy-ask",
      text: "Please answer me, not the repo-root session.",
      expectsReply: true,
    })).delivered, true);
    const deadline = Date.now() + 1000;
    while (harness.sentMessages.length === 0 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    await harness.emitLifecycle("turn_start");

    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const result = await intercomTool.execute("misdirected-send", {
      action: "send",
      to: "orchestrator",
      message: "This was meant as the ask answer.",
    }, new AbortController().signal, undefined, harness.ctx);

    assert.equal(result.details?.error, true);
    assert.equal(result.details?.replyTo, "cwd-hierarchy-ask");
    assert.match(result.content[0]?.text ?? "", /Refusing non-reply send to "orchestrator"/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("intercom reply targets one of multiple pending asks by short session ID", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("reply-short-id-worker");

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(planner, "reply-short-id-worker");

    assert.equal((await planner.send(worker.id, { messageId: "reply-short-id-1", text: "First?", expectsReply: true })).delivered, true);
    assert.equal((await orchestrator.send(worker.id, { messageId: "reply-short-id-2", text: "Second?", expectsReply: true })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));

    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const replyReceived = waitForReply(planner, "reply-short-id-1");
    const result = await intercomTool.execute("reply-short-id", {
      action: "reply",
      to: planner.sessionId!.slice(0, 8),
      message: "First answer.",
    }, new AbortController().signal, undefined, harness.ctx);
    assert.equal(result.details?.delivered, true);
    assert.equal((await replyReceived).message.content.text, "First answer.");

    const pending = await intercomTool.execute("pending-after-short-id", { action: "pending" }, new AbortController().signal, undefined, harness.ctx);
    assert.doesNotMatch(pending.content[0]?.text ?? "", /reply-short-id-1/);
    assert.match(pending.content[0]?.text ?? "", /reply-short-id-2/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("a short-ID reply unblocks the original ask when another ask is pending", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const askerHarness = createExtensionHarness("short-id-asker", { sessionId: "asker123-session" });
  const replierHarness = createExtensionHarness("short-id-replier", { sessionId: "replier-session" });

  try {
    piIntercomExtension(askerHarness.pi as never);
    piIntercomExtension(replierHarness.pi as never);
    await askerHarness.emitLifecycle("session_start");
    await replierHarness.emitLifecycle("session_start");
    const asker = await waitForSessionByName(planner, "short-id-asker");
    const replier = await waitForSessionByName(planner, "short-id-replier");
    const askerTool = askerHarness.tools.find((tool) => tool.name === "intercom")!;
    const replierTool = replierHarness.tools.find((tool) => tool.name === "intercom")!;

    const originalAsk = askerTool.execute("ask-for-work", {
      action: "ask",
      to: replier.id,
      message: "Is any work pending?",
    }, new AbortController().signal, undefined, askerHarness.ctx);
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal((await orchestrator.send(replier.id, {
      messageId: "another-pending-ask",
      text: "A separate pending question",
      expectsReply: true,
    })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));

    const reply = await replierTool.execute("reply-to-work-ask", {
      action: "reply",
      to: asker.id.slice(0, 8),
      message: "No work is pending.",
    }, new AbortController().signal, undefined, replierHarness.ctx);
    assert.equal(reply.details?.delivered, true, reply.content.map((part) => part.text).join("\n"));

    const result = await originalAsk;
    assert.doesNotMatch(result.content[0]?.text ?? "", /No reply from/);
    assert.match(result.content[0]?.text ?? "", /No work is pending/);

    const pending = await replierTool.execute("remaining-pending", { action: "pending" }, new AbortController().signal, undefined, replierHarness.ctx);
    assert.match(pending.content[0]?.text ?? "", /another-pending-ask/);
  } finally {
    await askerHarness.emitLifecycle("session_shutdown");
    await replierHarness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("broker queues replies to recently disconnected named senders", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const replacement = new IntercomClient();

  try {
    const originalPlannerId = planner.sessionId!;
    const receivedAsk = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
    assert.equal((await planner.send(orchestrator.sessionId!, { messageId: "ephemeral-cli-ask", text: "Can you answer later?", expectsReply: true })).delivered, true);
    await receivedAsk;
    await planner.disconnect();

    const queuedReply = once(replacement, "message") as Promise<[SessionInfo, Message]>;
    const reply = await orchestrator.send(originalPlannerId, {
      messageId: "queued-reply-to-ephemeral",
      text: "Queued answer.",
      replyTo: "ephemeral-cli-ask",
    });
    assert.equal(reply.delivered, true);

    await replacement.connect({
      name: "planner",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    });
    const [from, message] = await queuedReply;
    assert.equal(from.id, orchestrator.sessionId);
    assert.equal(message.id, "queued-reply-to-ephemeral");
    assert.equal(message.replyTo, "ephemeral-cli-ask");
    assert.equal(message.content.text, "Queued answer.");
    assert.equal(typeof message.brokerReceivedAt, "number");
    assert.equal(typeof message.brokerDeliveredAt, "number");
  } finally {
    await replacement.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("broker queues a send to a disconnected exact ID instead of a live same name or ID prefix", { concurrency: false }, async () => {
  const { orchestrator, cleanup } = await setupClients();
  const offline = new IntercomClient();
  const live = new IntercomClient();
  const reconnected = new IntercomClient();

  try {
    await offline.connect({ name: "offline-agent", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "worker");
    const left = once(orchestrator, "session_left");
    await offline.disconnect();
    await left;
    const liveMessages: Message[] = [];
    live.on("message", (_from: SessionInfo, message: Message) => liveMessages.push(message));
    await live.connect({ name: "worker", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "worker-2");

    const result = await orchestrator.send("worker", { messageId: "exact-offline-id", text: "for the offline worker" });
    assert.equal(result.delivery, "queued");

    const queued = once(reconnected, "message") as Promise<[SessionInfo, Message]>;
    await reconnected.connect({ name: "offline-agent", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "worker");
    const [, message] = await queued;
    assert.equal(message.id, "exact-offline-id");
    assert.deepEqual(liveMessages, []);
  } finally {
    await reconnected.disconnect().catch(() => undefined);
    await live.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("broker rejects blocking asks to disconnected targets", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();

  try {
    const disconnectedId = planner.sessionId!;
    await planner.disconnect();
    const result = await orchestrator.send(disconnectedId, {
      messageId: "offline-broker-ask",
      text: "Do not queue this blocking request.",
      expectsReply: true,
    });
    assert.equal(result.delivered, false);
    assert.match(result.reason ?? "", /not currently connected/);
    assert.match(result.reason ?? "", /not queued/);
  } finally {
    await cleanup();
  }
});

test("broker never remaps a disconnected mailbox back to the sending session", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const sender = new IntercomClient();
  const replacement = new IntercomClient();

  try {
    const disconnectedId = planner.sessionId!;
    await planner.disconnect();
    await sender.connect({
      name: "planner",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    });
    const senderId = sender.sessionId!;

    const selfDeliveries: Message[] = [];
    sender.on("message", (_from: SessionInfo, message: Message) => selfDeliveries.push(message));
    const result = await sender.send(disconnectedId, {
      messageId: "no-self-mailbox-remap",
      text: "Queue this for the disconnected session.",
    });
    assert.equal(result.delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.deepEqual(selfDeliveries, []);

    await sender.disconnect();
    await sender.connect({
      name: "planner",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    }, senderId);
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.deepEqual(selfDeliveries, []);

    const queuedMessage = once(replacement, "message") as Promise<[SessionInfo, Message]>;
    await replacement.connect({
      name: "planner",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    }, disconnectedId);
    const [, message] = await queuedMessage;
    assert.equal(message.id, "no-self-mailbox-remap");
  } finally {
    await sender.disconnect().catch(() => undefined);
    await replacement.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("broker does not treat runtime fallback aliases as reconnect identities", { concurrency: false }, async () => {
  const { orchestrator, cleanup } = await setupClients();
  const original = new IntercomClient();
  const unrelated = new IntercomClient();
  const replacement = new IntercomClient();
  const fallbackAlias = "subagent-chat-019fe418-248e-7447";
  const originalId = "runtime-fallback-original";

  try {
    await original.connect({
      name: fallbackAlias,
      runtimeFallbackAlias: true,
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    }, originalId);
    await original.disconnect();

    const unrelatedDeliveries: Message[] = [];
    unrelated.on("message", (_from: SessionInfo, message: Message) => unrelatedDeliveries.push(message));
    await unrelated.connect({
      name: fallbackAlias,
      runtimeFallbackAlias: true,
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    });

    assert.equal((await orchestrator.send(originalId, {
      messageId: "fallback-alias-mail",
      text: "Only the original session should receive this.",
    })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.deepEqual(unrelatedDeliveries, []);

    const queuedMessage = once(replacement, "message") as Promise<[SessionInfo, Message]>;
    await replacement.connect({
      name: fallbackAlias,
      runtimeFallbackAlias: true,
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    }, originalId);
    const [, message] = await queuedMessage;
    assert.equal(message.id, "fallback-alias-mail");
  } finally {
    await original.disconnect().catch(() => undefined);
    await unrelated.disconnect().catch(() => undefined);
    await replacement.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("broker does not transfer fallback-alias mail to a new explicit namesake", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const original = new IntercomClient();
  const namesake = new IntercomClient();
  const originalId = "queued-fallback-owner";
  const registration = { name: "queued-fallback-alias", cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() };
  const originalRegistration = { ...registration, runtimeFallbackAlias: true };
  const namesakeMail: Message[] = [];
  const originalMail: Message[] = [];
  namesake.on("message", (_from, message: Message) => namesakeMail.push(message));
  original.on("message", (_from, message: Message) => originalMail.push(message));
  try {
    await original.connect(originalRegistration, originalId);
    await original.disconnect();
    await waitForNoSessionId(planner, originalId);
    const mail = { messageId: "fallback-owner-mail", text: "Keep this for the original ID" };
    assert.equal((await planner.send(originalId, mail)).delivery, "queued");

    await namesake.connect(registration, "queued-fallback-namesake");
    await namesake.listSessions(); // A later response on the same socket fences registration-time flush.
    assert.deepEqual(namesakeMail, []);

    await original.connect(originalRegistration, originalId);
    await original.listSessions();
    assert.deepEqual(originalMail.map(({ id }) => id), [mail.messageId]);
  } finally {
    await Promise.all([original.disconnect(), namesake.disconnect()]);
    await cleanup();
  }
});

test("broker does not deliver explicit mailbox mail to a matching fallback alias", { concurrency: false }, async () => {
  const { orchestrator, cleanup } = await setupClients();
  const original = new IntercomClient();
  const fallback = new IntercomClient();
  const replacement = new IntercomClient();
  const sharedName = "subagent-chat-shared-worker";
  const originalId = "explicit-mailbox-original";

  try {
    await original.connect({
      name: sharedName,
      runtimeFallbackAlias: false,
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    }, originalId);
    await original.disconnect();

    const fallbackDeliveries: Message[] = [];
    fallback.on("message", (_from: SessionInfo, message: Message) => fallbackDeliveries.push(message));
    await fallback.connect({
      name: sharedName,
      runtimeFallbackAlias: true,
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    });

    assert.equal((await orchestrator.send(originalId, {
      messageId: "explicit-mailbox-not-fallback",
      text: "Keep this message for the explicit identity.",
    })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.deepEqual(fallbackDeliveries, []);

    const queuedMessage = once(replacement, "message") as Promise<[SessionInfo, Message]>;
    await replacement.connect({
      name: sharedName,
      runtimeFallbackAlias: false,
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    }, originalId);
    const [, message] = await queuedMessage;
    assert.equal(message.id, "explicit-mailbox-not-fallback");
  } finally {
    await original.disconnect().catch(() => undefined);
    await fallback.disconnect().catch(() => undefined);
    await replacement.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("broker preserves mailbox reconnects for explicit subagent-chat names", { concurrency: false }, async () => {
  const { orchestrator, cleanup } = await setupClients();
  const original = new IntercomClient();
  const replacement = new IntercomClient();
  const explicitName = "subagent-chat-explicit-worker";
  const originalId = "explicit-subagent-chat-original";

  try {
    await original.connect({
      name: explicitName,
      runtimeFallbackAlias: false,
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    }, originalId);
    await original.disconnect();

    const delivered = once(replacement, "message") as Promise<[SessionInfo, Message]>;
    await replacement.connect({
      name: explicitName,
      runtimeFallbackAlias: false,
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    });
    assert.equal((await orchestrator.send(originalId, {
      messageId: "explicit-subagent-chat-mail",
      text: "Explicit names keep mailbox reconnect semantics.",
    })).delivered, true);
    const [, message] = await delivered;
    assert.equal(message.id, "explicit-subagent-chat-mail");
  } finally {
    await original.disconnect().catch(() => undefined);
    await replacement.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("broker delivers old-id replies to an already reconnected same-name sender", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const replacement = new IntercomClient();

  try {
    const originalPlannerId = planner.sessionId!;
    const receivedAsk = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
    assert.equal((await planner.send(orchestrator.sessionId!, { messageId: "reconnected-cli-ask", text: "Can you answer after reconnect?", expectsReply: true })).delivered, true);
    await receivedAsk;
    await planner.disconnect();

    await replacement.connect({
      name: "planner",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    });
    const deliveredReply = once(replacement, "message") as Promise<[SessionInfo, Message]>;
    const reply = await orchestrator.send(originalPlannerId, {
      messageId: "reply-after-cli-reconnect",
      text: "Immediate answer after reconnect.",
      replyTo: "reconnected-cli-ask",
    });
    assert.equal(reply.delivered, true);
    const [, message] = await deliveredReply;
    assert.equal(message.id, "reply-after-cli-reconnect");
    assert.equal(message.replyTo, "reconnected-cli-ask");
    assert.equal(message.content.text, "Immediate answer after reconnect.");
  } finally {
    await replacement.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("broker keeps queued mail away from a same-name session in another cwd", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const otherProject = new IntercomClient();

  try {
    const originalPlannerId = planner.sessionId!;
    const receivedAsk = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
    assert.equal((await planner.send(orchestrator.sessionId!, { messageId: "cross-cwd-ask", text: "Answer later?", expectsReply: true })).delivered, true);
    await receivedAsk;
    await planner.disconnect();

    assert.equal((await orchestrator.send(originalPlannerId, {
      messageId: "cross-cwd-answer",
      text: "Answer for the original project.",
      replyTo: "cross-cwd-ask",
    })).delivered, true);

    const received: Message[] = [];
    otherProject.on("message", (_from: SessionInfo, message: Message) => received.push(message));
    await otherProject.connect({
      name: "planner",
      cwd: path.join(repoDir, "other-project"),
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    });
    await new Promise((resolve) => setTimeout(resolve, 200));

    assert.deepEqual(received, []);
  } finally {
    await otherProject.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("broker delivers queued mail to a relaunch reporting the same cwd differently", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const replacement = new IntercomClient();

  try {
    const originalPlannerId = planner.sessionId!;
    const receivedAsk = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
    assert.equal((await planner.send(orchestrator.sessionId!, { messageId: "cwd-variant-ask", text: "Answer later?", expectsReply: true })).delivered, true);
    await receivedAsk;
    await planner.disconnect();

    assert.equal((await orchestrator.send(originalPlannerId, {
      messageId: "cwd-variant-answer",
      text: "Answer for the same project.",
      replyTo: "cwd-variant-ask",
    })).delivered, true);

    const queuedReply = once(replacement, "message") as Promise<[SessionInfo, Message]>;
    await replacement.connect({
      name: "planner",
      // Same directory as setupClients(), spelled with a ".." segment and a
      // trailing separator. Built by concatenation because path.join would
      // collapse the ".." before the broker ever sees it.
      cwd: `${repoDir}${path.sep}ui${path.sep}..${path.sep}`,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    });

    const [, message] = await queuedReply;
    assert.equal(message.id, "cwd-variant-answer");
    assert.equal(message.content.text, "Answer for the same project.");
  } finally {
    await replacement.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("broker does not reroute an id-addressed message to a same-name session in another cwd", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const otherProject = new IntercomClient();

  try {
    const originalPlannerId = planner.sessionId!;
    const receivedAsk = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
    assert.equal((await planner.send(orchestrator.sessionId!, { messageId: "cross-cwd-live-ask", text: "Answer later?", expectsReply: true })).delivered, true);
    await receivedAsk;
    await planner.disconnect();

    const received: Message[] = [];
    otherProject.on("message", (_from: SessionInfo, message: Message) => received.push(message));
    await otherProject.connect({
      name: "planner",
      cwd: path.join(repoDir, "other-project"),
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    });

    assert.equal((await orchestrator.send(originalPlannerId, {
      messageId: "cross-cwd-live-answer",
      text: "Answer for the original project.",
      replyTo: "cross-cwd-live-ask",
    })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 200));

    assert.deepEqual(received, []);
  } finally {
    await otherProject.disconnect().catch(() => undefined);
    await cleanup();
  }
});

test("intercom reply queues mail for a disconnected named sender", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("stale-reply-worker");
  const replacement = new IntercomClient();

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(planner, "stale-reply-worker");
    assert.equal((await planner.send(worker.id, { messageId: "stale-reply-ask", text: "Still there?", expectsReply: true })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));
    await planner.disconnect();

    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const result = await intercomTool.execute("reply-stale", {
      action: "reply",
      message: "No sender remains.",
      replyTo: "stale-reply-ask",
    }, new AbortController().signal, undefined, harness.ctx);
    assert.equal(result.details?.delivered, true);

    const pending = await intercomTool.execute("pending-after-stale", { action: "pending" }, new AbortController().signal, undefined, harness.ctx);
    assert.match(pending.content[0]?.text ?? "", /No unresolved inbound asks/);

    const queuedReply = once(replacement, "message") as Promise<[SessionInfo, Message]>;
    await replacement.connect({
      name: "planner",
      cwd: repoDir,
      model: "test-model",
      pid: process.pid,
      startedAt: Date.now(),
      lastActivity: Date.now(),
    });
    const [, message] = await queuedReply;
    assert.equal(message.replyTo, "stale-reply-ask");
    assert.equal(message.content.text, "No sender remains.");
  } finally {
    await replacement.disconnect().catch(() => undefined);
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

for (const sender of ["control", "result"] as const) {
  test(`subagent ${sender} intercom events reach the current orchestrator session`, async () => {
    const { default: piIntercomExtension } = await import("./index.ts");
    const harness = createExtensionHarness("orchestrator");
    const acks: unknown[] = [];
    harness.pi.events.on("subagent:result-intercom-delivery", (ack) => acks.push(ack));
    try {
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      harness.pi.events.emit(`subagent:${sender}-intercom`, {
        to: "orchestrator", requestId: "relay-1", message: "worker update from run 78f659a3",
      });
      assert.equal(harness.sentMessages.length, 1);
      assert.equal(harness.sentMessages[0]?.message.customType, "intercom_message");
      assert.match(harness.sentMessages[0]?.message.content ?? "", /worker update from run 78f659a3/);
      assert.deepEqual(acks, sender === "result" ? [{ requestId: "relay-1", delivered: true }] : []);
    } finally {
      await harness.emitLifecycle("session_shutdown");
    }
  });
}

for (const state of ["disabled", "before start", "after shutdown"] as const) {
  test(`subagent relays do not deliver ${state}`, async () => {
    const { default: piIntercomExtension } = await import("./index.ts");
    await withIntercomConfig({ enabled: state !== "disabled" }, async () => {
      const harness = createExtensionHarness("orchestrator");
      const acks: Array<{ requestId: string; delivered: boolean }> = [];
      harness.pi.events.on("subagent:result-intercom-delivery", (ack) => acks.push(ack as typeof acks[number]));
      try {
        piIntercomExtension(harness.pi as never);
        if (state !== "before start") await harness.emitLifecycle("session_start");
        if (state === "after shutdown") await harness.emitLifecycle("session_shutdown");
        harness.pi.events.emit("subagent:control-intercom", { to: "orchestrator", message: "control" });
        harness.pi.events.emit("subagent:result-intercom", { to: "orchestrator", requestId: "inactive", message: "result" });
        assert.deepEqual(harness.sentMessages, []);
        assert.deepEqual(acks.map(({ requestId, delivered }) => ({ requestId, delivered })), [{ requestId: "inactive", delivered: false }]);
      } finally {
        await harness.emitLifecycle("session_shutdown");
      }
    });
  });
}

test("subagent relay listeners survive session restart without duplicate delivery", async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("orchestrator");
  const acks: unknown[] = [];
  harness.pi.events.on("subagent:result-intercom-delivery", (ack) => acks.push(ack));
  try {
    piIntercomExtension(harness.pi as never);
    for (const requestId of ["first", "second"]) {
      await harness.emitLifecycle("session_start");
      harness.pi.events.emit("subagent:control-intercom", { to: "orchestrator", message: `control-${requestId}` });
      harness.pi.events.emit("subagent:result-intercom", { to: "orchestrator", requestId, message: `result-${requestId}` });
      await harness.emitLifecycle("session_shutdown");
    }
    assert.deepEqual(acks, [{ requestId: "first", delivered: true }, { requestId: "second", delivered: true }]);
    assert.equal(harness.sentMessages.length, 4);
    assert.match(harness.sentMessages[2]?.message.content ?? "", /control-second/);
    assert.match(harness.sentMessages[3]?.message.content ?? "", /result-second/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
  }
});

function fakeForegroundDetach(harness: ReturnType<typeof createExtensionHarness>, reply: boolean | undefined, childIndex = 0) {
  const requests: unknown[] = [];
  const route = { runId: "Run-42", agent: "Review Worker", childIndex };
  harness.pi.events.on("pi-intercom:detach-request", (payload) => {
    requests.push(payload);
    const request = payload as Partial<typeof route> & { requestId?: string };
    if (reply !== undefined && request.requestId && request.runId === route.runId
      && request.agent === route.agent && request.childIndex === route.childIndex) {
      harness.pi.events.emit("pi-intercom:detach-response", { requestId: request.requestId, accepted: reply, ...route });
    }
  });
  const lifecycle = (status: "started" | "completed") => harness.pi.events.emit("task:subagent:lifecycle", {
    id: route.runId, agent: route.agent, description: "review", status, mode: "foreground",
  });
  return { route, requests, lifecycle };
}

for (const outcome of ["accepted", "refused", "timeout"] as const) {
  test(`busy orchestrator routes child broker detach: ${outcome}`, { concurrency: false }, async () => {
    await withIntercomConfig({ busyDelivery: "human-first" }, async () => {
      const { default: piIntercomExtension } = await import("./index.ts");
      const { planner, cleanup } = await setupClients();
      const child = new IntercomClient();
      let idle = true;
      const harness = createExtensionHarness("detach-parent", { hasUI: true, isIdle: () => idle });
      const fake = fakeForegroundDetach(harness, outcome === "accepted" ? true : outcome === "refused" ? false : undefined);
      try {
        piIntercomExtension(harness.pi as never, "1.2.0");
        await harness.emitLifecycle("session_start");
        const parent = await waitForSessionByName(planner, "detach-parent");
        await child.connect({ name: "opaque-display-name", cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "subagent-review-worker-run-42-1");
        await harness.emitLifecycle("agent_start");
        idle = false;
        await harness.emitLifecycle("tool_execution_start", { toolCallId: "tool-42", toolName: "subagent" });
        fake.lifecycle("started");
        assert.equal((await child.send(parent.id, { text: "child update" })).delivered, true);
        assert.equal(fake.requests.length, 1);
        const request = fake.requests[0] as { requestId: string };
        assert.ok(request.requestId);
        assert.deepEqual(request, { requestId: request.requestId, ...fake.route });
        if (outcome !== "accepted") {
          assert.equal(harness.sentMessages.length, 0);
          assert.equal(harness.entries.filter((entry) => entry.type === `intercom_detach_${outcome}`).length, 1);
          idle = true;
          await harness.emitLifecycle("agent_end");
        }
        await waitForCondition(() => harness.sentMessages.length === 1, "child broker message");
        assert.match(harness.sentMessages[0]?.message.content ?? "", /child update/);
        assert.deepEqual(harness.userMessages, []);

        if (outcome === "accepted") {
          assert.equal((await planner.send(parent.id, { text: "ordinary peer" })).delivered, true);
          fake.lifecycle("completed");
          assert.equal((await child.send(parent.id, { text: "completed child" })).delivered, true);
          fake.lifecycle("started");
          await harness.emitLifecycle("tool_execution_end", { toolCallId: "tool-42", toolName: "subagent" });
          assert.equal((await child.send(parent.id, { text: "ended tool" })).delivered, true);
          assert.equal(fake.requests.length, 1);
          assert.equal(harness.sentMessages.length, 1, "ordinary messages stay under the configured busy policy");
        }
      } finally {
        await harness.emitLifecycle("session_shutdown");
        await child.disconnect();
        await cleanup();
      }
    });
  });
}

test("a detach confirmation cannot inject work from the previous pool (PR5-CR-10)", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  const child = new IntercomClient();
  let idle = true;
  const harness = createExtensionHarness("pool-detach-parent", { hasUI: true, isIdle: () => idle, ui: { notify: () => undefined } });
  const fake = fakeForegroundDetach(harness, undefined);
  const switched = Promise.withResolvers<void>();
  try {
    await withIntercomScope(undefined, async () => {
      piIntercomExtension(harness.pi as never, "1.2.0");
      await harness.emitLifecycle("session_start");
      const parent = await waitForSessionByName(planner, "pool-detach-parent");
      await connectClientWithScope(child, undefined, "subagent-review-worker-run-42-1", "pool-detach-child");
      await harness.emitLifecycle("agent_start");
      idle = false;
      await harness.emitLifecycle("tool_execution_start", { toolCallId: "pool-detach-tool", toolName: "subagent" });
      fake.lifecycle("started");
      harness.pi.events.on("pi-intercom:detach-request", (request) => {
        // Release the detach response as soon as the command starts disconnecting, without a wall-clock race.
        void Promise.resolve(harness.commands.get("intercom-pool")!("detach-test", harness.ctx)).then(() => switched.resolve(), switched.reject);
        queueMicrotask(() => harness.pi.events.emit("pi-intercom:detach-response", { ...(request as object), accepted: true }));
      });
      const sent = child.send(parent.id, { text: "Old pool child message" });
      await waitForCondition(() => fake.requests.length === 1, "old pool detach request");
      await switched.promise;
      assert.deepEqual(harness.sentMessages, []);
      const { delivered, code } = await sent;
      assert.deepEqual({ delivered, code }, { delivered: false, code: "E_RECEIVER_REFUSED" });
    });
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await child.disconnect();
    await cleanup();
  }
});

for (const action of ["cancel", "supersede"] as const) {
  test(`broker ${action} suppresses an ask while the receiver waits for detach`, { concurrency: false }, async (t) => {
    await withIntercomConfig({ busyDelivery: "human-first" }, async () => {
      const { default: piIntercomExtension } = await import("./index.ts");
      const { createMessageReader } = await import("./broker/framing.ts");
      const { planner, cleanup } = await withEnv("PI_INTERCOM_RECEIPT_TIMEOUT_MS", "1500", setupClients);
      const child = await connectRawFixture(t, cleanup, "subagent-review-worker-run-42-1", "pending-detach-child");
      let idle = true;
      const harness = createExtensionHarness("pending-detach-parent", { hasUI: true, isIdle: () => idle });
      const fake = fakeForegroundDetach(harness, undefined);
      const messageId = `detach-pending-${action}`;
      const receipts: string[] = [];
      let cancelAcknowledged = false;
      let originalFailure: Extract<BrokerMessage, { type: "delivery_failed" }> | undefined;
      child.socket.on("data", createMessageReader((value) => {
        const frame = value as BrokerMessage;
        if (frame.type === "message_receipt" && frame.receipt.messageId === messageId) receipts.push(frame.receipt.status);
        if (frame.type === "delivery_failed" && frame.messageId === messageId) originalFailure = frame;
        if (frame.type === "delivered" && frame.messageId === messageId && frame.delivery === undefined) cancelAcknowledged = true;
      }, (error) => { throw error; }));
      try {
        piIntercomExtension(harness.pi as never, "1.2.0");
        await harness.emitLifecycle("session_start");
        const parent = await waitForSessionByName(planner, "pending-detach-parent");
        await harness.emitLifecycle("agent_start");
        idle = false;
        await harness.emitLifecycle("tool_execution_start", { toolCallId: "pending-detach-tool", toolName: "subagent" });
        fake.lifecycle("started");
        child.writeMessage(child.socket, {
          type: "send", to: parent.id,
          message: { id: messageId, content: { text: "Outstanding child question" }, timestamp: Date.now(), expectsReply: true },
        });
        await waitForCondition(() => fake.requests.length === 1, "detach request");
        assert.equal(existsSync(pendingAskRecordPath(messageId)), true);
        fake.lifecycle("completed"); // No detach is needed for the replacement message.
        if (action === "cancel") {
          child.writeMessage(child.socket, { type: "cancel_message", messageId });
        } else {
          child.writeMessage(child.socket, {
            type: "send", to: parent.id,
            message: { id: "detach-replacement", content: { text: "Replacement" }, timestamp: Date.now(), supersedes: messageId },
          });
        }
        await waitForCondition(() => receipts.length > 0, "control receipt before detach response");
        harness.pi.events.emit("pi-intercom:detach-response", { ...(fake.requests[0] as object), accepted: action === "cancel" });
        assert.equal((await planner.send(parent.id, { text: "After detach response" })).delivered, true);

        const pending = await harness.tools.find((tool) => tool.name === "intercom")!.execute("pending-detach", { action: "pending" }, new AbortController().signal, undefined, harness.ctx);
        idle = true;
        await harness.emitLifecycle("agent_end");
        assert.deepEqual({
          receipts,
          injected: harness.sentMessages.some(({ message }) => (message.details as { message?: Message })?.message?.id === messageId),
          pending: pending.content[0]?.text.includes(messageId),
        }, { receipts: [action === "cancel" ? "cancelled" : "superseded"], injected: false, pending: false });

        await waitForCondition(() => originalFailure !== undefined, "original send result");
        assert.ok(originalFailure);
        const { code, delivery, outcomeKnown, retryable } = originalFailure;
        assert.deepEqual({ code, delivery, outcomeKnown, retryable, cancelAcknowledged, askRecordExists: existsSync(pendingAskRecordPath(messageId)) }, {
          code: action === "cancel" ? "E_DELIVERY_CANCELLED" : "E_DELIVERY_SUPERSEDED",
          delivery: "failed", outcomeKnown: true, retryable: false,
          cancelAcknowledged: action === "cancel", askRecordExists: false,
        });
      } finally {
        await harness.emitLifecycle("session_shutdown");
      }
    });
  });
}

test("foreground control relay requests a child detach before delivering locally", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();
  const harness = createExtensionHarness("detach-relay", { hasUI: true, isIdle: () => false });
  const fake = fakeForegroundDetach(harness, true);
  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await harness.emitLifecycle("agent_start");
    await harness.emitLifecycle("tool_execution_start", { toolCallId: "tool-42", toolName: "subagent" });
    fake.lifecycle("started");
    harness.pi.events.emit("subagent:control-intercom", {
      to: "detach-relay", source: "foreground", message: "child needs attention",
      event: { runId: fake.route.runId, agent: fake.route.agent, index: 0 },
      childIntercomTarget: "subagent-review-worker-run-42-1",
    });
    await waitForCondition(() => harness.sentMessages.length === 1, "local control relay");
    assert.equal(fake.requests.length, 1);
    assert.match(harness.sentMessages[0]?.message.content ?? "", /child needs attention/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("parallel siblings use their child index on the shared foreground detach route", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { planner, cleanup } = await setupClients();
  const child = new IntercomClient();
  const harness = createExtensionHarness("parallel-parent", { hasUI: true, isIdle: () => false });
  const first = fakeForegroundDetach(harness, true);
  const second = fakeForegroundDetach(harness, true, 1);
  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const parent = await waitForSessionByName(planner, "parallel-parent");
    await child.connect({ name: "second sibling", cwd: repoDir, model: "test", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() }, "subagent-review-worker-run-42-2");
    await harness.emitLifecycle("agent_start");
    await harness.emitLifecycle("tool_execution_start", { toolCallId: "parallel-tool", toolName: "subagent" });
    first.lifecycle("started");
    assert.equal((await child.send(parent.id, { text: "second child update" })).delivered, true);
    assert.equal(second.requests.length, 1);
    const request = second.requests[0] as { requestId: string };
    assert.deepEqual(request, { requestId: request.requestId, ...second.route });
    assert.equal(harness.entries.some(({ type }) => type.startsWith("intercom_detach_")), false);
    assert.match(harness.sentMessages[0]?.message.content ?? "", /second child update/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await child.disconnect();
    await cleanup();
  }
});

test("foreground result relay delivers and acknowledges after a sibling refuses detach", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();
  const harness = createExtensionHarness("parallel-relay", { hasUI: true, isIdle: () => false });
  const fake = fakeForegroundDetach(harness, false, 1);
  const acks: unknown[] = [];
  harness.pi.events.on("subagent:result-intercom-delivery", (ack) => acks.push(ack));
  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await harness.emitLifecycle("agent_start");
    await harness.emitLifecycle("tool_execution_start", { toolCallId: "parallel-tool", toolName: "subagent" });
    fake.lifecycle("started");
    harness.pi.events.emit("subagent:result-intercom", {
      to: "parallel-relay", requestId: "parallel-result", source: "foreground", message: "sibling result",
      runId: fake.route.runId, agent: fake.route.agent, index: 1,
    });
    await waitForCondition(() => acks.length === 1, "result relay acknowledgment");
    assert.equal(fake.requests.length, 1);
    assert.deepEqual(acks, [{ requestId: "parallel-result", delivered: true }]);
    assert.equal(harness.entries.filter(({ type }) => type === "intercom_detach_refused").length, 1);
    assert.match(harness.sentMessages[0]?.message.content ?? "", /sibling result/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("a detach response after restart does not deliver a result into the new runtime", async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();
  const harness = createExtensionHarness("restart-relay", { hasUI: true, isIdle: () => false });
  const fake = fakeForegroundDetach(harness, undefined);
  const acks: Array<{ requestId: string; delivered: boolean }> = [];
  harness.pi.events.on("subagent:result-intercom-delivery", (ack) => acks.push(ack as typeof acks[number]));
  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await harness.emitLifecycle("agent_start");
    await harness.emitLifecycle("tool_execution_start", { toolCallId: "restart-tool", toolName: "subagent" });
    fake.lifecycle("started");
    harness.pi.events.emit("subagent:result-intercom", {
      to: "restart-relay", requestId: "old-generation", source: "foreground", message: "old result",
      runId: fake.route.runId, agent: fake.route.agent, index: 0,
    });
    assert.equal(fake.requests.length, 1);
    await harness.emitLifecycle("session_shutdown");
    await harness.emitLifecycle("session_start");
    harness.pi.events.emit("pi-intercom:detach-response", { ...(fake.requests[0] as object), accepted: true });
    await waitForCondition(() => acks.length === 1, "old relay acknowledgment");
    assert.deepEqual(acks.map(({ requestId, delivered }) => ({ requestId, delivered })), [{ requestId: "old-generation", delivered: false }]);
    assert.deepEqual(harness.sentMessages, []);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("subagent relay events wake an idle orchestrator and steer a busy one", { concurrency: false }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();
  let idle = true;
  const harness = createExtensionHarness("relay-orchestrator", { hasUI: true, isIdle: () => idle });
  try {
    piIntercomExtension(harness.pi as never, "1.1.0");
    await harness.emitLifecycle("session_start");

    harness.pi.events.emit("subagent:result-intercom", { to: "relay-orchestrator", requestId: "idle-result", message: "subagent result\n\nStatus: completed" });
    await waitForCondition(() => harness.sentMessages.length === 1, "idle relay message");
    assert.equal(harness.sentMessages[0]?.options, undefined);
    assert.deepEqual(harness.userMessages, ["New intercom message above."]);

    await harness.emitLifecycle("agent_start");
    idle = false;
    harness.pi.events.emit("subagent:control-intercom", { to: "relay-orchestrator", message: "subagent needs attention" });
    await waitForCondition(() => harness.sentMessages.length === 2, "busy relay message");
    assert.equal(harness.sentMessages[1]?.options, undefined, "Pi steers untriggered messages while streaming");
    assert.equal(harness.userMessages.length, 1, "a busy session must not get a wake prompt");
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("a wake prompt that never starts a run stops blocking later wakes after its window", { concurrency: false }, async (t) => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const { cleanup } = await setupClients();
  const realNow = Date.now.bind(Date);
  let offset = 0;
  t.mock.method(Date, "now", () => realNow() + offset);
  const harness = createExtensionHarness("unstarted-wake", { hasUI: true, isIdle: () => true });
  const relay = (message: string) => harness.pi.events.emit("subagent:control-intercom", { to: "unstarted-wake", message });
  try {
    piIntercomExtension(harness.pi as never, "1.1.0");
    await harness.emitLifecycle("session_start");

    // An input handler can handle the wake prompt, so no agent_start follows it.
    relay("first");
    await waitForCondition(() => harness.sentMessages.length === 1, "first relay message");
    relay("second");
    await waitForCondition(() => harness.sentMessages.length === 2, "second relay message");
    assert.equal(harness.userMessages.length, 1, "a recent wake may still be starting");

    offset += 10_001;
    relay("third");
    await waitForCondition(() => harness.sentMessages.length === 3, "third relay message");
    assert.equal(harness.userMessages.length, 2, "an expired wake must not block the next one");
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("async ask can be replied to later from the single pending ask fallback", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const replyTracker = new ReplyTracker();

  try {
    const askId = "ask-later";
    const askPromise = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
    const replyPromise = waitForReply(planner, askId);

    const delivered = await planner.send(orchestrator.sessionId!, {
      messageId: askId,
      text: "Need an answer later.",
      expectsReply: true,
    });
    assert.equal(delivered.delivered, true);

    const [from, message] = await askPromise;
    replyTracker.recordIncomingMessage(from, message, Date.now());

    const target = replyTracker.resolveReplyTarget({}, Date.now());
    const sent = await orchestrator.send(target.from.id, {
      text: "Answering later worked.",
      replyTo: target.message.id,
    });
    assert.equal(sent.delivered, true);
    replyTracker.markReplied(target.message.id);

    const reply = await replyPromise;
    assert.equal(reply.message.content.text, "Answering later worked.");
    assert.equal(reply.message.replyTo, askId);
  } finally {
    await cleanup();
  }
});

test("presence carries context usage to peers, and an explicit null clears a stale value", { concurrency: false }, async () => {
  // Peers should see each other's live context-window usage without a separate
  // query, and a post-compaction null must CLEAR the value rather than leave a
  // stale-high percentage frozen in the list.
  const { planner, orchestrator, cleanup } = await setupClients();
  try {
    planner.updatePresence({ contextPct: 50, contextTokens: 100000, contextWindow: 200000 });
    // Flush barrier: a round-trip on planner's OWN socket guarantees the broker
    // processed the presence (FIFO per socket) before the peer probes.
    await planner.send(orchestrator.sessionId!, { text: "flush" });
    let sessions = await orchestrator.listSessions();
    let p = sessions.find(s => s.id === planner.sessionId);
    assert.equal(p?.contextPct, 50);
    assert.equal(p?.contextTokens, 100000);
    assert.equal(p?.contextWindow, 200000);

    // Post-compaction: null contextPct/tokens must CLEAR (not freeze the old %).
    planner.updatePresence({ contextPct: null, contextTokens: null });
    await planner.send(orchestrator.sessionId!, { text: "flush" });
    sessions = await orchestrator.listSessions();
    p = sessions.find(s => s.id === planner.sessionId);
    assert.equal(p?.contextPct, undefined, "null contextPct must CLEAR the field, not freeze the old value");
    assert.equal(p?.contextTokens, undefined);
    // contextWindow (the denominator, not nulled here) is retained.
    assert.equal(p?.contextWindow, 200000);
  } finally {
    await cleanup();
  }
});

test("public send infers a reply from the sole pending ask, resolves the waiter, and dismisses it", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("infer-send-worker");

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(orchestrator, "infer-send-worker");

    const askId = "infer-ask-1";
    assert.equal((await planner.send(worker.id, { messageId: askId, text: "What's next?", expectsReply: true })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));

    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const replyReceived = waitForReply(planner, askId);
    const result = await intercomTool.execute("infer-send", {
      action: "send",
      to: "planner",
      message: "Ship it.",
    }, new AbortController().signal, undefined, harness.ctx);

    assert.notEqual(result.details?.error, true);
    assert.equal(result.details?.delivered, true);
    assert.equal(result.details?.replyTo, askId);
    assert.match(result.content[0]?.text ?? "", /Reply sent to planner \(inferred from pending ask\)/);

    const reply = await replyReceived;
    assert.equal(reply.message.content.text, "Ship it.");
    assert.equal(reply.message.replyTo, askId);

    const sentEntry = harness.entries.find((entry) => entry.type === "intercom_sent");
    assert.equal((sentEntry?.data as { message: { replyTo?: string } }).message.replyTo, askId);

    const pending = await intercomTool.execute("pending-after-infer", { action: "pending" }, new AbortController().signal, undefined, harness.ctx);
    assert.equal(pending.content[0]?.text, "No unresolved inbound asks.");
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("an intentional unrelated public notification during a sole pending ask is still inferred as its reply", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("notify-during-ask-worker");

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(orchestrator, "notify-during-ask-worker");

    const askId = "notify-ask-1";
    assert.equal((await planner.send(worker.id, { messageId: askId, text: "Can you take this task?", expectsReply: true })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));

    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const replyReceived = waitForReply(planner, askId);
    // Unrelated to the ask's content — proves the accepted trade-off: any public
    // send to the sole pending asker is reclassified as its answer.
    const result = await intercomTool.execute("notify-during-ask", {
      action: "send",
      to: "planner",
      message: "Deploying build 42 now.",
    }, new AbortController().signal, undefined, harness.ctx);

    assert.equal(result.details?.replyTo, askId);
    assert.match(result.content[0]?.text ?? "", /inferred from pending ask/);
    const reply = await replyReceived;
    assert.equal(reply.message.content.text, "Deploying build 42 now.");
    assert.equal(reply.message.replyTo, askId);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("confirmSend still gates an inferred reply; cancellation preserves the pending ask", { concurrency: false }, async () => {
  await withConfirmSendEnabled(async () => {
    const { planner, orchestrator, cleanup } = await setupClients();
    const { default: piIntercomExtension } = await import("./index.ts");
    const confirmCalls: Array<[string, string]> = [];
    const harness = createExtensionHarness("confirm-infer-worker", {
      hasUI: true,
      ui: {
        confirm: async (title: string, text: string) => {
          confirmCalls.push([title, text]);
          return false;
        },
      },
    });

    try {
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      const worker = await waitForSessionByName(orchestrator, "confirm-infer-worker");

      const askId = "confirm-infer-ask-1";
      assert.equal((await planner.send(worker.id, { messageId: askId, text: "Ready?", expectsReply: true })).delivered, true);
      await new Promise((resolve) => setTimeout(resolve, 50));

      const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
      const result = await intercomTool.execute("confirm-infer", {
        action: "send",
        to: "planner",
        message: "Yes, ready.",
      }, new AbortController().signal, undefined, harness.ctx);

      assert.equal(confirmCalls.length, 1);
      assert.equal(result.content[0]?.text, "Message cancelled by user");
      assert.equal(result.details?.delivered, undefined);

      const pending = await intercomTool.execute("pending-after-cancel", { action: "pending" }, new AbortController().signal, undefined, harness.ctx);
      assert.match(pending.content[0]?.text ?? "", /confirm-infer-ask-1/);
    } finally {
      await harness.emitLifecycle("session_shutdown");
      await cleanup();
    }
  });
});

test("the intercom send tool preserves remote roster ambiguity without relaying (I2H-reviewer-7)", { concurrency: false, skip: process.platform === "win32" }, async () => {
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("relay-ambiguity-worker");
  const temp = mkdtempSync(path.join(tmpdir(), "pi-intercom-relay-ambiguity-"));
  const commands = path.join(temp, "ssh-commands");
  const herdr = path.join(temp, "herdr");
  const ssh = path.join(temp, "ssh");
  const roster = JSON.stringify({ ok: true, sessions: [{ name: "reviewer", id: "first" }, { name: "Reviewer", id: "second" }] });
  let cleanup: (() => Promise<void>) | undefined;
  try {
    writeFileSync(herdr, "#!/bin/sh\nprintf '%s\\n' '[]'\n", { mode: 0o755 });
    writeFileSync(ssh, `#!/bin/sh\nprintf '%s\\n' "$6" >> ${JSON.stringify(commands)}\ncase "$6" in\n  *' list --json') printf '%s\\n' '${roster}' ;;\n  *' relay '*) printf '%s\\n' '{"ok":true}' ;;\n  *) exit 1 ;;\nesac\n`, { mode: 0o755 });
    cleanup = (await setupClients()).cleanup;
    await withEnv("HERDR_BIN_PATH", herdr, () => withEnv("PATH", `${temp}${path.delimiter}${process.env.PATH ?? ""}`, async () => {
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      const tool = harness.tools.find(({ name }) => name === "intercom")!;
      const sent = await tool.execute("relay-ambiguous-tool-send", {
        action: "send", to: "reviewer@workstation", message: "Must not reach either peer",
      }, new AbortController().signal, undefined, harness.ctx);
      assert.deepEqual({ details: sent.details, calls: readFileSync(commands, "utf8").trim().split("\n"), sent: harness.entries.filter(({ type }) => type === "intercom_sent") }, {
        details: { error: true, crossMachine: false, code: "E_RELAY_TARGET_AMBIGUOUS" }, calls: ["pi-intercom list --json"], sent: [],
      });
    }));
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup?.();
    rmSync(temp, { recursive: true, force: true });
  }
});

test("confirmSend decline blocks explicit cross-machine transport after fail-closed validation", { concurrency: false }, async () => {
  await withConfirmSendEnabled(async () => {
    const { cleanup } = await setupClients();
    const { default: piIntercomExtension } = await import("./index.ts");
    const temp = mkdtempSync(path.join(repoDir, ".cross-machine-confirm-"));
    const marker = path.join(temp, "transport-called");
    const herdr = path.join(temp, "herdr");
    const previousHerdrBin = process.env.HERDR_BIN_PATH;
    writeFileSync(herdr, `#!/bin/sh\ntouch ${JSON.stringify(marker)}\nexit 1\n`);
    chmodSync(herdr, 0o755);
    process.env.HERDR_BIN_PATH = herdr;
    const confirmCalls: Array<[string, string]> = [];
    const harness = createExtensionHarness("cross-machine-confirm-worker", {
      hasUI: true,
      ui: {
        confirm: async (title: string, text: string) => {
          confirmCalls.push([title, text]);
          return false;
        },
      },
    });

    try {
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;

      const unsupported = await intercomTool.execute("remote-unsupported", {
        action: "send",
        to: "reviewer@workstation",
        message: "hello",
        attachments: [{ type: "snippet", name: "note", content: "body" }],
      }, new AbortController().signal, undefined, harness.ctx);
      assert.equal(unsupported.details?.error, true);

      const malformed = await intercomTool.execute("remote-malformed", {
        action: "send",
        to: "review er@workstation",
        message: "hello",
      }, new AbortController().signal, undefined, harness.ctx);
      assert.equal(malformed.details?.error, true);

      const remoteAsk = await intercomTool.execute("remote-ask", {
        action: "ask",
        to: "reviewer@workstation",
        message: "hello?",
      }, new AbortController().signal, undefined, harness.ctx);
      assert.equal(remoteAsk.details?.error, true);
      assert.match(remoteAsk.content[0]?.text ?? "", /Use send to reviewer@workstation/);
      assert.equal(confirmCalls.length, 0);

      const declined = await intercomTool.execute("remote-declined", {
        action: "send",
        to: "reviewer@workstation",
        message: "hello",
      }, new AbortController().signal, undefined, harness.ctx);
      assert.equal(declined.content[0]?.text, "Message cancelled by user");
      assert.equal(confirmCalls.length, 1);
      assert.match(confirmCalls[0]![1], /reviewer@workstation/);
      assert.equal(existsSync(marker), false);
    } finally {
      await harness.emitLifecycle("session_shutdown");
      await cleanup();
      if (previousHerdrBin === undefined) delete process.env.HERDR_BIN_PATH;
      else process.env.HERDR_BIN_PATH = previousHerdrBin;
      rmSync(temp, { recursive: true, force: true });
    }
  });
});

test("contact_supervisor progress_update stays unthreaded despite a pending ask; a later inferred send resolves it", { concurrency: false }, async () => {
  const { orchestrator, cleanup } = await setupClients();

  try {
    await withChildOrchestratorEnv({
      orchestratorTarget: "orchestrator",
      runId: "aa11bb22",
      agent: "worker",
      index: "0",
      sessionName: "subagent-worker-aa11bb22-1",
    }, async () => {
      const { default: piIntercomExtension } = await import("./index.ts");
      const harness = createExtensionHarness("subagent-worker-aa11bb22-1");
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      const worker = await waitForSessionByName(orchestrator, "subagent-worker-aa11bb22-1");

      const askId = "boundary-ask-1";
      assert.equal((await orchestrator.send(worker.id, { messageId: askId, text: "Any blockers?", expectsReply: true })).delivered, true);
      await new Promise((resolve) => setTimeout(resolve, 50));

      const supervisorTool = harness.tools.find((tool) => tool.name === "contact_supervisor")!;
      const updateReceived = once(orchestrator, "message") as Promise<[SessionInfo, Message]>;
      const updateResult = await supervisorTool.execute("update-1", { reason: "progress_update", message: "Still working." }, new AbortController().signal, undefined, harness.ctx);
      const [, updateMessage] = await updateReceived;
      assert.notEqual(updateResult.details?.error, true);
      assert.equal(updateMessage.replyTo, undefined);

      const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
      const pendingAfterUpdate = await intercomTool.execute("pending-after-update", { action: "pending" }, new AbortController().signal, undefined, harness.ctx);
      assert.match(pendingAfterUpdate.content[0]?.text ?? "", /boundary-ask-1/);

      const replyReceived = waitForReply(orchestrator, askId);
      const sendResult = await intercomTool.execute("infer-after-update", { action: "send", to: "orchestrator", message: "No blockers." }, new AbortController().signal, undefined, harness.ctx);
      assert.equal(sendResult.details?.replyTo, askId);
      const reply = await replyReceived;
      assert.equal(reply.message.replyTo, askId);

      await harness.emitLifecycle("session_shutdown");
    });
  } finally {
    await cleanup();
  }
});

test("caller-supplied replyTo takes precedence over inference and skips the inferred result text", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("precedence-worker");

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(orchestrator, "precedence-worker");

    const inferableAskId = "precedence-inferable-ask";
    assert.equal((await planner.send(worker.id, { messageId: inferableAskId, text: "Sole pending ask", expectsReply: true })).delivered, true);
    // A second, distinct pending ask that the caller explicitly targets below —
    // it must be a real ask (broker rejects a replyTo that isn't a pending ask;
    // see "broker rejects unknown replyTo values..."), and it proves the explicit
    // choice isn't just whatever inference would have picked.
    const explicitReplyTo = "precedence-explicit-target";
    assert.equal((await planner.send(worker.id, { messageId: explicitReplyTo, text: "Explicit target ask", expectsReply: true })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));

    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const replyReceived = waitForReply(planner, explicitReplyTo);
    const result = await intercomTool.execute("precedence-send", {
      action: "send",
      to: "planner",
      message: "Explicit wins.",
      replyTo: explicitReplyTo,
    }, new AbortController().signal, undefined, harness.ctx);

    assert.equal(result.details?.replyTo, explicitReplyTo);
    assert.equal(result.content[0]?.text, "Message sent to planner");
    const reply = await replyReceived;
    assert.equal(reply.message.replyTo, explicitReplyTo);

    const pending = await intercomTool.execute("pending-after-precedence", { action: "pending" }, new AbortController().signal, undefined, harness.ctx);
    assert.match(pending.content[0]?.text ?? "", /precedence-inferable-ask/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("multiple pending asks from the same sender leave a send unthreaded and preserve every ask", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("ambiguous-worker");

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(orchestrator, "ambiguous-worker");

    assert.equal((await planner.send(worker.id, { messageId: "ambiguous-ask-1", text: "First?", expectsReply: true })).delivered, true);
    assert.equal((await planner.send(worker.id, { messageId: "ambiguous-ask-2", text: "Second?", expectsReply: true })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));

    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const result = await intercomTool.execute("ambiguous-send", {
      action: "send",
      to: "planner",
      message: "Unthreaded update.",
    }, new AbortController().signal, undefined, harness.ctx);

    assert.equal(result.details?.replyTo, undefined);
    assert.equal(result.content[0]?.text, "Message sent to planner");

    const pending = await intercomTool.execute("pending-after-ambiguous", { action: "pending" }, new AbortController().signal, undefined, harness.ctx);
    assert.match(pending.content[0]?.text ?? "", /ambiguous-ask-1/);
    assert.match(pending.content[0]?.text ?? "", /ambiguous-ask-2/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("send to a disconnected named session says the message is waiting in the mailbox, not sent", { concurrency: false }, async () => {
  const { orchestrator, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("queued-sender");
  const offline = new IntercomClient();

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await waitForSessionByName(orchestrator, "queued-sender");
    await offline.connect({ name: "offline-target", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() });
    await waitForSessionByName(orchestrator, "offline-target");
    await offline.disconnect();

    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const result = await intercomTool.execute("queued-send", {
      action: "send",
      to: "offline-target",
      message: "For when you are back.",
    }, new AbortController().signal, undefined, harness.ctx);

    assert.equal(result.details?.delivery, "queued");
    assert.equal(result.content[0]?.text, 'Session "offline-target" is not connected. The message is waiting in the broker mailbox until that session reconnects.');
  } finally {
    await offline.disconnect().catch(() => undefined);
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("late lifecycle events ignore a disposed session context", { concurrency: false }, async () => {
  // turn_end reads the event ctx only under human-first.
  await withIntercomConfig({ busyDelivery: "human-first" }, async () => {
    const { default: piIntercomExtension } = await import("./index.ts");
    const harness = createExtensionHarness("stale-lifecycle");
    piIntercomExtension(harness.pi as never);
    const staleContext = {
      get sessionManager() { throw new Error("ctx is stale"); },
      get hasUI() { throw new Error("ctx is stale"); },
    };

    try {
      await harness.emitLifecycle("session_start");
      for (const event of ["turn_start", "agent_start", "turn_end"]) {
        await harness.emitLifecycle(event, {}, staleContext);
      }
    } finally {
      await harness.emitLifecycle("session_shutdown");
    }
  });
});

test("a message reaching a session whose context went stale reports an expired receipt", { concurrency: false }, async () => {
  const { planner, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  let sessionId = "stale-receiver-session";
  const harness = createExtensionHarness("stale-receiver", { sessionId: () => sessionId });
  const receipts: string[] = [];
  const unsubscribe = planner.onMessageReceipt((_from, receipt) => {
    if (receipt.messageId === "stale-receiver-message") receipts.push(receipt.status);
  });

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const target = await waitForSessionByName(planner, "stale-receiver");
    sessionId = "stale-receiver-replaced";
    // Not awaited: the expired receipt is the outcome under test; the broker turns it into a refused delivery.
    void planner.send(target.id, { messageId: "stale-receiver-message", text: "Dropped" }).catch(() => undefined);
    await waitForCondition(() => receipts.includes("expired"), "stale-context expired receipt");
    assert.equal(harness.sentMessages.length, 0);
  } finally {
    unsubscribe();
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("an expired pending ask is not inferred; the send remains ordinary", { concurrency: false }, async () => {
  await withAskTimeoutMs(50, async () => {
    const { planner, orchestrator, cleanup } = await setupClients();
    const { default: piIntercomExtension } = await import("./index.ts");
    const harness = createExtensionHarness("expiry-worker");

    try {
      piIntercomExtension(harness.pi as never);
      await harness.emitLifecycle("session_start");
      const worker = await waitForSessionByName(orchestrator, "expiry-worker");

      assert.equal((await planner.send(worker.id, { messageId: "expiry-ask-1", text: "Answer soon?", expectsReply: true })).delivered, true);
      await new Promise((resolve) => setTimeout(resolve, 150));

      const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
      const result = await intercomTool.execute("expiry-send", {
        action: "send",
        to: "planner",
        message: "Unrelated now.",
      }, new AbortController().signal, undefined, harness.ctx);

      assert.equal(result.details?.replyTo, undefined);
      assert.equal(result.content[0]?.text, "Message sent to planner");
    } finally {
      await harness.emitLifecycle("session_shutdown");
      await cleanup();
    }
  });
});

test("intercom ask fails fast when the target is not connected", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("offline-ask-worker");

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    await waitForSessionByName(orchestrator, "offline-ask-worker");
    const disconnectedId = planner.sessionId!;
    await planner.disconnect();

    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 250);
    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const result = await intercomTool.execute("ask-offline", {
      action: "ask",
      to: disconnectedId,
      message: "This must not wait in the disconnected mailbox.",
    }, controller.signal, undefined, harness.ctx);
    clearTimeout(timeout);

    assert.match(result.content[0]?.text ?? "", /not currently connected/i);
    assert.equal(result.details?.error, true);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("send falls back to an exact stored ID or name for a disconnected asker but never guesses from an ID prefix", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("disconnected-asker-worker");

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(orchestrator, "disconnected-asker-worker");

    const askId = "disconnected-ask-1";
    const originalPlannerId = planner.sessionId!;
    assert.equal((await planner.send(worker.id, { messageId: askId, text: "Any concerns before I disconnect?", expectsReply: true })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));
    await planner.disconnect();

    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;

    const prefixResult = await intercomTool.execute("send-prefix", {
      action: "send",
      to: originalPlannerId.slice(0, 8),
      message: "Should not infer from a bare prefix.",
    }, new AbortController().signal, undefined, harness.ctx);
    assert.doesNotMatch(prefixResult.content[0]?.text ?? "", /inferred from pending ask/);
    assert.equal(prefixResult.details?.replyTo, undefined);

    const pendingAfterPrefix = await intercomTool.execute("pending-after-prefix", { action: "pending" }, new AbortController().signal, undefined, harness.ctx);
    assert.match(pendingAfterPrefix.content[0]?.text ?? "", /disconnected-ask-1/);

    const replacement = new IntercomClient();
    const queuedReply = waitForReply(replacement, askId);

    const exactResult = await intercomTool.execute("send-exact-id", {
      action: "send",
      to: originalPlannerId,
      message: "Reconnect and see this.",
    }, new AbortController().signal, undefined, harness.ctx);
    assert.match(exactResult.content[0]?.text ?? "", /inferred from pending ask/);
    assert.equal(exactResult.details?.replyTo, askId);

    await replacement.connect({ name: "planner", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() });
    const queuedMessage = await queuedReply;
    assert.equal(queuedMessage.message.replyTo, askId);

    const pendingAfterExact = await intercomTool.execute("pending-after-exact-id", { action: "pending" }, new AbortController().signal, undefined, harness.ctx);
    assert.equal(pendingAfterExact.content[0]?.text, "No unresolved inbound asks.");

    await replacement.disconnect().catch(() => undefined);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

test("failed delivery from an inferred reply preserves the pending ask", { concurrency: false }, async () => {
  const { planner, orchestrator, cleanup } = await setupClients();
  const impostor = new IntercomClient();
  const { default: piIntercomExtension } = await import("./index.ts");
  const harness = createExtensionHarness("delivery-failure-worker");

  try {
    piIntercomExtension(harness.pi as never);
    await harness.emitLifecycle("session_start");
    const worker = await waitForSessionByName(orchestrator, "delivery-failure-worker");

    const askId = "delivery-failure-ask-1";
    assert.equal((await planner.send(worker.id, { messageId: askId, text: "Ping before disconnect", expectsReply: true })).delivered, true);
    await new Promise((resolve) => setTimeout(resolve, 50));
    await planner.disconnect();

    await impostor.connect({ name: "planner", cwd: repoDir, model: "test-model", pid: process.pid, startedAt: Date.now(), lastActivity: Date.now() });
    await impostor.disconnect();

    const intercomTool = harness.tools.find((tool) => tool.name === "intercom")!;
    const result = await intercomTool.execute("send-ambiguous-disconnected", {
      action: "send",
      to: "planner",
      message: "Should not deliver.",
    }, new AbortController().signal, undefined, harness.ctx);

    assert.equal(result.details?.delivered, false);
    assert.equal(result.details?.delivery, "failed");
    assert.equal(result.details?.code, "E_AMBIGUOUS_TARGET");
    assert.equal(result.details?.retryable, false);
    assert.equal(result.details?.outcomeKnown, true);
    assert.match(result.content[0]?.text ?? "", /Multiple disconnected sessions named/);

    const pending = await intercomTool.execute("pending-after-failure", { action: "pending" }, new AbortController().signal, undefined, harness.ctx);
    assert.match(pending.content[0]?.text ?? "", /delivery-failure-ask-1/);
  } finally {
    await harness.emitLifecycle("session_shutdown");
    await cleanup();
  }
});

function freezeRendererFixture<T>(value: T): T {
  if (value && typeof value === "object") {
    for (const child of Object.values(value)) freezeRendererFixture(child);
    Object.freeze(value);
  }
  return value;
}

function rendererMessage(id?: string): Parameters<MessageRenderer>[0] {
  return freezeRendererFixture({
    role: "custom", customType: "intercom_message", content: "unchanged synthetic context", display: true, timestamp: 0,
    details: {
      from: { id: "synthetic-sender", name: "synthetic", cwd: "/synthetic", model: "test", pid: 1, startedAt: 0, lastActivity: 0 },
      message: { ...(id === undefined ? {} : { id }), timestamp: 0, content: { text: "Preview " + "long body words ".repeat(40) + "RENDERER_TAIL" } },
      replyCommand: "intercom reply",
    },
  });
}

function rendererClick(component: Component, y = 0) {
  const event: TuiMouseEvent = { type: "click", button: "left", x: 4, y, screenX: 4, screenY: y + 1, width: 100, height: component.render(100).length, shift: false, alt: false, ctrl: false, clickCount: 1 };
  return component.handleMouse?.(event);
}

function rendererExpanded(component: Component): boolean {
  return component.render(100).join("\n").includes("RENDERER_TAIL");
}

async function registeredIntercomRenderer() {
  const { default: factory } = await import("./index.ts");
  const harness = createExtensionHarness();
  factory(harness.pi as never);
  const renderer = harness.messageRenderers.get("intercom_message");
  assert.ok(renderer, "official factory registered the renderer");
  return { harness, renderer };
}

test("registered inline renderer retains local choice across child rebuild and resize without mutating frozen details", async () => {
  const { renderer, harness } = await registeredIntercomRenderer();
  const message = rendererMessage();
  const snapshot = structuredClone(message);
  const child = renderer(message, { expanded: false, outputPad: 1 }, renderTheme as never)!;
  assert.ok(child instanceof InlineMessageComponent);
  rendererClick(child, 1);
  const rebuilt = renderer(message, { expanded: false, outputPad: 1 }, renderTheme as never)!;
  assert.equal(rendererExpanded(rebuilt), true, "same outer message retains local expansion after callback rebuild");
  for (const width of [1, 2, 30, 120]) rebuilt.render(width);
  rebuilt.invalidate();
  assert.equal(rendererExpanded(rebuilt), true);
  assert.deepEqual(message, snapshot);
  assert.deepEqual(harness.entries, []);
  assert.deepEqual(harness.sentMessages, []);
});

test("registered inline renderer resets local choice permanently on rapid global false true false callbacks", async () => {
  const { renderer } = await registeredIntercomRenderer();
  const message = rendererMessage();
  const child = renderer(message, { expanded: false, outputPad: 1 }, renderTheme as never)!;
  rendererClick(child);
  // Deliberately do not render either callback result between the global changes.
  renderer(message, { expanded: true, outputPad: 1 }, renderTheme as never);
  const collapsed = renderer(message, { expanded: false, outputPad: 1 }, renderTheme as never)!;
  assert.equal(rendererExpanded(collapsed), false, "final global false clears the old local expansion");
  rendererClick(collapsed);
  assert.equal(rendererExpanded(renderer(message, { expanded: false, outputPad: 1 }, renderTheme as never)!), true, "new local choice survives rebuild after the reset");
  renderer(message, { expanded: true, outputPad: 1 }, renderTheme as never);
  const expanded = renderer(message, { expanded: true, outputPad: 1 }, renderTheme as never)!;
  rendererClick(expanded);
  assert.equal(rendererExpanded(renderer(message, { expanded: true, outputPad: 1 }, renderTheme as never)!), false, "local collapse is independent of global true");
  renderer(message, { expanded: false, outputPad: 1 }, renderTheme as never);
  assert.equal(rendererExpanded(renderer(message, { expanded: true, outputPad: 1 }, renderTheme as never)!), true, "global round trip also clears local collapse");
});

test("registered inline renderer isolates outer messages with duplicate or missing envelope ids and factory runtimes", async () => {
  const { renderer } = await registeredIntercomRenderer();
  const otherRuntime = await registeredIntercomRenderer();
  for (const id of ["duplicate-id", undefined]) {
    const a = rendererMessage(id);
    const b = rendererMessage(id);
    const childA = renderer(a, { expanded: false, outputPad: 1 }, renderTheme as never)!;
    const childB = renderer(b, { expanded: false, outputPad: 1 }, renderTheme as never)!;
    rendererClick(childA, 2);
    assert.equal(rendererExpanded(childA), true, `${id}: A expands`);
    assert.equal(rendererExpanded(childB), false, `${id}: B stays collapsed`);
    assert.equal(rendererExpanded(renderer(b, { expanded: false, outputPad: 1 }, renderTheme as never)!), false);
    assert.equal(rendererExpanded(otherRuntime.renderer(a, { expanded: false, outputPad: 1 }, renderTheme as never)!), false, "another factory does not inherit A's choice");
    assert.equal(rendererExpanded(renderer(a, { expanded: false, outputPad: 1 }, renderTheme as never)!), true);
  }
  assert.equal(rendererExpanded(renderer(rendererMessage(), { expanded: true, outputPad: 1 }, renderTheme as never)!), true, "new outer message starts with current global value");
});

test("registered inline renderer follows real CustomMessageComponent rebuild and no-frame global reset lifecycle", async () => {
  const { renderer } = await registeredIntercomRenderer();
  // Use the real host wrapper; only its palette is synthetic.
  const { CustomMessageComponent, Theme } = await import("@earendil-works/pi-coding-agent");
  const sdkDist = path.dirname(fileURLToPath(import.meta.resolve("@earendil-works/pi-coding-agent")));
  const { setThemeInstance } = await import(pathToFileURL(path.join(sdkDist, "modes/interactive/theme/theme.js")).href);
  // Built-in theme parsing in the locked SDK requires a separately registered
  // color resolver. This test uses a real in-memory Theme and restores globals.
  const keys = [Symbol.for("@earendil-works/pi-coding-agent:theme"), Symbol.for("@mariozechner/pi-coding-agent:theme")];
  const previous = keys.map((key) => Object.getOwnPropertyDescriptor(globalThis, key));
  const palette = { toolTitle: 32, text: 33, muted: 34, dim: 35, thinkingXhigh: 36 };
  setThemeInstance(new Theme(palette as never, { selectedBg: 0 } as never, "256color"));
  try {
    const message = rendererMessage();
    const snapshot = structuredClone(message);
    let child: Component | undefined;
    const children: Component[] = [];
    const capture: MessageRenderer = (entry, options, theme) => {
      child = renderer(entry, options, theme);
      assert.ok(child instanceof InlineMessageComponent, "host uses the actual registered inline child");
      children.push(child);
      return child;
    };
    const host = new CustomMessageComponent(message, capture);
    assert.ok(child);
    rendererClick(child, 1);
    host.setOutputPad(2);
    assert.equal(rendererExpanded(host), true, "outputPad rebuild preserves local choice");
    assert.notEqual(children[0], children[1], "real host actually rebuilt its child");
    const beforeTheme = host.render(100).join("\n");
    setThemeInstance(new Theme({ ...palette, text: 97 } as never, { selectedBg: 0 } as never, "256color"));
    host.invalidate();
    assert.equal(rendererExpanded(host), true, "theme invalidation rebuild preserves choice");
    assert.notEqual(host.render(100).join("\n"), beforeTheme, "rebuilt child uses the new theme");
    host.render(32);
    assert.equal(rendererExpanded(host), true, "resize preserves choice");
    host.setExpanded(true);
    host.setExpanded(false);
    assert.equal(rendererExpanded(host), false, "two global updates without a frame discard old choice");
    host.invalidate();
    assert.equal(rendererExpanded(host), false, "discarded local expansion cannot resurrect");
    assert.deepEqual(message, snapshot);
    const reconstructed = new CustomMessageComponent(structuredClone(message), capture);
    assert.equal(rendererExpanded(reconstructed), false, "full reconstruction defaults to host global state");
  } finally {
    keys.forEach((key, index) => {
      const descriptor = previous[index];
      if (descriptor) Object.defineProperty(globalThis, key, descriptor);
      else Reflect.deleteProperty(globalThis, key);
    });
  }
});
