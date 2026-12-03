import test from "node:test";
import assert from "node:assert/strict";
import path from "node:path";
import net from "node:net";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { execFile } from "node:child_process";
import { fileURLToPath, pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { assertNoLiveBroker } from "./runtime-claim.ts";
import { createMessageReader, writeMessage } from "./framing.ts";
import { INTERCOM_PROTOCOL_NAME, INTERCOM_PROTOCOL_VERSION } from "./paths.ts";
import { getTsxLoaderPath } from "./spawn.ts";

function endpointIn(directory: string): string {
  return process.platform === "win32"
    ? `\\\\.\\pipe\\pi-intercom-test-${path.basename(directory)}`
    : path.join(directory, "broker.sock");
}

function listenAsBroker(endpoint: string, version = INTERCOM_PROTOCOL_VERSION): Promise<net.Server> {
  const server = net.createServer((socket) => {
    socket.on("data", createMessageReader((message) => {
      const { requestId } = message as { requestId: string };
      writeMessage(socket, {
        type: "health_ok",
        requestId,
        protocol: INTERCOM_PROTOCOL_NAME,
        version,
      });
    }, () => socket.destroy()));
  });
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(endpoint, () => resolve(server));
  });
}

function closeServer(server: net.Server): Promise<void> {
  return new Promise((resolve) => server.close(() => resolve()));
}

test("broker startup refuses to replace a live broker that owns the endpoint", async () => {
  const directory = mkdtempSync(path.join(tmpdir(), "pi-intercom-runtime-"));
  const pidPath = path.join(directory, "broker.pid");
  const endpoint = endpointIn(directory);
  const server = await listenAsBroker(endpoint);
  try {
    writeFileSync(pidPath, `${process.pid}\n`);
    await assert.rejects(
      assertNoLiveBroker(pidPath, () => endpoint),
      new RegExp(`Refusing to replace live intercom broker process ${process.pid}`),
    );
  } finally {
    await closeServer(server);
    rmSync(directory, { recursive: true, force: true });
  }
});

test("broker startup refuses to replace a broker that answers on the endpoint when its PID is not visible", async () => {
  const directory = mkdtempSync(path.join(tmpdir(), "pi-intercom-runtime-"));
  const pidPath = path.join(directory, "broker.pid");
  const endpoint = endpointIn(directory);
  const server = await listenAsBroker(endpoint);
  try {
    // A pid from another pid namespace names no process here, so signal 0 fails with ESRCH.
    writeFileSync(pidPath, "2147483647\n");
    await assert.rejects(
      assertNoLiveBroker(pidPath, () => endpoint),
      /Refusing to replace live intercom broker process 2147483647/,
    );
  } finally {
    await closeServer(server);
    rmSync(directory, { recursive: true, force: true });
  }
});

test("broker startup ignores a PID that now belongs to a process without the broker endpoint", async () => {
  const directory = mkdtempSync(path.join(tmpdir(), "pi-intercom-runtime-"));
  const pidPath = path.join(directory, "broker.pid");
  try {
    writeFileSync(pidPath, `${process.pid}\n`);
    await assert.doesNotReject(assertNoLiveBroker(pidPath, () => endpointIn(directory)));
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("broker process leaves a live incompatible Unix endpoint and PID file untouched", { skip: process.platform === "win32" }, async () => {
  const agentDir = mkdtempSync(path.join(tmpdir(), "pi-claim-"));
  const directory = path.join(agentDir, "intercom");
  const pidPath = path.join(directory, "broker.pid");
  const endpoint = endpointIn(directory);
  mkdirSync(directory);
  const server = await listenAsBroker(endpoint, INTERCOM_PROTOCOL_VERSION + 1);
  try {
    const pidRecord = `${process.pid}\n`;
    writeFileSync(pidPath, pidRecord);
    const before = statSync(endpoint);
    await assert.rejects(promisify(execFile)(process.execPath, [
      "--import", pathToFileURL(getTsxLoaderPath()).href, fileURLToPath(new URL("./broker.ts", import.meta.url)),
    ], {
      env: { ...process.env, PI_CODING_AGENT_DIR: agentDir },
      timeout: 2_000,
    }), (error) => {
      assert.equal((error as { code?: unknown }).code, 1);
      assert.match(String((error as { stderr?: unknown }).stderr), /occupied intercom broker endpoint/i);
      return true;
    });
    assert.equal(readFileSync(pidPath, "utf8"), pidRecord);
    assert.equal(statSync(endpoint).ino, before.ino);
  } finally {
    await closeServer(server);
    rmSync(agentDir, { recursive: true, force: true });
  }
});

test("broker startup refuses an occupied endpoint that closes without replying even without a PID record", async () => {
  const directory = mkdtempSync(path.join(tmpdir(), "pi-intercom-runtime-"));
  const pidPath = path.join(directory, "broker.pid");
  const endpoint = endpointIn(directory);
  const impostor = net.createServer((socket) => {
    socket.resume();
    socket.end();
  });
  await new Promise<void>((resolve) => impostor.listen(endpoint, resolve));
  try {
    await assert.rejects(assertNoLiveBroker(pidPath, () => endpoint), { code: "E_BROKER_ENDPOINT_OCCUPIED" });
  } finally {
    await closeServer(impostor);
    rmSync(directory, { recursive: true, force: true });
  }
});

test("broker startup ignores a live PID when the endpoint record cannot be read", async () => {
  const directory = mkdtempSync(path.join(tmpdir(), "pi-intercom-runtime-"));
  const pidPath = path.join(directory, "broker.pid");
  try {
    writeFileSync(pidPath, `${process.pid}\n`);
    await assert.doesNotReject(assertNoLiveBroker(pidPath, () => {
      throw new Error("missing endpoint file");
    }));
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("broker startup tolerates absent, invalid, and stale PID files", async () => {
  const directory = mkdtempSync(path.join(tmpdir(), "pi-intercom-runtime-"));
  const pidPath = path.join(directory, "broker.pid");
  const endpoint = endpointIn(directory);
  try {
    await assert.doesNotReject(assertNoLiveBroker(pidPath, () => endpoint));
    writeFileSync(pidPath, "invalid\n");
    await assert.doesNotReject(assertNoLiveBroker(pidPath, () => endpoint));
    writeFileSync(pidPath, "2147483647\n");
    await assert.doesNotReject(assertNoLiveBroker(pidPath, () => endpoint));
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("broker startup ignores a PID file pointing at another user's process", { skip: process.platform === "win32" || process.getuid?.() === 0 }, async () => {
  const directory = mkdtempSync(path.join(tmpdir(), "pi-intercom-runtime-"));
  const pidPath = path.join(directory, "broker.pid");
  try {
    // pid 1 is owned by root, so signal 0 from a non-root user fails with EPERM.
    writeFileSync(pidPath, "1\n");
    await assert.doesNotReject(assertNoLiveBroker(pidPath, () => endpointIn(directory)));
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});
