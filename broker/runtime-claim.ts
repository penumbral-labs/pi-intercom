import { readFileSync } from "node:fs";
import { getBrokerConnectTarget, type BrokerConnectTarget } from "./paths.ts";
import { probeBrokerEndpoint } from "./spawn.ts";

export async function assertNoLiveBroker(
  pidPath: string,
  resolveTarget: () => BrokerConnectTarget = getBrokerConnectTarget,
): Promise<void> {
  let target: BrokerConnectTarget;
  try {
    target = resolveTarget();
  } catch {
    // TCP startup has no endpoint to probe until there is a readable port record.
    return;
  }
  // The endpoint decides even without a valid PID record: it may belong to an
  // incompatible broker, or its PID may be invisible in this namespace.
  const state = await probeBrokerEndpoint(target);
  if (state === "absent") return;

  let pid: number | undefined;
  try {
    pid = Number.parseInt(readFileSync(pidPath, "utf8").trim(), 10);
  } catch {
    // The PID is only diagnostic.
  }
  const message = state === "broker" && pid !== undefined && Number.isSafeInteger(pid) && pid > 0
    ? `Refusing to replace live intercom broker process ${pid}`
    : "Refusing to replace an occupied intercom broker endpoint";
  throw Object.assign(new Error(message), { code: "E_BROKER_ENDPOINT_OCCUPIED" });
}
