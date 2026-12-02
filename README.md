<p>
  <img src="banner.png" alt="pi-intercom" width="1100">
</p>

# Pi Intercom

Direct 1:1 messaging between active, Aaron-owned Pi workspaces on the same machine. Press **Alt+M** or run
`/intercom` to pick a peer, or use the `intercom` tool from the agent.

Use intercom to share an existing finding, align work that each workspace already owns, or ask a peer for a decision
it owns. Route disposable implementation, review, research, and verification to subagents, never through intercom.
An idle session is not an available delegate, and opening a new terminal does not change that rule.

Each enabled Pi session connects to a local broker. The broker lists connected sessions and routes messages to the
one you target. Messages shown inline are recorded in Pi session history. An inbound message can trigger an agent
turn; `inboundTrigger` lets you restrict or disable that behavior.

## Install

```bash
pi install npm:pi-intercom
```

Restart Pi. The extension connects to the broker on startup and registers the bundled
[Pi Intercom skill](skills/pi-intercom/SKILL.md). Use `/skill:pi-intercom` for the action and delivery rules.

To reinforce the policy in your project's `AGENTS.md`:

```xml
<pi-intercom>
Use /skill:pi-intercom to coordinate related work between active Pi workspaces Aaron runs.
Share context with send; use ask only when blocked on a decision the peer owns.
Use subagents for disposable implementation, review, research, and verification, never intercom.
</pi-intercom>
```

A session appears in `list` only after it loads the extension with `enabled` not set to `false` and registers with
its local broker. A session started before installation must restart or reload. The broker auto-starts if needed.

Use `/name` to give each workspace a meaningful target. Unnamed sessions get a runtime-only alias such as
`subagent-chat-1a2b3c4d`. That alias does not become the Pi session title shown by `pi --resume`.

## Quick Start

### From the Keyboard

Open the session list with **Alt+M** or `/intercom`. Select the peer with the arrow keys and Enter, compose your
message, then press Enter to send or Escape to cancel.

### From the Agent

Suppose Aaron has a dashboard workspace and an API schema workspace open for a shared preview. Find the schema
workspace by name and working directory, then send a finding already observed in the dashboard:

```typescript
intercom({ action: "list" })
intercom({
  action: "send",
  to: "api-schema",
  message: "FYI: the dashboard preview already displays a missing region as ‘Unknown’."
})
```

When the dashboard is blocked on a schema decision, use `ask`. The schema workspace can use `reply` in the turn
started by the ask; the dashboard receives the answer as the tool result in its original turn.

```typescript
// Dashboard workspace:
intercom({
  action: "ask",
  to: "api-schema",
  message: "Will region stay nullable in preview? This determines whether we can remove our fallback."
})
// Schema workspace:
intercom({
  action: "reply",
  message: "Keep the fallback for preview. Region stays nullable until the backfill is complete."
})
```

- [Peer workflows](skills/pi-intercom/references/peer-workflows.md) for more examples.
- [Visible peer sessions](skills/pi-intercom/references/visible-peer-sessions.md) if Aaron wants another long-lived workspace he can watch.
- [Troubleshooting](skills/pi-intercom/references/troubleshooting.md) for connectivity and delivery problems.

## Tool Reference

### `intercom`

| Parameter | Use |
| --- | --- |
| `action` | `list`, `send`, `ask`, `reply`, `pending`, or `status` |
| `to` | Target session name or ID for `send` and `ask`; a unique ID prefix also works unless it matches a session name. For `reply`, `to` is not a substitute for an exact `replyTo`. |
| `message` | Text for `send`, `ask`, or `reply` |
| `attachments` | Optional array for `send` and `ask`: `{ type, name, content, language? }`. `type` is `file`, `snippet`, or `context`; `content` is the text itself. |
| `replyTo` | Exact message ID of a live inbound ask. With `send` or `ask`, that ask must have come from the target; this field is not for threading arbitrary messages. |

If you have a new blocking question for a peer waiting on your answer, reply first, then send a separate `ask`
without `replyTo`. An `ask` with `replyTo` can be consumed as the answer to the peer's wait rather than recorded
as a new inbound ask.

| Action | Behavior |
| --- | --- |
| `list` | Shows your session and other registered sessions with name, short ID, directory, model, and live status (`idle`, `thinking`, or `tool:<name>`). |
| `send` | Reports broker delivery or failure, not whether the peer read or acted on the message. Never waits for a reply. `confirmSend: true` prompts in sessions with UI unless `replyTo` is supplied. |
| `ask` | Waits for a matching reply in the same turn, without a confirmation prompt. Defaults to 10 minutes (`PI_INTERCOM_ASK_TIMEOUT_MS` overrides it). Only one outgoing reply wait at a time; cannot target yourself. |
| `reply` | A bare `reply` answers the ask that triggered this turn. For any other ask, check `pending` and pass its exact message ID as `replyTo`. If you also supply `to`, it must match that sender. A successful reply consumes the ask. |
| `pending` | Lists unresolved inbound asks with sender, message ID, elapsed time, and preview. |
| `status` | Checks connectivity and, when connected, shows your session ID and the active session count. |

Without an exact `replyTo`, the current turn takes precedence over `to`. With no current intercom turn, `reply`
falls back to the sole unresolved inbound ask; if there are several, `to` can disambiguate only if it matches one ask.

Tool calls and results render as compact transcript rows. With `replyHint` enabled (the default), shown inbound
asks include a ready-to-use `reply` call. Inbound attachment text appears inline with the message. By default, an
idle session can start a turn on receipt. Busy UI-capable sessions (TUI/RPC) queue messages until idle. Busy
sessions with no UI (print/JSON) do not queue or show those messages and may return a busy notice for a top-level
message. A matching reply to an outgoing ask is handled as a tool result rather than starting another turn.

### `contact_supervisor`

This is a child-to-supervisor tool, not a way to assign work to peers. Native
[Subagents](https://github.com/nicobailon/pi-subagents) owns `contact_supervisor` when it supplies complete native
supervisor metadata: the supervisor channel directory, supervisor session ID, run ID, child agent, and digit-only
child index. Otherwise Intercom registers its fallback only with child bridge metadata
(`PI_SUBAGENT_ORCHESTRATOR_TARGET`, `PI_SUBAGENT_RUN_ID`, `PI_SUBAGENT_CHILD_AGENT`, and `PI_SUBAGENT_CHILD_INDEX`).
Use the reply hint for the actual transport; native Subagents escalations do not require Intercom.

| `reason` | Behavior |
| --- | --- |
| `need_decision` | Send a `message` when blocked, uncertain, or needing scope guidance or approval; wait for an answer. |
| `interview_request` | Send an `interview` with optional `message` to request multiple structured answers; wait for the response. |
| `progress_update` | Send a non-blocking `message` about meaningful progress or an unexpected discovery that changes the plan. Do not use for routine completion handoffs; return the result through Subagents. |

The Intercom bridge uses the configured ask timeout and identifies the run, agent, and child index in the incoming
message. For a blocking request that triggered this turn, use the hinted bare `reply`. To answer any other
request, check `pending` and pass its exact message ID as `replyTo`.

A bridge `interview` takes `{ title?, description?, questions }`. Each question is
`{ id, type, question, options?, context? }`, with type `single`, `multi`, `text`, `image`, or `info`. For `single`
and `multi`, supply options as labels or objects with a `label`. The supervisor replies with plain JSON or a fenced
`json` block:

```json
{
  "responses": [
    { "id": "schema", "value": "Stable" },
    { "id": "rollout_constraints", "value": "Keep the preview fallback" }
  ]
}
```

Use the exact question IDs and option labels: a string for `single`, an array of strings for `multi`, and a string
for `text` and `image`. Omit context-only `info` questions. The bridge returns the raw reply and puts a valid parsed
answer in `details.structuredReply`.

## Keyboard Shortcuts

| Key | Action |
|-----|--------|
| Alt+M | Open session list overlay |
| ↑/↓ | Navigate session list |
| Enter | Select session / Send message |
| Escape | Cancel / Close overlay |

## Config

Create `~/.pi/agent/intercom/config.json`:

```json
{
  "brokerCommand": "npx",
  "brokerArgs": ["--no-install", "tsx"],
  "confirmSend": false,
  "inboundTrigger": "always",
  "enabled": true,
  "replyHint": true,
  "status": "researching"
}
```

| Setting | Default | Description |
|---------|---------|-------------|
| `brokerCommand` | `"npx"` | Advanced trusted override for the broker executable. The default value is hardened internally to launch the resolved bundled `tsx` CLI through the current Node executable instead of resolving `npx` through `PATH`. |
| `brokerArgs` | `["--no-install", "tsx"]` | Advanced trusted arguments passed to custom `brokerCommand` before the broker script path |
| `confirmSend` | false | Show a confirmation dialog before non-reply sends from a session with UI |
| `inboundTrigger` | `"always"` | Auto-trigger policy for inbound broker messages: `"always"`, `"replies"`, or `"never"`. Local in-process subagent relay events still trigger the addressed session. |
| `enabled` | true | Enable/disable intercom entirely |
| `replyHint` | true | Include reply instruction in incoming messages |
| `status` | — | Optional custom status suffix shown after the automatic lifecycle status, for example `thinking · researching` |

If `config.json` cannot be parsed or contains an invalid value, pi-intercom logs the error and fails closed for inbound broker auto-triggering by using `inboundTrigger: "never"` until the config is fixed.

Custom broker commands are trusted local configuration: anyone who can edit this config can choose the executable used for future broker auto-spawns. For example, if you have Bun installed and want it to start the broker directly, use:

```json
{
  "brokerCommand": "bun",
  "brokerArgs": []
}
```

Pi-intercom publishes live session status automatically. Sessions register as `idle`, switch to `thinking` while the agent is running, show `tool:<name>` during tool execution, and return to `idle` on agent completion. If `status` is set in config, it is appended as context instead of replacing the lifecycle status.

By default, runtime state and config live under `~/.pi/agent/intercom`. If Pi is launched with `PI_CODING_AGENT_DIR`, pi-intercom uses `$PI_CODING_AGENT_DIR/intercom` instead, including `config.json`, broker PID/lock files, sockets, and launcher state.

## How It Works

```mermaid
graph TB
    subgraph A["Pi Session A"]
        A1[Intercom Client]
        A2[intercom tool]
        A3[UI overlays]
    end

    subgraph Broker["Intercom Broker"]
        B1[Session Registry]
        B2[Message Router]
    end

    subgraph B["Pi Session B"]
        B3[Intercom Client]
        B4[intercom tool]
        B5[UI overlays]
    end

    A1 <-->|Local Socket/Pipe| B1
    B1 --- B2
    B2 <-->|Local Socket/Pipe| B3
```

The broker is a standalone TypeScript process that manages session registration and message routing. It auto-spawns when the first intercom-enabled session needs it and exits after 5 seconds when the last connected session disconnects. Clients now reconnect automatically if the broker disappears and later comes back.

Messages use length-prefixed JSON over a local socket/pipe transport (4-byte length + JSON payload) to handle fragmentation properly. The protocol includes request correlation for session listing, explicit delivery failures, validation for malformed or out-of-order messages, a frame-size cap, per-connection local rate limiting, and no-op presence coalescing.

Session IDs are the trusted addressing key. Duplicate names remain allowed, but sends to ambiguous names fail. For
trust-sensitive flows use the peer's full session ID: `list` shows short IDs, and `status` shows the full ID for the
session where it runs. The broker owns local trust metadata such as `trustedLocal`; `peerUid` is reserved for
runtimes that can expose real peer credentials and is left unset otherwise. Client-supplied cwd/model/pid/status
are display metadata, not authentication.

Async extension work (startup, inbound flushes, reconnects, overlays, and relays) no-ops if the session shuts down or reloads before it settles.

Runtime files live at `~/.pi/agent/intercom/` by default, or `$PI_CODING_AGENT_DIR/intercom/` when `PI_CODING_AGENT_DIR` is set:
- `broker.sock` — Unix domain socket for communication (macOS/Linux only; Windows uses a named pipe instead)
- `broker-launch.vbs` — Windows helper script used to launch the broker without a console window
- `broker.pid` — Broker process ID
- `broker.spawn.lock` — Auto-spawn lock file
- `broker.port.json` — Dynamic localhost TCP endpoint, only when Windows TCP transport is explicitly enabled
- `config.json` — User configuration

## Design Decisions

**Local IPC instead of TCP.** Same-machine only by design. `pi-intercom` uses Unix sockets on macOS/Linux and a named pipe on Windows, which keeps setup simple and avoids port management. Windows TCP is available only as an explicit escape hatch with `PI_INTERCOM_TRANSPORT=tcp` (or `PI_INTERCOM_TCP=1`) for environments where named pipes are blocked. In that mode the broker binds a dynamic `127.0.0.1` port, records the endpoint plus a local secret under the intercom state dir, and requires that secret before health or registration succeeds. Health replies do not echo the secret, so a random localhost process cannot discover it through the broker protocol.

**Auto-spawn with file lock.** The broker starts on first connection and exits after 5 seconds idle. There is no daemon to manage. A spawn lock file, keyed by PID and timestamp, prevents duplicate brokers when multiple sessions start at once.

**`ask` waits client-side.** The broker routes and tracks asks for reply validation and mutual-wait prevention. The
client waits for a matching reply and returns it as the tool result instead of triggering another turn. Reply hints
show the recipient the `reply` call to use. Separately, `list` / `sessions` carry a `requestId` so a delayed
session-list reply cannot be mistaken for a newer one.

## File Structure

```
~/.pi/agent/extensions/pi-intercom/
├── package.json
├── index.ts              # Extension entry point
├── types.ts              # SessionInfo, Message, protocol types
├── config.ts             # Config loading
├── broker/
│   ├── broker.ts         # Broker process
│   ├── client.ts         # IntercomClient class
│   ├── framing.ts        # Length-prefixed JSON protocol
│   ├── paths.ts          # Platform-specific socket/pipe paths
│   ├── spawn.ts          # Auto-spawn logic with lock file
│   ├── spawn.test.ts     # Broker spawn tests
│   └── paths.test.ts     # Path resolution tests
├── ui/
│   ├── session-list.ts   # Session selection overlay
│   ├── compose.ts        # Message composition overlay
│   └── inline-message.ts # Received message display
└── skills/
    └── pi-intercom/
        ├── SKILL.md      # Bundled peer coordination skill
        └── references/   # Visible sessions, peer workflows, troubleshooting
```

## Limitations

- **Same machine only** — Uses local sockets/pipes, no network support
- **No dedicated intercom log** — Messages shown inline are recorded in Pi session history, but there is no separate intercom transcript or inbox
- **No attachments UI** — `file`, `snippet`, and `context` attachments are supported in the protocol, but not in the compose overlay
- **Only connected sessions appear** — The list shows Pi sessions that have loaded `pi-intercom` and successfully registered with the broker, not every open Pi process on the machine
- **Broker lifecycle** — The broker auto-spawns on first use and exits when idle; sessions reconnect automatically if the broker restarts
