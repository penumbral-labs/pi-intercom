---
name: pi-intercom
description: |
  Coordinate active, Aaron-owned Pi workspaces on the same machine. Use to find
  a peer session, share context it needs, ask for a blocking decision, or reply
  to an inbound ask or an Intercom-bridged supervisor request. Use subagents
  for disposable implementation, review, research, and verification.
---

# Pi Intercom

Use intercom to coordinate related work between active workspaces Aaron runs.
Share findings you already have, align work that each workspace already owns,
or ask for a decision the other workspace owns. Route disposable implementation,
review, research, and verification to subagents, never through intercom. An idle
session is not an available delegate, and opening a terminal is not a substitute
for using a subagent.

## Find the right peer

Run `intercom({ action: "list" })` to see your session and other connected local
sessions, with names, short IDs, working directories, models, and live status
(`idle`, `thinking`, or `tool:<name>`). Confirm that the target is the workspace
involved in the work, not just a session with a convenient status. Use meaningful
names (`/name`) and prefer a stable session ID when names are ambiguous. For
`send` and `ask`, a unique ID prefix also works unless it matches a session
name. `status` checks connectivity and, when connected, shows your full session
ID and the active session count.

## Send, ask, and reply

- **`send`** shares information without waiting for an answer. Give `to` and
  `message`. The result reports broker delivery or failure, not whether the peer
  read it, acted on it, or completed work. Waiting for the broker acknowledgement
  can itself time out. If `confirmSend` is enabled, sends from sessions with UI
  prompt for confirmation unless they include `replyTo`.
- **`ask`** takes `to` and `message` and waits for a matching reply in the same
  turn, without a confirmation prompt. Use it only when blocked on the answer.
  The ask fails if no reply arrives by the timeout (10 minutes by default;
  `PI_INTERCOM_ASK_TIMEOUT_MS` overrides it in milliseconds). Only one outgoing
  reply wait is allowed per session. Don't ask yourself or start an opposing
  ask while a peer is waiting for your answer; the broker can refuse mutually
  blocking asks.
- **Attachments:** `send` and `ask` accept an `attachments` array. Each item has
  `type` (`file`, `snippet`, or `context`), `name`, `content` (the text itself,
  not a path to read), and optional `language`. Attachment text appears in the
  recipient's message.

```typescript
intercom({
  action: "send",
  to: "api-schema",
  message: "FYI: the dashboard preview already renders a missing region as ‘Unknown’."
})
```

```typescript
// Dashboard workspace, blocked on the contract owned by the schema workspace:
intercom({
  action: "ask",
  to: "api-schema",
  message: "Will region stay nullable in preview? That determines whether we can drop the dashboard fallback."
})
// Schema workspace, in the turn triggered by the ask:
intercom({ action: "reply", message: "Keep the fallback; region stays nullable until the backfill is complete." })
```

**Reply targeting:** A bare `reply` answers the ask that triggered this turn.
For any other ask, run `intercom({ action: "pending" })` to see sender, message
ID, elapsed time, and preview, then pass the exact message ID as `replyTo`.
Without `replyTo`, the current intercom turn takes precedence over `to`. If
there is no current intercom turn, `reply` falls back to the sole unresolved
inbound ask; if there are several, `to` can disambiguate only if it matches one
ask. If you supply `to` with `replyTo`, it must match the selected ask's sender.

A successful reply consumes the ask. Give a clear answer; if you need a new
blocking decision, answer first and then send a separate `ask` without `replyTo`.

**Delivery:** Messages shown inline are recorded in Pi session history. By
default, an idle recipient can start a turn on receipt. Busy UI-capable sessions
(TUI/RPC) queue messages until idle, without interrupting work. Busy sessions
with no UI (print/JSON) do not queue or show those messages; a top-level message
can get a busy notice instead (a threaded automatic answer for an `ask`).
`inboundTrigger` controls whether broker messages can start a turn (`always`,
`replies`, or `never`); `replyHint` adds a reply call to shown inbound asks by
default.

## Subagent supervisor escalation

`contact_supervisor` is for a child to contact its own supervisor, not for
assigning work to peer sessions. With complete native Subagents supervisor
metadata, Subagents owns the tool. Otherwise, Intercom registers its bridge
fallback only when child bridge metadata is present. Follow the reply hint for
the transport in use; native escalation does not require intercom.

| Reason | When to use |
| --- | --- |
| `need_decision` | Blocked, uncertain, or need approval or a scope decision. Wait for the answer. |
| `interview_request` | Need multiple structured answers in one blocking exchange. Pass an `interview` with questions. |
| `progress_update` | Share meaningful progress or a discovery that changes the plan. Does not block. |

The Intercom bridge uses the configured ask timeout and shares the one outgoing
reply wait. Its messages identify the run, agent, and child index. As supervisor,
check that identity and use the hinted bare `reply` for a blocking request that
triggered this turn. For any other request, check `pending` and pass its exact
message ID as `replyTo`. A `progress_update` does not need a reply. Return
routine completion through Subagents, not `contact_supervisor`.

For a bridge interview, reply with plain JSON or a fenced `json` block in the
provided shape: `{ "responses": [{ "id": "schema", "value": "Stable" }] }`.
Use exact question IDs and allowed option labels (one string for `single`, an
array of labels for `multi`); use strings for `text` and `image`. Omit `info`
questions. A valid parsed answer is returned in `details.structuredReply`.

## References

- [Visible peer sessions](references/visible-peer-sessions.md): terminal setup for an intentional, long-lived workspace Aaron can watch.
- [Peer workflows](references/peer-workflows.md): share a finding, compare existing observations, or align an owned milestone.
- [Troubleshooting](references/troubleshooting.md): missing sessions, delivery problems, waits, and reconnects.
