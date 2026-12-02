# Troubleshooting Intercom

## Peer missing or message not delivered

1. Run `intercom({ action: "status" })` to check the local connection and
   `intercom({ action: "list" })` to see the registered sessions.
2. Check that both workspaces are on the same machine, with Intercom loaded and
   enabled. The local session list does not include Pi processes that have not
   registered with the broker.
3. For `Session not found`, refresh `list` and verify the peer's name and working
   directory before retrying. For ambiguous names, use the peer's full session
   ID from `status` in that workspace, or an unambiguous short ID from `list`
   for `send` and `ask`. `Cannot message the current session` means the target
   resolved to yourself.

A `send` delivery result is not confirmation that the peer has seen the
message. If delivery succeeded but there is no turn yet, the recipient may be
busy or may have restricted auto-triggering with `inboundTrigger`. Busy
UI-capable sessions (TUI/RPC) queue messages until idle. Busy sessions with no
UI (print/JSON) do not queue or show them and may send a busy notice.

## An ask is still waiting or timed out

- `Already waiting for a reply`: finish or cancel the current outgoing wait.
  Use `send` if the additional message is only an FYI.
- A mutual ask can be refused when the peer is already waiting on you. Answer
  the known pending ask first instead of opening an opposing wait.
- No reply by the configured timeout (`PI_INTERCOM_ASK_TIMEOUT_MS`; 10 minutes
  by default): verify the peer and its availability. Use `send` for information
  that can wait; do not keep reissuing a blocking ask while a peer is busy.
- If `reply` cannot find the original context, inspect `pending`. Use the exact
  message ID as `replyTo` when targeting a particular unresolved ask. A timed-out
  or already-answered ask may no longer be pending.

## Connection lost

Clients reconnect automatically if the broker goes away and comes back. If
connectivity does not return, check `status`, confirm the extension is enabled,
and check whether the local broker is running or can auto-start. After recovery,
refresh `list` before sending again.
