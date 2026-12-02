# Visible peer sessions

Use an existing intercom-connected workspace when it fits. Set up another
terminal only when Aaron wants a separate, long-lived workspace he can run and
watch, such as a related repo or worktree that already has its own ongoing work.
Do not open a terminal to do one-off implementation, review, research, or
verification. Use subagents for that work.

## Prefer a cmux split

From cmux, use `cmux new-split right` so both sessions stay visible side by side.
In the new pane, switch to the intended working directory and start Pi:

```bash
cd /path/to/schema-workspace && pi
```

## Use tmux as an intentional fallback

If cmux is unavailable and Aaron still wants a separate workspace, use tmux
when installed. Use a private socket so the session does not affect an existing
tmux server:

```bash
SOCKET_DIR=$(mktemp -d "${TMPDIR:-/tmp}/pi-peer.XXXXXXXX")
SOCKET="$SOCKET_DIR/pi.sock"
SESSION=pi-api-schema
tmux -S "$SOCKET" new-session -d -s "$SESSION" -c /path/to/schema-workspace 'pi'
```

Tell Aaron the actual socket path and session name so he can attach and watch:

```bash
tmux -S "$SOCKET" attach-session -t "$SESSION"
```

In the visible Pi session, give the workspace a meaningful `/name`, such as
`api-schema`. From the other session, use `intercom({ action: "list" })` to
confirm the name and working directory before sending anything. If neither
terminal option is available, skip this setup; use existing active peers if
appropriate.
