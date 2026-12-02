# Peer workflows

These examples assume the named Pi sessions are active, Aaron-owned workspaces
with related work underway. Discover the intended peer with `list` before using
its name or ID; don't look for an idle session to give work to.

## Share a finding the other workspace can use

The dashboard workspace noticed a discrepancy while exercising its own preview.
Send the known finding and evidence to the workspace that owns the schema. No
reply is needed, and the message does not assign work.

```typescript
intercom({
  action: "send",
  to: "api-schema",
  message: "Our dashboard preview already handles null region values; this is the sample response we observed.",
  attachments: [{
    type: "snippet",
    name: "preview-response.json",
    language: "json",
    content: '{ "region": null }'
  }]
})
```

## Compare observations one workspace already has

The dashboard workspace cannot choose a preview configuration without knowing
which schema version the API workspace has already deployed. Ask that peer for
its known state, not for a fresh investigation:

```typescript
intercom({ action: "ask", to: "api-schema", message: "Which schema version is live in preview? The dashboard configuration is blocked on that version." })
```

From the turn started by that ask, the schema workspace answers in-thread:

```typescript
intercom({ action: "reply", message: "Preview is on v2. The v3 schema is only on our local branch." })
```

To answer any other ask, find its exact message ID in `pending` and pass it as
`replyTo`. The successful reply ends the wait. If there is a new blocking question
in the other direction, answer first and make a separate `ask` without `replyTo`.

## Align milestones already owned by the peers

Use `send` for a relevant change to a shared milestone, not for routine progress
or to hold a peer open until a long-running operation completes. For example,
the schema workspace can share a timing change with the dashboard workspace:

```typescript
intercom({ action: "send", to: "dashboard", message: "The preview schema cutover moved to Thursday. Until then the preview still serves v2." })
```

If neither workspace is blocked, no `ask` is needed. If a decision later blocks
one workspace, ask the peer that owns the decision a short, specific question.
