# deardev Agent CLI Reference

All commands below automatically read `DEARDEV_SOCKET`, `DEARDEV_TASK_ID`, and
`DEARDEV_TASK_TOKEN` when executed inside a `deardev`-managed session and route
requests through the daemon IPC gateway.

## Matrix Messaging (`deardev mx`)

All `mx` commands support `--json`, and `send`/`ask`/`done` accept `-` as the
message argument to read multi-line Markdown from stdin.

Mode selection:
- **Managed task mode**: active whenever **either** `DEARDEV_TASK_ID` or
  `DEARDEV_TASK_TOKEN` is set. `send`/`ask`/`done` route to `/tool/mx/*` for the
  current task thread and **never** downgrade to standalone mode.
- **Standalone mode**: active when neither env var is set. Talks to a running
  daemon with Matrix configured — **no task, repo, or git operations required**.
  Bindings last 24h.

### Managed Task Commands

#### `deardev mx send <message | ->`
Posts a quiet progress update (Markdown rendered to HTML) to the task's Matrix
thread without an `@mention` alert.

```bash
deardev mx send "Tests pass; pushing branch and opening PR."
```

#### `deardev mx ask <question | ->`
Posts a prominent question card with `@mention` to the task's Matrix thread and
marks the current execution as waiting for human input. Finish your turn cleanly
after calling this; the user's reply in the Matrix thread resumes your session.

```bash
deardev mx ask "Should the API return 404 or 204 when the item is already deleted?"
```

Pass 2 to 20 repeatable `-o` or `--option` flags to ask a single-select poll.
The first vote submits the selected option immediately. A text reply can also
answer the question. This works in managed tasks and standalone conversations,
including one-off asks, for Codex, Pi, Agy, and OpenCode.

```bash
deardev mx ask -o "404 Not Found" -o "204 No Content" "What should the API return?"
```

Multi-line example via stdin:

```bash
cat <<'EOF' | deardev mx ask -
The linked design doc could not be fetched (403 permission denied).
How would you like to proceed?
1. Grant access and tell me to retry.
2. Paste the key requirements here.
EOF
```

#### `deardev mx done <summary | ->`
Posts a prominent completion card with `@mention` to the task's Matrix thread
and marks this turn as having reported completion (preventing a duplicate
daemon fallback alert).

```bash
deardev mx done "Implemented retry backoff and added unit tests (`go test ./...` green). PR: https://forgejo.example.com/org/repo/pulls/42"
```

### Standalone Commands

Pass the binding across shell invocations with `--connection <id>`,
`export DEARDEV_CONNECTION=<id>`, or `--session-key <key>` (when
`CODEX_THREAD_ID` or `ANTIGRAVITY_CONVERSATION_ID` is present, `deardev mx`
auto-binds and resolves the session key automatically).

- **`deardev mx connect [message... | -] [--codex] [--resume] [--session-key <key>] [--agent <name>] [--pid <pid>] [--auto-shutdown] [--json]`** —
  Creates a 24h binding (optionally attaching an initial Markdown summary to the
  root card) and prints only the copyable connection ID to stdout (mode/session-key
  hint goes to stderr). Defaults to `inbox` mode. With `--codex`, validates the
  `codex` runner and binds `CODEX_THREAD_ID` + `$PWD` for native queue delivery
  (add `--resume` to also pass `--resume` to `codex queue`; falls back to
  `inbox` if queueing fails).
- **`deardev mx status [--connection <id> | --session-key <key>] [--json]`** —
  Shows the connection's public label, agent, state, watcher, unread count, and
  expiry. Adapters can report status with `--agent`, `--state`, `--detail`, and
  `--pid`. Use `--state idle --up-to-seq <seq>` to clear processing reactions
  through the last delivered sequence for the completed turn. Pi, OpenCode,
  and Agy report lifecycle state. Codex reports running on native queue delivery,
  waiting on `mx ask`, and idle on `mx done`.
- **`deardev mx install [--agent pi|opencode|agy] [--json]`** —
  Installs the bundled standalone Matrix adapters (`~/.pi/agent/extensions/deardev-mx.ts`,
  `~/.config/opencode/plugins/deardev-mx.ts`, and merges the `deardev-mx` hook into
  `~/.gemini/config/hooks.json`). Codex uses native `codex queue` and needs no adapter.
- **`deardev mx check [--json]`** —
  Verifies whether the bundled `pi`, `opencode`, and `agy` adapters are installed and up to date.
- **`deardev mx hook agy`** —
  Internal lifecycle hook command invoked by Antigravity (`PreInvocation` / `PostInvocation`)
  to drain and inject unread Matrix replies for the current `conversationId`.
- **`deardev mx inbox [--connection <id> | --session-key <key>] [--peek] [--after <seq>] [--ack <seq>] [--wait --timeout 30m] [--json]`** —
  Reads unread replies (consuming them by default). Use `--peek` + `--ack <seq>`
  for at-least-once delivery, or `--wait` to block until a reply arrives.
- **`deardev mx watch [--connection <id> | --session-key <key>] [--after <seq>] [--auto-ack] [--timeout <dur>]`** —
  Streams unread and arriving replies as NDJSON lines (`seq`, `event_id`,
  `sender`, `body`, `received_at`) until the connection closes or times out.
- **`deardev mx send <message | -> [--connection <id> | --session-key <key>] [--json]`** —
  Sends an update; works one-off without a connection ID.
- **`deardev mx ask <question | -> [--connection <id> | --session-key <key>] [--timeout 30m] [--json]`** —
  Works one-off without a connection ID. Waits for a reply (direct or in-thread)
  for up to `--timeout` (default `30m`); in plain mode, stdout contains **only**
  the answer. Repeat `-o` or `--option` 2 to 20 times for a single-select poll.
- **`deardev mx done <summary | -> [--connection <id> | --session-key <key>] [--json]`** —
  Works one-off without a connection ID. Sends the completion notification and
  closes the binding when one is active.
- **`deardev mx disconnect [--connection <id> | --session-key <key>] [--json]`** —
  Closes the binding without sending a completion message (marks the thread root
  with `🔒`).

For Codex, Pi, Antigravity (`agy`), and OpenCode, standalone inbox replies
keep 📥 until consumed or acknowledged. Watching without acknowledgement leaves
them queued. Consumption or successful Codex queue delivery changes the
reaction to 👀. In a connected thread, `mx ask` and `mx done` clear processing
reactions. `mx done` marks the thread root ✅.

```bash
# Save the connection ID (or rely on automatic session-key binding inside Codex/Agy)
CONN=$(deardev mx connect "Investigating auth timeout")
deardev mx send --connection "$CONN" "Starting investigation"
deardev mx inbox --connection "$CONN" --peek --json    # inspect without consuming
deardev mx inbox --connection "$CONN" --ack 1          # confirm consumed up to seq 1
deardev mx watch --connection "$CONN" --auto-ack       # stream NDJSON replies live
ANSWER=$(deardev mx ask --connection "$CONN" --timeout 15m "Deploy now?")
deardev mx done --connection "$CONN" "Done: $ANSWER"   # notifies and closes binding

# One-off ask with no binding required
deardev mx ask "Approve rotating the staging key?"

# Alternative to done when no summary is needed
# deardev mx disconnect --connection "$CONN"
```

## Forgejo CLI Proxy (`deardev fj`)

```bash
deardev fj [--] <fj-args...>
```

Proxies to the host's `fj` binary (v0.7.0) with:
- Working directory set to the task worktree.
- `EDITOR=false`, `VISUAL=false`, `GIT_TERMINAL_PROMPT=0` (strictly non-interactive).
- Host fallback configured via `FJ_FALLBACK_HOST`.
- Blocked subcommands: `auth`, `repo delete`, and `pr merge` (unless allowed by daemon config).

### Common Issue Commands

```bash
# View issue title/body and all comments
deardev fj issue view 42
deardev fj issue view 42 comments
deardev fj issue view 42 assignees

# Create an issue (always pass --body or --body-file)
deardev fj issue create "Fix timeout handling" --body "Details here"

# Comment on an issue (positional body or --body-file; NOT --body)
deardev fj issue comment 42 "Investigated root cause; opening PR shortly."
deardev fj issue comment 42 --body-file /tmp/comment.md

# Edit labels or title
deardev fj issue edit 42 title "Updated title"
```

### Common Pull Request Commands

```bash
# View PR details, comments, diff, files, commits, and CI status
deardev fj pr view 7
deardev fj pr view 7 comments
deardev fj pr view 7 diff
deardev fj pr view 7 files
deardev fj pr status 7

# Create a PR (always pass --body, --body-file, or -A/--autofill)
deardev fj pr create "Fix timeout handling" --base main --head fix/timeout --body-file /tmp/pr.md

# Create a draft PR (prefix title with "WIP: ")
deardev fj pr create "WIP: Prototype caching" --base main --head feat/cache --body "Initial draft."

# Comment on a PR (positional body or --body-file; NOT --body)
deardev fj pr comment 7 "Addressed review feedback in latest commit."
```

## Forgejo REST API Escape Hatch (`deardev fj-api`)

```bash
deardev fj-api <METHOD> <PATH> [--body <json> | --body-file <file | ->]
```

Sends an authenticated request through the daemon's Forgejo HTTP client and
returns the status code and response body. Use this for endpoints not exposed by
`fj` v0.7.0 (assets/attachments, reactions, inline PR review comments, etc.).

`<PATH>` is relative to the Forgejo API base (e.g. `/api/v1/repos/{owner}/{repo}/...`).
`--body` and `--body-file` are mutually exclusive; pass `--body-file -` to read
the JSON payload from stdin.

### Examples

```bash
# List attachments (assets) on an issue or PR
deardev fj-api GET /api/v1/repos/owner/repo/issues/42/assets

# List attachments on a specific comment
deardev fj-api GET /api/v1/repos/owner/repo/issues/comments/1234/assets

# Add a reaction to an issue comment
deardev fj-api POST /api/v1/repos/owner/repo/issues/comments/1234/reactions \
  --body '{"content":"eyes"}'

# Post a PR review with inline comments from stdin
cat <<'EOF' | deardev fj-api POST /api/v1/repos/owner/repo/pulls/7/reviews --body-file -
{
  "event": "COMMENT",
  "body": "Review notes",
  "comments": [
    {
      "path": "internal/foo.go",
      "new_position": 42,
      "body": "Consider handling nil here."
    }
  ]
}
EOF
```

## Forgejo Attachment Download (`deardev fj-download`)

```bash
deardev fj-download <URL> [-o <output-path>]
```

Downloads a private Forgejo attachment (such as `browser_download_url` from
the issue/comment assets API) through the daemon into the task worktree.

```bash
deardev fj-download "https://forgejo.example.com/attachments/abc-123" -o .deardev-docs/error.log
```

## Google Docs & Drive Pull (`deardev doc pull`)

```bash
deardev doc pull <google-doc-url | gdrive:path> [-o <output-path>]
```

Inside a `deardev` session (when `DEARDEV_TASK_TOKEN` is set), this routes
through the daemon's `/tool/doc/pull` endpoint using the host's `rclone`
configuration — no local credentials are required inside the worktree.

Supported reference formats:
- Google Docs / Sheets / Slides URLs (`https://docs.google.com/document/d/...`)
- Google Drive file URLs (`https://drive.google.com/file/d/...`, `https://drive.google.com/open?id=...`)
- Configured `rclone` paths (`gdrive:path/to/spec.md`)

```bash
# Export a Google Doc into .deardev-docs/
deardev doc pull "https://docs.google.com/document/d/FILE_ID/edit" -o .deardev-docs/

# Pull a file from a configured rclone remote
deardev doc pull "gdrive:specs/v2-plan.md" -o .deardev-docs/v2-plan.md
```

If a pull fails (e.g., 403 permission denied, 404 not found, unconfigured remote,
or timeout), report the error with `deardev mx ask` and finish your turn.

## Safe Host Shutdown (`deardev shutdown`)

```bash
deardev shutdown [--from-task <id> | --from-connection <id> --connection-token <token>]
```

Requests a host poweroff through the daemon's power guard. Inside a `deardev`
session, `DEARDEV_TASK_ID` and `DEARDEV_TASK_TOKEN` are read automatically so
the current task is excluded from active-task blocking checks.

Only request shutdown when explicitly authorized. For standalone Codex, Pi,
OpenCode, and Agy, use `mx connect --auto-shutdown` or get the connection ID and shutdown
token from `mx connect --json` and pass them to `shutdown`. Both require
`power.allow_agent_shutdown = true` and a running daemon. Matrix users can
arm a connection with `!shutdown` in its thread or `!shutdown after c1` in the
main room, using the connection's public label.

An armed standalone connection must close via `mx done` with an empty unread
inbox. The daemon can exempt its verified agent PID while checking for other
work, including other active connections in the same process. Pass `--pid` to
`mx connect` or let the adapter report the agent PID through `mx status`.
All idle checks still apply during the countdown. `!shutdown cancel` clears
pending shutdown requests and countdowns.
