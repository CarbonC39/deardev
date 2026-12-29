---
name: deardev
description: >-
  Use this skill whenever running inside a deardev-managed git worktree or
  session (when DEARDEV_TASK_ID or DEARDEV_TASK_TOKEN is set),
  or when asked to interact with Forgejo issues/PRs, Matrix task threads or
  standalone Matrix connections (deardev mx connect/inbox/send/ask/done/disconnect),
  Google Docs/Drive references, or host shutdown through the deardev CLI.
---

# deardev Agent Workflow

Check `DEARDEV_TASK_ID` and `DEARDEV_TASK_TOKEN` first. If either is nonempty,
use the managed workflow below. Never retry failed task credentials in standalone mode.
`DEARDEV_SOCKET` alone only selects a daemon.

## Standalone Matrix messaging

When both task variables are empty, follow only this section for Matrix requests.
Use a running Matrix-enabled daemon. No repository or Git operations are required.
For a one-off notification or question, use `deardev mx send "<text>"` or
`deardev mx ask "<question>"` directly.

1. Create a 24h binding with `deardev mx connect ["short context"]` (stdout is only the copyable connection ID; default mode is `inbox`). Pass `--codex` (optionally `--resume`) inside Codex to use native `codex queue` delivery via `CODEX_THREAD_ID` (falls back to `inbox` on failure). Add `--auto-shutdown` only if the user explicitly asked to shut down the machine after `mx done` (requires `power.allow_agent_shutdown = true`).
2. Carry the binding across shell calls with `--connection <id>`, `export DEARDEV_CONNECTION=<id>`, or `--session-key <key>`. When running under Codex (`CODEX_THREAD_ID`), Agy (`ANTIGRAVITY_CONVERSATION_ID`), or the installed Pi/OpenCode adapters (`deardev mx install`), `DEARDEV_SESSION_KEY` / session keys are bound and resolved automatically.
3. With `deardev mx install` (for `pi`, `opencode`, and `agy`) or `connect --codex`, replies are pushed or drained automatically into your session. Without an adapter, **`inbox` does not auto-wake you**: call `deardev mx inbox`, `deardev mx inbox --peek` + `--ack <seq>`, `deardev mx inbox --wait --timeout 30m`, `deardev mx watch`, or `deardev mx ask --timeout 30m "<question>"`.
4. Use `deardev mx status` to inspect the connection state, watcher attachment, unread count, and expiry (adapters report lifecycle state via `--state`, `--detail`, `--pid`, and `--up-to-seq`).
5. For single-select questions, repeat `-o "<option>"` (2 to 20 options) on `deardev mx ask` to send a Matrix poll; the first vote submits immediately, and text replies still work.
6. `send`, `ask`, and `done` can also be called one-off without a connection ID. `done` notifies and closes the binding (marking the thread root ✅ and clearing processing reactions); `disconnect` closes it without a summary. Add `--json` on any `mx` subcommand for structured output.

The daemon uses quiet Matrix reactions instead of receipt replies (`📥` queued, `👀` live-delivered/consumed, `✅` answered/done, `❌` rejected/expired). Check the inbox between milestones and before closing. For a blocking question, keep it in the connected thread so the user can reply directly in that thread. Continue with the answer in this same turn. A timeout grants no approval.

## Managed tasks

Inside a `deardev` session, you work in an isolated git worktree while the host
daemon brokers external access over a Unix socket via CLI commands (no MCP
required).

Environment variables provided by `deardev`:
- `DEARDEV_TASK_ID`: Current task identifier.
- `DEARDEV_SOCKET`: Path to the daemon IPC socket.
- `DEARDEV_TASK_TOKEN`: Per-task bearer token read automatically by `deardev` subcommands.

For full command syntax, flags, and Forgejo REST API examples, see
[cli-reference.md](./references/cli-reference.md).

## 1. Discover Full Context First

Never assume the initial prompt contains every requirement or decision. Before
editing code:

1. **Read the issue and all comments** (if the task tracks a Forgejo issue):
   ```bash
   deardev fj issue view <id>
   deardev fj issue view <id> comments
   ```
2. **Inspect linked issues and pull requests** referenced in the body or comments:
   ```bash
   deardev fj pr view <pr-id>
   deardev fj pr view <pr-id> comments
   ```
3. **Download attachments** linked on issues or comments:
   List assets via `deardev fj-api` and fetch private files with `deardev fj-download`.
4. **Pull Google Docs / Drive links** found in the prompt, issue, or comments:
   ```bash
   deardev doc pull "<google-doc-url-or-gdrive:path>" -o .deardev-docs/
   ```
   Keep downloaded reference documents out of git commits (for example under
   `.deardev-docs/`) unless the user explicitly asks to commit them.

## 2. Never Give Up Silently — Ask on Matrix

If a specification or plan is missing, requirements are ambiguous, a document
or attachment fails to fetch, or a design/scope decision needs human input:

```bash
deardev mx ask "<clear, concise question with relevant context and options>"
```

For single-select decisions, repeat `-o "<option>"` (2 to 20 options) to send a
Matrix poll:

```bash
deardev mx ask -o "Option A" -o "Option B" "<concise question>"
```

Then **stop and finish your turn cleanly**. `deardev mx ask` sends a prominent
`@mention` prompt in the task's Matrix thread and puts the task into `waiting`
state. When the user votes or replies in that Matrix thread, your session
automatically resumes with their answer.

Do not guess on destructive, irreversible, or high-impact ambiguities, and do
not silently skip missing context.

## 3. Avoid Non-Interactive `fj` Pitfalls

`deardev fj` proxies to host `fj` inside your worktree with `EDITOR=false`,
`VISUAL=false`, and `GIT_TERMINAL_PROMPT=0`. Any command that would open an
editor fails immediately.

Always supply message content explicitly:
- `deardev fj issue create "<title>" --body "<body>"` (or `--body-file <file>`)
- `deardev fj pr create "<title>" --base <base> --head <head> --body "<body>"` (or `--body-file <file>` or `-A`)
- `deardev fj issue comment <id> "<body>"` (or `--body-file <file>`)
- `deardev fj pr comment <id> "<body>"` (or `--body-file <file>`)

Note that `fj issue comment` and `fj pr comment` take positional `[BODY]` or
`--body-file`, **not** `--body`. Destructive commands (`auth`, `repo delete`,
and `pr merge` unless configured otherwise) are blocked by the daemon.

If you need to pass flags starting with `-` directly to `fj`, insert `--`:
`deardev fj -- -H forgejo.example.com pr search`.

## 4. Progress Updates and Prominent Completion

- Send occasional, high-signal updates while working (avoid noisy logs):
  ```bash
  deardev mx send "<short progress update>"
  ```
- Before reporting completion:
  1. Run relevant tests/checks and confirm they pass.
  2. Verify `git status` has no stray temp files (like `.deardev-docs/`).
  3. Commit and push your branch.
  4. Create or update the pull request with `deardev fj pr create` / `deardev fj pr edit`.
- Notify completion prominently with a concise summary and PR link:
  ```bash
  deardev mx done "<concise summary, test status, and PR link>"
  ```
  Calling `deardev mx done` sends an `@mention` completion alert in the Matrix
  thread and suppresses the daemon's duplicate fallback summary.

## 5. Safe Host Shutdown

If the user explicitly asked to shut down the machine after finishing this task,
run:

```bash
deardev shutdown
```

It automatically reads `DEARDEV_TASK_ID` and `DEARDEV_TASK_TOKEN` (or pass
`--from-task <id>` explicitly) and requests a power-guard-checked shutdown.
In standalone mode, use `deardev mx connect --auto-shutdown` or
`deardev shutdown --from-connection <connection-id> --connection-token <token>`.
Get the token from `mx connect --json`. Both commands require
`power.allow_agent_shutdown = true` and close via `mx done` with an empty inbox.
Only call it when requested by the task or user. The daemon enforces its
configured idle checks and grace-period countdown, and the user can cancel with
`!shutdown cancel` in Matrix.
