---
name: deardev
description: >-
  Use this skill whenever running inside a deardev-managed git worktree or
  session (when DEARDEV_TASK_ID, DEARDEV_SOCKET, or DEARDEV_TASK_TOKEN is set),
  or when asked to interact with Forgejo issues/PRs, Matrix task threads,
  Google Docs/Drive references, or host shutdown through the deardev CLI.
---

# deardev Agent Workflow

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

Then **stop and finish your turn cleanly**. `deardev mx ask` sends a prominent
`@mention` prompt in the task's Matrix thread and puts the task into `waiting`
state. When the user replies in that Matrix thread, your session automatically
resumes with their answer.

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
Only call it when requested by the task or user. The daemon enforces its
configured idle checks and grace-period countdown, and the user can cancel with
`!shutdown cancel` in Matrix.
