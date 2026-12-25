# AGENTS.md

Repository guidelines for coding agents working on `deardev`.

## Project Scope

`deardev` is a single-binary Go CLI and background daemon providing thin plumbing between developers and coding agents (`codex`, `pi`, `agy`, `opencode`):
- **Session host**: lazy repo resolution, isolated git worktrees, runner adapters (`internal/runner/`).
- **Matrix thread bus**: unencrypted private room threads, commands, reactions, and standalone `deardev mx` connections (`internal/matrix/`, `internal/orchestrator/`).
- **CLI capability gateway**: Unix-socket IPC tools without MCP (`cmd/deardev/`, `internal/ipc/`, `internal/orchestrator/tools.go`).
- **Embedded agent skill**: workflow rules live in `skills/deardev/` (embedded via `skills/embed.go`), not hardcoded prompt templates in Go.

## User-Facing Text: English by Default

- **All runtime user-facing text must default to English**: Matrix cards, status/help messages, notifications, hints, CLI output/help, error messages, logs, and embedded skill docs (`skills/deardev/`).
- **Never mix Chinese and English** inside Matrix threads, cards, or CLI responses.
- Keep copy concise, plain, and scannable in mobile Matrix clients.

## Cross-Mode Consistency

Managed task threads and standalone `deardev mx` threads live in the same Matrix room and must feel like one cohesive product:

- **Use Matrix reactions for acknowledgments, not chatty receipt replies.**
  - Prefer `m.reaction` over posting extra thread messages (e.g., do not spam `"Saved to the inbox."`, `"Queued for Codex."`, or redundant per-resume `"Started with ..."` messages).
  - Keep reaction semantics uniform across managed and standalone modes (acknowledged/queued, live-injected/woken, answered, stopped, failed/expired).
- **Never silently drop user messages.**
  - If a message cannot be delivered (expired/closed connection, timed-out `ask`, unsupported attachment/edit, stale event, or rejected `!` command), give clear feedback (reaction and/or concise notice) instead of ignoring it silently.
- **Consistent thread and reply semantics.**
  - Replying in a thread should behave consistently between managed tasks and standalone `mx` connections; avoid brittle client-specific pitfalls (such as silently ignoring Matrix thread fallback replies).
- **Consistent formatting and delivery fallback.**
  - Use the same Markdown-to-HTML rendering and mention rules across managed and standalone outbound messages.
  - When live injection into a running agent fails, degrade consistently to queued/inbox delivery rather than failing hard in one mode and falling back in another.
- **Consistent behavior across all four agents (`codex`, `pi`, `agy`, `opencode`).**
  - Any user-facing `mx` / task feature should document and handle all four supported drivers cleanly without leaving hidden single-driver assumptions.

## Engineering Guardrails

- **Strict config**: `config.Load` rejects unknown TOML keys; keep `docs/config.example.toml` in sync when adding config fields.
- **Credential isolation**: Never pass host Forgejo/Matrix secrets or task tokens into untrusted child processes (`internal/childenv`).
- **No managed-to-standalone downgrade**: When `DEARDEV_TASK_ID` or `DEARDEV_TASK_TOKEN` is set, `deardev mx` must stay in managed mode and fail clearly if standalone-only subcommands are invoked.
- **Verify changes**: Run `go test ./...` before finishing.
