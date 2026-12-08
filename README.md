# deardev

A single-binary Go CLI and daemon that connects **Forgejo** (clean project archive), **Google Docs via `rclone`**, isolated **git worktrees**, **`agy` / `codex` / `opencode`** agents, a **Matrix** ops remote, and **activity-aware safe shutdown**.

## Core Workflow

1. **Keep Forgejo clean**: Write normal Issues (with Google Docs links or attachments). No YAML frontmatter, no `/cmd` comment noise, no bot status spam.
   - Editing an Issue body never triggers a run; optional `ignore_sections` headings (configured in `config.toml`) can be stripped before dispatching.
   - Regular comments are ignored as memos — unless you either react with 🚀 (`rocket`) on a chosen solution comment, or paste that comment's Forgejo URL directly into Matrix `!run`.
2. **Dispatch**: Attach the single `ai` label in Forgejo (auto-removed when picked up), or trigger from Matrix (`!run repo#42 codex` / `!run https://.../issues/42#issuecomment-8812`).
3. **Rework**: Leave native PR Review comments and click **Request Changes** in Forgejo — `deardev` resumes the agent in the same worktree and updates the PR.
4. **Ops & Sleep**: Monitor progress, stop runaway runs, inject quick supplements, or arm auto-shutdown from Matrix (`!status`, `!logs`, `!stop`, `!append`, `!steer`, `!shutdown`).

## Quick Start

```bash
go build -o ~/.local/bin/deardev ./cmd/deardev
mkdir -p ~/.config/deardev
cp docs/config.example.toml ~/.config/deardev/config.toml
# Edit ~/.config/deardev/config.toml, then verify:
deardev doctor
deardev daemon
```

For `systemd --user` and minimal NixOS `polkit` power-off rules, see [docs/nixos-setup.md](docs/nixos-setup.md).

## Matrix Ops Commands (Unencrypted Private Room)

| Command | Action |
| :--- | :--- |
| `!run <repo#issue \| comment-url> [agent] [model] [--all-comments] [--auto-shutdown]` | Dispatch an issue or specific solution comment |
| `!status` | Show active/recent tasks, system idle check, and power latch |
| `!task <id>` | Inspect branch, PR link, runner, diff stat, and errors |
| `!logs <id> [N]` | Show the last `N` lines of task logs |
| `!rework <id> [--fresh] [agent] [note]` | Rework in existing worktree (loads new PR review comments) |
| `!append <id> <note>` | Queue a follow-up turn after the current turn finishes |
| `!steer <id> <note>` | Gracefully interrupt the current turn and resume with new guidance |
| `!stop <id>` | Stop a running task (preserves worktree and session) |
| `!cleanup <id>` | Remove the local git worktree |
| `!shutdown [now \| cancel] [--force]` | Safe activity-checked shutdown (auto-arms when-idle if tasks are running) |
| `!help` | Show command reference |

## CLI Commands

```bash
deardev daemon                                    # Run background daemon
deardev status [--json]                           # Check tasks & power guard
deardev logs <task-id> [-n 50] [-f]               # View/follow task logs
deardev run <repo#issue | comment-url> [flags]    # Dispatch a task
deardev rework <task-id> [--fresh] [--agent ...]  # Trigger rework
deardev append <task-id> <message...>             # Queue gentle supplement
deardev steer <task-id> <message...>              # Interrupt and steer
deardev stop <task-id>                            # Stop running task
deardev cleanup <task-id>                         # Remove local worktree
deardev doc pull <google-doc-url | gdrive:path>   # Export Google Doc to Markdown via rclone
deardev issue new --repo <repo> [--ai]            # Draft a clean Forgejo issue in nvim
deardev shutdown [--when-idle] [--cancel] [--dry-run] [--from-task <id>]
deardev doctor                                    # Verify tools, tokens, and power setup
```
