# deardev

A single-binary Go CLI and daemon that connects **Forgejo** (clean project archive), **Google Docs via `rclone`**, isolated **git worktrees**, **`agy` / `codex` / `opencode`** agents, a **Matrix** ops remote, and **activity-aware safe shutdown**.

- **Full Usage Guide (Chinese)**: [docs/usage.md](docs/usage.md)
- **Configuration Reference**: [docs/config.example.toml](docs/config.example.toml)
- **NixOS (`systemd` + `polkit`) Setup**: [docs/nixos-setup.md](docs/nixos-setup.md)

## Quick Start

```bash
go build -o ~/.local/bin/deardev ./cmd/deardev
mkdir -p ~/.config/deardev
cp docs/config.example.toml ~/.config/deardev/config.toml
# Edit ~/.config/deardev/config.toml, then verify:
deardev doctor
deardev daemon
```

## Core Workflow

1. **Keep Forgejo clean**: Write normal Issues with Google Docs links or attachments. Editing an Issue body never triggers a run; regular comments are ignored unless you react with 🚀 (`rocket`) on a chosen solution comment or paste that comment's URL into Matrix `!run`.
2. **Custom Prompt Templates**: Define your own Go `text/template` foreman prompts in `[prompts]` / `[prompts.presets]` (using `{{.Goal}}`, `{{.Docs}}`, `{{.Branch}}`, `{{.WorktreePath}}`, etc.), selectable via global/repo defaults, Forgejo `[forgejo.label_templates]` (e.g. `ai:foreman`), or Matrix `-t <preset>`.
3. **Rework**: Leave native Forgejo PR Review comments and click **Request Changes** — `deardev` resumes the agent in the same worktree and pushes updates to the PR.
4. **Ops & Sleep**: Use Matrix for live status, logs, immediate follow-ups (`!append`), steering (`!steer`), emergency stop (`!stop`), or arming safe shutdown (`!shutdown` / `!shutdown after <id>`).

## Matrix Ops Commands (Unencrypted Private Room)

| Command | Action |
| :--- | :--- |
| `!run <repo#issue \| comment-url> [agent] [model] [-t <preset>] [--all-comments] [--auto-shutdown]` | Dispatch an issue or specific solution comment |
| `!status` | Show active/recent tasks, system idle check, and power latch |
| `!task <id>` | Inspect branch, session ID, auto-shutdown flag, PR link, diff stat, and errors |
| `!logs <id> [N]` | Show the last `N` lines of task logs |
| `!append <id> [--after-turn] <note>` | Inject a follow-up immediately (`codex queue` or interrupt+resume), or defer with `--after-turn` |
| `!steer <id> <note>` | Gracefully interrupt the current step and resume with new guidance |
| `!rework <id> [--fresh] [agent] [note]` | Rework in existing worktree (loads new PR review comments) |
| `!stop <id>` | Stop a running or queued task (preserves worktree and session) |
| `!cleanup <id>` | Remove the local git worktree (refuses if uncommitted changes exist) |
| `!shutdown [after <id> \| when-idle \| now \| cancel] [--force]` | Safe activity-checked shutdown or post-task / when-idle latch |
| `!config [show \| get <key> \| set <key> <value> \| unset <key> \| reload]` | Inspect or update runtime configuration. Quote keys containing spaces. |
| `!help` | Show command reference |

> Tip: Every task is assigned a stable short numeric ID (shown as `#1`, `#2`, `#3` in notifications and `status`). Any Matrix or CLI `<id>` argument accepts `3` or `#3`, as well as the full task ID or `repo#issue`.

## CLI Commands

```bash
deardev daemon                                                # Run background daemon
deardev status [--json]                                       # Check tasks & power guard
deardev logs <task-id> [-n 50] [-f]                           # View/follow task logs
deardev run <repo#issue | comment-url> [-t preset] [flags]    # Dispatch a task
deardev rework <task-id> [--fresh] [--agent ...] [note]       # Trigger rework
deardev append <task-id> [--after-turn] <message...>          # Inject or defer follow-up
deardev steer <task-id> <message...>                          # Interrupt and steer
deardev stop <task-id>                                        # Stop running/queued task
deardev cleanup <task-id>                                     # Remove local worktree
deardev doc pull <google-doc-url | gdrive:path> [-o out]      # Export Google Doc to Markdown via rclone
deardev issue new --repo <repo> [--ai]                        # Draft a clean Forgejo issue in nvim
deardev shutdown [--after <id>] [--when-idle] [--cancel] [--dry-run] [--from-task <id>]
deardev doctor                                                # Verify tools, templates, tokens, and power setup
```

## Runtime Configuration

Settings resolve in order from per-task flags, SQLite overrides in `state.db`, `config.toml`, and built-in defaults. Use `deardev config keys` to see which settings can be overridden. Bootstrap paths, connection credentials, and command and permission settings such as runner binaries and sandbox modes are set in TOML.

```bash
deardev config show [--overrides] [--json]
deardev config get <key>
deardev config set <key> <value>
deardev config unset <key>
deardev config reload
deardev config path

deardev repo list [--json]
deardev repo add <owner/repo> --path <dir> [--alias <alias>]
deardev repo set <target> --agent codex --auto-create-pr=false
deardev repo remove <target>
deardev repo reset <target>
```

Edits take effect immediately through a running daemon. Offline edits apply on its next start. Use `config reload` after editing TOML. Changes to the data directory, socket, or Forgejo and Matrix connection settings require a restart. Set the SQLite override for `forgejo.poll_interval` to `0s` to pause automatic polling. List values accept comma-separated text or a JSON array.

Use a repository name or alias as `<target>`. Removing a TOML repository hides it through a SQLite override. Resetting it clears the override and restores its TOML definition if present. Run `deardev repo add --help` or `deardev repo set --help` for all repository flags.
