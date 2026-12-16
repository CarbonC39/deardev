# deardev

A single-binary Go CLI and daemon that connects **Forgejo** (clean project archive), **Google Docs via `rclone`**, isolated **git worktrees**, **`agy` / `codex` / `opencode`** agents, a **Matrix** ops remote, and **activity-aware safe shutdown**.

- **Design Philosophy (Chinese)**: [docs/design.md](docs/design.md)
- **Full Usage Guide (Chinese)**: [docs/usage.md](docs/usage.md)
- **Configuration Reference**: [docs/config.example.toml](docs/config.example.toml)
- **NixOS (`systemd` + `polkit`) Setup**: [docs/nixos-setup.md](docs/nixos-setup.md)

## Quick Start

```bash
go build -o ~/.local/bin/deardev ./cmd/deardev
mkdir -p ~/.config/deardev
cp docs/config.example.toml ~/.config/deardev/config.toml
# Edit ~/.config/deardev/config.toml (or $XDG_CONFIG_HOME/deardev/config.toml), then verify:
deardev doctor
deardev daemon
```

> Defaults follow the XDG Base Directory specification (ignoring non-absolute env paths): `$XDG_CONFIG_HOME` / `$XDG_CONFIG_DIRS` for `config.toml`, `$XDG_DATA_HOME/deardev` for `data_dir`, and `$XDG_RUNTIME_DIR/deardev.sock` for `socket_path`.

## Core Workflow

1. **Keep Forgejo clean**: Write normal Issues with Google Docs links or attachments. Google Docs / Drive / `rclone` fetches enforce `[docs]` limits (`max_file_bytes` 50 MiB, `max_total_bytes` 200 MiB, `max_files` 50, `fetch_timeout` 2m) via `lsjson` pre-check, live staging monitor, and post-fetch validation with transactional `.docs-stage-*` rollback across initial, rework, and supplement fetches; Forgejo issue/comment attachment downloads use a separate fixed 256 MiB per-attachment limit and 2m timeout (not sharing `[docs]` Drive/rclone budgets). Editing an Issue body never triggers a run; regular comments are ignored unless you react with 🚀 (`rocket`) on a chosen solution comment or paste that comment's URL into Matrix `!run`. When `auto_create_pr` is enabled, `run`, `rework`, `doctor`, and `!repo add` run PR permission preflight (`archived`, `has_pull_requests`, `permissions.push`, OAuth scopes) before launching agents, and poll failures use automatic backoff with deduplicated alerts.
2. **Custom Prompt Templates & Extensible Runners**: Define Go `text/template` foreman prompts in `[prompts]` / `[prompts.presets]` (using `{{.Goal}}`, `{{.Comments}}`, `{{.Docs}}`, `{{.Branch}}`, `{{.WorktreePath}}`, etc.; default prompts unify comments under `## Comments` with `(approved)` / `(selected)` labels and pass `!append` / `!steer` verbatim). Runners are backed by a driver registry (`[runners.<driver>]`), and `deardev doctor` validates each driver's configured `bin`.
3. **Completion, Rework & Cleanup/GC**: Completion cards attach the agent's final reply in a collapsible `<details>` block (zero-commit runs show `⚠️ No new commits`, preserve trigger labels, and do not arm auto-shutdown). Leave native Forgejo PR Review comments and click **Request Changes** to resume in the same worktree. Once a PR merges, `deardev` fast-forwards the local base branch, removes clean worktrees and `tasks/<id>/docs/` (keeping logs until `docs.retention` expires), and notifies Matrix. Manual `cleanup <id>` removes the worktree and entire `tasks/<id>/` directory (preserving SQLite metadata). Retention GC (`deardev gc` / hourly daemon ticker, default `168h`) cleans abandoned `.docs-stage-*` directories in non-busy tasks (rejecting symlinked artifact roots/ancestors via `os.OpenRoot`), and collects expired `cleaned`/`failed`/`stopped` tasks plus `review` tasks whose PR is confirmed merged or closed (reconfirming closed PRs against Forgejo so reopened, open, or PR-less `review` tasks are preserved; when a worktree still exists on disk, GC deletes only `docs/` and any dangling `.deardev-docs` symlink rather than the worktree or remaining logs, removing all of `tasks/<id>/` once the worktree is gone or `cleaned`).
4. **Ops & Sleep**: Use Matrix for creating issues (`!issue`), live status, logs, immediate follow-ups (`!append`), steering (`!steer`), emergency stop (`!stop`), or arming safe shutdown (`!shutdown` / `!shutdown after <id>`).

## Matrix Ops Commands (Unencrypted Private Room)

| Command | Action |
| :--- | :--- |
| `!run <target> [agent] [model] [-t <preset>] [--all-comments] [--auto-shutdown] [-- <note>]` | Dispatch an issue or comment URL (with optional local note) |
| `!issue <repo> [--run] <title> [-- <body>]` | Create a Forgejo issue (quote-reply `!run` to dispatch) |
| `!status` | Show active/recent tasks, system idle check, and power latch |
| `!task <id>` | Inspect branch, session ID, auto-shutdown flag, PR link, diff stat, and errors |
| `!logs <id> [N]` | Show the last `N` lines of task logs |
| `!append <id> [--after-turn] [-- <note>]` | Inject a follow-up immediately (`codex queue` or interrupt+resume), or defer with `--after-turn` |
| `!steer <id> [-- <note>]` | Gracefully interrupt the current step and resume with new guidance |
| `!rework <id> [--fresh] [agent] [--model <m>] [-- <note>]` | Rework in existing worktree (loads new PR review comments) |
| `!stop <id>` | Stop a running or queued task (preserves worktree and session) |
| `!cleanup <id>` | Remove the local worktree and task artifacts (refuses if uncommitted changes exist) |
| `!shutdown [after <id> \| when-idle \| now \| cancel] [--force]` | Safe activity-checked shutdown or post-task / when-idle latch |
| `!repo [list \| add [target] \| rm <target>]` | List, scan/add under `workspace_root`, or unlink managed repositories |
| `!template [list \| show <name> \| save <name> [--kind k] -- <body> \| rm <name>]` | Manage SQLite/TOML prompt templates |
| `!config [show \| get <key> \| set <key> <value> \| unset <key> \| reload]` | Inspect or update runtime configuration. Quote keys containing spaces. |
| `!help` | Show command reference |

> Tip: Every task is assigned a stable short numeric ID (shown as `#1`, `#2`, `#3` in notifications and `status`). Any Matrix or CLI `<id>` argument accepts `3` or `#3`, full task ID, or `repo#issue`. In Matrix, you can also **quote-reply** an issue card or task notification to omit `<target>` / `<id>`, and use `-- <text>` for single-line notes or bodies.

## CLI Commands

```bash
deardev daemon                                                              # Run background daemon
deardev status [--json]                                                     # Check tasks & power guard
deardev logs <task-id> [-n 50] [-f]                                         # View/follow task logs
deardev run <repo#issue | comment-url> [-t preset] [--note ... | --note-file -] [flags]  # Dispatch a task
deardev rework <task-id> [--fresh] [--agent ...] [note]                     # Trigger rework
deardev append <task-id> [--after-turn] <message...>                        # Inject or defer follow-up
deardev steer <task-id> <message...>                                        # Interrupt and steer
deardev stop <task-id>                                                      # Stop running/queued task
deardev cleanup <task-id>                                                   # Remove local worktree and task artifacts
deardev gc [--dry-run]                                                      # Collect expired task artifacts
deardev doc pull <google-doc-url | gdrive:path> [-o out]                    # Export Google Doc to Markdown via rclone
deardev issue new --repo <repo> [--ai]                                      # Draft a clean Forgejo issue in $VISUAL / $EDITOR
deardev shutdown [--after <id>] [--when-idle] [--cancel] [--dry-run] [--from-task <id>]
deardev doctor                                                              # Verify tools, runner bins, templates, PR preflight, tokens, and power setup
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

deardev template list [--json]
deardev template show <name>
deardev template edit <name> [--kind initial|rework|supplement]
deardev template rm <name>
```

Edits take effect immediately through a running daemon. Offline edits apply on its next start. Use `config reload` after editing TOML. Changes to the data directory, socket, or Forgejo and Matrix connection settings require a restart. Set the SQLite override for `forgejo.poll_interval` to `0s` to pause automatic polling. List values accept comma-separated text or a JSON array.

Use a repository name or alias as `<target>`. Removing a TOML repository hides it through a SQLite override. Resetting it clears the override and restores its TOML definition if present. Run `deardev repo add --help` or `deardev repo set --help` for all repository flags.
