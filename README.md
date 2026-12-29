# deardev

A single-binary Go CLI and daemon that connects **Forgejo** (via host `fj`), **Google Docs via `rclone`**, isolated **git worktrees**, **`agy` / `codex` / `opencode` / `pi`** agents, a **Matrix thread bus**, and **activity-aware safe shutdown**.

In **v2**, `deardev` gets out of the agent's way: the daemon stays thin plumbing (session host, Matrix thread bus, pure-CLI IPC gateway, minimal Forgejo event router), while the actual workflow lives in the embedded Agent Skill ([`skills/deardev/SKILL.md`](skills/deardev/SKILL.md)).

- **Design Philosophy (Chinese)**: [docs/design.md](docs/design.md)
- **Usage Guide (Chinese)**: [docs/usage.md](docs/usage.md)
- **Configuration Example**: [docs/config.example.toml](docs/config.example.toml)
- **NixOS (`systemd` + `polkit`) Setup**: [docs/nixos-setup.md](docs/nixos-setup.md)

For notifications and questions from an existing agent, see [standalone messaging](#standalone-matrix-messaging-deardev-mx).

## Quick Start

```bash
go build -o ~/.local/bin/deardev ./cmd/deardev
deardev skill install
mkdir -p ~/.config/deardev
cp docs/config.example.toml ~/.config/deardev/config.toml
# Edit config.toml, authenticate `fj` (and `rclone` if pulling Google Docs), then check:
deardev doctor
deardev daemon
```

> Defaults follow XDG Base Directory rules (ignoring non-absolute env paths): `$XDG_CONFIG_HOME/deardev/config.toml`, `$XDG_DATA_HOME/deardev` for `data_dir`, and `$XDG_RUNTIME_DIR/deardev.sock` for `socket_path`. `config.toml` is strictly validated and rejects unknown keys.

`deardev skill install` installs the embedded `deardev` skill into `~/.agents/skills/deardev`, `~/.codex/skills/deardev`, `~/.gemini/config/skills/deardev`, `~/.config/opencode/skills/deardev`, and `~/.pi/agent/skills/deardev`.

### Zero-Boilerplate Repository Resolution

`[[repos]]` is only needed for repos with custom settings or Forgejo trigger-label polling. With `workspace_root` configured, `deardev` lazily discovers local repos on demand by directory name or `origin` remote (`owner/repo`); if a referenced `owner/repo` exists on Forgejo and is not cloned locally yet, `deardev` automatically `git clone`s it into `workspace_root` using `forgejo.clone_protocol` (`"ssh"` by default, or `"https"`).

## Matrix Commands (Unencrypted Private Room)

Each task gets its own **Matrix Thread**. Plain text replies inside a task thread resume the agent directly without a `!` prefix; `!` commands inside a thread can omit `[id]`.

| Command | Action |
| :--- | :--- |
| `!new <repo> [-a <agent>] [-m <model>] [--auto-shutdown] <goal...>` | Start a freeform task (or `!new <repo> [agent] [model] -- <goal>`) |
| `!run <repo#issue\|URL> [agent] [model] [--auto-shutdown] [-- <note>]` | Run a Forgejo issue or comment |
| `!issue <repo> [--run] <title> [-- <body>]` | Create a Forgejo issue (`--run` dispatches immediately) |
| `!status` (`!ps`) | Show tasks, connections, and power status |
| `!task [id]` (`!info`) | Show task or connection details (`#3` or `c3`) |
| `!logs [id] [N]` | Show the last `N` log lines (default 20, max 200) |
| `!steer [id] [-- <note>]` | Interrupt the current turn and continue with new guidance (in-thread: `!steer <note>`) |
| `!fresh [id] [--agent <a>] [--model <m>] [-- <note>]` | Start a fresh agent session in the existing worktree |
| `!disconnect [cN]` (`!close`) | Close a standalone connection |
| `!stop [id]` | Stop a task (keeps worktree and session) |
| `!clean [id]` (`!cleanup`) | Remove local worktree and task artifacts |
| `!shutdown [after <id>\|when-idle\|now\|cancel] [--force]` | Guarded safe shutdown or arm after a task or connection's `mx done` |
| `!help` | Show command reference |

When `matrix.register_commands = true` (default), `deardev` also publishes MSC4391 command schemas so supporting clients (like Sable) offer autocomplete. Agents can pass `-o` / `--option` (2–20 times) to `deardev mx ask` for MSC3381 single-select polls.

Agents call `deardev mx ask` / `deardev mx done` for prominent `@mention` alerts; if an agent exits cleanly without calling either, the daemon sends a fallback `@mention` completion card so tasks never finish silently. Inside task threads, `!steer`, `!fresh`, and `!stop` acknowledge with quiet emoji reactions instead of extra receipt messages.

## Agent CLI Toolkit

Inside a `deardev`-managed worktree, agents automatically receive `DEARDEV_SOCKET`, `DEARDEV_TASK_ID`, and `DEARDEV_TASK_TOKEN` and interact with host capabilities over Unix-socket IPC (no MCP, no credentials inside the worktree):

- `deardev mx send|ask|done <text | ->` — Thread progress updates, human-input prompts (`waiting` → auto-resume on reply), and completion cards. (Outside a managed task, `deardev mx` switches to standalone mode; see below.)
- `deardev fj [--] <args...>` — Non-interactive proxy to host `fj` (`EDITOR=false`, `VISUAL=false`, `GIT_TERMINAL_PROMPT=0`; blocks `auth`, `repo delete`, and `pr merge` unless `forgejo.allow_agent_merge = true`).
- `deardev fj-api <METHOD> <PATH> [--body <json> | --body-file <file|->]` — Authenticated Forgejo REST API escape hatch.
- `deardev fj-download <URL> [-o path]` — Download private Forgejo attachments into the worktree.
- `deardev doc pull <url|gdrive:path> [-o out]` — Export Google Docs / Drive files via host `rclone`.
- `deardev shutdown [--from-task <id>]` — Guarded host shutdown (requires `power.allow_agent_shutdown = true`; still enforces all idle checks and grace period).

See [skills/deardev/references/cli-reference.md](skills/deardev/references/cli-reference.md) for full agent CLI examples.

## Standalone Matrix Messaging (`deardev mx`)

Outside a `deardev`-managed task (when **neither** `DEARDEV_TASK_ID` nor `DEARDEV_TASK_TOKEN` is set), users and independent agents can talk to Matrix through a running daemon with Matrix configured — **no task, managed repo, or git operations required**:

- **Managed vs standalone**: if either `DEARDEV_TASK_ID` or `DEARDEV_TASK_TOKEN` is set, `send`/`ask`/`done` stay in managed task mode and **never** fall back to standalone mode; standalone-only commands (`connect`, `status`, `inbox`, `watch`, `disconnect`) fail clearly.
- **24h binding & session keys**: `deardev mx connect ["short context"]` prints a copyable connection ID on stdout (default `inbox` mode). Pass it across shells via `--connection <id>`, `export DEARDEV_CONNECTION=<id>`, or `--session-key <key>` (auto-detected from `CODEX_THREAD_ID`, `ANTIGRAVITY_CONVERSATION_ID`, or `DEARDEV_SESSION_KEY`).
- **Connection status**. Use `deardev mx status` with the same connection ID or session key. `deardev status` and Matrix `!status` list active connections by public labels such as `c1`. Use `!task c1` (or `!info c1`) and `!disconnect c1` in the room. Inside a connection thread, `!info` and `!disconnect` use that thread's connection.
- **Four-agent live delivery (`codex` / `pi` / `opencode` / `agy`)**:
  - `codex`: pass `--codex` (and optionally `--resume`) to `mx connect` for native `codex queue` delivery.
  - `pi` / `opencode` / `agy`: run `deardev mx install` once to install the bundled Pi extension (`~/.pi/agent/extensions/deardev-mx.ts`), OpenCode plugin (`~/.config/opencode/plugins/deardev-mx.ts`), and Antigravity lifecycle hook (`~/.gemini/config/hooks.json` -> `deardev mx hook agy`). Check status anytime with `deardev mx check` or `deardev doctor`.
- **Consumption & streaming**: `inbox` supports `--peek`, `--ack <seq>`, and blocking `--wait --timeout <dur>`. `deardev mx watch` streams incoming replies as NDJSON (used by the Pi and OpenCode adapters).
- **Clean reactions, polls & safe shutdown**: inbound replies are acknowledged with Matrix reactions (`📥` inbox, `👀` live-delivered/watched, `✅` answered, `❌` rejected/expired) instead of noisy text receipts. `mx ask` accepts repeatable `-o` / `--option` flags (2–20) for single-select MSC3381 polls, and `send`, `ask`, and `done` also work one-off without a connection ID. With `power.allow_agent_shutdown = true`, `mx connect --auto-shutdown` or `deardev shutdown --from-connection <private-id>` arms safe shutdown after `mx done` with an empty unread inbox. All `mx` subcommands support `--json`.

```bash
CONN=$(deardev mx connect "Debugging auth") || exit 1 # or connect --codex inside Codex
deardev mx send --connection "$CONN" "Started"
deardev mx inbox --connection "$CONN" --peek --json   # inspect unread replies without consuming
deardev mx watch --connection "$CONN" --auto-ack      # stream NDJSON replies live
ANSWER=$(deardev mx ask --connection "$CONN" --timeout 30m "Proceed?")
deardev mx done --connection "$CONN" "Finished"       # notifies and closes binding
# deardev mx disconnect --connection "$CONN"          # closes binding without summary
```

## Host CLI Overview

```bash
deardev daemon                                    # Run background daemon
deardev doctor                                    # Verify config, binaries, skill, tokens, and power tools
deardev skill install | show | check              # Manage the embedded agent skill
deardev status                                    # List tasks and shutdown guard state
deardev logs <id>                                 # Inspect task logs
deardev new <repo> <goal...>                      # Start a freeform task
deardev run <repo#issue|URL>                      # Dispatch a Forgejo issue or comment
deardev issue new                                 # Draft a Forgejo issue
deardev append <id> <message...> [--after-turn]   # Inject follow-up immediately (or queue with --after-turn)
deardev steer <id> <note...>                      # Interrupt and steer
deardev fresh <id>                                # Start a fresh session in the same worktree
deardev stop <id>                                 # Stop a task
deardev clean <id>                                # Clean up worktree and task artifacts (alias: cleanup)
deardev gc [--dry-run]                            # Collect expired task artifacts
deardev doc pull <url|gdrive:path> [-o out]       # Pull Google Docs / Drive files
deardev mx connect|status|inbox|watch|send|ask|done|disconnect|install|check # Standalone Matrix messaging & adapters
deardev shutdown [--from-task <id>]               # Request activity-checked shutdown
```
