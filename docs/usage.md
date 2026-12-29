# `deardev` v2 使用指南

这份文档介绍 `deardev` v2 的安装配置、Matrix Thread 协作流、内置 Agent Skill 与 CLI 工具箱。设计理念见 [design.md](design.md)，NixOS 常驻与 `polkit` 配置见 [nixos-setup.md](nixos-setup.md)。

---

## 1. 安装与初始化

### 1.1 编译与配置文件

```bash
go build -o ~/.local/bin/deardev ./cmd/deardev
mkdir -p ~/.config/deardev
cp docs/config.example.toml ~/.config/deardev/config.toml
```

默认路径遵循 XDG Base Directory 规范（仅接受绝对路径环境变量）：
- 配置文件：`$XDG_CONFIG_HOME/deardev/config.toml`（默认 `~/.config/deardev/config.toml`），找不到时依次查找 `$XDG_CONFIG_DIRS`（默认 `/etc/xdg`）。
- 数据目录 (`data_dir`)：`$XDG_DATA_HOME/deardev`（默认 `~/.local/share/deardev`）。
- Daemon Socket (`socket_path`)：`$XDG_RUNTIME_DIR/deardev.sock`（未设置时回退到 `<TempDir>/deardev-<uid>.sock`）。

> 注意：`config.toml` 开启了严格校验，**未知配置键会直接报错**。如果从 v1 升级，请对照 [config.example.toml](config.example.toml) 移除已废弃的 `[prompts]`、`label_templates`、`solution_reaction`、`ignore_sections`、`remove_trigger_label`、`prompt_template`、`auto_create_pr` 等字段。

### 1.2 安装内置 Agent Skill

`deardev` 把工作流规范（`SKILL.md` 与 `references/cli-reference.md`）通过 `//go:embed` 打包进二进制。首次安装或升级二进制后，执行：

```bash
deardev skill install
```

默认会安装到以下五个标准目录：
- `~/.agents/skills/deardev`
- `~/.codex/skills/deardev`
- `~/.gemini/config/skills/deardev`
- `~/.config/opencode/skills/deardev`
- `~/.pi/agent/skills/deardev`

也可以查看内容或检查安装状态：

```bash
deardev skill check
deardev skill show
```

### 1.3 仓库解析（懒发现与自动克隆）

`[[repos]]` 只用于需要自定义配置（如默认分支、引导命令、`auto_shutdown`）或开启 Forgejo 触发标签轮询的仓库。配置 `workspace_root` 后：
- **本地懒发现**：执行 `!new` / `!run` 等命令时，未在 `[[repos]]` 显式声明的仓库会按目录名或 `origin` 远端（`owner/repo`）在 `workspace_root` 下按需自动匹配。
- **自动 `git clone`**：如果引用了 `owner/repo` 且 Forgejo 上存在该仓库、但本地 `workspace_root` 下尚未克隆，`deardev` 会自动按 `forgejo.clone_protocol`（`"ssh"` 或 `"https"`，默认 `"ssh"`）克隆到 `workspace_root`。

### 1.4 配置 `fj` 与 `rclone`

- **Forgejo CLI (`fj`)**：在宿主机安装 `fj`（推荐 v0.7.0）并完成认证（`fj auth add-token --host <host>`），让 Daemon 可以通过 `deardev fj` 安全代理调用；若 `fj` 不在默认 `PATH` 或使用自定义数据目录，请在 `config.toml` 的 `[forgejo]` 下设置 `fj_bin` 与 `fj_data_dir`。
- **Google Docs / Drive (`rclone`)**：如需拉取 Google Docs 或 Drive 文件，请配置名为 `gdrive`（或 `docs.gdrive_remote` 指定的名字）的 `rclone` remote。

### 1.5 自检与启动

```bash
deardev doctor
deardev daemon
```

`deardev doctor` 会校验配置文件、工具二进制（`git`、`fj`、`rclone` 及 `[runners.<driver>]` 里的 `bin`）、内置 Skill 是否已安装到最新、Forgejo / Matrix 鉴权连通性以及电源检测工具（`systemctl` / `loginctl`）。

---

## 2. Matrix Thread 工作流

`deardev` 在配置的**未加密私有房间**里运行，每个任务拥有一条独立的 **Matrix Thread**。当 `matrix.register_commands = true`（默认开启）时，Daemon 会同步 MSC4391 指令定义，支持该规范的客户端（如 Sable）可直接显示命令与参数补全；纯文本 `!` 指令始终可用。

### 2.1 启动任务：`!new` 与 `!run`

- **自由任务（无需先建 Issue）**：
  ```text
  !new deardev 优化日志输出格式并补单测
  !new deardev -a codex -m o3 --auto-shutdown 给 API 增加超时重试
  !new deardev codex -- 修复启动偶发竞态
  ```
  > 提示：`!new` 默认把 `<repo>` 之后的文字原样当作任务目标（避免目标首词和 Runner 名撞车）；如需指定 Agent/模型，请用 `-a <agent>` / `-m <model>`，或配合 `-- <目标>` 分隔符使用位置参数。
- **Forgejo Issue 任务**：
  ```text
  !run CarbonC/deardev#42
  !run deardev#42 codex --auto-shutdown -- 优先看解析器那一块
  !run https://forge.example.com/CarbonC/deardev/issues/42#issuecomment-8812
  ```
- **先建 Issue 再决定是否开跑**：
  ```text
  !issue deardev 支持导出 JSON 报告 -- 包含任务耗时与 PR 链接
  !issue deardev --run 支持导出 JSON 报告 -- 包含任务耗时与 PR 链接
  ```
  不带 `--run` 时会返回 Issue 卡片；之后**引用回复**该卡片发 `!run` 即可直接开跑（无需重打 `repo#id`）。

### 2.2 在 Thread 内直接对话（无需 `!`）

每个任务启动后都会生成独立 Thread：
- 当 Agent 调用 `deardev mx ask` 提问、任务进入 `waiting` 状态时，你**直接在 Thread 里发普通文字回复（不要加 `!`）**，Daemon 会自动 `Resume` 该任务会话并把你的回复交给 Agent。
- 当任务处于 `idle` 或 `failed` 时，同样可以在 Thread 里直接回复继续协作。
- 在任务 Thread 内输入 `!` 控制命令时，可以**省略 `[id]`**，例如 `!task`、`!logs 50`、`!steer 不要改数据库`、`!fresh codex -- 换个思路`、`!stop`、`!clean`。

### 2.3 Emoji Reaction 反馈与 `@mention` 提醒

- **Reaction 反馈**：机器人用简短的 Emoji Reaction 表达指令与消息状态，减少刷屏式回执回复：
  - `📥`：已入箱 / 已排队
  - `👀`：已实时投递或已被消费
  - `🚀`：任务已启动
  - `✅`：已完成 / 已回答
  - `🛑`：任务已停止
  - `🔒`：独立连接已关闭
  - `❌`：命令解析、投递失败或已过期
  - 在任务 Thread 内执行 `!steer`、`!fresh`、`!stop` 时仅用 Reaction 反馈，不额外发送文字回执。
- **`@mention` 强提醒**：以下事件会在任务 Thread 内发送带 `@mention` 的明显卡片，避免你在手机上漏看：
  - Agent 调用 `deardev mx ask` 提问（任务转入 `waiting`；重复传 `-o` / `--option` 可发起 MSC3381 单选投票）
  - Agent 调用 `deardev mx done` 报告完成（附摘要与 PR 链接）
  - Agent 正常退出（exit 0）但未调 `mx done` / `mx ask` 时的 **Daemon 兜底完成卡片**（含最后摘要 + diff stat，绝不静默结束）
  - Agent 进程异常失败或启动报错

### 2.4 打断、重开会话、停止与清理

- **`!steer [id] [-- <指示>]`**：打断当前正在执行的轮次，带着新指示立即继续（在 Thread 内直接写 `!steer <指示>` 即可）。
- **`!fresh [id] [--agent <a>] [--model <m>] [-- <指示>]`**：保留现有 Git worktree 和代码改动，**新开一个干净的 Agent 会话**（也支持切换 Agent 或模型接力）。
- **`!stop [id]`**：停止运行中或排队中的任务，保留 worktree 与 `session_id`。
- **`!clean [id]`**（别名 `!cleanup`）：清理本地 worktree 与任务产物（若存在未提交改动会安全拦截）。

### 2.5 安全关机（`!shutdown`）

```text
!shutdown                 # 空闲时进入宽限期倒计时关机；忙碌时自动预约 when-idle
!shutdown after 3         # 指定任务 #3 结束后且机器空闲时关机（简写 !shutdown 3）
!shutdown after c1        # 指定独立连接 c1 调用 mx done 且收件箱为空后关机
!shutdown when-idle       # 所有任务结束且机器空闲后关机
!shutdown now [--force]   # 立即检查并关机（--force 跳过活跃检查）
!shutdown cancel          # 取消倒计时或预约
```

在独立连接 Thread 内发 `!shutdown` 仅会为当前连接预约关机，不会触发全局立即关机。关机前会依次检查：内部活跃任务、活跃独立连接、`watch_processes`（`/proc`）、远程 SSH / 桌面空闲时间（`loginctl`）以及可选的 `pre_shutdown_check_cmd`；倒计时结束前还会再次复检，任意一项忙碌都会拦截。

---

## 3. Agent CLI 工具箱

在 `deardev` 托管的 worktree 会话中，Daemon 会注入以下环境变量：
- `DEARDEV_TASK_ID`
- `DEARDEV_SOCKET`
- `DEARDEV_TASK_TOKEN`

内置 Skill 会引导 Agent 自动调用下面这些命令（无需 MCP，也无需在 worktree 配置宿主机凭证）：

| 命令 | 用途 |
| :--- | :--- |
| `deardev mx send <msg \| ->` | 发送静默 Markdown 进度更新到任务 Thread（传 `-` 从 stdin 读多行） |
| `deardev mx ask <question \| -> [-o <opt>...]` | 发送带 `@mention` 的提问卡片（重复 2–20 次 `-o` / `--option` 发起单选投票），本轮结束后等待用户在 Thread 投票或回复 |
| `deardev mx done <summary \| ->` | 发送带 `@mention` 的完成卡片，抑制 Daemon 重复兜底通知 |
| `deardev fj [--] <fj-args...>` | 通过 Daemon 安全代理执行本机 `fj`（`EDITOR=false`、`VISUAL=false`、`GIT_TERMINAL_PROMPT=0`；拦截 `auth`、`repo delete` 及默认禁止的 `pr merge`） |
| `deardev fj-api <METHOD> <PATH> [--body <json> \| --body-file <file\|->]` | 通用 Forgejo REST API 逃生舱（查附件列表、发 Reaction、写 PR 行内评论等；`--body` 与 `--body-file` 互斥） |
| `deardev fj-download <URL> [-o <path>]` | 通过 Daemon 下载 Forgejo 私有附件到 worktree 内指定路径 |
| `deardev doc pull <url\|gdrive:path> [-o <out>]` | 按需拉取 Google Docs / Sheets / Slides / Drive 文件（推荐输出到 `.deardev-docs/`，避免误提交）；有 `DEARDEV_TASK_TOKEN` 时自动走 Daemon IPC |
| `deardev shutdown [--from-task <id>]` | 请求通过 Power Guard 检查的安全关机（需 `power.allow_agent_shutdown = true`；在任务内自动读取 `DEARDEV_TASK_ID` 与 Token 排除自身检测） |

完整参数与 Forgejo REST API 示例见 [skills/deardev/references/cli-reference.md](../skills/deardev/references/cli-reference.md)。

### 3.1 独立模式：`deardev mx`（无需托管任务与 git）

在**未设置** `DEARDEV_TASK_ID` 和 `DEARDEV_TASK_TOKEN` 时，独立用户或外部 Agent 也可以通过已配置 Matrix 的常驻 Daemon 使用 `deardev mx` 通信——**不需要任务、托管仓库或任何 git 操作**。

只用通信功能时，`config.toml` 可以只保留以下配置。设置 `MATRIX_ACCESS_TOKEN` 后运行 `deardev daemon`。请使用专用的未加密私密房间，只允许可信用户发消息。

```toml
[matrix]
enabled = true
homeserver_url = "https://matrix.example.com"
room_id = "!room:example.com"
allowed_users = ["@me:example.com"]
access_token_env = "MATRIX_ACCESS_TOKEN"
```

用户可以在连接对应的 Matrix 线程内随时补充要求。要回答 `ask`，请在问题消息上选「回复」。以 `!` 开头的指令不会作为答复或补充投递。关闭连接会清空未读消息，请先检查收件箱。Daemon 需要保持在线。断线重连时，现有同步机制会跳过超过两分钟的旧消息。若没有收到入箱或排队回执，请检查连接。

- **托管 vs 独立**：只要 `DEARDEV_TASK_ID` 或 `DEARDEV_TASK_TOKEN` 任意一个存在，`send` / `ask` / `done` 都会锁定在托管任务模式，**绝不会降级**为独立模式。
- **跨 shell 传递连接 ID 与状态查询（有效期 24h）**：`deardev mx connect` 会在 stdout 输出可直接复制的连接 ID（stderr 提示模式、session key 与有效期）。后续命令可通过 `--connection <id>`、`export DEARDEV_CONNECTION=<id>` 或 `--session-key <key>` 解析（支持 `CODEX_THREAD_ID` / `ANTIGRAVITY_CONVERSATION_ID` 自动绑定）。用 `deardev mx status` 查看连接状态；`deardev status` 与 Matrix `!status` 会以 `c1` 等短编号列出活跃连接，主房间支持 `!task c1`（别名 `!info c1`）与 `!disconnect c1`（别名 `!close`），连接 Thread 内可省略编号。
- **四端实时投递（`codex` / `pi` / `opencode` / `agy`）**：默认 `inbox` 模式是拉取式的，收到回复**不会自动唤醒** Agent，需要主动运行 `deardev mx inbox`（支持 `--peek`、`--after`、`--ack`、`--wait`）或 `deardev mx watch`（NDJSON 流）。显式传 `--codex`（可选 `--resume`）时会尝试原生 Codex queue 投递，失败自动回落到 `inbox`；`deardev mx install` 可为 `pi`、`opencode`、`agy` 安装内置适配器（用 `deardev mx check` 检查）。
- **单选投票、安静 Reaction 与安全关机**：`ask --timeout <dur>`（默认 `30m`）支持无连接单次提问，重复传 `-o` / `--option`（2–20 项）可发起 MSC3381 单选投票（首次投票即刻提交，也支持直接文字回复）。入箱回复以 Reaction（`📥` / `👀` / `✅` / `❌`）代替刷屏回执。启用 `power.allow_agent_shutdown = true` 后，可用 `mx connect --auto-shutdown` 或 `deardev shutdown --from-connection <id> --connection-token <token>`（ID 和 token 由 `mx connect --json` 返回） 预约在 `mx done`（且未读收件箱为空）后安全关机。所有子命令均支持 `--json`。

```bash
CONN=$(deardev mx connect) || exit 1                            # 默认 inbox；加 --codex [--resume] 尝试原生 queue
deardev mx send --connection "$CONN" "开始检查日志"
deardev mx status --connection "$CONN"                          # 查看状态、watcher 与未读数
deardev mx inbox --connection "$CONN" --peek --json             # 查看未读而不消费
deardev mx watch --connection "$CONN" --auto-ack                # NDJSON 实时流
ANSWER=$(deardev mx ask --timeout 30m -o "继续" -o "暂停" "是否继续？")
deardev mx done --connection "$CONN" "处理完成"                  # 通知并关闭绑定
# deardev mx disconnect --connection "$CONN"                    # 可代替 done，仅关闭绑定
```

---

## 4. Forgejo 标签触发与 PR 合并收尾

- **标签触发**：在 `config.toml` 配置 `forgejo.trigger_label`（默认 `"ai"`）与 `forgejo.allowed_authors` 后，给 Issue **新贴上**该标签即会自动派发；首次轮询时已存在的旧标签 Issue 会作为基线跳过，不会突然批量开跑。设为空字符串 `""` 可关闭标签轮询。
- **PR 合并自动收尾**：启用 `auto_sync_merged` / `auto_cleanup_merged`（默认均为 `true`）后，Daemon 检测到任务关联的 PR 已合并，会自动快进同步本地基线分支、清理干净的 worktree 与 `tasks/<id>/docs/`，并在 Matrix 通知结果。
- **定期 GC**：`deardev gc [--dry-run]`（以及 Daemon 每小时定时器）按 `docs.retention`（默认 `168h`）回收过期任务产物与残留暂存目录。

---

## 5. 命令行速查

### 用户 / 运维命令

```bash
deardev daemon                                    # 启动常驻 Daemon
deardev doctor                                    # 检查配置、二进制、Skill、Token 与电源工具
deardev status                                    # 查看运行中/等待中/近期任务与关机状态
deardev logs <id>                                 # 查看任务日志
deardev new <repo> <goal...>                      # 新建自由任务
deardev run <repo#issue|URL>                      # 执行 Forgejo Issue 或评论
deardev issue new                                 # 在终端编辑器创建 Forgejo Issue
deardev append <id> <message...> [--after-turn]   # 立即注入后续指示（或加 --after-turn 排队）
deardev steer <id> <note...>                      # 打断并按新指示继续
deardev fresh <id>                                # 在现有 worktree 中新开 Agent 会话
deardev stop <id>                                 # 停止任务（保留 worktree 与会话）
deardev clean <id>                                # 清理本地 worktree 与任务产物（别名 cleanup）
deardev gc [--dry-run]                            # 清理过期任务产物
deardev doc pull <url|gdrive:path> [-o out]       # 本地或任务内拉取 Google Docs / Drive 文件
deardev mx connect|status|inbox|watch|send|ask|done|disconnect|install|check # 独立 Matrix 通信与适配器
deardev skill install | show | check              # 安装 / 查看 / 检查内置 Agent Skill
deardev shutdown [--from-task <id>]               # 安全关机检查与触发
```

### Matrix 指令速查

| 指令 | 说明 |
| :--- | :--- |
| `!new <repo> [-a <agent>] [-m <model>] [--auto-shutdown] <目标>` | 新建自由任务（也支持 `!new <repo> [agent] [model] -- <目标>`） |
| `!run <repo#issue\|URL> [agent] [model] [--auto-shutdown] [-- <补充>]` | 执行 Forgejo Issue 或评论 |
| `!issue <repo> [--run] <标题> [-- <正文>]` | 创建 Forgejo Issue（加 `--run` 立即开跑） |
| `!status`（别名 `!ps`） | 查看任务、独立连接与关机状态 |
| `!task [id]`（别名 `!info`） | 查看任务或连接详情（如 `#3`、`c3`） |
| `!logs [id] [N]` | 查看最近 `N` 行日志（默认 20，上限 200） |
| `!steer [id] [-- <指示>]` | 打断当前轮次并按新指示继续（Thread 内直接 `!steer <指示>`） |
| `!fresh [id] [--agent <a>] [--model <m>] [-- <指示>]` | 在现有 worktree 中新开 Agent 会话 |
| `!disconnect [cN]`（别名 `!close`） | 关闭独立连接 |
| `!stop [id]` | 停止任务（保留 worktree 与会话） |
| `!clean [id]`（别名 `!cleanup`） | 清理本地 worktree 与任务产物 |
| `!shutdown [after <id>\|when-idle\|now\|cancel] [--force]` | 检查空闲状态并关机，或预约任务/连接（`mx done`）完成后关机 |
| `!help` | 显示命令速查 |

> 提示：任务 `<id>` 支持数字短 ID（如 `3` 或 `#3`），连接支持 `c3`；在任务或连接 Thread 内可直接省略 `[id]`。

---

## 6. 排障小贴士

- **查看原始日志**：`$XDG_DATA_HOME/deardev/tasks/<task-id>/logs/`（默认 `~/.local/share/deardev/tasks/<task-id>/logs/`）。
- **检查 Skill 是否过期**：升级 `deardev` 二进制后重新执行 `deardev skill install`，并用 `deardev doctor` 确认五个目录均为最新。
- **手动接管 Agent 会话**：先 `!stop <id>` 或等任务结束，从 `!task <id>` 获取 `Session` ID，进入 worktree 后运行对应的 resume 命令（`agy -r <session_id>`、`codex resume <session_id>`、`opencode -s <session_id>` 或 `pi` 对应的会话恢复命令）。
- **禁止 Agent 合并 PR 或关机**：默认 `forgejo.allow_agent_merge = false`、`power.allow_agent_shutdown = false`，仅在你明确需要时再于 `config.toml` 中开启。
