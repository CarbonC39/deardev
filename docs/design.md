# `deardev` v2 设计文档

## 1. 核心理念：将工作流最大程度还给 Agent

`deardev` v2 是一个跑在本地工作站（如 NixOS）上的单二进制 Go CLI + 常驻 Daemon。相比 v1 把「拉上下文、拼 Prompt 模板、提 PR、改标签、判返工、发动态配置」都硬编码进 Go 后端，v2 做了一次彻底的**大减法**：

- **`deardev` 只做薄管道（Plumbing）**：负责会话宿主、双向通信总线、能力网关与极简事件路由。
- **真正的工作流写在 Agent Skill 里**：通过内置标准 Skill（`skills/deardev/SKILL.md` + `references/cli-reference.md`），教 `agy` / `codex` / `opencode` / `pi` 自主阅读 Issue 与评论、下载私有附件、按需拉取 Google Docs、遇事发消息提问、完成后提交 PR 并主动报喜。

这样做的直接好处是：
1. **代码极简、好维护**：去掉了 Prompt 模板引擎（`prompt.go`）、上下文预装配器（`context_prepare.go`）、SQLite 动态配置/仓库/模板覆盖层、PR 自动代建状态机（`pr_lifecycle.go`）等沉重胶水代码。
2. **Agent 更聪明**：不再被写死的 Go 模板束缚，Agent 可以根据任务实际需要自主决定看哪些评论、拉哪份文档、何时向你确认需求。
3. **单一配置真相源**：所有行为以一份严格校验的 `config.toml`（拒绝未知键）为准，没有隐藏在 `state.db` 里的覆盖层。

---

## 2. 四个薄层 + 一个 Skill

| 层 | 负责什么 | 不负责什么 |
| :--- | :--- | :--- |
| **Session Host** | 按需解析仓库（`[[repos]]` 优先，其次按目录名/`origin` 远端懒发现 `workspace_root`，缺失的 Forgejo `owner/repo` 自动 `git clone`）、创建与管理隔离 Git Worktree、通过驱动注册表（`[runners.<driver>]`）启动与 `Resume` `agy` / `codex` / `opencode` / `pi`、持久化 `session_id`、记录日志 | 不拼接复杂 Prompt 模板、不代 Agent 猜提交意图 |
| **Matrix Thread Bus** | 为每个任务创建独立 Matrix Thread；入站接收 `!` 指令与 Thread 内普通文字回复；出站发送进度、提问与完成提醒（Markdown → 安全 HTML）以及 Emoji Reaction 反馈 | 不做复杂自然语言路由、不接未授权用户 |
| **CLI Capability Gateway** | 通过 Daemon Unix Socket（`/tool/*`）与 Per-Task Token 暴露受控的纯 CLI 能力（**零 MCP**）：`mx`、`fj`、`fj-api`、`fj-download`、`doc pull`、`shutdown` | 不把宿主机凭证直接暴露进 Agent 工作区 |
| **Thin Event Router** | 极简 Forgejo 轮询（新贴触发标签的 Issue、PR 合并后快进基线与清理干净 worktree、过期产物 GC）与安全关机守卫（`power`） | 不再自动代建 PR、不解析备忘录章节、不做评论 Reaction 审批流 |
| **Agent Skill (`skills/deardev/`)** | 通过 `//go:embed` 内置在二进制中，由 `deardev skill install` 安装到标准目录，指导 Agent 完整的协作习惯与非交互式 CLI 用法 | 不需要改 Go 代码即可迭代工作流规范 |

---

## 3. 能力网关设计（纯 CLI，零 MCP）

Agent 运行在隔离的 Git Worktree 中，Daemon 通过环境变量注入三个变量：
- `DEARDEV_TASK_ID`
- `DEARDEV_SOCKET`
- `DEARDEV_TASK_TOKEN`

所有工具子命令都通过 Daemon IPC（`X-Deardev-Task-Id` + `X-Deardev-Task-Token`）转发执行，无需在 worktree 里配置任何 Token 或 `rclone` 凭证：

| CLI 命令 | IPC 端点 | 设计意图 |
| :--- | :--- | :--- |
| `deardev mx send <msg \| ->` | `POST /tool/mx/send` | 向任务 Thread 发送静默进度更新（无 `@mention`） |
| `deardev mx ask <question \| ->` | `POST /tool/mx/ask` | 发送带 `@mention` 的明显提问卡片，标记当前轮次 `asked = true`；Agent 结束本轮后任务进入 `waiting`，等待用户直接在 Thread 回复自动 `Resume` |
| `deardev mx done <summary \| ->` | `POST /tool/mx/done` | 发送带 `@mention` 的明显完成卡片，标记 `doneSent = true`（抑制 Daemon 重复兜底提醒） |
| `deardev fj [--] <args...>` | `POST /tool/fj/exec` | 包装本机 `fj`（v0.7.0），自动设 `Dir=worktree`、`EDITOR=false`、`VISUAL=false`、`GIT_TERMINAL_PROMPT=0`、`FJ_FALLBACK_HOST`，拦截 `auth`、`repo delete` 及默认禁止的 `pr merge`（受 `forgejo.allow_agent_merge` 控制） |
| `deardev fj-api <METHOD> <PATH> [--body ...]` | `POST /tool/fj/api` | 通用 Forgejo REST API 逃生舱，补齐 `fj v0.7.0` 缺失的附件列表、Reaction、PR 行内 Review 评论等接口 |
| `deardev fj-download <URL> [-o path]` | `POST /tool/fj/download` | 通过 Daemon 认证下载 Forgejo 私有附件到 worktree 内指定路径（避免 Agent 直接拿 Token） |
| `deardev doc pull <url\|gdrive:path> [-o out]` | `POST /tool/doc/pull` | 保留 `internal/docs`（`rclone`）按需拉取 Google Docs / Drive 文档到 worktree；有 `DEARDEV_TASK_TOKEN` 时走 IPC，本地手动运行时直连 `rclone` |
| `deardev shutdown [--from-task <id>]` | Power Guard | 保留安全关机能力（受 `power.allow_agent_shutdown` 控制），自动读取当前任务 ID/Token 排除自身活跃检测，进入可取消的宽限期倒计时 |

### 独立模式 `deardev mx`

除托管任务外，`deardev mx` 也支持独立用户 / Agent 通过已配置 Matrix 的 Daemon 通信，**不要求任务、仓库或 git 操作**，绑定有效期 24h：

- **严格防降级**：只要 `DEARDEV_TASK_ID` 或 `DEARDEV_TASK_TOKEN` 任一存在，`send` / `ask` / `done` 固定走托管任务端点（`/tool/mx/*`），绝不降级到独立模式。
- **连接与消费**：`connect` 返回可复制的连接 ID，默认 `inbox` 模式（**不会自动唤醒** Agent，需主动调 `inbox` 消费未读）；显式 `--codex` 才携带 `Agent=codex`、`SessionID=CODEX_THREAD_ID` 与 `Directory=cwd` 尝试原生 queue 投递（无 resume，失败回落 `inbox`）。跨 shell 调用通过 `--connection <id>` 或 `DEARDEV_CONNECTION=<id>` 传递。
- **单次发送与生命周期**：`send` / `ask` / `done` 允许无连接单次调用；`ask --timeout` 默认 `30m` 阻塞等待且 stdout 仅输出答复；`done` 通知并关闭绑定；`disconnect` 主动关闭绑定；全部支持 `--json`。

---

## 4. 绝不静默结束：明显的提醒与兜底机制

异步委托最怕「Agent 早就停了，你却不知道它卡在问题上还是已经做完」。v2 用四条明确规则兜底：

1. **Agent 主动提问 (`mx ask`)**：发带 `@mention` 的提问卡片 → 本轮退出后任务状态置为 `waiting` → 你在 Thread 直接回消息（无需 `!`）即自动 `Resume` 继续执行。
2. **Agent 主动报喜 (`mx done`)**：发带 `@mention` 的完成卡片（摘要 + PR 链接等），同时通知 Daemon 本轮已完成提示，不重复刷屏。
3. **正常退出兜底**：如果 Agent 进程 exit 0 但既没调 `mx done` 也没调 `mx ask`，Daemon 自动补发一条带 `@mention` 的兜底完成卡片（Markdown 渲染 `LastSummary` + diff stat），**绝不静默结束**。
4. **异常报错提醒**：进程非零退出或启动失败时，Daemon 立即发送带 `@mention` 的报错卡片，保留 worktree 与会话方便排查或 `!fresh` / `!steer` 恢复。

---

## 5. Matrix Thread 交互模型

v2 把每个任务映射到一条独立的 **Matrix Thread**，彻底告别在主房间里刷屏、反复引用消息找 `#id` 的摩擦：

- **主房间保持清爽**：只有任务启动根消息与 `!status` 等全局命令落在主房间；同一任务的所有进度、提问、完成、日志和你的回复都聚合在它的 Thread 内。
- **自然对话即续跑**：在任务 Thread 中直接发普通文字（不带 `!`）即可回复 Agent 的提问或追加指示，任务自动 `Resume`；需要显式控制时才用 `!` 命令（Thread 内自动省略 `[id]`）。
- **低噪声即时反馈**：入站命令与消息配合 Emoji Reaction（如 `👀` 已收到、`🚀` 已启动、`🛑` 已停止、`❌` 出错）直观反馈处理状态。
- **自由任务与 Issue 任务并重**：既能用 `!run <repo#issue|URL>` 处理 Forgejo Issue，也能直接用 `!new <repo> <目标>` 开启无需提前建单的自由任务（任务通过 `kind` 区分 `issue` / `freeform`）。

---

## 6. 安全边界

- **严格配置校验**：`config.Load` 拒绝未知 TOML 键，避免拼错字段导致保护失效。
- **鉴权 Fail-Closed**：`matrix.allowed_users` 为空时直接拒绝启动 Matrix 集成；`forgejo.allowed_authors` 控制允许自动触发的 Issue 作者。
- **非交互与防误删**：`deardev fj` 强制关闭编辑器和 Git 交互提示，默认禁止 `auth`、`repo delete` 和 `pr merge`。
- **凭证隔离**：Forgejo Token、Matrix Token 与 `rclone` 配置仅保存在宿主机 Daemon 侧，Agent 只能通过带 Per-Task Token 的 Unix Socket 调用白名单能力。
- **按需文档与体积限制**：`[docs]` 限制单文件、总大小、文件数与超时，防止误拉大文件撑爆磁盘；推荐放到 `.deardev-docs/` 避免误提交进 Git。
- **安全关机守卫**：无论是 `!shutdown` 还是 Agent 调用 `deardev shutdown`，都要依次通过内部任务、活跃进程（`/proc`）、SSH/桌面空闲（`loginctl`）以及可选 `pre_shutdown_check_cmd` 检查，进入宽限期并在执行前二次复检。

---

## 7. 任务状态机

```mermaid
stateDiagram-v2
    [*] --> queued
    queued --> running
    running --> waiting: Agent calls mx ask
    waiting --> running: User replies in Matrix Thread
    running --> idle: Turn exits cleanly (mx done / fallback card)
    idle --> running: User replies / !steer / !fresh
    running --> failed: Process error
    failed --> running: User replies / !steer / !fresh
    queued --> idle: !stop
    running --> idle: !stop
    idle --> cleaned: !clean or PR merged auto-cleanup
    failed --> cleaned: !clean
```

（读取旧版 SQLite 数据库时，历史 `review` / `stopped` 状态会平滑兼容处理。）
