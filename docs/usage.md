# `deardev` 使用指南

这份文档完整说明 `deardev` 的配置方法、Forgejo 触发与防误触机制、自定义包工头 Prompt 模板、Matrix 远程控制、实时补充与安全关机。设计理念与架构分工见 [design.md](design.md)。

---

## 1. 设计分工速览

- **Forgejo = 干净的项目档案馆**：写 Issue、贴 Google Docs 链接/附件、用原生 PR Review（Request Changes）提返工、合 PR。不需要写 YAML、不在评论区刷机器指令。
- **Matrix（未加密私有房间）= 遥控器**：收进度通知、查状态/日志、临时换模型或模板派发、立刻补充内容/叫停、远程预约关机。
- **本地 Daemon (`deardev daemon`)**：管理独立 git worktree、通过 `rclone` 导出 Google Docs 为 Markdown、调度 `agy` / `codex` / `opencode`、持久化 `session_id`、执行活跃度检查与安全关机。

---

## 2. 安装与初次自检

```bash
go build -o ~/.local/bin/deardev ./cmd/deardev
mkdir -p ~/.config/deardev
cp docs/config.example.toml ~/.config/deardev/config.toml
```

编辑 `~/.config/deardev/config.toml` 后，先跑一次自检：

```bash
deardev doctor
```

它会检查：
- 配置文件语法与字段（拼错未知键会直接报错提醒）
- `git`、`rclone`、`agy`、`codex`、`opencode` 可执行路径
- `rclone` 的 Google Drive remote 是否已配置
- 所有配置的自定义 Prompt 模板是否可读取且语法合法
- Forgejo 与 Matrix Token 鉴权是否连通
- `systemctl` 与 `loginctl` 电源检测是否可用

NixOS 下常驻 `systemd --user` 服务与最小权限 `polkit` 关机规则见 [nixos-setup.md](nixos-setup.md)。

---

## 3. Forgejo 工作流与防误触机制

### 3.1 备忘录保护（绝不因改正文或留言误触发）
- **修改 Issue 正文永远不会触发任务**，派发时会对当下正文做一次快照。
- **普通 Issue 评论默认完全忽略**，你可以放心把评论区当记事本。
- 如果习惯在 Issue 正文里写备忘段，可在 `config.toml` 配 `ignore_sections`（默认为空列表 `[]`，按需配置）：
  ```toml
  [forgejo]
  ignore_sections = ["Memo", "备忘", "备忘录"]
  ```
  派发前会自动剥离对应 Markdown 标题（如 `## 备忘`）下的内容，其中的链接也不会被下载。

### 3.2 评论作为方案（正文留空 / 讨论后拍板）
当 Issue 正文只是问题背景（甚至留空），真正的方案写在某条评论里时，有两种零语法污染的指定方式：

1. **Forgejo 原生 Reaction（手机端最方便）**：
   - 给敲定的那条方案评论点一个 🚀（`rocket`，可在 `solution_reaction` 自定义）。
   - 只认 `allowed_authors`（你本人）点的表情，哪怕评论是协作者写的也能安全采纳。
   - 派发时如果有 🚀 评论：`deardev` 把正文当问题背景，**仅把 🚀 评论当批准方案**，忽略其余所有备忘录评论。
   - 如果没有任何 🚀 评论：直接用正文开工。
   - 如果正文和 🚀 评论都为空且无附件：安全拦截不派发，不浪费额度。
2. **Matrix 贴评论链接（零痕迹、最精准）**：
   - 在 Forgejo 评论右上角点 `Copy link`，发到 Matrix：
     ```text
     !run https://forge.example.com/owner/repo/issues/42#issuecomment-8812
     ```
   - 仅把该条评论作为批准方案。
3. **罕见情况需要整串讨论**：派发时加 `--all-comments`（如 `!run repo#42 --all-comments`）。

### 3.3 标签触发、冷启动保护与多模板标签
- **冷启动不伏击旧 Issue**：某个仓库（或新配的触发标签）**首次轮询**时，所有已经带着该标签的旧 Issue 只会记为基线并跳过（同时在日志和 Matrix 提醒），绝不会一开机就把旧任务全跑了。
- **边沿触发 + 仅成功后摘除标签**：
  - 只有**新贴上**标签的 Issue 才会自动派发。
  - 如果任务**失败或被叫停**，标签会原样保留在 Forgejo，且不会死循环重跑（你想重试时，摘掉再贴一次或直接在 Matrix `!run` 即可）。
  - 只有任务**真正完成并推送/创建 PR 后**，才会自动摘除触发标签（前提是 `remove_trigger_label = true`）。
- **关闭标签自动触发**：把 `trigger_label = ""` 显式写入 `config.toml`（且不配 `label_templates`），即可完全只用 Matrix / CLI 手动 `!run`。
- **用 Forgejo 标签直接选不同模板**：见第 4 节 `[forgejo.label_templates]`。

### 3.4 原生 PR Review 返工
- 任务完成后，`deardev` 会检查 worktree：
  - 若 Agent 改完代码忘了 `git commit`，会直接标为失败并保留现场与标签，绝不误报完成。
  - 若已有新提交，无论 PR 是 Agent 自己建的还是需要 `deardev` 兜底建的，都会确保 `git push` 并关联开启状态的 PR（自动写 `Closes #N`）。
- 验收不满意时，直接在 Forgejo PR 页面写行内代码评审意见并点击原生 **Request Changes**：
  - `deardev` 会抓取本次新增的评审总评和行内 `file:line` 意见，**自动在原 worktree 续跑原会话**修改代码并 push 更新同一个 PR。
  - **PR 合并后自动收尾**：轮询检测到 PR 已 `merged` 后（仅触发一次，重启不重复），默认会自动 `git fetch` 并快进同步本地基线分支（`forgejo.auto_sync_merged = true`），若 worktree 无未提交改动则自动移除并标记 `cleaned`（`forgejo.auto_cleanup_merged = true`），同时向 Matrix 发一条结果通知。已关闭未合并的 PR 也会停止轮询。

---

## 4. 自定义 Prompt 模板（包工头模板）

你可以用标准 Go `text/template` 编写自己的包工头模板（中英文均可）。不配置时默认使用内置的简洁英文模板。

### 4.1 推荐配置结构

```toml
[prompts]
# 全局默认模板（可填预设名、文件路径或内联字符串；文件每次派发实时读取，改完免重启 daemon）
initial = "foreman"
# 可选：自定义返工与补充模板
# rework = "~/.config/deardev/prompts/rework.tmpl"
# supplement = "~/.config/deardev/prompts/supplement.tmpl"

[prompts.presets]
foreman = "~/.config/deardev/prompts/foreman.tmpl"
quick = "Fix {{.IssueTitle}} on branch {{.Branch}}.\n\n{{.Goal}}"

[forgejo]
trigger_label = "ai"
# 用不同 Forgejo 标签一键触发并指定模板（同样享有冷启动保护与成功后自动摘除）
[forgejo.label_templates]
"ai:foreman" = "foreman"
"ai:quick" = "quick"

[[repos]]
name = "CarbonC/deardev"
local_path = "/home/cc/workspace/deardev"
# 仓库级默认模板（当贴默认 ai 标签或未传 -t 时生效）
prompt_template = "foreman"
```

**模板优先级（从高到低）**：
1. 派发时显式指定：`!run repo#42 -t quick` / `deardev run repo#42 -t quick` / Forgejo 命中 `[forgejo.label_templates]` 中的专属标签（如 `ai:quick`）
2. 仓库级 `[[repos]].prompt_template`
3. 全局 `[prompts].initial`
4. `deardev` 内置英文默认模板

> **动态模板（SQLite 覆盖）**：除了写在 `config.toml`，也可以直接用 `deardev template edit <name>`（调 `$EDITOR`）或 Matrix `!template save <name> -- <body>` 把模板存进 `state.db`。同名模板会**优先于 TOML 预设**生效，且不依赖重启 daemon；`rm` 删除后自动回退到 TOML 定义。

### 4.2 包工头模板示例 (`~/.config/deardev/prompts/foreman.tmpl`)

```text
你是包工头，负责拆分任务、委派子代理实现并严格验收，最后提交代码到分支 `{{.Branch}}` 并向 `{{.BaseBranch}}` 提 PR（注明 Closes #{{.IssueNumber}}）。

工作目录：{{.WorktreePath}}
Issue：#{{.IssueNumber}} {{.IssueTitle}} ({{.IssueURL}})

{{if .Docs}}参考文档（位于 .deardev-docs，切勿 git add/commit）：
{{.Docs}}
{{end}}
目标与方案：
{{.Goal}}
```

### 4.3 全部可用模板变量

**初始任务模板 (`initial`)**：
| 变量 | 含义 |
| :--- | :--- |
| `{{.Goal}}` | 自动合并后的完整目标（Issue 标题 + 剥离备忘录后的正文 + 选中的 🚀/链接方案评论 + 可选全量评论），正文留空时也能直接用 |
| `{{.IssueTitle}}` | Issue 标题 |
| `{{.IssueBody}}` | 剥离 `ignore_sections` 后的 Issue 正文 |
| `{{.ApprovedPlan}}` | 选中的 🚀 评论或 URL 指定评论正文 |
| `{{.Comments}}` | `--all-comments` 模式下的讨论串 |
| `{{.Docs}}` | 已拉取文档路径列表（`.deardev-docs/...`，每行一个；无文档时为空字符串） |
| `{{.DocFiles}}` | 文档路径切片 `[]string`（可用 `{{range .DocFiles}}...{{end}}`） |
| `{{.DocsManifest}}` | 文档清单路径 `.deardev-docs/CONTEXT_MANIFEST.md` |
| `{{.Repo}}` / `{{.IssueNumber}}` / `{{.IssueURL}}` | 仓库名、Issue 编号与链接 |
| `{{.Branch}}` / `{{.BaseBranch}}` / `{{.WorktreePath}}` | 当前分支、基分支与 worktree 绝对路径 |
| `{{.DefaultPrompt}}` | 内置英文标准 Prompt 全文（方便外层包裹） |

**返工模板 (`rework`)**：`{{.Branch}}`、`{{.BaseBranch}}`、`{{.WorktreePath}}`、`{{.Reviews}}`、`{{.ReviewItems}}`、`{{.Note}}`、`{{.Docs}}`、`{{.DocFiles}}`、`{{.DefaultPrompt}}`。

**补充模板 (`supplement`)**：`{{.Kind}}`、`{{.Content}}`、`{{.Contents}}`、`{{.Docs}}`、`{{.DocFiles}}`、`{{.DefaultPrompt}}`。

---

## 5. 文档拉取（Google Docs + Forgejo 附件）

- 在有效正文、选中方案评论或补充/返工备注中直接贴 Google Docs / Drive 链接（或 `gdrive:路径`），`deardev` 自动调用 `rclone` 导出为 Markdown（表格/幻灯片自动回退 `xlsx`/`pptx`）。
- 文档下载到 `~/.local/share/deardev/tasks/<task-id>/docs/`，软链到 worktree 内的 `.deardev-docs` 并自动写入 `.git/info/exclude`，绝不会污染 `git status`。
- 平时在 `nvim` 里也可单独调用：`deardev doc pull "https://docs.google.com/document/d/.../edit" -o plan.md`。

---

## 6. Matrix 远程控制与实时补充 (`!append` / `!steer`)

仅在配置的**未加密私有房间**响应 `allowed_users` 发出的 `!` 开头指令（普通聊天全部忽略；超过 2 分钟的历史消息不重放，避免重启误触旧 `!shutdown`）。

### 6.1 全部指令一览

> **手机端高效写法**：
> - **引用回复（Quote-Reply）**：直接引用机器人发出的 **Issue 卡片**或**任务消息**，可省略 `<target>` 或 `<id>`（例如直接回复 `!run codex`、`!logs`、`!append -- 补测`）。
> - **单行 `--` 分隔符**：带附言或正文的指令（`!run`、`!issue`、`!append`、`!steer`、`!rework`、`!template save`）优先用单行 `-- <内容>` 传入（也兼容换行多行正文），本地附言不会写回 Forgejo。

| Matrix 指令 | 说明 |
| :--- | :--- |
| `!run <repo#id \| 评论链接> [agent] [model] [-t <preset>] [--all-comments] [--auto-shutdown] [-- <附言>]` | 远程派发任务（可附带一次性本地 AI 指导） |
| `!issue <repo> [--run] <标题> [-- <正文>]` | 在 Forgejo 创建 Issue（幂等去重；不带 `--run` 时可直接引用卡片回复 `!run [-- 附言]`） |
| `!status`（或 `!ps`） | 查看运行中/排队/近期任务、机器活跃度判定与关机预约状态 |
| `!task <id>` | 查看单任务详情（分支、Session ID、是否已预约关机、PR 链接、Diff、报错） |
| `!logs <id> [行数]` | 查看最近 N 行日志（默认 20 行） |
| `!append <id> [--after-turn] [-- <补充内容>]` | **默认尽快插入**（见下方说明）；加 `--after-turn` 则等当前整轮跑完后再补跑一轮 |
| `!steer <id> [-- <转向指令>]` | 强制立即优雅中断当前步并带着新指令续跑 |
| `!rework <id> [--fresh] [agent] [--model <m>] [-- <备注>]` | 在原 worktree 返工（自动拉取新 PR Review；`--fresh` 重开会话；可换 Agent 接力） |
| `!stop <id>` | 叫停运行中或排队中的任务（保留 worktree 代码现场与 Session） |
| `!cleanup <id>` | 删除该任务本地 worktree（若存在未提交改动会安全拒绝） |
| `!repo [list \| add [target] \| rm <target>]` | 查看已管仓库；`!repo add` 扫描 `workspace_root` 下未纳管仓库并引用回复序号批量纳管；`rm` 仅取消纳管，不删磁盘文件 |
| `!template [list \| show <name> \| save <name> [--kind k] -- <body> \| rm <name>]` | 查看或管理 SQLite/TOML Prompt 模板 |
| `!config [show \| get <key> \| set <key> <value> \| unset <key> \| reload]` | 在线查看/热改配置或重载 `config.toml` |
| `!shutdown` | 空闲时立即进入 60s 倒计时关机；有任务在跑时自动预约 `when-idle` |
| `!shutdown after <id>`（简写 `!shutdown <id>`） | **给已跑起来的任务追加“结束后关机”**（如 Forgejo 自动拉起的任务） |
| `!shutdown when-idle` | 预约在所有任务结束且机器空闲后安全关机 |
| `!shutdown now [--force]` | 立即检测并关机（`--force` 跳过活跃检测） |
| `!shutdown cancel` | 取消正在进行的 60s 倒计时或撤销 `when-idle` 预约 |
| `!help` | 查看命令速查 |

> 提示：每个任务都会分配一个**永久递增的数字短 ID**（如 `#1`、`#2`、`#3`），会在通知、`!status` 和 `deardev status` 最前面显示。所有接受 `<id>` 的 Matrix / CLI 指令都可以直接填数字短 ID（如 `!logs 3`、`!append #3 补一句`、`!stop 3`、`!shutdown 3`），也兼容完整任务 ID（如 `CarbonC-deardev-42`）、短后缀（如 `deardev-42`）或 `repo#42`。

### 6.2 `!append` 在三款 Runner 下的实际行为

| Runner | `!append <id> <内容>`（默认） | `!append <id> --after-turn <内容>` | `!steer <id> <内容>` |
| :--- | :--- | :--- | :--- |
| **`codex`** | 优先调用原生 `codex queue` **不中断热插队**（当前 tool step 结束即读入）；失败则退回中断续跑 | 等整轮结束后 `codex exec resume` | 立即 `SIGINT` 中断并 `codex exec resume` |
| **`agy`** | 立即优雅 `SIGINT` 中断当前步（保住已落盘的 `conversation_id`）→ 几秒内 `-r <id>` 带着补充内容续跑 | 等整轮结束后 `-r <id>` 续跑 | 立即 `SIGINT` 中断并 `-r <id>` 续跑 |
| **`opencode`** | 立即优雅 `SIGINT` 中断当前步 → 几秒内 `-s <id>` 带着补充内容续跑 | 等整轮结束后 `-s <id>` 续跑 | 立即 `SIGINT` 中断并 `-s <id>` 续跑 |

---

## 7. 安全关机机制 (`Power Guard`)

无论通过 Matrix `!shutdown`、`!shutdown after <id>`、本地 `deardev shutdown --after <id>` 还是 Agent 回调 `deardev shutdown --from-task "$DEARDEV_TASK_ID"`，进入关机前都会严格执行四重检查（任意一项不满足或检查报错都会 Fail-Safe 拦截，绝不误关）：

1. **内部任务**：没有正在运行或排队的 `deardev` 任务。
2. **人工活跃进程 (`/proc`)**：检查 `watch_processes`（默认 `agy`/`codex`/`opencode`/`nvim`/`rclone`/`nix`，自动跳过自身/调用链、僵尸进程和后台 `git fsmonitor--daemon`）。
3. **人工登录会话 (`loginctl`)**：
   - 拦截所有活跃/在线的远程 SSH / Remote-SSH / mosh 会话（即使无 TTY）。
   - 本地桌面/TTY 会话必须处于 `IdleHint=yes` 且连续空闲超过 `idle_threshold`（默认 `10m`，优先用单调时钟 `CLOCK_MONOTONIC` 计算，不受时区/夏令时干扰）。
4. **自定义前检脚本（可选）**：`pre_shutdown_check_cmd` 返回非 0 即拦截。

全部通过后会发送 Matrix 通知与桌面 `notify-send` 告警，进入 **60s 宽限期**（随时可 `!shutdown cancel` 取消），倒计时结束前还会**再复检一次活跃度**，依然空闲才执行 `systemctl poweroff`。

> 预约了 `!shutdown after <id>` 或 `when-idle` 后，只要任务全部结束（不论成败）且电脑空闲，都会按上述流程安全关机，避免半夜跑挂电脑白开一宿。

---

## 8. 分层动态配置（`config` / `repo`）与常用 CLI

配置按优先级 **单次任务参数 > SQLite 覆盖 (`state.db`) > `config.toml` > 内置默认值** 解析。路径、Token、Runner 二进制与沙箱权限等信任边界只能留在 `config.toml`；其余运行参数可通过 CLI 或 Matrix 实时热改（daemon 在线时立即生效，离线时下次启动生效）：

```bash
deardev config keys                               # 查看所有支持动态覆盖的键
deardev config set default_agent codex            # 写入 SQLite 覆盖
deardev config unset default_agent                # 清除覆盖，回退到 TOML
deardev config reload                             # 热重载 config.toml

deardev repo list                                 # 查看仓库及来源 (toml / db / db-override)
deardev repo add owner/repo --path ~/workspace/r  # 动态注册仓库
deardev repo set r --agent codex --auto-create-pr=false
deardev repo reset r                              # 清除仓库覆盖，恢复 TOML 定义
```

常用本地 CLI 与排障：

```bash
deardev status                                    # 查看状态（含 #短ID）与电源预约
deardev logs 3 -f                                 # 用短 ID 实时跟踪某任务原始日志
deardev issue new -r <repo> [--ai]                # 用 nvim 起草干净的 Forgejo Issue
deardev run <repo#id> -t foreman --note "只改单测" # 本地派发并附带一次性指导（或 --note-file -）
deardev template edit foreman                     # 用 $EDITOR 编辑数据库模板
deardev append 3 "补一句要求"                      # 本地实时插入补充
deardev shutdown --after 3                        # 给运行中任务追加结束后关机
deardev shutdown --dry-run                        # 只测当前是否满足关机条件，不真关机
```

- **查看日志位置**：`~/.local/share/deardev/tasks/<task-id>/logs/` 与每轮渲染出的 `prompt-*.md`。
- **手动接管会话**：先 `!stop <id>` 或等任务结束，从 `!task <id>` 拿到 `Session` ID，进入 `~/.local/share/deardev/worktrees/<owner>_<repo>/issue-<N>/` 后直接跑 `agy -r <session_id>` / `codex resume <session_id>` / `opencode -s <session_id>` 即可人工接管。
