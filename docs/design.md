# `deardev` 设计文档

## 1. 产品定位

`deardev` 是一个面向单人的**异步开发委托系统**（跑在 NixOS 本地工作站上的 Go CLI + 常驻 Daemon），不是通用 Agent 框架，也不打算在终端或聊天室里再造一个全功能 IDE。

它的职责很克制——把三件事接成一条顺手的流水线：

- **Forgejo**：工作记录的事实来源与 PR 交付门禁
- **Matrix**：移动端与远程遥控平面（下发指令、收状态、紧急叫停/关机）
- **本地 Git Worktree**：隔离的执行环境（跑 `agy` / `codex` / `opencode`、保留现场与会话）

---

## 2. 六条核心设计原则

### 1) Forgejo 是工作的事实来源（Issue 为锚点，PR 为交付门禁）
所有开发任务都锚定在 Forgejo Issue 上，成果通过 PR 交付与 Review。`deardev` 不自建另一套任务追踪系统，也不在 Forgejo 评论区刷机器指令或 YAML 元数据；仓库本身保持干净，半年后翻看仍是一份可读的工程记录。

### 2) 区分「需求」与「委托」
- **半年后仍有价值的内容**（背景、验收标准、选中的方案评论、PR Review）留在 Forgejo。
- **一次性的 AI 委托指导**（例如「先只改 parser、补单测、别动迁移文件」）通过本地 `--note` / Matrix `-- 附言` 传入，**不强加刻板小标题，也不写回 Forgejo** 污染 Issue 正文。

### 3) 四组件各司其职
| 组件 | 职责边界 |
| :--- | :--- |
| **TOML (`config.toml`)** | 只读启动基线与信任边界（数据目录、Token/凭证、Runner 二进制与沙箱权限、`allowed_users` 等，仅改文件+重启/重载生效） |
| **SQLite (`state.db`)** | 动态配置覆盖、仓库注册、Prompt 模板与任务运行态（支持在线 `!config`/`!repo`/`!template` 热改） |
| **Forgejo** | Issue 归档、触发标签与原生 PR Review（Request Changes / Merge） |
| **Matrix** | 移动端低摩擦入口、进度通知与幂等控制面（仅未加密私有房间） |

### 4) 信任主人，防止事故
系统只服务单人主人，不做层层确认弹窗。安全重心放在防误操作与防越权：
- `matrix.allowed_users` 与 `forgejo.allowed_authors` 显式配置且 **fail-closed**（空列表直接拒绝指令）。
- 动态配置接口禁止覆盖凭证、二进制路径、沙箱模式与权限边界。
- 自动清理 worktree / 自动关机前严格检查未提交改动、活跃进程与登录会话，宁可跳过/拦截也不丢数据。

### 5) 显式命令，隐式定位
- **显式命令**：所有 Matrix 操作必须以 `!` 开头，普通聊天永远不会误触发，也绝不靠 LLM 去“猜”你想操作哪个任务。
- **隐式定位**：在 Matrix 中对 Issue 卡片或任务消息使用**引用回复（Quote-Reply）**，即可省略 `<target>` 或 `#id`；若同时写了显式 ID 且与引用目标冲突，直接报错拒绝。

### 6) 一个能力，两种入口，一套语义
CLI 与 Matrix 共享同一套业务语义与配置解析，但各自贴合使用场景：
- **CLI** 面向键盘与脚本：支持 `$EDITOR` 编辑模板/Issue（`deardev template edit`、`deardev issue new`）、`--note` / `--note-file -` 管道输入与 `--json` 输出。
- **Matrix** 面向手机端单手输入：优先支持单行 `-- <正文/附言>` 分隔符（同时兼容换行多行正文与引用回复）。

---

## 3. 端到端闭环示例

下面是一次典型的手机端远程委托流程：

1. **建单**：在 Matrix 发出单行指令创建 Forgejo Issue（返回带引用锚点的 Issue 卡片）：
   ```text
   !issue deardev 支持导出 JSON 报告 -- 需要包含任务耗时与 PR 链接
   ```
2. **带附言派发**：直接**引用回复**那张 Issue 卡片（无需手打 `owner/repo#42`）：
   ```text
   !run codex -t foreman -- 先补单测，保持 CLI 输出兼容
   ```
3. **中途补充 / 返工**：
   - 跑的过程中引用任务通知回复：`!append -- 顺便更新 docs/usage.md`
   - 若 PR Review 需要返工，引用同一条任务消息回复：`!rework --fresh -- 按 PR 第 2 条意见拆小函数`
4. **合并后自动收尾**：在 Forgejo 合并该 PR 后，daemon 轮询检测到 `merged`：
   - 自动 `git fetch` 并快进同步本地基线分支（如 `main`）
   - 若对应 worktree 无未提交改动，自动移除 worktree 并标记为 `cleaned`
   - 向 Matrix 发送一条带同步与清理结果的合并通知
