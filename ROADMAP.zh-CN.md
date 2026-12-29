# loopd 路线图

[English](ROADMAP.md) · **简体中文**

`loopd` 是受 `.github/ratchet.json` 约束的单运行时**面向长程 AI 执行的可信交付裁决与故障恢复内核（Agent Delivery & Recovery Kernel）**（Node.js `>= 24.19.0` + Go `>= 1.24.0`、`AF_UNIX 0600`、单写者 SQLite WAL、零运行时依赖）。

**收缩后的产品判断**：强模型可以自行安排探索分工、拆解步骤与草稿记录，但不能仅凭自身判断获得权限、改变外部 Git 事实或证明组合成果值得交付。`loopd` 将公共协议冻结在 **9 命名空间 / 45 RPC**（`board.*` 降为可选且冻结扩张），将工程投入集中于可信权限边界、崩溃恢复与集成候选验收。

---

## 已交付基线（`v0.1`–`v0.5.1`）

| 版本 | 已交付能力 | 实测基线 |
| --- | --- | --- |
| **`v0.1`** | 确立硬范围边界、Unix 手册风格文档、纯标准库 `scripts/ratchet_check.py` 与 `.github/ratchet.json` | 彻底清除历史 GUI/工作台、安装器、skills 与未执行 `.lean` 形式化演示 |
| **`v0.2`** | 预编译 Node 24 守护进程（`loopd/dist/`）、静态 Go `loopctl`/`loop-runner`、单写者 SQLite WAL 组提交（`64-op / 2 ms`，单操作 `SAVEPOINT`）、`4x query_only` 只读连接池 | CLI P95 `4.94 ms`（`71.5x`）、热 `goal.get` `0.32 ms`、64 Agent 并发写 `12,291 ops/s`（`0 SQLITE_BUSY`） |
| **`v0.3`** | 可选 `board.*` 总线（`if_channel_seq`、`body_cut`、`Park Blocked`、`@mention`、`│ ` 前缀）、带种子 DST（`tests/dst/`）、0 Token 混沌测试（`tests/long_horizon/`）、清除历史 `loopx/` 与 Python | `loopd/src/` 零 `O_EXCL`/`flock`/`.localeCompare()`，静默 ABBA 压测工具（`scripts/perf/`） |
| **`v0.4`** | 内置 `--sweep-interval-ms` 租约回收器、多工作器 `loop-runner --workers N`、`artifact://sha256` 证据包、`SELF_REVIEW_FORBIDDEN`、`auth.{status,lease,revoke}`、6 信号 `RunawayGuard`、`scripts/experiment_ratchet.mjs` | `7,250` 核心 LOC 基线、`0` 运行时依赖、5 项必过 CI 检查 + DCO |
| **`v0.5`** *（PR #12）* | **可信交付与恢复内核**（Schema v5 / `PRAGMA user_version = 5`，维持 9 命名空间 / 45 RPC）：`--auth-mode enforce` + `--admin-token` + 主体绑定 + `UNAUTHENTICATED`/`PERMISSION_DENIED`/`GATE_FAILED`（`SELF_REVIEW_FORBIDDEN`/`AUTHOR_UNKNOWN`）；可选**候选交付屏障**（`CandidateManifest`、`spec.delivery` 任务/集成门禁、原子 `goal.transition` 确保 `V(B+A)=1` 且 `V(B+C)=1` 绝不放行 `V(B+A+C)`）；5 项内核 P1 修复 + `allowHalfOpen` + `--sync normal\|full` + `rowid DESC` 排序；失败关闭 Go Runner（P0 工作树保全、私有 `refs/loopd/recovery/<K>`、端到端 SHA-256 与严格 JSON 判定、Go `1.24.0`）；仅提交对象失败关闭棘轮 + 禁止集单调性 + 4 套独立 Oracle/负对照 DST | 核心内核 `8,282 / 8,750` LOC（硬顶 `12k`）、`84` 项内核单测、`58` 项 DST、`5` 项长程混沌、`45` 项棘轮自测、`14` 项压测负对照、3 组 ABBA、Git Trailer DCO |
| **`v0.5.1`** *（PR #13）* | **真实演练驱动的 Runner P1 修复**（仅改 `cmd/loop-runner/**`，零内核/Schema/棘轮变更）：（1）流式 Codex NDJSON 与严格 Claude JSON 评审信封提取，继续经由未改动 `ParseReviewVerdict` 校验（仍要求进程退出码 `0`）；（2）Linux `PR_SET_CHILD_SUBREAPER` 进程组看门狗，单一来源 `SIGTERM`、父进程 `SIGKILL` 立即清扫 `-pgid` 并经 `/proc` 回收孤儿后代（诚实声明 OS 与脱离 PG 边界）；（3）真实 Token 计量（`U = ceil(T/1000)`、工作树外描述符锚定 `0600` `LOOPD_USAGE_FILE`、缺失/异常回落 `meter=reserve_fallback` + `reason`、超额不静默截断，被内核拒绝时标 `unreconciled_exposure` 并以 `outcome_unknown` 保留保守扣账） | 未改 `.github/ratchet.json` 门禁 PASS（`<= 1,950,000 B`）、Linux `-race` 与 Linux/Darwin `CGO_ENABLED=0` 及 `84` 单测/`58` DST 通过、针对 `v0.5.1` Runner 修复的真实复验通过（区别于第 4 周 `n=1` A/B 试点的 **CONDITIONAL PASS** 结论；18–72 小时多样本自治与优于加固版 A+ 对照组的证明待 `v0.6` 验证） |

---

## `v0.6` — 对比加固版 A+ 的多样本 18–72 小时 A/B、私有 Verifier 交接与有界增量恢复

**核心目标**：在任何协议扩张之前，通过多样本 18–72 小时真实多执行器工程交付对照，在**加固版 A+ 对照组**（而非仅简易脚本对照）上证明可测量的可靠性与交付成本收益。

- **多样本 18–72 小时受控 A/B 验证** *（核心继续投入门槛）*：
  - 使用两类异构执行器（如 Codex 与 Claude Code）在多个多分支仓库中覆盖基线移动、进程强杀、验证超时与回执丢失，对比 **A+ 组（带不可变引用与鉴权的加固 Git worktree + 受保护分支 + CI + SQL/脚本）** 与 **B 组（`loopd`）**。
  - 硬门槛：`0` 成果丢失、`0` 失租覆盖、`0` 错对象验收、`0` 无法解释的预算/Token 漂移，并在不夸大原始 Token 节省的前提下，可统计地降低人工恢复介入次数与单位有效交付全成本（`C_delivery`）。
- **外部私有 Verifier 最小交接契约**：
  - 复用现有 `verify.*` RPC 明确外部验证交接契约（不可变候选引用、规则版本、请求标识、截止时间，严格区分测试失败与验证器不可用/超时/未知），不向守护进程内塞入插件执行引擎。
- **有界增量恢复投影（`context.project`）**：
  - 提供确定性、受字节预算约束的增量投影（`since_seq`、`budget_bytes`、截断游标），返回当前目标、可执行任务、阻塞原因、预算、待决门禁与最新候选引用。
- **OS 级凭证边界与暂缓 P2 工程易用性**：
  - 补齐 Linux `SO_PEERCRED` 对端校验与继承 FD 传密（禁止命令行/环境变量暴露）；落地 `v0.5` 实测暂缓的 P2 易用性（启动期校验 `sun_path > 107`、可配 `--sweep-backoff-ms`、有界非法判定重试策略、后继目标工作流——明确不做原地 `goal.rebase`）。

*验收标准*：多样本 18–72 小时 A/B 在加固版 A+ 对照下通过零丢件与零误放行红线；`loopd/src/ <= 9,500` LOC；`board.*` 保持冻结。

---

## `v0.7+` — 有条件扩展与流式订阅 *（以 `v0.6` 真实 A/B 证据为前提）*

- **`history-300` 线性扩展压测**：在 300+ 历史回合与事件下验证读取/监听延迟与内存线性可控。
- **可选零轮询流式推送与远端 CAS 镜像**：仅在单机多仓交付可靠性成立后，再评估 `SSE`（`Last-Event-ID`）与 `artifact://sha256/<D>` 远端只读镜像。

### 明确暂缓事项（未通过多样本 18–72 小时真实 A/B 验证前不进入主线）

- **3B–9B Meta Model 与 Bellman 自动淘汰**：在交付真假标签与反事实样本可靠之前冻结，禁止局部难度估计提前砍掉困难但可行的路线。
- **看板社交与注意力调度扩展（`FOCUS_LIMIT`、`channelUnmuteWindow`、`to_answer_list`）**：不进入内核状态机；探索协作交给通用工具而非交付账本。
- **远端工作器联邦 / 分布式共识 / 跨区高可用**：单机跨系统正确性（`SQLite + Git + Verifier`）未充分验证前不扩大故障域。
- **Go/Rust 守护进程重写**：在 `PROTOCOL.md` v1 稳定且出现明确替换收益之前，不维护第二套守护进程实现。

---

## `v1.0` — 线缆协议冻结与黑盒一致性套件

- 在正式向后兼容与废弃策略下冻结 `PROTOCOL.md` v1 NDJSON 线缆结构、错误码体系及 `effect_id` / `request_digest` 规范。
- 维护跨版本 SQLite Schema 迁移矩阵（`v1 -> vN`）含迁移中途回滚测试，以及实现无关的黑盒 `loopd-conformance` 一致性套件。

---

## 永久预算上限、工程铁律与明确非目标

### 棘轮门禁上限（`v0.5` 当前值 / 硬顶）

| 检查面 | 当前上限 / 硬顶 | 强制机制 |
| --- | --- | --- |
| `loopd/src/` 核心内核 | `<= 8,750` LOC（硬顶 `HARD_KERNEL_CAP_LOC = 12,000`） | `max_loopd_core_loc` |
| `README.md` / `README.zh-CN.md` | `<= 10,240 B` / `<= 12,288 B`（均 `<= 200` 行，跨里程碑只降不升） | `max_readme_*`, `max_readme_zh_*` |
| `ROADMAP.md` / `ROADMAP.zh-CN.md` | `<= 16,384 B` / `<= 18,432 B`（均 `<= 260` 行，跨里程碑只降不升） | `max_roadmap_*`, `max_roadmap_zh_*` |
| `AGENTS.md`, `CONTRIBUTING.md` | 单文件 `< 4 KB` | 评审纪律 |
| 矢量图（`assets/*.svg`） | `<= 3` 个，单文件 `<= 32 KiB`（纯矢量；其余路径禁止） | `allowed_svg_prefix`, `max_svg_*` |
| 历史 `loopx/`、`docs/`、`packages/`、`man/`、Python 打包文件 | `0` 个文件（禁止集合单调不减；删减即阻断） | `forbidden_dirs`, `forbidden_files` |
| 非评测仓库总规模（含 `tests/dst/`） | `<= 42,000` LOC / `<= 1,950,000 B`（硬顶 `45k` LOC / `2.2 MiB`） | `max_total_loc`, `max_total_bytes` |
| 评测套件（`tests/long_horizon/`、`benchmarks/`） | `<= 2,200` LOC / `<= 163,840 B`（硬顶 `5,000` LOC / `256 KiB`） | `max_eval_suite_*` |

### 四条不可妥协的工程铁律

1. **单一权威运行时与失败关闭反熵棘轮** — 严禁双语言桥接或历史目录回潮；`scripts/ratchet_check.py` 解析 `${base_ref}^{commit}`，在 `--base-ref` 不可读时失败关闭，跨里程碑强制禁止集合单调不减，同里程碑内各项上限只降不升。
2. **零文件锁与区域无关摘要** — 写操作经由 SQLite WAL 单写者 Actor 串行落盘（`loopd/src/` 与评测套件禁用 `O_EXCL`、`flock`、`.ts-effect.lock`、`.localeCompare()`）。
3. **独立 Oracle 与负对照优先于形式化表演** — 任何正确性承诺均须在 `tests/dst/` 中针对真实 SQLite/UDS/Git 进程提供独立参考模型与负对照测试，证明回归可被检出。
4. **阻断式 CI 与严格 DCO** — 所有 PR 仅在全部阻断式 CI（`ci.yml` + Git Trailer 校验作者一致的 `dco.yml`）变绿后合并；禁止 `--admin` 绕过与 `runtime-main-*` / `desktop-main-*` 标签。

### 永久非目标（永不进入 `loopd`）

- **不做 UI、桌面壳与安装器**：不包含 Web 控制台、工作台、Electron/Tauri 应用或自动更新器。
- **不做聊天机器人、厂商 SDK 与 KV-Cache 引擎**：不在 `loopd` 内集成飞书/Slack 连接器、厂商 LLM 封装或 GPU/SSD 物理 KV-Cache 卸载与分页算法。
- **不强制探索流程、不引入重型分布式基础设施**：不对普通探索任务强制 Planner/Reviewer 仪式，不强依赖 Postgres/Redis/Kafka 集群，不引入 Python 桥接、遥测或未执行的 `.lean` 演示。
