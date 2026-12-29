# loopd 路线图

[English](ROADMAP.md) · **简体中文**

`loopd` 是受 `.github/ratchet.json` 约束的单运行时**面向长程 AI 执行的可信交付裁决与故障恢复内核（Agent Delivery & Recovery Kernel）**（Node.js `>= 24.19.0` + Go `>= 1.24.0`、`AF_UNIX 0600`、单写者 SQLite WAL、零运行时依赖）。

**收缩后的产品判断**：强模型会持续吸收探索分工、任务规划与上下文整理能力，但不能自行授予权限、仅凭语言证明外部 Git 事实，或在进程崩溃后凭空留存证据。在实证数据明确证明必要性之前，`loopd` 保持冻结在 **9 命名空间 / 45 RPC / Schema v5 / `<= 8,750` 核心 LOC / 零运行时依赖**（`board.*` 可选且永久冻结），将全部投入用于验证现有架构相对加固基线的真实价值。

---

## 已交付基线（`v0.1`–`v0.5.2`）

| 版本 | 已交付能力 | 实测基线 |
| --- | --- | --- |
| **`v0.1`** | 确立硬范围边界、Unix 手册风格文档、纯标准库 `scripts/ratchet_check.py` 与 `.github/ratchet.json` | 彻底清除历史 GUI/工作台、安装器、skills 与未执行 `.lean` 形式化演示 |
| **`v0.2`** | 预编译 Node 24 守护进程（`loopd/dist/`）、静态 Go `loopctl`/`loop-runner`、单写者 SQLite WAL 组提交（`64-op / 2 ms`，单操作 `SAVEPOINT`）、`4x query_only` 只读连接池 | CLI P95 `4.94 ms`（`71.5x`）、热 `goal.get` `0.32 ms`、64 Agent 并发写 `12,291 ops/s`（`0 SQLITE_BUSY`） |
| **`v0.3`** | 可选 `board.*` 总线（`if_channel_seq`、`body_cut`、`Park Blocked`、`@mention`、`│ ` 前缀）、带种子 DST（`tests/dst/`）、0 Token 混沌测试（`tests/long_horizon/`）、清除历史 `loopx/` 与 Python | `loopd/src/` 零 `O_EXCL`/`flock`/`.localeCompare()`，静默 ABBA 压测工具（`scripts/perf/`） |
| **`v0.4`** | 内置 `--sweep-interval-ms` 租约回收器、多工作器 `loop-runner --workers N`、`artifact://sha256` 证据包、`SELF_REVIEW_FORBIDDEN`、`auth.{status,lease,revoke}`、6 信号 `RunawayGuard`、`scripts/experiment_ratchet.mjs` | `7,250` 核心 LOC 基线、`0` 运行时依赖、5 项必过 CI 检查 + DCO |
| **`v0.5`** *（PR #12）* | **可信交付与恢复内核**（Schema v5 / `PRAGMA user_version = 5`，9 命名空间 / 45 RPC）：`--auth-mode enforce` + `--admin-token` + 主体绑定 + `UNAUTHENTICATED`/`PERMISSION_DENIED`/`GATE_FAILED`；可选**候选交付屏障**（`CandidateManifest`、`spec.delivery` 任务/集成门禁、原子 `goal.transition` 确保 `V(B+A)=1` 且 `V(B+C)=1` 绝不放行 `V(B+A+C)`）；5 项内核 P1 修复 + `allowHalfOpen` + `--sync normal\|full` + `rowid DESC` 排序；失败关闭 Go Runner（P0 工作树保全、私有 `refs/loopd/recovery/<K>`、端到端 SHA-256 与严格 JSON 判定、Go `1.24.0`）；仅提交对象失败关闭棘轮 + 禁止集单调性 + 4 套独立 Oracle/负对照 DST | 核心内核 `8,282 / 8,750` LOC（硬顶 `12k`）、`84` 项内核单测、`58` 项 DST、`5` 项长程混沌、`45` 项棘轮自测、`14` 项压测负对照、3 组 ABBA、Git Trailer DCO |
| **`v0.5.1`** *（PR #13）* | **真实演练驱动的 Runner P1 修复**（仅改 `cmd/loop-runner/**`，零内核/Schema/棘轮变更）：（1）流式 Codex NDJSON 与严格 Claude JSON 评审提取，继续经由未改动 `ParseReviewVerdict` 校验（仍要求进程退出码 `0`）；（2）Linux `PR_SET_CHILD_SUBREAPER` 进程组看门狗，单一来源 `SIGTERM`、父进程 `SIGKILL` 立即清扫 `-pgid` 并经 `/proc` 回收孤儿后代（诚实声明 OS 与脱离 PG 边界）；（3）真实 Token 计量（`U = ceil(T/1000)`、描述符锚定 `0600` `LOOPD_USAGE_FILE`、`meter=reserve_fallback` + `reason`、超额不静默截断，被内核拒绝时标 `unreconciled_exposure` 并以 `outcome_unknown` 保留保守扣账） | 未改棘轮门禁 PASS、Linux `-race` 与 Linux/Darwin `CGO_ENABLED=0` 及 `84` 单测/`58` DST 通过、针对 `v0.5.1` Runner 修复的真实复验通过（区别于第 4 周 `n=1` A/B 试点的 **CONDITIONAL PASS** 结论；18–72 小时多样本自治与优于加固版 A+ 对照组的证明待 `v0.6` 验证） |
| **`v0.5.2`** *（PR #16）* | **回合后单调预算结算**（零新增 RPC / Schema v5 / 未改棘轮）：显式预留绑定 `budget.spend(..., allow_overrun: true)`、`overrun_units`/`over_budget` 派生欠账字段（冻结 `board.snapshot.budget` 不变）、欠账下 `budget.admit` 严格拒入（含 `0` 单位）、`loop-runner` 启用与 `loopctl budget spend --allow-overrun` | 未改棘轮 PASS、K01–K12 内核单测 + Go `-race` + 超额阴影 Oracle + 编译版 C4a（`1094/150`）与 Row 7（`2071/2000` 交付）DST 全绿 |

---

## 修正阶段规划（`v0.5.1` 维护期 → `v1.0`）

| 阶段 | 允许交付的内容 | 进入下一阶段的条件 |
| --- | --- | --- |
| **`v0.5.1` 维护期** | 实验性 `v0.5.1` GitHub Release + About/Topics、未改棘轮下 `>= 32 KiB` 无损净减字节、UDS 客户端一致性核查、`--auth-token-fd` / 工作树外受控 `0600` 凭证卫生 | 可复现实验基线且恢复字节余量 |
| **`v0.6-alpha`** | 极薄外部四权分离集成参考路径、复用现有 `verify.*` 的四态私有 Verifier 交接契约、独立外部交付 Oracle | 全部 6 项强制反例与负对照通过 |
| **`v0.6-beta`** | 多仓库（`>= 3` 仓）、多执行器（Codex + Claude Code）、三阶段（0-Token -> 18h 探索 -> 锁定配置含 72h 尾部）对比**加固版 A+** 配对实证（含 Runner 对比 Daemon 消融） | 安全红线（`0/N`）与经济/交付 GO 门槛同时通过 |
| **`v0.6`** | 仅修复实证暴露的真实缺陷并发布可复核结果 | 独立用户重复成功采用（`>= 2` 位外部使用者） |
| **`v0.7+`** | *（不预定功能 / 证据门控）* 仅保留有实证收益支持的定向优化 | 每项优化具备明确基线与可测收益 |
| **`v1.0`** | 正式线缆协议兼容承诺、完整黑盒一致性套件、支持范围内的迁移矩阵 | 存在需要长期兼容的真实外部消费者 |

---

## `v0.6` — 面向加固版 A+ 的集成交付实证验证

**核心目标**：在批准任何内核或协议扩张之前，通过对比真正**加固版 A+** 对照栈（Git worktree + 不可变引用 + 权限隔离 + 受保护分支 + 确定性 CI + SQLite + 崩溃保留预占脚本），验证 `loopd` 是否带来可测量的可靠性与交付成本优势。

- **严格四权分离外部集成参考路径（`v0.6-alpha`）** — *明确否决一体化 `--mode integrator`*：
  - 在 `loopd/src/` 之外严格隔离四项权限：**（1）外部 Integrator** 合并恢复引用至隔离工作树并在验证前冻结不可变集成提交 `I`（不持有 Verifier 或 Publisher 权限）；**（2）独立 Private Verifier** 使用可信领域配置与独立 `reviewer` 主体验证冻结的 `I`，并在现有 Manifest 与外部交接证据中共同绑定 `repo + goal/spec identity + base OID + input candidate digests + integrated OID + verifier/rule version`（另含请求身份、期限与证据摘要）；**（3）`loopd` 交付屏障** 在现有 9 命名空间 / 45 RPC / Schema v5 上裁决本地账本准入；**（4）外部受保护 Publisher / Merge Gate** 按 CAS/CI/DCO 更新受保护分支并记录可审计发布凭据（本地 `goal.transition(completed)` 绝不等同于远端已推送）。
- **四态 Private Verifier 交接契约（`PASS` / `FAIL` / `UNAVAILABLE` / `UNKNOWN`）**：
  - 作为外部交接契约复用现有 `verify.*`（零新增 RPC 或 Schema 变更）。`UNAVAILABLE`（确认未启动）允许在原预算与期限内有限重试；`UNKNOWN` 同时涵盖未知验证结果（如 `TIMEOUT`，超时绝非领域判决）与 `verify.record_result` 提交 ACK 丢失（结果已产出，不得盲目重跑测试）。`UNKNOWN` 绝不产生 `PASS`/`FAIL`，绝不释放预占或发起重复请求，仅通过查询或以原 `effect_id` 及完全相同请求内容幂等重放对账。
  - 须先通过 **6 项强制反例**（及负对照）：（1）`V(B+A)=1` 且 `V(B+C)=1` 但 `V(B+A+C)=0` 阻断；（2）`PASS` 后基线前进 `B0 -> B1` 旧证据不得批准新组合；（3）`PASS` 后、`verify.record_result` 前进程强杀；（4）已提交结果 ACK 丢失经原 `effect_id` 与同内容重放对账；（5）远端推送成功、本地对账前崩溃且远端再进 `P -> P+1` 经发布凭据核对；（6）同请求冲突结果（`EFFECT_ID_REUSED`）及迟到/错主体/错候选物结果拒绝。
- **凭证传递卫生（`--auth-token-fd` 优先；`SO_PEERCRED` 降级 P2）**：
  - 优先提供 `--auth-token-fd`（及守护进程管理令牌安全传递）与工作树外受控 `0600` 令牌文件，避免凭证进入 argv、环境变量、日志与不可信子进程。诚实边界：FD/`0600` 仅缩小暴露面，不构成同 UID 敌对进程间的完整隔离；仅在真实多 UID 部署需求出现时增加 Linux `SO_PEERCRED` 策略。
- **加固版 A+ 配对实证与 Runner-vs-Daemon 消融（`v0.6-beta`）**：
  - 在 `>= 3` 个含基线移动与真实集成冲突的多分支仓库上执行分层随机 AB/BA 配对，严格控制变量（同仓库、同初始提交、同目标、同模型版本、同角色配置、同资源上限；B 臂显式启用 `--auth-mode enforce` 与交付屏障），覆盖 Codex 与 Claude Code，由独立外部裁判判分；正常运行与注入故障（在相同语义边界注入 `kill`、`timeout`、`lost ACK`）分组报告。执行 **Runner-vs-Daemon 消融实验**，为 A+ 提供同等进程监督、计量与输出解析能力，以剥离纯守护进程价值。

### `v0.6` 退出标准（安全与经济/交付联合 Go/Pivot/Stop 门槛）

以下三组条件须同时满足；协议与内核继续冻结在 **9 命名空间 / 45 RPC / Schema v5 / `loopd/src/ <= 8,750` LOC**（`board.*` 永久冻结）：

1. **安全红线与即时 Safety STOP（须报告真实暴露次数 `0/N`；未触发过的危险路径 `0/0` 不算通过安全证据）**：`0/N` 已承诺成果丢失、`0/N` 失租/越权发布、`0/N` 错主体/错候选物/错规则批准、`0/N` 未经集成验证误放行、`0/N` 无法解释的预算与消耗漂移。任一真实安全违规立即触发 **Safety STOP**（暂停扩张 -> 构造失败 DST -> 修复 -> 复验；经济收益绝不可抵消安全缺陷）。
2. **相对加固版 A+ 的经济与交付门槛**：
   - 按期独立验收交付率非劣于 A+（下降不得超过 `5` 个百分点）；
   - 单位独立验收交付总成本 `C_delivery = (C_model + C_compute/CI + C_human + C_maintenance) / N_accepted` 下降 `>= 20%`，其中 `N_accepted` 仅计规定期限内独立验收通过的唯一完整交付，分子包含失败、重试、超时与放弃尝试成本，零成功交付不得计为低成本，且不以原始 Token 下降为前提假设；
   - 每个已分配目标的非计划人工恢复次数下降 `>= 30%`；
   - 上述两项配对比值的 **95% 置信区间上界均 `< 1`**，跨仓库/模型/真实故障率稳健，且 Runner-vs-Daemon 消融确认守护进程独立价值。
3. **独立重复采用与 Investment STOP**：`>= 2` 位独立于作者的真实使用者在自有仓库部署交付，不靠作者介入完成一次故障恢复并主动二次使用。经济或采用门槛未达标（独立于即时 Safety STOP）触发 **Pivot** 或 **Investment STOP**（定格为紧凑维护工具，停止功能扩张）。

---

## `v0.7+` — 不预定功能 / 证据门控与长期冻结范围

`v0.7+` 不预先承诺任何功能，仅在具备明确基线与实测收益时推进：

- **等待实测证据再决定**：`context.project` / 恢复投影（先测量 P95 恢复耗时、读取字节与缺信息返工率，优先客户端组合；即使给现有 RPC 加参数也属于协议变更，不得绕过冻结）、薄 UDS 传输层复用（先完成一致性核查）、官方 Runner 候选物构造模式、`sun_path > 107` 提前诊断、`--sweep-backoff-ms`、有证据的有限非法判定重试、后继目标体验与大规模扩展工作（廉价 `history-300` 退化观测现阶段保持启用，无需为此立大版本）。
- **砍掉或长期冻结**：一体化 `--mode integrator`、原地 `goal.rebase`、`SSE`、远端 CAS 镜像、Meta Model / Bellman 剪枝、`board.*` 社交/注意力特性、远端工作器联邦 / 分布式共识 / 跨区高可用、Go/Rust 守护进程重写及通用 Go SDK。

## `v1.0` — 线缆协议冻结与黑盒一致性套件

- 在存在真实长期兼容消费者后，冻结 `PROTOCOL.md` v1 NDJSON 结构、错误码体系与 `effect_id` / `request_digest` 兼容承诺；最小黑盒一致性检查与迁移中断回滚测试按需前置。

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

*容量策略*：当前里程碑优先通过无损去重释放字节余量（`v0.5.1` 维护期 `>= 32 KiB`），不得弱化负对照或将 DST 偷移至评测目录；未来仅在新里程碑确有证据时引入生产/测试/其他分类限额，并保留全局硬顶与防规避检查。

### 四条不可妥协的工程铁律

1. **单一权威运行时与失败关闭反熵棘轮** — 严禁双语言桥接或历史目录回潮；`scripts/ratchet_check.py` 解析 `${base_ref}^{commit}`，在 `--base-ref` 不可读时失败关闭，强制禁止集合单调不减，同里程碑内各项上限只降不升。
2. **零外部应用文件锁与区域无关摘要** — 写操作经由 SQLite WAL 单写者 Actor 串行落盘（`loopd/src/` 与评测套件禁用 `O_EXCL`、`flock`、`.ts-effect.lock`、`.localeCompare()`）。
3. **独立 Oracle 与负对照优先于形式化表演** — 任何正确性承诺均须在 `tests/dst/` 中针对真实 SQLite/UDS/Git 进程提供独立参考模型与负对照测试，证明回归可被检出。
4. **阻断式 CI 与严格 DCO** — 所有 PR 仅在全部阻断式 CI（`ci.yml` + Git Trailer 校验作者一致的 `dco.yml`）变绿后合并；禁止 `--admin` 绕过与 `runtime-main-*` / `desktop-main-*` 标签。

### 永久非目标（永不进入 `loopd`）

- **不做 UI、桌面壳与安装器**：不包含 Web 控制台、工作台、Electron/Tauri 应用或自动更新器。
- **不做聊天机器人、厂商 SDK 与 KV-Cache 引擎**：不在 `loopd` 内集成飞书/Slack 连接器、厂商 LLM 封装或 GPU/SSD 物理 KV-Cache 卸载与分页算法。
- **不强制探索流程、不引入重型分布式基础设施**：不对普通探索任务强制 Planner/Reviewer 仪式，不强依赖 Postgres/Redis/Kafka 集群，不引入 Python 桥接、遥测或未执行的 `.lean` 演示。
