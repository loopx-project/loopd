# loopd 路线图

[English](ROADMAP.md) · **简体中文**

`loopd` 是受 `.github/ratchet.json` 约束的单运行时 Node.js 24 + Go 控制面守护进程（`AF_UNIX 0600`、单写者 SQLite WAL、零运行时依赖）。内核仅负责持久化协调状态与硬执行不变量；运行时适配器、元控制器与传输桥接均在 `loopd/src/` 之外演进。

本路线图汇总了多类长程 Agent 生产系统的工程实践——LoopX 的五条持久化与隔离教训、Botiverse Raft v1.45、Google Antigravity `/swarm`、腾讯 `agent-harness`/WorkBuddy、MiniMax Code（`arXiv:2612.13801`）、Claude Code、Codex、Meta `mini-swarm`——以及 `v0.4` 真实多工作器实测暴露出的摩擦点。

---

## 已交付基线（`v0.1`–`v0.4`，已合入 `main`）

| 版本 | 已交付能力 | `main` 实测基线 |
| --- | --- | --- |
| **`v0.1`** | 确立硬范围边界、Unix 手册风格文档、纯标准库 `scripts/ratchet_check.py` 与 `.github/ratchet.json` | 彻底移除历史 GUI/工作台、安装器、skills 与未执行 `.lean` 形式化演示 |
| **`v0.2`** | 预编译 Node 24 守护进程（`loopd/dist/`）、静态 Go `loopctl`/`loop-runner`、单写者 SQLite WAL 组提交（`64-op / 2 ms`，每操作独立 `SAVEPOINT`）、`4x query_only` 只读连接池 | CLI P95 `4.94 ms`（`71.5x`）、热 `goal.get` `0.32 ms`、64 Agent 并发写 `12,291 ops/s`（`0 SQLITE_BUSY`） |
| **`v0.3`** | 状态面板优先 `board.*`（`if_channel_seq`、`body_cut`、`Park Blocked`、`@mention` 监听、`│ ` 防伪造前缀）、带种子确定性故障仿真 DST（`tests/dst/`）、0 Token 混沌测试（`tests/long_horizon/`）、`benchmarks/live_pareto/`、清除历史 `loopx/` 与 Python | `loopd/src/` 零 `O_EXCL`/`flock`/`.localeCompare()`，静默 ABBA 压测工具（`scripts/perf/`） |
| **`v0.4`** | Schema v4（`9` 命名空间 / `45` RPC / `15` 张表）、内置 `--sweep-interval-ms` 租约回收器、多工作器 `loop-runner --workers N`（`--role-filter`/`--tag-filter`、持久化 `loopd-work/*` 分支、`artifact://sha256` 证据包、`--mode reviewer`）、`SELF_REVIEW_FORBIDDEN` 反自审与 `subject_sha` 新鲜度、`auth.{status,lease,revoke}`、看板 `visibility_filter`、6 信号 `RunawayGuard`、`scripts/experiment_ratchet.mjs`、ByteByteGo 矢量架构/流程图 | **`7,250` 核心 LOC**（`loopd/src/`）、`0` 运行时依赖、`main` 分支 5 项必过 GitHub Actions 门禁 + DCO 签核 |

---

## `v0.5` — 外部运行时适配、OS 级沙盒与凭证隔离、多工作器实时 Pareto

**核心目标**：在不膨胀 `loopd/src/` 的前提下扩展外部 Agent 运行时接入，补齐本机同 UID 权限边界，消除 `v0.4` 真实联调暴露的工程摩擦。

- **一等外部适配器与独立 MCP 桥接** *（严格位于 `loopd/src/` 之外）*：
  - 在 `cmd/loop-runner/` 中新增 `--adapter agy`（Antigravity CLI，含配额/容量错误分类与防嵌套 swarm 护栏）、`--adapter mcode`（MiniMax Code，`arXiv:2612.13801`）及 `--adapter dsh`。
  - 提供独立外部 **MCP Bridge** 二进制，将 `loopd` UDS RPC 映射给 MCP 客户端，保持守护进程内部零 HTTP 与零 MCP 协议状态。
- **OS 级隔离与本机凭证边界加固**：
  - 堵住同 UID 访问本地 UDS 令牌的边界缺口：Linux 引入 `SO_PEERCRED` 对端 PID/UID 校验并结合 `landlock`/`seccomp` 约束工作子进程，macOS 配套 `seatbelt` 配置。
  - 将短期 `auth.lease` 令牌通过继承文件描述符（FD）安全传递给工作子进程（禁止经由命令行参数或环境变量泄漏），并在 Windows 侧补齐 Job Object 进程组终止语义以对齐 `-pgid` 零孤儿进程保证。
- **验证完整性与 `experiment_ratchet.mjs` 加固** *（源自 `v0.4` 真实联调发现）*：
  - 在 `verify` 与 `task.complete` 结单前强制校验 **`provider_revision` 漂移守卫**，若验证期间上游仓库、规范或注册表版本发生变更则直接拒绝旧结果。
  - 在 `scripts/experiment_ratchet.mjs` 中拆分**审计门禁与晋级门禁**，确保回退候选轮次的失败记录保留完整审计证据，且不会覆盖晋级前沿上 `verify.evaluate --expected-subject-sha <best_sha>` 的有效结论。
  - 升级 `benchmarks/live_pareto/` 直接驱动编译后的 Go `bin/loop-runner --workers N --board` 执行端到端基准，并增加原始 HTTP 请求体级 **KV-Cache 前缀稳定性门禁**，校验跨回合系统提示与工具定义字节完全一致。

*验收标准*：全部新适配器通过 DST 契约测试；`SO_PEERCRED` 与 FD 传密通过本机对抗测试；实时 Pareto 确认零 KV 前缀漂移；`loopd/src/ <= 9,000` LOC。

---

## `v0.6` — 长程上下文经济学、双向注意力预算与可插拔元控制

**核心目标**：解决多 Agent 跑通并发之后的两个结构性瓶颈——跨天运行的 Token 成本失控，以及人机双向注意力过载。

- **结构化上下文投影（`Progressive + Delta`）**：
  - 提供 `context.project(since_seq, budget_bytes)`，在跨会话重启与续跑时输出确定性增量帧，目标在 200 小时以上长程任务中将**单回合增量税压至 `< 5%`** 且保持 **`> 90%` KV-Cache 前缀命中率**。
  - 支持内核外可选的 Programmatic Tool Calling（PTC）读聚合，在原始日志与大文件进入模型上下文之前完成确定性压缩。
- **双层 Owner + 临时 Worker 调度与注意力预算**：
  - 在 `loop-runner` 中内置非对称模型预设（`coordinator` 与 `worker` 分层），使规划/评审与并行实现独立选择成本与能力档位。
  - 引入有界单 Agent 在制工作集 **`FOCUS_LIMIT`**（抑制无约束多频道下实测约 72% 的焦点抖动）、**`channelUnmuteWindow`**（记录 `[muted_from_seq, muted_through_seq]` 静音区间，解静音补读时跳过常规流水并仅放行定向 `@mention` 与任务派发），以及 `board.snapshot` 上的 **`to_answer_list`** 人工待答投影视图。
- **可插拔外部 `governor`（元控制器）与严格离线 RSI**：
  - 以独立 UDS Sidecar 形态运行 `governor`，执行 Stride **`Deepen / Switch / Verify`** 资源分配策略，并计算代理指标与真实验证结果之间的 **`Kendall τ_b`** 秩相关以检测代理尺子失真。
  - 强制执行**单线程连贯深潜零干扰护栏**：当单一工作流正持续取得实质进展时，`governor` 禁止插入人为切换打断。
  - 递归自改进（**RSI**）严格限定为**离线只读流程**（基于封存的 `artifact://sha256` 与账本轨迹执行 `mine -> refine -> human-approve`，产出供人工审批的规则提案；严禁在无审批情况下修改在线提示词、Hook 或内核热路径）。
- **全局厂商 `quota.cooldown` 与有限期挂起自愈（`every hold has an end`）**：
  - 按共享登录凭证维度维护 `quota.cooldown` 与单飞 **`DeliveryTrialBreaker`**，避免单一长回合饿死同账号其他工作器或在限流窗口触发重试风暴。
  - 用 **`1h -> 24h` 指数自愈试探**与有界试探超时取代永久静默挂起，确保任何搁置任务均在有限时间内恢复推进或显式升级至 `waiting_human`。

*验收标准*：多轮重启回放中单回合增量税 `< 5%`、KV 前缀命中率 `> 90%`；0 Token 长程混沌测试零永久死挂起；`governor` 与 RSI 严格驻留 `loopd/src/` 之外。

---

## `v0.7` — 远端工作器联邦、流式推送订阅与 PR 级性能门禁

**核心目标**：支持远端工作器池低开销接入，同时保持零运维单机 SQLite WAL 作为默认权威存储。

- **零轮询流式订阅与轻量远端池**：
  - 引入持久化服务端推送通道（带 **`Last-Event-ID` 的 `SSE`** 或多帧 UDS/mTLS 隧道），使远端/ECS `loop-runner` 池无需轮询即可实时接收事件，且不引入 Kafka、Redis、RisingWave 或分布式 Postgres 集群。
  - 为 `artifact://sha256/...` 证据包增加可插拔远端 CAS 镜像接口，使远端评审器可按字节复核构建补丁，本地 SQLite WAL 仍为唯一状态引擎。
- **规模压测与自动化 PR 性能门禁**：
  - 落地 **`history-300`** 扩展压测场景（300+ 历史回合与看板记录下验证延迟与内存线性增长，提前拦截二次复杂度退化）。
  - 为带有 `perf:full` 标签的 PR 自动运行静默 ABBA 基准并上传 V8 `--cpu-prof` 火焰图用于回归定位。

*验收标准*：远端工作器断线重连后经由 `Last-Event-ID` 零漏事件；`history-300` 线性扩展门禁通过；`perf:full` ABBA CI 可稳定产出可复现对比报告。

---

## `v1.0` — 线缆协议冻结（`v1`）、黑盒一致性套件与运行时可移植性

**核心目标**：冻结协议契约，使 `loopd` 的系统语义独立于任何单一实现语言。

- **冻结 `PROTOCOL.md` v1 线缆契约**：
  - 锁定 NDJSON RPC 请求/响应结构、错误码分类体系与确定性 `effect_id` 哈希规则，确立向后兼容与废弃策略。
  - 在 `tests/dst/` 中建立自动化跨版本 SQLite Schema 迁移矩阵（`v1 -> vN`），覆盖迁移中途崩溃恢复测试。
- **黑盒 `loopd-conformance` 一致性测试套件**：
  - 抽离与实现语言无关的 `AF_UNIX` NDJSON + DST/Oracle 黑盒测试套件。
  - 支持未来以单二进制 Go 或 Rust 等实现直接替换 Node 24 参考守护进程，无需改动 `loopctl`、`loop-runner` 或外部客户端即可证明 100% 行为一致。

*验收标准*：候选发布周期内零破坏性协议变更；Node 24 参考守护进程及跨版本迁移矩阵 100% 通过 `loopd-conformance`。

---

## 永久预算上限、工程铁律与明确非目标

### 棘轮门禁上限（`v0.4` 当前值 / 硬顶）

| 检查面 | 当前上限 / 硬顶 | 强制机制 |
| --- | --- | --- |
| `loopd/src/` 核心内核 | `<= 7,275` LOC（硬顶 `HARD_KERNEL_CAP_LOC = 12,000`） | `max_loopd_core_loc` |
| `README.md` / `README.zh-CN.md` | `<= 10,240 B` / `<= 12,288 B`（均 `<= 200` 行） | `max_readme_*`, `max_readme_zh_*` |
| `ROADMAP.md` / `ROADMAP.zh-CN.md` | `<= 16,384 B` / `<= 18,432 B`（均 `<= 260` 行，独立单调门禁） | `max_roadmap_*`, `max_roadmap_zh_*` |
| `AGENTS.md`, `CONTRIBUTING.md` | 单文件 `< 4 KB` | 评审纪律 |
| 矢量图（`assets/*.svg`） | `<= 3` 个，单文件 `<= 32 KiB`（纯矢量；其余路径禁止） | `allowed_svg_prefix`, `max_svg_*` |
| 历史 `loopx/`、`docs/`、`packages/`、`man/`、Python 打包文件 | `0` 个文件（永久禁止） | `forbidden_dirs`, `forbidden_files` |
| 非评测仓库总规模 | `<= 33,400` LOC / `<= 1,518,000 B`（硬顶 `45k` LOC / `2.2 MiB`） | `max_total_loc`, `max_total_bytes` |
| 评测套件（`tests/long_horizon/`、`benchmarks/`） | `<= 1,649` LOC / `<= 114,478 B`（硬顶 `5,000` LOC / `256 KiB`） | `max_eval_suite_*` |

### 四条不可妥协的工程铁律

1. **单一权威运行时与反熵棘轮** — 严禁重新引入双语言运行时桥接或历史废弃目录；`.github/ratchet.json` 各项上限在同一里程碑内只降不升，且严守硬顶。
2. **零文件锁与区域无关摘要** — 所有写操作必须经由 SQLite WAL 单写者组提交串行落盘（`loopd/src/` 禁用 `O_EXCL`、`flock`、`.ts-effect.lock`）；CAS 摘要采用 UTF-16 码元排序 + SHA-256（禁用 `.localeCompare()`）。
3. **以真实执行验证取代形式化表演** — 任何缺陷修复必须先在 `tests/dst/` 中针对真实 SQLite WAL、真实 `loopd` UDS 守护进程或编译后的 `loopctl`/`loop-runner` 二进制构造可复现失败用例。
4. **阻断式 CI 与零绕过** — 所有 PR 仅在全部阻断式 CI（`ci.yml` + `dco.yml`）变绿后合并；禁止 `--admin` 绕过、跳过检查以及 `runtime-main-*` / `desktop-main-*` 标签。

### 永久非目标（永不进入 `loopd`）

- **不做 UI 与桌面壳**：不包含 Web 控制台、工作台、Electron/Tauri 应用、系统安装器或自动更新器。
- **内核不接聊天机器人与厂商 SDK**：不在 `loopd/src/` 中集成飞书/Lark、Slack、企微连接器或各厂商 LLM SDK 封装。
- **不引入重型分布式基础设施与双运行时**：不强依赖 Postgres/Redis/Kafka/RisingWave 集群，不引入 Python/`pytest` 桥接、遥测上报或未执行的纯形式化证明演示。
