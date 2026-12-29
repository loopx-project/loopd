# loopd

[English](README.md) · **简体中文** · `v0.5.1` · `Node.js >= 24.19.0` · `Go >= 1.24.0` · `SQLite WAL (Schema v5, 15 表)` · `9 命名空间 / 45 RPC` · `0 运行时依赖` · `Apache-2.0`

**面向长程 AI 执行的可信交付裁决与故障恢复内核（Agent Delivery & Recovery Kernel）**：Unix 风格控制面守护进程、静态 Go UDS 命令行工具（`loopctl`）与故障加固型多工作器监督器（`loop-runner`）。

![loopd 系统架构](assets/loopd-architecture.svg)

## 设计定位与硬不变量

强模型可以自主规划探索过程，但不能自行授予执行权限、改写外部 Git 事实或自审自批交付结果。`loopd` 将交付裁决、预算核算、身份权限与崩溃恢复收敛在预编译的 Node.js 24 守护进程（`loopd/dist/`）背后，通过本地 `AF_UNIX`（`0600`）向零外部依赖静态 Go 工具提供服务：

- **单写者 SQLite WAL 组提交与诚实持久性边界** — 写操作经由单写者 Actor 批量提交（`64-op / 2 ms`，单操作 `SAVEPOINT` 隔离），并发读由 `4x query_only` 连接池承载（`12,291 ops/s`，`0 SQLITE_BUSY`）。默认 `--sync normal`（`PRAGMA synchronous=NORMAL`）保障进程崩溃/`SIGKILL` 可恢复；`--sync full`（`PRAGMA synchronous=FULL`）增加断电持久性。调用方提供 `effect_id`，服务端按 UTF-16 排序计算区域无关 SHA-256 `request_digest`（CI 禁止 `.localeCompare()`、`O_EXCL`、`flock`）。
- **单调 fencing token 与统一原子回收** — 每次 `lease.acquire` 按资源键递增 `fencing_token`，拦截旧持有者（含同主体 ABA 复租）。过期租约覆盖与 `--sweep-interval-ms` 定时清扫共用同一事务回收逻辑：协作退出释放未用预留，`outcome_unknown` 执行保守扣账。
- **可选候选交付屏障与真实主体绑定（`v0.5`）** — 普通探索任务零强制流程。启用候选交付后，系统在 `task.complete` / `verify.*` / `goal.transition(verifying -> completed)` 绑定 `{repo_id, base_sha, candidate_sha, artifact_digest, verifier_version}` 与 `integration_of`，确保 `V(B+A)=1` 且 `V(B+C)=1` 绝不能替代 `V(B+A+C)` 集成验收。`--auth-mode trusted_local`（默认）适用于同 UID 可信协作；`--auth-mode enforce` 要求 64 位十六进制 `--admin-token`，逐帧校验顶层 `auth_token`、绑定操作主体并强制 `GATE_FAILED/SELF_REVIEW_FORBIDDEN`。
- **失败关闭的 Go Runner（`v0.5.1`）与冻结看板** — `loop-runner` 在独立 worktree 中运行并经 `ZERO_OID` CAS 写入私有引用 `refs/loopd/recovery/<K>`（不改写共享 `loopd-work/*` 分支）；保存失败时保留工作树且不上报 `completed`（`cleanup_allowed=false`）；流式生成 `<artifact-dir>/sha256/<D>/{manifest.json,diff.patch}`。内置评审器流式解包 Codex NDJSON 与 Claude JSON 信封，在完成端到端 SHA-256（Linux `O_NOFOLLOW`）与 `HEAD == SubjectSHA` 校验后，交由未改动的严格单对象 JSON `{"passed":bool}` 解析器裁决（要求进程退出码 `0`）。Linux 端通过 `PR_SET_CHILD_SUBREAPER` 进程组看门狗在单 PID `SIGKILL` 时清扫整棵子进程树（仅覆盖本机 PG/subreaper 边界；非 Linux 使用进程组强杀）。真实 Token 计量按 `U = ceil(T/1000)` 记账（`cmd` 走 `LOOPD_USAGE_FILE`，缺失/非法时走 `meter=reserve_fallback`，超额绝不静默截断）。`board.*` 保持可选且冻结。

**能力范围**：Node 24 守护进程 + 静态 Go `loopctl`/`loop-runner`、9 命名空间 / 45 RPC（[PROTOCOL.md](PROTOCOL.md)）、代理与独立 Oracle DST（`tests/dst/`）、0 Token 混沌测试（`tests/long_horizon/`）及 `scripts/experiment_ratchet.mjs`。
**明确非目标**：不含 GUI/工作台、桌面应用、IM 机器人、厂商模型 SDK、Meta Model/Bellman 剪枝、KV-Cache 卸载引擎、远端共识、Python 桥接或未执行的纯形式化证明演示。

## 执行、崩溃恢复与独立评审流程

![loopd 多工作器执行与独立评审流程](assets/loopd-workflow.svg)

## 快速开始

环境要求：**守护进程运行**需 Node.js `>= 24.19.0`；**源码构建**另需 Go `>= 1.24.0`；**棘轮门禁**使用系统 `python3`（仅标准库）。

```bash
npm ci && make build

# 1. 启动守护进程（默认 --auth-mode trusted_local、--sync normal；需断电持久时加 --sync full）
node loopd/dist/server/daemon.js --socket /tmp/loopd.sock --db /tmp/loopd.sqlite --sweep-interval-ms 5000 &

# 2. 创建并激活目标、添加构建任务、独立评审门禁及绑定评审任务
export LOOPD_SOCKET=/tmp/loopd.sock
./bin/loopctl health
./bin/loopctl goal create --id g-demo --title "harden-wal-engine"
./bin/loopctl goal transition g-demo active
./bin/loopctl task add --id t-1 --goal g-demo --title "implement-fix" --role builder --tags backend
./bin/loopctl task add --id t-2 --goal g-demo --title "add-regression" --role builder --tags backend
./bin/loopctl verify register-gate --id gate-rev --goal g-demo --task-id t-1 --name "review-t1" --require-independent-reviewer
./bin/loopctl task add --id t-rev --goal g-demo --title "review-t1" --role reviewer --depends-on t-1 --payload '{"target_task_id":"t-1","gate_id":"gate-rev"}'

# 3. 启动有界构建工作器与独立评审工作器（默认 --adapter codex；亦支持 claude | cmd --cmd-template）
./bin/loop-runner --goal g-demo --workers 2 --max-tasks 2 --role-filter builder --repo .
./bin/loop-runner --goal g-demo --mode reviewer --gate-id gate-rev --role-filter reviewer --owner reviewer-1 --once --repo .
./bin/loopctl goal transition g-demo verifying && ./bin/loopctl goal transition g-demo completed

# 4. 运行 Go/内核单测、确定性故障仿真（DST）、性能门禁、棘轮与 ABBA 自测
./bin/loopctl shutdown
make test dst bench ratchet
node --no-warnings scripts/experiment_ratchet.mjs --self-test
```

## 内核原语（9 命名空间 · 45 RPC · Schema v5）

| 命名空间 | RPC 方法 | 职责 |
| --- | --- | --- |
| `system` | `health`, `stats`, `shutdown` | 存活探测（`schema_version: 5`, `auth_mode`, `synchronous`）、WAL/清扫统计、平滑停机 |
| `goal` | `create`, `get`, `list`, `transition` | 9 状态 CAS 状态机、`active` 唯一准入、原子集成交付屏障 |
| `task` | `add`, `get`, `list`, `claim`, `complete`, `fail`, `supersede`, `wait`, `requeue` | 无环 DAG、`candidate` 清单、退出 `claimed` 原子清理、历史作者 `last_owner` |
| `lease` | `acquire`, `renew`, `release`, `sweep_expired` | 单调 `fencing_token`、统一过期回收、`CLAIM_ACTIVE` 保护 |
| `turn` | `begin`, `record_event`, `settle`, `recover`, `ledger`, `watch` | `effect_id` + `request_digest` 幂等、`worktree_path`、`RunawayGuard`、`late_outcome` |
| `budget` | `configure`, `admit`, `spend`, `void`, `release`, `status` | 并发 `reserved_units`、运行态回合准入校验、`outcome_unknown` 保守扣账 |
| `verify` | `register_gate`, `record_result`, `decide_human`, `list_results`, `evaluate` | `spec.delivery` 任务/集成门禁、`rowid DESC` 最新判定、`SELF_REVIEW_FORBIDDEN` |
| `board` | `register`, `post`, `read`, `watch`, `snapshot` | *（可选 / 冻结）* 状态面板总线、`if_channel_seq`、`visibility_filter`、`@mention` |
| `auth` | `status`, `lease`, `revoke` | SHA-256 哈希租约、单调 `generation`、`--auth-mode enforce` 权限范围 |

**目录布局**：`loopd/`（Schema v5 `storage/`、8 个 `primitives/`、UDS `server/`）· `cmd/loopctl/` 与 `cmd/loop-runner/`（Go `>= 1.24.0`）· `tests/dst/` 与 `tests/long_horizon/` · `benchmarks/live_pareto/` · `assets/` · `scripts/`。

## 实测基准与证据边界

<!-- SCOREBOARD:START -->
> 微基准环境（`2026-12-27`，Linux x64，4 vCPU AMD EPYC 7K62，Node `v24.19.0`，Go `1.26.6`），命令：`node --no-warnings scripts/bench_loopd.mjs --markdown --ci-gate`（`PASS`）。历史基线取自同机冻结的 `loopx@09706894`。

| 测量面 / 并发档位 | 样本 / 操作 | P50 | P95 | 吞吐 / 相对 `loopx@09706894` 加速 |
| --- | ---: | ---: | ---: | --- |
| 历史 `loopx@09706894` `--help` / `todo add` | 25 | `77.49 / 331.04 ms` | `84.86 / 353.13 ms` | `1.0x` 基线 |
| **Go `loopctl`（4 项 UDS 命令汇总）** | **100** | **`4.54 ms`** | **`4.94 ms`** | **`71.5x`**（`health` `3.58 ms`，全项 `< 15 ms`） |
| **长连接热 UDS（1,000 次混合请求）** | **1,000** | **`2.31 ms`** | **`2.53 ms`** | **`139.8x`**（`goal.get` P95 `0.32 ms`） |
| 16 / 32 / 64 Agent WAL（每 Agent 20 次，`0` `BUSY`） | `320 / 640 / 1,280` | `3.55 / 4.00 / 5.14 ms` | `5.14 / 5.75 / 8.95 ms` | **`4,415`（`60.9x`）/ `7,471`（`108.0x`）/ `12,291 ops/s`（`173.1x`）** |

> **已验证基线（`v0.5.1`）**：核心内核 `8,282 / 8,750` LOC（硬顶 `12k`）、`0` 运行时依赖；交付与恢复不变量（工作树保全、租约隔离、防自审、真实 Token 计量）由可执行测试套件验证（`84` 项内核单测、Go `-race`、`58` 项 DST、`5` 项长程混沌、`45` 项棘轮、`14` 项压测负对照、`4` 项阻断 CI + Trailer DCO），并完成针对 `v0.5.1` Runner 修复的真实复验。**待验事项（`v0.6`）**：第 4 周 `n=1` 真实 A/B 试点结论为 **CONDITIONAL PASS**（非无条件通过）；微基准与单样本试点尚不能证明 18–72 小时多样本自治、原始 Token 节省或优于加固版 A+ 对照组。
<!-- SCOREBOARD:END -->

## 长期路线图（`v0.5.1 → v1.0`）

完整里程碑、验收标准与暂缓事项见 [ROADMAP.zh-CN.md](ROADMAP.zh-CN.md)（[English](ROADMAP.md)）。

| 版本 | 核心演进方向 |
| --- | --- |
| **`v0.5` / `v0.5.1`** | *（已交付）* **可信交付与恢复内核**：`--auth-mode enforce`、候选交付屏障（`V(B+A+C)`）、5 项内核 P1 修复、P0 工作树保全、私有 `refs/loopd/recovery/<K>`、流式 Codex/Claude 评审提取、Linux subreaper 进程组看门狗、真实 Token 计量、4 套独立 Oracle/负对照 DST |
| **`v0.6`** | **18–72 小时多样本 A/B 与私有 Verifier 契约**：对比加固版 A+（Git+CI+SQL）的多仓 18–72 小时 A/B 验证、外部私有 Verifier 契约、有界增量 `context.project`、`SO_PEERCRED`/FD 传密、暂缓 P2 工程易用性 |
| **`v0.7+`** | *（以 `v0.6` 真实 A/B 为前提）* `history-300` 规模压测、可选流式推送与远端 CAS 镜像；Meta Model、Bellman 剪枝、远端共识与 Go/Rust 重写继续暂缓 |
| **`v1.0`** | 冻结 `PROTOCOL.md` v1 线缆协议、跨版本 SQLite Schema 迁移矩阵（`v1 → vN`）、黑盒 `loopd-conformance` 套件 |

## 文档与许可证

[PROTOCOL.md](PROTOCOL.md) · [ROADMAP.zh-CN.md](ROADMAP.zh-CN.md)（[English](ROADMAP.md)）· [AGENTS.md](AGENTS.md) · [CONTEXT.md](CONTEXT.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [LICENSE](LICENSE)（Apache-2.0）
