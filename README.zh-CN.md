# loopd

[English](README.md) · **简体中文** · `Node.js >= 24.19.0` · `Go >= 1.24.0` · `SQLite WAL (Schema v5)` · `9 命名空间 / 45 RPC` · `0 运行时依赖` · `Apache-2.0`

**面向长程 AI 执行的可信交付裁决与故障恢复内核（Agent Delivery & Recovery Kernel）**：Unix 风格控制面守护进程、静态 Go UDS 命令行工具（`loopctl`）与故障加固型多工作器监督器（`loop-runner`）。

![loopd 系统架构](assets/loopd-architecture.svg)

## 设计定位与硬不变量

强模型可以自主规划探索过程，但不能自行授予执行权限、单方面改写外部 Git 事实或自审自批交付结果。`loopd` 将交付裁决、预算核算、身份权限与崩溃恢复收敛在预编译的 Node.js 24 守护进程（`loopd/dist/`）背后，通过本地 `AF_UNIX`（`0600`）向零外部依赖静态 Go 工具提供服务：

- **单写者 SQLite WAL 组提交与诚实持久性边界** — 写操作经由单写者 Actor 批量提交（`64-op / 2 ms`，单操作 `SAVEPOINT` 隔离），并发读由 `4x query_only` 连接池承载（`12,291 ops/s`，`0 SQLITE_BUSY`）。默认 `--sync normal`（`PRAGMA synchronous=NORMAL`）保障进程崩溃/`SIGKILL` 可恢复；开启 `--sync full`（`PRAGMA synchronous=FULL`）提供突然断电持久性。调用方提供 `effect_id`，服务端按 UTF-16 排序计算区域无关 SHA-256 `request_digest`（CI 禁止 `.localeCompare()`、`O_EXCL`、`flock`）。
- **单调 fencing token 与统一原子回收** — 每次 `lease.acquire` 按资源键递增 `fencing_token`，拦截旧持有者（含同主体的 ABA 复租）。过期租约覆盖与 `--sweep-interval-ms` 定时清扫共用同一事务回收逻辑：协作退出释放未用预留，`outcome_unknown` 执行保守扣账。
- **可选候选交付屏障与真实主体绑定（`v0.5`）** — 普通探索任务零强制流程。启用候选交付后，系统在 `task.complete` / `verify.*` / `goal.transition(verifying -> completed)` 绑定 `{repo_id, base_sha, candidate_sha, artifact_digest, verifier_version}` 与 `integration_of`，确保 `V(B+A)=1` 且 `V(B+C)=1` 绝不能替代 `V(B+A+C)` 集成验收。`--auth-mode trusted_local`（默认）适用于同 UID 可信协作；`--auth-mode enforce` 要求 64 位十六进制 `--admin-token`，逐帧校验 `auth_token`、绑定操作主体并强制 `GATE_FAILED/SELF_REVIEW_FORBIDDEN`。
- **失败关闭的 Go Runner（`v0.5`）与冻结可选看板** — `loop-runner` 在独立临时 worktree 中执行并写入私有恢复引用 `refs/loopd/recovery/<K>`（不再改写共享 `loopd-work/*` 分支）；保存失败时严禁删除工作树或上报 `completed`（`cleanup_allowed=false`）；流式生成 `<artifact-dir>/sha256/<D>/{manifest.json,diff.patch}`，评审端严格核验 SHA-256、`HEAD == SubjectSHA` 及单对象 JSON 判定 `{"passed":bool}`。`board.*` 保持可选且冻结扩张。

**能力范围**：纯 Node 24 守护进程 + 静态 Go `loopctl`/`loop-runner`、9 命名空间 / 45 RPC（[PROTOCOL.md](PROTOCOL.md)）、代理与独立 Oracle DST（`tests/dst/`）、0 Token 混沌测试（`tests/long_horizon/`）及 `scripts/experiment_ratchet.mjs`。
**明确非目标**：不包含 GUI/工作台、桌面应用、IM 机器人、厂商模型 SDK、Meta Model/Bellman 自动剪枝、KV-Cache 卸载引擎、远端共识、Python 桥接或未执行的纯形式化证明演示。

## 执行、崩溃恢复与独立评审流程

![loopd 多工作器执行与独立评审流程](assets/loopd-workflow.svg)

## 快速开始

环境要求：**守护进程运行**需 Node.js `>= 24.19.0`；**完整源码构建**另需 Go `>= 1.24.0`；**贡献者棘轮门禁**使用系统 `python3`（仅标准库）。

```bash
npm ci && make build

# 1. 启动守护进程（默认 --auth-mode trusted_local、--sync normal；需断电持久时加 --sync full）
node loopd/dist/server/daemon.js \
  --socket /tmp/loopd.sock --db /tmp/loopd.sqlite --sweep-interval-ms 5000 &

# 2. 通过 loopctl 创建目标、构建任务、独立评审门禁（verify.register_gate）及绑定评审任务
export LOOPD_SOCKET=/tmp/loopd.sock
./bin/loopctl health
./bin/loopctl goal create --id g-demo --title "harden-wal-engine" --status active
./bin/loopctl task add --id t-1 --goal g-demo --title "implement-fix" --role builder --tags backend
./bin/loopctl task add --id t-2 --goal g-demo --title "add-regression" --role builder --tags backend
./bin/loopctl verify register-gate --id gate-rev --goal g-demo --task-id t-1 --name "review-t1" --require-independent-reviewer
./bin/loopctl task add --id t-rev --goal g-demo --title "review-t1" --role reviewer --depends-on t-1 --payload '{"target_task_id":"t-1","gate_id":"gate-rev"}'

# 3. 启动有界隔离 worktree 构建工作器、单次独立评审工作器（--once），并完成目标终态迁移
./bin/loop-runner --goal g-demo --workers 2 --max-tasks 2 --role-filter builder --repo .
./bin/loop-runner --goal g-demo --mode reviewer --gate-id gate-rev --role-filter reviewer --owner reviewer-1 --once --repo .
./bin/loopctl goal transition g-demo verifying && ./bin/loopctl goal transition g-demo completed

# 4. 运行单元测试、确定性故障仿真（DST）、性能门禁、棘轮与 ABBA 自测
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

**目录布局**：`loopd/`（Schema v5 `storage/`、8 个 `primitives/`、UDS `server/`）· `cmd/loopctl/` 与 `cmd/loop-runner/`（Go `1.24+`）· `tests/dst/` 与 `tests/long_horizon/` · `benchmarks/live_pareto/` · `assets/` · `scripts/`。

## 实测基准记分板

<!-- SCOREBOARD:START -->
> 实测环境（`2026-12-27`，Linux x64，4 vCPU AMD EPYC 7K62，Node `v24.19.0`，Go `1.26.6`），命令：`node --no-warnings scripts/bench_loopd.mjs --markdown --ci-gate`（`PASS`，退出码 `0`；短窗口延迟与并发微基准，不等同于 72 小时自治证明）。历史基线取自同机冻结的 `loopx@09706894`。

### CLI 冷启动与长连接 UDS 延迟（每命令 25 次冷启动；1,000 次顺序热 UDS RPC）

| 测量面 / 命令 | 次数 | P50 | P95 | P99 | 相对 `loopx@09706894` P95 加速 |
| --- | ---: | ---: | ---: | ---: | --- |
| 历史 `loopx@09706894` `--help` / `todo add` | 25 | `77.49 / 331.04 ms` | `84.86 / 353.13 ms` | `95.71 / 355.33 ms` | `1.0x` 基线 |
| Go `loopctl health` / `lease acquire` (UDS) | 25 | `2.52 / 4.48 ms` | `3.58 / 4.73 ms` | `3.86 / 4.78 ms` | **`23.7x`** / **`74.7x`** |
| **Go `loopctl`（全部 UDS 命令汇总）** | **100** | **`4.54 ms`** | **`4.94 ms`** | **`5.42 ms`** | **`71.5x`**（逐命令及汇总 `< 15 ms`） |
| **长连接热 UDS（1,000 次混合请求）** | **1,000** | **`2.31 ms`** | **`2.53 ms`** | **`3.00 ms`** | **`139.8x`**（`goal.get` P95 `0.32 ms`） |

### 多 Agent 并发写竞争（每 Agent 20 次操作；历史 `O_EXCL` 对比 `loopd` WAL）

| 并发 Agent（总操作） | 历史 `O_EXCL`（P95） | `loopd` WAL 组提交（P50 / P95） | 平均 / 最大批大小 | `SQLITE_BUSY` | 吞吐加速 |
| --- | ---: | ---: | ---: | ---: | --- |
| 16（`320/320`） | `72.5 ops/s`（`819.06 ms`） | **`4,414.9 ops/s`**（`3.55 / 5.14 ms`） | `14.6 / 16` | **`0`** | **`60.9x`** |
| 32（`640/640`） | `69.2 ops/s`（`1,876.53 ms`） | **`7,471.3 ops/s`**（`4.00 / 5.75 ms`） | `27.9 / 32` | **`0`** | **`108.0x`** |
| 64（`1,280/1,280`） | `71.0 ops/s`（`4,420.40 ms`） | **`12,291.3 ops/s`**（`5.14 / 8.95 ms`） | `55.7 / 64` | **`0`** | **`173.1x`** |

> **代码体积与门禁状态（`v0.5`）**：核心内核 `<= 8,750` LOC（硬顶 `12k`）、`0` 运行时依赖、`4` 项阻断 CI 任务 + Git Trailer DCO · 反熵棘轮 **PASS**（总计 `<= 42k` LOC / `<= 1.95 MB`，硬顶 `2.2 MiB`，禁止集合单调不减，受限 `assets/*.svg`）。
<!-- SCOREBOARD:END -->

## 长期路线图（`v0.5 → v1.0`）

完整里程碑、验收标准与暂缓事项见 [ROADMAP.zh-CN.md](ROADMAP.zh-CN.md)（[English](ROADMAP.md)）。

| 版本 | 核心演进方向 |
| --- | --- |
| **`v0.5`** | **可信交付与恢复内核**：消灭错误成功（P0 工作树保全、私有恢复引用、端到端 SHA-256 与严格 JSON 评审判定）、`--auth-mode enforce`、可选候选交付屏障（`V(B+A+C)`）、5 项内核 P1 修复、4 套独立 Oracle/负对照 DST |
| **`v0.6`** | **18–72 小时真实 A/B 验证与私有 Verifier 契约**：双异构执行器 + 多仓 18–72 小时真实交付对照（对比普通 Git+CI+SQL）、外部私有 Verifier 交接契约、有界增量 `context.project`、`SO_PEERCRED`/FD 传密 |
| **`v0.7+`** | *（待真实 18–72 小时 A/B 验证后决定）* `history-300` 规模压测、可选流式推送与远端 CAS 镜像；Meta Model、Bellman 自动剪枝、远端共识与 Go/Rust 重写均暂缓至具备真实对照证据后再评估 |
| **`v1.0`** | 冻结 `PROTOCOL.md` v1 线缆协议、跨版本 SQLite Schema 迁移矩阵（`v1 → vN`）、黑盒 `loopd-conformance` 一致性套件 |

## 文档与许可证

[PROTOCOL.md](PROTOCOL.md) · [ROADMAP.zh-CN.md](ROADMAP.zh-CN.md)（[English](ROADMAP.md)）· [AGENTS.md](AGENTS.md) · [CONTEXT.md](CONTEXT.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [LICENSE](LICENSE)（Apache-2.0）
