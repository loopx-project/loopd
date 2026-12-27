# loopd

[English](README.md) · **简体中文** · `Node.js 24` · `Go 1.26` · `SQLite WAL (Schema v4)` · `9 命名空间 / 45 RPC` · `0 运行时依赖` · `Apache-2.0`

面向长程多 Agent 工作负载的 Unix 风格控制面守护进程、静态 Go UDS 命令行工具（`loopctl`）与多工作器调度监督器（`loop-runner`）。

![loopd v0.4 系统架构](assets/loopd-architecture.svg)

## 设计定位与硬不变量

`loopd` 参照 `containerd`、`etcd`、`tailscaled` 等单一职责 Unix 守护进程设计，将持久化的多 Agent 协调状态收敛在预编译的 Node.js 24 守护进程（`loopd/dist/`）背后，通过本地 `AF_UNIX`（`0600`）向零外部依赖的静态 Go 工具提供服务：

- **单写者 SQLite WAL 组提交，零文件锁** — 写操作经由进程内单写者 Actor 批量提交（`64-op / 2 ms`，每条操作独立 `SAVEPOINT` 隔离错误），并发读由 `4x query_only` 只读连接池承载（`12,291 ops/s`，`0 SQLITE_BUSY`）。CI 门禁在 `loopd/src/` 中强制禁止 `O_EXCL`、`flock`、`.ts-effect.lock` 与 `.localeCompare()`；幂等回放键采用 UTF-16 排序的 SHA-256 `effect_id` 摘要。
- **单调递增 fencing token 与自动崩溃回收** — 每次 `lease.acquire` 递增 `fencing_token` 以隔离过期持锁者。内置定时回收器 `--sweep-interval-ms`（默认 `5000`）在工作进程遭遇 `SIGKILL` 后自动回收超时租约，将未决回合标记为 `outcome_unknown` 并按退避策略重新入队。
- **多工作器产物保全与独立验证（`v0.4`）** — `loop-runner --workers N` 按 `--role-filter` / `--tag-filter` 路由任务，在独立 `git worktree` 中以 `-pgid` 进程组隔离执行（零孤儿进程），保留持久化本地分支 `loopd-work/*` 与内容寻址证据包 `artifact://sha256/<64hex>`，并在 `--mode reviewer` 与人工门禁上强制执行反自审（`SELF_REVIEW_FORBIDDEN`）及 `expected_subject_sha` 新鲜度校验。
- **状态面板协作总线、凭证隔离与空转熔断（`v0.4`）** — `board.*` 提供频道级 CAS（`if_channel_seq`）、游标截断（`body_cut`）、`Park Blocked`、服务端可见性过滤（`visibility_filter`: `all|human|agent`）、定向 `@mention` 唤醒与 `│ ` 防伪造前缀。`auth.{status,lease,revoke}` 仅持久化不透明 CSPRNG 租约的 SHA-256 哈希并以单调 `generation` 隔离；6 信号 `RunawayGuard` 在无效消耗扩散前触发 `max_no_progress_turns` 熔断；`scripts/experiment_ratchet.mjs` 驱动失败关闭的 ABBA `KEEP/REVERT` 实验轮次。

**能力范围**：纯 Node 24 守护进程 + 静态 Go `loopctl`/`loop-runner`、8 个内核原语 + `system`（`45` 个 RPC，详见 [PROTOCOL.md](PROTOCOL.md)）、确定性故障仿真 DST（`tests/dst/`）、0 Token 长程混沌测试（`tests/long_horizon/`）及 `scripts/experiment_ratchet.mjs`。
**明确非目标**：不包含 GUI/工作台、桌面应用、IM 聊天机器人（Lark/Slack）、模型厂商 SDK 封装、安装器、Python/`pytest` 双运行时桥接、遥测上报或未执行的纯形式化证明演示。

## 执行、崩溃恢复与独立评审流程

![loopd 多工作器执行与独立评审流程](assets/loopd-workflow.svg)

## 快速开始

环境要求：Node.js `>= 24.21.0`、Go `>= 1.26`（仅 `scripts/ratchet_check.py` 使用系统 `python3` 标准库）。

```bash
npm ci && make build

# 1. 启动单运行时控制面守护进程（内置租约定时回收）
node loopd/dist/server/daemon.js \
  --socket /tmp/loopd.sock --db /tmp/loopd.sqlite --sweep-interval-ms 5000 &

# 2. 通过静态 Go 工具 loopctl 创建目标与按角色标记的任务
export LOOPD_SOCKET=/tmp/loopd.sock
./bin/loopctl health
./bin/loopctl goal create --title "harden-wal-engine"
./bin/loopctl task add --goal <goal_id> --title "implement-fix" --role builder --tags backend

# 3. 启动并行隔离 worktree 构建工作器 + 独立评审工作器
./bin/loop-runner --goal <goal_id> --workers 2 --role-filter builder --board --repo .
./bin/loop-runner --goal <goal_id> --mode reviewer --gate-id <gate_id> --owner reviewer-1 --repo .

# 4. 运行单元测试、确定性故障仿真（DST）、性能门禁与反熵棘轮检查
./bin/loopctl shutdown
make test dst bench ratchet
node --no-warnings scripts/experiment_ratchet.mjs --self-test
```

## 内核原语（9 命名空间 · 45 RPC）

| 命名空间 | RPC 方法 | 职责 |
| --- | --- | --- |
| `system` | `health`, `stats`, `shutdown` | 存活探测（`schema_version: 4`, `sweep_interval_ms`）、WAL 延迟直方图、平滑停机 |
| `goal` | `create`, `get`, `list`, `transition` | 9 状态乐观 CAS 状态机、等待态、`max_no_progress_turns` 熔断器 |
| `task` | `add`, `get`, `list`, `claim`, `complete`, `fail`, `supersede`, `wait`, `requeue` | 无环 DAG、`role`/`tags` 能力路由、退避门控与失败分类 |
| `lease` | `acquire`, `renew`, `release`, `sweep_expired` | 单调 `fencing_token` 租约、定时与原子超时回收 |
| `turn` | `begin`, `record_event`, `settle`, `recover`, `ledger`, `watch` | 幂等 `effect_id` CAS、6 信号 `RunawayGuard`、`late_outcome` 与事件监听 |
| `budget` | `configure`, `admit`, `spend`, `void`, `release`, `status` | 并发 `reserved_units` 预占、原子扣减/释放与单次退款保障 |
| `verify` | `register_gate`, `record_result`, `decide_human`, `list_results`, `evaluate` | `SELF_REVIEW_FORBIDDEN` 反自审、`subject_sha` 新鲜度、`artifact://sha256`、人工门禁 |
| `board` | `register`, `post`, `read`, `watch`, `snapshot` | 状态面板协作总线、`if_channel_seq`、`visibility_filter`、`body_cut`、`@mention` |
| `auth` | `status`, `lease`, `revoke` | 不透明 CSPRNG 租约（仅存 SHA-256 哈希）、单调 `generation` 隔离 |

**目录布局**：`loopd/`（Schema v4 `storage/`、8 个 `primitives/`、UDS `server/`）· `cmd/loopctl/` 与 `cmd/loop-runner/`（Go）· `tests/dst/` 与 `tests/long_horizon/` · `benchmarks/live_pareto/` · `assets/` · `scripts/`。

## 实测基准记分板

<!-- SCOREBOARD:START -->
> 实测环境（`2026-12-27`，Linux x64，4 vCPU AMD EPYC 7K62，Node `v24.19.0`，Go `1.26.6`），命令：`node --no-warnings scripts/bench_loopd.mjs --markdown --ci-gate`（`PASS`，退出码 `0`）。历史基线取自同机冻结的清理前版本 `loopx@09706894`。

### CLI 冷启动与长连接 UDS 延迟（每命令 25 次冷启动；1,000 次顺序热 UDS RPC）

| 测量面 / 命令 | 次数 | P50 | P95 | P99 | 相对 `loopx@09706894` P95 加速 |
| --- | ---: | ---: | ---: | ---: | --- |
| 历史 `loopx@09706894` `--help` / `todo add` | 25 | `77.49 / 331.04 ms` | `84.86 / 353.13 ms` | `95.71 / 355.33 ms` | `1.0x` 基线 |
| Go `loopctl health` / `lease acquire` (UDS) | 25 | `2.52 / 4.48 ms` | `3.58 / 4.73 ms` | `3.86 / 4.78 ms` | **`23.7x`** / **`74.7x`** |
| **Go `loopctl`（全部 UDS 命令汇总）** | **100** | **`4.54 ms`** | **`4.94 ms`** | **`5.42 ms`** | **`71.5x`**（CI 门禁 `< 15 ms`） |
| **长连接热 UDS（1,000 次混合请求）** | **1,000** | **`2.31 ms`** | **`2.53 ms`** | **`3.00 ms`** | **`139.8x`**（`goal.get` P95 `0.32 ms`） |

### 多 Agent 并发写竞争（每 Agent 20 次操作；历史 `O_EXCL` 对比 `loopd` WAL）

| 并发 Agent（总操作） | 历史 `O_EXCL`（P95） | `loopd` WAL 组提交（P50 / P95） | 平均 / 最大批大小 | `SQLITE_BUSY` | 吞吐加速 |
| --- | ---: | ---: | ---: | ---: | --- |
| 16（`320/320`） | `72.5 ops/s`（`819.06 ms`） | **`4,414.9 ops/s`**（`3.55 / 5.14 ms`） | `14.6 / 16` | **`0`** | **`60.9x`** |
| 32（`640/640`） | `69.2 ops/s`（`1,876.53 ms`） | **`7,471.3 ops/s`**（`4.00 / 5.75 ms`） | `27.9 / 32` | **`0`** | **`108.0x`** |
| 64（`1,280/1,280`） | `71.0 ops/s`（`4,420.40 ms`） | **`12,291.3 ops/s`**（`5.14 / 8.95 ms`） | `55.7 / 64` | **`0`** | **`173.1x`** |

> **代码体积与门禁状态（`v0.4`）**：**`7,250` LOC**（`loopd/src/`）、`0` 运行时依赖、`4` 项阻断 CI 任务 + DCO 签核 · 反熵棘轮 **PASS**（`<= 12k` 内核、`<= 45k` 非评测、`<= 2.2 MiB`、受限 `assets/*.svg`）。
<!-- SCOREBOARD:END -->

## 长期路线图（`v0.5 → v1.0`）

完整里程碑、验收标准与永久非目标见 [ROADMAP.zh-CN.md](ROADMAP.zh-CN.md)（[English](ROADMAP.md)）。

| 版本 | 核心演进方向 |
| --- | --- |
| **`v0.5`** | 外部适配器（`agy`、`mcode`、`dsh`）与独立 MCP 桥接、`SO_PEERCRED`/`landlock`/`seatbelt`/FD 凭证传递、`provider_revision` 漂移校验、`experiment_ratchet.mjs` 审计与晋级门禁分离、多工作器实时 Pareto 与 KV-Cache 前缀稳定性门禁 |
| **`v0.6`** | `Progressive + Delta` `context.project`（增量税 `< 5%`、KV-Cache 命中率 `> 90%`）、内核外 PTC 读聚合、`FOCUS_LIMIT`/`channelUnmuteWindow`/`to_answer_list`、外置 `governor`（Stride、`Kendall τ_b`、离线只读 RSI）、全局 `quota.cooldown` `DeliveryTrialBreaker` 与 `1h → 24h` 自愈探测 |
| **`v0.7`** | 零轮询 `SSE`（`Last-Event-ID`）与 UDS/mTLS 远端工作器池、可插拔远端 CAS 证据镜像（`artifact://sha256`）、`history-300` 扩展压测与 `perf:full` PR 自动 ABBA（附 `--cpu-prof`） |
| **`v1.0`** | 冻结 `PROTOCOL.md` v1 线缆协议、跨版本 SQLite Schema 迁移矩阵（`v1 → vN`）、黑盒 `loopd-conformance` 一致性测试套件（支持 Go/Rust 守护进程替换验证） |

## 文档与许可证

[PROTOCOL.md](PROTOCOL.md) · [ROADMAP.zh-CN.md](ROADMAP.zh-CN.md)（[English](ROADMAP.md)）· [AGENTS.md](AGENTS.md) · [CONTEXT.md](CONTEXT.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [LICENSE](LICENSE)（Apache-2.0）
