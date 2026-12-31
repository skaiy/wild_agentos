# 38. 性能与成本基准

> *英文版见 [38-performance.md](38-performance.md)。*

本文说明如何在一台机器上测量 Wild AgentOS 的运行成本：冷启动、请求延迟、
并发吞吐、内存、存储增长，以及黄金评测用例的估算 token 数。它不调用模型、
不部署任何服务，也不使用凭据。

Oxigraph / redb / Hyperspace 的纯存储数字仍见
[私有化部署基准](19-private-deploy-benchmark.md)。

## 运行

```bash
./scripts/bench_runtime.sh
```

命令会写出：

- `target/runtime-perf-bench/report.json`
- `target/runtime-perf-bench/report.md`

CI 或更快的本地冒烟：

```bash
./scripts/bench_runtime.sh --micro
./scripts/check_perf_regression.sh
```

可用 `RUNTIME_BENCH_OUTPUT_DIR` 把报告放到 `target/` 下的其他目录。
该路径必须是相对路径，不能包含 `..`，`target/` 及其后的任何一级都不能是
符号链接，并且必须位于仓库 `target/` 之下。判定前会去掉尾部斜杠。
绝对路径以及 `target/../../x` 这类值会在任何删除之前被拒绝。先把仓库根
目录解析成真实路径，再从该真实路径开始逐级用 `openat` 加
`O_NOFOLLOW | O_DIRECTORY` 打开，然后通过已打开的目录文件描述符改名并
删除目标子目录。临时删除名是唯一的；若该名字已存在，则用 `renameat2`
加 `RENAME_NOREPLACE` 换名重试，已有条目保持不动。指向仓库根目录本身的
符号链接可以调用。仓库根之外以及 `target/` 内部的符号链接仍然拒绝。
`runtime-perf-bench --output` 使用同一规则。
可用 `AGENTOS_PERF_SERVER_BIN` 指向已经构建好的 `wild-agent-os-core`。

`./scripts/test_perf_gates.sh` 会检查 `target/../../x`、符号链接路径，以及
符号链接与尾部斜杠的组合被拒绝；经指向仓库根的符号链接调用应当成功；
预先存在的临时删除目录在删除后仍保留；缺少延迟字段、含 NaN 或负值的报告
无法通过 CI 门禁。

图后端 Criterion 基准：

```bash
cargo bench --bench bench_graph_backend
```

该基准中的 SPARQL 夹具通过已验证 claims 写入
（`write_quads_for_claims`）。单元测试以外，无 claims 的图写入仍然关闭。

## 测量内容

运行时基准会启动一个全新的 Core 进程，使用空数据目录、开发用 HS256
令牌，并打开 invocation 执行开关。网关密钥保持为空，因此进程不会发出
模型 HTTP 请求。

| 指标 | 含义 |
|---|---|
| 冷启动 | 从拉起进程到 `GET /health` 返回 200 的时间 |
| Health / 创建 / 读取 / 取消延迟 | 以毫秒计的 p50 / p95 / p99。取消走存储更新路径。 |
| 并发吞吐 | 并行 `POST /v1/invocations` 每秒完成数 |
| 内存 | 就绪后、加压后的服务 RSS，以及峰值 RSS |
| 存储增长 | 每次创建 invocation 对应的数据目录与 `invocations.json` 字节数 |
| 黄金 token 估算 | 对黄金夹具输入做 `ceil(chars/4)`；不是真实模型账单 |

默认 `runtime-local` 档先创建 40 次 invocation 并在执行桥仍在写存储时读取，
再做 16 次并发创建，等待这些记录结束，然后创建 40 次并立即取消以测量存储
更新路径。存储在全部创建（含取消循环）之后计量，因此默认档记录 96 条
invocation。

`ci-micro` 档使用 8 次顺序创建、8 次并发创建和 8 次取消更新（共 24 条）。

只有在同一套基准程序、同一构建档、同一负载、同一台机器上，才能比较两个
二进制。存储采样时机或创建条数一变，即使存储格式不变，每次 invocation
的字节数和数据目录增长也会变。

## CI 门禁

共享 CI 机器不是稳定的性能基线。因此回归检查会跑三次 debug `ci-micro`，
对每个门禁指标取中位数，并使用卡死/停顿上限和结构不变量：

- 冷启动中位数低于 30 秒
- health p95 中位数低于 250 ms
- invocation 创建/读取/取消 p95 中位数低于 2 秒
- 中位数满足 p50 ≤ p95 ≤ p99
- 并发吞吐中位数高于 0.5 请求/秒
- 每次 invocation 的 `invocations.json` 增长中位数低于 64 KiB
- 黄金 token 用例存在

这些上限来自记录用 VM 上五次 debug `ci-micro`（见下文）：冷启动
117–118 ms，health p95 最高 0.59 ms，创建 p95 最高 7.6 ms，读取 p95 最高
60 ms，取消 p95 最高 2.3 ms，吞吐最低 38.7 req/s，每次 invocation 958
JSON 字节。同一台机器上有两次并发吞吐升到 721–795 req/s，因为 8 次创建
可以在几毫秒内完成，所以吞吐下限只用来发现卡死。

GitHub 托管 runner 比记录用 VM 更慢、抖动更大。上述上限远高于本地 debug
最大值（冷启动约 250 倍，health p95 约 400 倍，读取 p95 约 33 倍，JSON
字节约 68 倍），磁盘抖动不会让构建失败，但卡死或多秒停顿仍会失败。三次
取中位数，避免单次噪声让 CI 失败。

## 报告规则

不要根据没有出处的一次运行发布加速比。任何性能陈述都必须写明机器、档位、
基准程序和重复次数，并且只比较在这些相同条件下采集的运行。

## 基线机器

记录于完成本工作的 agent VM：

| 项目 | 值 |
|---|---|
| 操作系统 | Linux 6.12.120+，x86_64，KVM 客户机 |
| CPU | 4 逻辑核，Intel Xeon Processor |
| 内存 | 15 GiB |
| Rust | 1.92.0 |
| 基准程序 | 本分支的 release `runtime-perf-bench` |
| 负载 | `runtime-local`，96 次创建 |
| 服务构建档 | `target/release/wild-agent-os-core` |
| 重复次数 | 每个二进制 5 次，另有 1 次预热丢弃 |

`main`（`fe5a395`）与本分支的可比 release 运行。每个单元格是五次重复的
中位数（最小–最大）：

| 指标 | main `fe5a395` | 本分支 |
|---|---|---|
| 冷启动 (ms) | 53.8 (53.7–54.1) | 53.8 (53.2–54.0) |
| Health p50 / p95 / p99 (ms) | 0.049 / 0.071 / 0.126 | 0.049 / 0.067 / 0.113 |
| 创建 p50 (ms) | 0.512 (0.488–0.536) | 0.536 (0.492–0.573) |
| 创建 p95 (ms) | 2.56 (0.86–3.21) | 1.67 (1.18–2.38) |
| 创建 p99 (ms) | 3.94 (3.30–37.7) | 3.87 (2.43–4.92) |
| 读取 p50 (ms) | 8.46 (4.18–10.5) | 8.07 (6.05–9.85) |
| 读取 p95 (ms) | 67.4 (64.3–70.4) | 80.2 (50.2–82.4) |
| 取消 p50 (ms) | 0.706 (0.689–0.927) | 0.726 (0.683–0.891) |
| 并发创建吞吐 (req/s) | 7.95 (6.64–10.1) | 6.69 (6.09–8.01) |
| 就绪后 / 加压后 RSS (MiB) | 36.5 / 175 | 36.5 / 171 |
| 每次 invocation 的 `invocations.json` 字节 | 941.6（相同） | 941.6（相同） |
| 每次 invocation 的数据目录增长 (KiB) | 46.23 (46.228–46.229) | 46.23 (46.228–46.229) |
| 黄金估算 token | 68 个用例共 832 | 68 个用例共 832 |

创建 p50、读取 p50、取消 p50 和每次 invocation 的存储在两个二进制之间重叠。
创建 p95/p99 和并发吞吐在两个二进制上都会随运行波动。这些数字是相同条件
下的快照，不是加速或回归结论。

更早的一张表把 40 次创建、且在执行结束前计量存储的样本（每次 815 JSON
字节、数据目录增长 21.4 KiB、创建 p50 0.84 ms）和另一套基准程序的后续运行
（942 字节、46.2 KiB、创建 p50 10.4 ms）放在一起。两次运行负载不同，因此
不能当作结果。

同一套基准程序比较 `main` `11141d08` 与提交 `1cb6f884` 时，创建 p50 为
0.56 ms 对 7.65 ms，每次 invocation 的 JSON 字节同为 941.6。创建路径的
额外成本来自 `1cb6f884` 里 invocation 存储的写串行化。本分支把
`src/api/http/invocations_store.rs` 恢复为与 `main` 一致。持久化仍是临时
文件 `std::fs::write` 再 rename，没有增加或去掉 fsync。

本分支在同一台 VM 上的 debug `ci-micro`，五次重复：

| 指标 | 中位数（最小–最大） |
|---|---|
| 冷启动 | 118 ms (117–118) |
| Health p95 | 0.48 ms (0.28–0.59) |
| 创建 p95 | 5.05 ms (3.55–7.60) |
| 读取 p95 | 47.4 ms (23.2–59.9) |
| 取消 p95 | 1.95 ms (1.87–2.25) |
| 并发吞吐 | 51.0 req/s (38.7–795) |
| 每次 invocation 的 JSON 字节 | 958.4 |

## 本分支的变更

- `src/api/http/invocations_store.rs` 与 `main` 一致。每次存储写入仍会重写
  整个 `invocations.json` 数组，上限 10,000 条，方式仍是先写临时文件再
  rename。
- SPARQL `node_count` 使用 `COUNT(DISTINCT …)`，不再物化全部节点 IRI。
- `SparqlBackend` 可绑定已验证 claims 并查询铸造出的租户图，Criterion
  SPARQL 基准因此可以运行。
