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
可用 `AGENTOS_PERF_SERVER_BIN` 指向已经构建好的 `wild-agent-os-core`。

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

默认档先创建 40 次 invocation 并在执行桥仍在写存储时读取，再做 16 次并发
创建，等待这些记录结束，然后创建 40 次并立即取消以测量存储更新路径。
`ci-micro` 档使用 8 次顺序创建、8 次并发创建和 8 次取消更新。

## CI 门禁

共享 CI 机器不是稳定的性能基线。因此回归检查使用宽松上限和结构不变量：

- 冷启动低于 30 秒
- health p95 低于 250 ms
- invocation 创建/读取/取消 p95 低于 2 秒
- p50 ≤ p95 ≤ p99
- 并发吞吐高于 0.5 请求/秒
- 每次 invocation 的 `invocations.json` 增长低于 64 KiB
- 黄金 token 用例存在

这些上限远高于本地测量值，磁盘抖动不会让构建失败，但卡死或多秒停顿仍会失败。

## 报告规则

不要根据没有出处的一次运行发布加速比。任何性能陈述都必须链接到已提交或可长期保存的 `report.json`，并写明机器与档位。

## 基线机器

记录于完成本工作的 agent VM：

| 项目 | 值 |
|---|---|
| 操作系统 | Linux 6.12.120+，x86_64，KVM 客户机 |
| CPU | 4 逻辑核，Intel Xeon Processor |
| 内存 | 15 GiB |
| Rust | 1.92.0 |
| 服务二进制 | `target/release/wild-agent-os-core` |

该机器上优化前的运行时样本（release 二进制，40 次创建）：

| 指标 | 值 |
|---|---|
| 冷启动 | 74 ms |
| Health p50 / p95 / p99 | 0.18 / 0.22 / 0.44 ms |
| 创建 p50 / p95 / p99 | 0.84 / 2.08 / 57.6 ms |
| 读取 p50 / p95 / p99 | 10.0 / 90.5 / 218 ms |
| 并发创建吞吐 | 26.2 req/s |
| 就绪后 / 加压后 RSS | 38.4 MiB / 189 MiB |
| 每次 invocation 的 `invocations.json` 字节 | 815 |
| 每次 invocation 的数据目录增长 | 21.4 KiB |
| 黄金估算 token | 68 个用例共 832 |

读取延迟明显高于创建延迟，因为每次 invocation 写入都会在 Tokio worker
上重写整个 JSON 存储，而执行桥的状态变更会持有存储锁。

同一机器上优化后的运行时样本（release 二进制，`runtime-local` 档）：

| 指标 | 值 |
|---|---|
| 冷启动 | 56 ms |
| Health p50 / p95 / p99 | 0.049 / 0.110 / 0.115 ms |
| 创建 p50 / p95 / p99 | 10.4 / 37.8 / 56.0 ms |
| 读取 p50 / p95 / p99 | 0.67 / 39.1 / 81.4 ms |
| 取消 / 更新 p50 / p95 / p99 | 0.62 / 0.73 / 0.79 ms |
| 并发创建吞吐 | 50.7 req/s |
| 就绪后 / 加压后 RSS | 37.6 MiB / 168 MiB |
| 每次 invocation 的 `invocations.json` 字节 | 942 |
| 每次 invocation 的数据目录增长 | 46.2 KiB |
| 黄金估算 token | 68 个用例共 832 |

创建与读取样本在执行桥仍在重写 `invocations.json` 时采集。取消样本在这些
记录进入终态之后采集，因此测量的是存储更新路径。每条 JSON 字节略升，因为
已取消和已完成记录带有更多审计事件。数据目录增长高于基线样本，因为本次
会等到执行结束再计量存储。每次写入仍重写整个 JSON 数组；在执行负载下，
这仍是创建路径的成本。

修好 claims 之后的图 Criterion
（`cargo bench --bench bench_graph_backend -- --sample-size 10`）：

| 基准 | 时间 |
|---|---:|
| Petgraph all_nodes (200) | 62.3 µs |
| Sparql all_nodes (200) | 237 µs |
| Sparql node_count (200) | 238 µs |

同一机器上的私有化部署 micro 档：

| 存储 | p50 | p95 | p99 |
|---|---:|---:|---:|
| SPARQL SELECT | 16.3 µs | 23.8 µs | 29.8 µs |
| redb get | 0.45 µs | 0.57 µs | 0.62 µs |
| HNSW top-10 | 19.2 µs | 19.9 µs | 43.4 µs |

## 本次优化

- invocation 存储在调用方完成序列化，并在阻塞线程上落盘，整文件替换不再
  卡住异步运行时。替换期间释放记录锁，因此 `GET` 与每 100 ms 的 SSE 轮询
  仍可读到上一份已发布快照。磁盘格式仍是 JSON 数组，持久化仍是先写临时
  文件再 rename。
- `GET` 与每 100 ms 的 SSE 存储轮询按 id 查找记录，不再扫描整个向量。
- 每次存储写入仍会重写整个 `invocations.json` 数组，上限 10,000 条。
  这次重写仍是更新路径的成本。
- SPARQL `node_count` 使用 `COUNT(DISTINCT …)`，不再物化全部节点 IRI。
- `SparqlBackend` 可绑定已验证 claims 并查询铸造出的租户图，Criterion
  SPARQL 基准因此可以运行。

上表优化后数字与基线来自同一类 VM。
