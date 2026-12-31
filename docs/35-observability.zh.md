# 35. 可观测性与成本归属

> *英文版见 [35-observability.md](35-observability.md)。*

每一次调用、计划步骤、LLM 调用、工具调用和技能执行，都可以用 `trace_id`、
`span_id` 和 `invocation_id` 对齐。同一组 id 会出现在落盘的步骤时间线、JSON
日志，以及（开启后）OTLP 追踪里。

本文描述本分支上的内核行为。它不替代
[29-invocations-api.zh.md](29-invocations-api.zh.md) 的调用用量约定，也不替代
[32-client-audit-events.zh.md](32-client-audit-events.zh.md) 的客户端审计写入。

## 记录内容

| 种类 | 何时记录 | 稳定属性 |
| --- | --- | --- |
| `invocation` | 一次运行开始，以及进入终态时 | `tenant`、`project`、`invocation_id`、`agent`（已知时为 `agent_id@revision`） |
| `step` | 计划或 PDCA 步骤结束 | 计划 id 或 `Role:step_id`、`latency_ms`、`outcome`、`error_class` |
| `llm` | 非流式调用返回，或流结束、失败或被丢弃 | `model`、`token_in`、`token_out`、`cost`（网关报告时为微美元）、`latency_ms`、`outcome` |
| `tool` | 工具调用结束，含策略拒绝 | 工具名、`latency_ms`、`outcome`（`ok` / `error` / `denied`） |
| `skill` | 该工具解析到已注册技能 | `skill@version` |

`replay_ref` 是调用 id；运行绑定任务后，还会附上任务 IRI。用它可以回到同一次
调用资源或任务。

时间线写在 `<data_dir>/invocation_timelines/<invocation_id>.json`。写入是原子的，
并且仅所有者可读写。一条时间线最多保留 2000 步。内存里最多保留 256 条时间线，
更早的按调用 id 从磁盘读回。进程仍在、且仍在运行的时间线即使达到这个上限也
会保留在磁盘上，也不会只因为 7 天没有写入就被删除。进程已不在、或同一 pid
已被新进程复用的运行中残留，按已结束记录走保留期。超过 7 天的已结束时间线文件会被删除，超过 7 天的已结束
内存时间线也会去掉。读取按 id 定位，不扫描整个目录。异步路径只读取当前任务上的
关联上下文。派生任务只有在显式传入该上下文时，才会记到对应租户下。

## 日志

随发行的 `config.yaml` 仍使用 `logging.format: text`，已有文本日志消费方不用改。
要打开 JSON 日志，改格式后重启进程：

```yaml
logging:
  format: "json"
```

也可以把同一项写进 `<data_dir>/config_override.json`。`logging.format` 没有对应的
环境变量映射。

当前有关联上下文时，JSON 日志带有 `trace_id` 和 `span_id`。`span_id` 是当前步骤
的 span。该步骤有父 span 时，调用 span 还会写在 `parent_span_id`。先用
`explain invocation` 给出的 `trace_id` 搜 JSON 日志，再搜失败步骤的 `span_id`。
配置的敏感字段以及看起来像凭据的值，会在写出前替换成 `[REDACTED]`。原有文本
日志字段保持不变，脱敏同样生效。

网关 API key 缺失是永久性配置错误（`llm_not_configured`）。判定看类型化错误，
不靠子串匹配。这次运行只记录一次该 LLM 失败，不会从流式回退到非流式，也不会
再开下一轮 PDCA。父任务状态是 `partial` 或 `partial_failure` 时同样停止。
子任务的 `llm_not_configured` 会回传到父任务结果。调用保持失败。该调用之外的后续请求会使用之后配上的 key。

## 指标

`GET /metrics` 返回 Prometheus 文本
（`Content-Type: text/plain; version=0.0.4`），包括：

- `wao_invocations_total{outcome}`
- `wao_invocation_duration_seconds`
- `wao_llm_calls_total{outcome}` 及耗时
- `wao_tool_calls_total{outcome}` 及耗时
- `wao_skill_executions_total{outcome}` 及耗时
- `wao_tokens_total{direction}`（`in` / `out`）
- `wao_cost_micro_usd_total`
- 进程 gauge：`wao_l2_nodes`、`wao_l2_bytes`、`wao_events_total`、
  `wao_event_subscribers`、`wao_skills`、`wao_checkpoints`

`wao_events_total` 是 `EventBus::event_count`：进程事件总线上已发出的事件数。
`wao_event_subscribers` 是 `EventBus::subscriber_count`：当前订阅者数。这两个
计数来源不同。只展示订阅者数的仪表盘不会和已发出事件的 gauge 对上。JSON 快照
里对应字段仍是 `events` 与 `subscribers`。

租户不是 Prometheus 标签。按租户的成本仍在调用的 `result.usage` 和时间线上。

`GET /metrics` 仍可匿名读取，与改动前相同。抓取端点是否要鉴权留给安全线处理；
本文不扩大该匿名访问。

### 迁移：JSON 快照已搬家

原来的 JSON 体（`l2_nodes`、`events`、`skills` 等）不再由 `GET /metrics`
返回。请用已校验 JWT 读取 `GET /api/v1/runtime/metrics`。该路由要求已验证的
isolation claims。

Prometheus 抓取继续使用 `GET /metrics`，并按文本格式解析。

## 追踪（OTLP）

在把 `observability.otlp.enabled` 设为 `true` 之前，OTLP 导出保持关闭。客户端使用
rustls，并且不跟随重定向。`endpoint` 是采集器根 URL；span 以 OTLP/HTTP JSON 发到
`{endpoint}/v1/traces`。回环和内网采集地址仍然允许，便于本机或集群内采集。
链路本地和云元数据主机会被拒绝，包括 IPv4 映射和 IPv4 兼容 IPv6、NAT64
形式、带尾点的元数据主机名、Azure 元数据地址 `168.63.129.16`，以及解析到
这些地址的域名。解析失败的主机名也会被拒绝。导出检查和实际连接使用同一次解析结果。

```yaml
observability:
  otlp:
    enabled: false
    endpoint: "http://127.0.0.1:4318"
    timeout_ms: 3000
```

## 解释一次调用

HTTP（已校验 JWT claims，作用域规则与 `GET /v1/invocations/:id` 相同）：

```http
GET /v1/invocations/<id>/timeline
```

跨租户、跨项目和未知 id 返回与读取调用相同的 `404`。调用资源本身的响应体不变。

CLI（只读本地数据目录，不访问网络）：

```bash
wild-agent-os-core explain invocation <id> --data-dir ./data
wild-agent-os-core explain invocation <id> --data-dir ./data --json
```

文本报告会指出第一个失败步骤（跳过 invocation 外壳本身），然后列出每一步的
`outcome`、`latency_ms` 和 `span_id`。

## 60 秒内找到失败步骤

下面的步骤与测试
`observability::tests::docs_35_walkthrough_finds_failing_step` 相同。

1. 从创建响应或 `GET /v1/invocations/<id>` 记下调用 id。
2. 取时间线：`GET /v1/invocations/<id>/timeline`，或
   `wild-agent-os-core explain invocation <id>`。
3. 读 `failing_step`。测试夹具里这一行是
   `failing_step: tool … name=http_request error_class=upstream_5xx`。
4. 复制该步的 `span_id`，在 JSON 日志里搜同一个 `trace_id` / `span_id`。
   需要先打开 JSON 日志；随发行的配置仍写文本。匹配行的顶层就是该步骤的
   `span_id`。
5. 若已开启 OTLP，在采集器里打开同一个 `trace_id`。

夹具时间线是：计划成功、LLM 成功、技能 `file_read@1.0.0` 成功、工具
`http_request` 失败且 `error_class=upstream_5xx`。解释报告指向该工具步骤，而不是
笼统的调用失败。

## 兼容性

- `GET /metrics` 现在返回 Prometheus 文本。原来的 JSON 快照在
  `GET /api/v1/runtime/metrics`。
- `/metrics` 仍可匿名读取。JSON 路径要求已验证 claims。
- 调用的创建/读取/列表/取消/事件响应体不变。
- 租户包格式不变。
- OTLP 默认关闭。
- 样本数为 0 时，`GET /api/v1/guard/stats` 返回 `pass_rate: null`，不再返回 `1.0`。
