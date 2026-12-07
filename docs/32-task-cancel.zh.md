# 32. 任务取消

> *英文版见 [32-task-cancel.md](32-task-cancel.md)。*

`POST /api/v1/tasks/{task_id}/cancel` 停止一个任务。`task_id` 就是任务列表里的
`id` / `iri` / `task_iri`（形如 `iri://task_{uuid}`）。路径段的百分号编码方式与
`GET /api/v1/tasks/{task_iri}` 相同。

这条路由不是 `POST /v1/invocations/{id}/cancel`。调用（invocation）仍使用自己的生命周期。

## 认证与隔离

调用方使用与其他任务路由相同的已验证 JWT。租户和项目只来自该令牌上的隔离声明。

JSON 正文或查询字符串里的 `tenant_id`、`project_id` 会被忽略。不在调用方租户和项目内的任务，与不存在的任务返回相同的 `404` 正文。

| HTTP | 正文 | 何时 |
| --- | --- | --- |
| 200 | `{"task_id","status"}` | 本次写入生效，或任务已经处于终态 |
| 400 | `{"error":"invalid_json"}` | 正文不是 JSON 对象、超过 4096 字节，或数组/对象嵌套超过 8 层 |
| 400 | `{"error":"invalid_reason"}` | `reason` 存在但不是字符串 |
| 400 | `{"error":"reason_too_long","max_chars":512}` | 去掉首尾空白后，`reason` 超过 512 个 Unicode 标量 |
| 401 | `{"error":"verified isolation claims are required"}` | 没有令牌，或令牌没有已验证声明 |
| 404 | `{"error":"task not found"}` | 任务不存在，或不在调用方的租户和项目内 |
| 500 | `{"error":"failed to cancel task"}` | 读取或终态写入失败 |

## 请求

```http
POST /api/v1/tasks/iri%3A%2F%2Ftask_018f.../cancel
Authorization: Bearer <jwt>
Content-Type: application/json

{"reason":"operator stop"}
```

`reason` 可选。空正文、`{}`、`null`、`""` 和纯空白都表示不提供原因。多余的 JSON 字段会被忽略。嵌套超过 8 层数组或对象的值是 `invalid_json`。

## 响应

```json
{"task_id":"iri://task_018f...","status":"cancelled"}
```

`status` 是任务上保存的字符串。进行中的任务变为 `cancelled` 且只读。已经终态的任务（`completed`、`failed`、`success`、`succeeded`、`cancelled`、`canceled`，以及任何只读归档）保持原状态，仍然返回 `200`。再次取消不会改状态，也不会再推一条流事件。

状态词表没有改语义。`cancelled` 本来就是终态。列表和状态接口原样返回保存的字符串，包括它们不认识的状态。

## 取消会停掉什么

赢得终态写入的那一次取消做四件事：

1. 写入 `status=cancelled`、`read_only=true`、`cancelled_at`、`cancelled_by`（JWT 的 subject）和 `cancel_reason`（省略时为 `null`）。
2. 与任务完成共用一把锁，因此取消和完成不能各自持久化一个不同的终态。输掉的写入保留胜者的状态。
3. 取消该任务已登记的执行令牌，并把任务标为已停止。之后该任务的执行事件会被丢弃。计划循环、每一波、每个子任务和工具循环在下一次节点写入或工具调用前返回。对已关闭任务的写入会失败。
4. 发布一条总线事件，并追加一条审计记录。

发现任务已经终态的取消不会停止执行，也不会发布流事件，但仍会追加一条审计。

## 流终止

该任务的 `POST /api/v1/tasks/stream` 订阅者收到一条 Server-Sent Event，然后流关闭：

```text
event: task.cancelled
data: {"task_id":"iri://task_018f...","reason":"operator stop","ts":"2026-12-07T00:00:00Z"}
```

调用方省略 `reason` 时，JSON 里的 `reason` 为 `null`。`ts` 是 RFC 3339 UTC。进程内总线类型是 `TASK_CANCELLED`，来源是 `kernel:task-cancel`。调用方自己提交的事件不能使用这个来源。

`POST /api/v1/public/agents/{id}/chat/stream` 仅在请求带了 `task_id`，且该任务的 `tenant_id` 等于 API key 的租户时，才订阅同一事件。缺失或其他租户的 `task_id` 不改变对话，也不透露任务是否存在。OpenAI 兼容流不接受 `task_id`。在事件发出之后才接上的对话流仍会收到同一段 JSON，然后关闭，并且不追加正常的 `done` 尾包。

## 审计

每次调用都通过现有的 `append_audit` 往 API 审计日志（`data/api_audit.jsonl`）追加一行 JSON。该函数的签名没有改。

| 字段 | 值 |
| --- | --- |
| `ts` | RFC 3339 UTC |
| `action` | `task.cancel` |
| `sub` | JWT subject |
| `tenant_id` | 已验证租户 |
| `project_id` | 已验证项目 |
| `task_id` | 任务 IRI |
| `reason` | 去掉空白后的原因，或 JSON `null` |
| `result` | 本次调用改了状态时为 `cancelled`，否则为 `already_<status>` |

`already_<status>` 只保留状态字符串里的 ASCII 字母、数字和 `_`，最多 32 个字符。滤完为空时写成 `already_terminal`。
