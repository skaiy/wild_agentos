# 33. 任务取消

> *英文版见 [33-task-cancel.md](33-task-cancel.md)。*

`POST /api/v1/tasks/{task_id}/cancel` 停止一个任务。`task_id` 就是任务列表里的
`id` / `iri` / `task_iri`（形如 `iri://task_{uuid}`）。路径段的百分号编码方式与
`GET /api/v1/tasks/{task_iri}` 相同。文档中的未编码形式
`/api/v1/tasks/iri://task_{uuid}` 也可以使用。

这条路由不是 `POST /v1/invocations/{id}/cancel`。调用（invocation）仍使用自己的生命周期。

## 认证与隔离

调用方使用与其他任务路由相同的已验证 JWT。租户和项目只来自该令牌上的隔离声明。

JSON 正文或查询字符串里的 `tenant_id`、`project_id` 会被忽略。不在调用方租户和项目内的任务，与不存在的任务返回相同的 `404` 正文。

取消还限于任务上保存的 `user_id`，或控制面 DA。创建任务时，`user_id` 来自已验证 JWT 的 subject。DA 检查沿用任务控制事件已有的 `require_control_plane_da`：具备 `DA` 角色，并且租户和项目是显式验证过的。任务没有 `user_id` 时，只有该控制面 DA 可以取消。同一项目里的其他调用方得到相同的 `404` 正文，已经终态的任务也一样。这些调用不改任务、不发布 `task.cancelled`、不写审计。

| HTTP | 正文 | 何时 |
| --- | --- | --- |
| 200 | `{"task_id","status"}` | 调用方可以取消，且本次写入生效或任务已经处于终态 |
| 400 | `{"error":"invalid_json"}` | 正文不是一个 JSON 对象。包括前导 BOM、对象后的多余内容、非法转义、孤立代理项，以及数组或对象嵌套超过 8 层 |
| 400 | `{"error":"invalid_reason"}` | `reason` 是深度上限内的完整 JSON 值，但不是字符串也不是 `null`（布尔、数字、数组或对象） |
| 400 | `{"error":"reason_too_long","max_chars":512}` | 去掉首尾空白后，`reason` 超过 512 个 Unicode 标量 |
| 401 | `{"error":"verified isolation claims are required"}` | 没有令牌，或令牌没有已验证声明 |
| 404 | `{"error":"task not found"}` | 任务不存在、不在调用方的租户和项目内，或调用方既不是保存的 `user_id` 也不是控制面 DA |
| 413 | 框架的 payload-too-large | 正文超过 4096 字节。路由在进入处理函数前拒绝，正文不是 `{"error":"invalid_json"}` |
| 500 | `{"error":"failed to cancel task"}` | 读取或终态写入失败 |

## 请求

```http
POST /api/v1/tasks/iri%3A%2F%2Ftask_018f.../cancel
Authorization: Bearer <jwt>
Content-Type: application/json

{"reason":"operator stop"}
```

`reason` 可选。空正文、`{}`、`null`、`""` 和纯空白都表示不提供原因。多余的 JSON 字段会被忽略，但每个被忽略的值仍按 JSON 校验：字符串（含转义与代理项对）、数字、`true` / `false` / `null`，以及嵌套的数组或对象。键名在解码转义之后比较，因此写成转义形式的 `reason` 仍是原因字段。嵌套超过 8 层数组或对象、前导 BOM，或对象后面还有多余内容，都是 `invalid_json`。字符串里未转义的 U+0000–U+001F 会被拒绝。U+007F–U+009F 允许。

`reason` 的值如果是合法 JSON，但不是字符串也不是 `null`，则是 `invalid_reason`。如果这个值本身不是合法 JSON，或嵌套超过 8 层，响应是 `invalid_json`。

长度检查发生在“空白正文当作未提供原因”之前。超过 4096 字节的正文由路由限制返回 `413`。

## 响应

```json
{"task_id":"iri://task_018f...","status":"cancelled"}
```

`status` 是任务上保存的字符串。进行中的任务变为 `cancelled` 且只读。已经终态的任务（`completed`、`failed`、`success`、`succeeded`、`cancelled`、`canceled`，以及任何只读归档）保持原状态，仍然返回 `200`，但仅当调用方可以取消。再次取消不会改状态，也不会再推一条流事件。

状态词表没有改语义。`cancelled` 本来就是终态。列表和状态接口原样返回保存的字符串，包括它们不认识的状态。

## 取消会停掉什么

赢得终态写入的那一次取消做四件事：

1. 写入 `status=cancelled`、`read_only=true`、`cancelled_at`、`cancelled_by`（JWT 的 subject）和 `cancel_reason`（省略时为 `null`）。
2. 与任务完成共用一把锁，因此取消和完成不能各自持久化一个不同的终态。输掉的写入保留胜者的状态。
3. 取消该任务已登记的执行令牌，并把任务标为已停止。之后该任务的执行事件会被丢弃。计划循环、每一波、每个子任务和工具循环在下一次节点写入或工具调用前返回。对已关闭任务的写入会失败。
4. 发布一条总线事件，并追加一条审计记录。

发现任务已经终态的取消不会停止执行，也不会发布流事件。调用方可以取消时，仍会追加一条审计。不能取消的调用方得到 `404`，并且没有审计记录。

## 流终止

该任务的 `POST /api/v1/tasks/stream` 订阅者收到一条 Server-Sent Event，然后流关闭：

```text
event: task.cancelled
data: {"task_id":"iri://task_018f...","reason":"operator stop","ts":"2026-12-07T00:00:00Z"}
```

调用方省略 `reason` 时，JSON 里的 `reason` 为 `null`。`ts` 是 RFC 3339 UTC。进程内总线类型是 `TASK_CANCELLED`，来源是 `kernel:task-cancel`。调用方自己提交的事件不能使用这个来源。

`POST /api/v1/public/agents/{id}/chat/stream` 仅在请求带了 `task_id`，且该任务的 `tenant_id` 等于 API key 的租户时，才订阅同一事件。缺失或其他租户的 `task_id` 不改变对话，也不透露任务是否存在。OpenAI 兼容流不接受 `task_id`。在事件发出之后才接上的对话流仍会收到同一段 JSON，然后关闭，并且不追加正常的 `done` 尾包。

## 审计

每次获准的调用都通过现有的 `append_audit` 往 API 审计日志（`data/api_audit.jsonl`）追加一行 JSON。写入或链密封失败时，该函数返回错误。取消处理随后返回 `503` 和 `audit_write_failed`，并且不把这次取消报告为成功。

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
