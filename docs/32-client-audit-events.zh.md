# 32. 客户端审计事件

> *英文版见 [32-client-audit-events.md](32-client-audit-events.md)。*

外部客户端经接入层服务访问内核。该路径上的登录、会话、上传、人工复核、强制升级和客户端版本事件写入单独的追加日志，不进入 API 审计（`GET /api/v1/api-audit`）或护栏审计（`GET /api/v1/guard/audit`）。那两个查询的既有记录、过滤条件和响应形状保持不变。

## 1. 路径

| 方法 + 路径 | 作用 |
| --- | --- |
| `POST /api/v1/audit/client-events` | 批量写入客户端事件 |
| `GET /api/v1/audit/client-events` | 查询调用方租户和项目内的事件 |

## 2. 鉴权与 scope

### 写入

调用方是**服务令牌**，不是终端用户，也不是 `X-Identity`。

| 检查 | 失败 |
| --- | --- |
| 已验证的 JWT（`Authorization: Bearer`），且 `tenant_id` 与 `project_id` 都显式存在 | 无令牌或令牌无效 → `401 verified_isolation_claims_required`。令牌没有 `project_id` → `403 control_plane_claims_incomplete`（`missing_field` 为 `project_id`） |
| scope `audit:client-events:write`（`scope` 空格分隔字符串和/或 `scopes` 字符串数组；重复项忽略） | `403 missing_scope`，并带 `required_scope` |
| 若带了 `gty` 或 `grant_type`，必须是 `client_credentials`（也接受 `client-credentials`，不区分大小写）。两者都有时以 `gty` 为准。两者都没有时，只要 scope 存在就接受 | 其他 grant → `403 service_identity_required` |

落库行的租户和项目只复制自令牌。服务主体（`sub`）记为 `service_id`。被代理的账号是事件上的另一个字段。

### 查询

与 `GET /api/v1/api-audit` 同一道门禁：

- 已验证 JWT，且 `tenant_id`、`project_id` 显式存在
- 角色 `DA`
- 没有 claims → `401 verified_isolation_claims_required`
- 项目被默认填充 → `403 control_plane_claims_incomplete`
- 其他调用方，包括只有写入 scope 的服务令牌 → `403 forbidden`

结果只包含 claims 中的 `tenant_id` 和 `project_id`。其他租户的行不出现。响应是空页（`count` 为 0，`total` 为 0），不是错误。

## 3. 事件类型

类型集合是闭集。其他 `type` 只拒绝该数组元素。

| `type` | 接入层何时发送 |
| --- | --- |
| `login` | 被代理账号登录 |
| `logout` | 该账号在此设备登出 |
| `remote_logout` | 会话被另一台设备结束 |
| `device_revoked` | 设备凭据被吊销 |
| `session_revoked` | 会话被吊销 |
| `upload` | 文件上传完成或被尝试 |
| `hitl_approve` | 人工复核通过 |
| `hitl_reject` | 人工复核拒绝 |
| `app_upgrade_forced` | 客户端被要求强制升级 |
| `app_version_released` | 发布了一个客户端版本。其他写法，包括 `client_version_published`，都是 `unknown_type` |

## 4. 写入请求体

不强制 `Content-Type`。请求体是 JSON 数组，可以是空数组。

```json
[
  {
    "type": "upload",
    "subject": "account-1",
    "device_id": "device-1",
    "session_id": "session-1",
    "ts": 1733500000,
    "attrs": {
      "task_id": "task-9",
      "file_id": "file-9",
      "version": 3
    }
  }
]
```

| 字段 | 规则 |
| --- | --- |
| `type` | 必填字符串，取第 3 节中的一个类型 |
| `subject` | 被代理账号。接入层发送的是这个字段。`account_id` 是可接受的别名。二者也可以出现在 `attrs` 的顶层。出现多个非空值时必须相等。服务令牌的 `sub` 不会被当成账号。落库行和查询记录使用 `account_id` |
| `device_id` | 必填标识 |
| `session_id` | 必填标识。版本发布事件也要带一个（可以用发布 id） |
| `ts` | 必填。Unix 秒、Unix 毫秒（整数 `>= 1000000000000`）、二者的十进制字符串，或 RFC 3339。落库为 Unix 秒。窗口：相对服务器时间，过去 7 天到未来 5 分钟 |
| `attrs` | 可选对象。缺省或 `null` 视为 `{}`。查询用到的对象引用是顶层键 `task_id`、`file_id`、`version`（字符串，或按 JSON 文本保存的数字） |
| `tenant_id`、`project_id` | 可选。若出现在事件上或 `attrs` 顶层，值必须与令牌相同。它们不是落库作用域的来源 |

标识符为 1–128 个字符，不能是 `.` 或 `..`，且不能包含空白、ASCII 控制字符、`/` 或 `\`。

除上述作用域键以外的未知顶层键会被忽略，不落库。

## 5. 写入响应

HTTP `200` 表示批次已处理，不表示每个元素都落库。请读 `results`。通过的元素追加写入；被拒的元素不写。没有幂等键：重试同一批次可能产生重复事件。

```json
{
  "results": [
    { "index": 0, "status": "accepted", "id": "…" },
    { "index": 1, "status": "rejected", "error": "unknown_type", "field": "type" }
  ]
}
```

`index` 是请求数组中的位置。出现 `field` 时它是键名，不是键值。

### 请求级错误（一条都不落库）

| HTTP | `error` | 条件 |
| --- | --- | --- |
| 401 | `verified_isolation_claims_required` | 没有已验证的服务 JWT |
| 403 | `missing_scope` | 没有 scope `audit:client-events:write` |
| 403 | `service_identity_required` | 带了 grant，且不是 `client_credentials` |
| 403 | `control_plane_claims_incomplete` | 令牌缺少 `project_id` |
| 400 | `invalid_body` | 正文不是 UTF-8 JSON，或不是 JSON 数组 |
| 400 | `batch_too_large` | 超过 100 条。`limit` 为 `100` |
| 413 | `payload_too_large` | 正文大于 1 MiB。`limit_bytes` 为 `1048576` |
| 500 | `store_failed` | 日志无法追加 |

### 元素级错误（`200`，只影响该下标）

| `error` | 条件 |
| --- | --- |
| `invalid_event` | 元素不是 JSON 对象 |
| `unknown_type` | `type` 不在第 3 节 |
| `field_required` | `type`、`device_id` 或 `session_id` 缺失或为空 |
| `field_invalid` | 字段 JSON 类型不对，或标识符不被允许 |
| `account_required` | 没有 `account_id` 或 `subject` |
| `account_mismatch` | 这些别名不一致 |
| `account_invalid` | 账号标识不被允许 |
| `ts_invalid` | `ts` 缺失或不是支持的时间格式 |
| `ts_out_of_window` | `ts` 超出第 4 节的窗口 |
| `attrs_invalid` | `attrs` 存在但不是对象 |
| `attrs_too_large` | `attrs` 的紧凑 JSON 大于 8192 字节 |
| `attrs_too_deep` | `attrs` 嵌套超过 8 层。一层指对象或数组。第八层容器里的值仍算 8 层 |
| `sensitive_attr` | 键名像凭据。见第 6 节 |
| `cross_tenant` | `tenant_id` 或 `project_id` 与令牌不一致 |

## 6. 敏感键

落库前，`attrs` 中每一层的键（直到深度上限）先做 Unicode NFKC。这一步保留大小写，因此全角或兼容形式不能绕过检查，驼峰边界也还在。然后在这些位置切段：非字母数字、小写到大写的边界、缩写边界（`JWTToken` 分成 `jwt` 和 `token`）、字母与数字的边界（`password1`）。切完再把每段小写。

长度不少于 5 的词，在去掉分隔符后拼起来的小写串里做子串匹配。驼峰、帕斯卡、蛇形、短横线、全大写和直接拼接都会命中。`credential` 也会命中 `credentials`。`api` + `key` 和 `private` + `key` 会命中，因为拼接时丢掉了分隔符。单独的 `key` 不命中，所以 `keyboard` 和 `user_key` 保留。

短词只在某一整段与它相等时命中。`pin`、`otp`、`pwd`、`jwt` 不会命中更长的一段：`pinned`、`spinner`、`option` 保留。

`tokenizer_version` 会被拒绝。拼起来是 `tokenizerversion`，其中含有长词 `token`。同一规则也会拒绝 `tokens`。

长词：

`apikey`、`token`、`password`、`authorization`、`secret`、`credential`、`privatekey`、`accesskey`、`bearer`、`cookie`、`passwd`

短词：

`jwt`、`pwd`、`otp`、`pin`

会命中的例子：`accessToken`、`refreshToken`、`authToken`、`bearerToken`、`jwtToken`、`clientSecret`、`userPassword`、`newPassword`、`password1`、`passwords`、`apiKey`、`privateKey`、`secretKey`、`sessionCookie`、`api_key`、`user_pin`，以及全角的 `password`。不会命中的例子：`pinned`、`spinner`、`option`、`keyboard`。值不会写入日志、响应或服务器日志。响应里的 `field` 是去掉控制字符后的键名，最长 64 个字符。

客户端审计是拒绝该条，而不是脱敏后保存。护栏审计用的是更短的子串列表；本接口不跟那份列表逐字相同。

## 7. 查询参数

所有过滤条件为 AND，然后再排序并切成一页。参数名区分大小写。`account_id` 与 `subject` 同时出现时必须相等；`from` / `start`、`to` / `end` 同样。空字符串为 `400 invalid_query`。需要数字的地方不是整数时，返回 `400`，`error` 为 `invalid query string`（共用的查询解析器）。`limit` 或 `offset` 为负数、小数或非数字时也是这个错误。`from` 大于 `to` 为 `400 invalid_query`。这些错误正文只有错误名，不回显参数值。

这些参数不改变第 2 节的鉴权。

| 参数 | 别名 | 含义 |
| --- | --- | --- |
| `account_id` | `subject` | 账号精确匹配 |
| `from` | `start` | 落库 `ts` 的下界（含，Unix 秒） |
| `to` | `end` | 落库 `ts` 的上界（含） |
| `task_id` | | 精确匹配 `attrs.task_id` |
| `file_id` | | 精确匹配 `attrs.file_id` |
| `version` | | 精确匹配 `attrs.version`（`3` 匹配 JSON 数字 `3`；不匹配 `3.0`） |
| `device_id` | | 设备精确匹配 |
| `session_id` | | 会话精确匹配 |
| `type` | | 事件类型精确匹配 |
| `limit` | | 页大小。默认 200。`0` 返回空页（`count` 为 0，`next_offset` 为 null），`total` 仍是匹配数。大于 1000 时截为 1000。实际使用的大小在响应的 `limit` 中返回 |
| `offset` | | 排序后跳过的匹配行数。默认 0。大于等于 `total` 时返回空页。响应里的 `offset` 是请求的跳过数 |

排序：`ts` 降序，然后 `received_at` 降序，然后 `id` 降序。`offset` 和 `limit` 在这个顺序之后生效。

`count` 是本页的记录数。`total` 是调用方租户和项目内、过滤之后、分页之前的行数。`next_offset` 是下一页应使用的 `offset`。`limit` 为 0、`offset` 已到或超过 `total`、或本页已经包含最后一条时，`next_offset` 为 `null`。用相同的过滤条件顺着 `next_offset` 取页，会按当前顺序恰好访问每条匹配一次。之后追加的行可能排到已读行前面，因为较新的 `ts` 在前。

```json
{
  "count": 1,
  "total": 1,
  "offset": 0,
  "limit": 200,
  "next_offset": null,
  "records": [
    {
      "id": "…",
      "type": "upload",
      "account_id": "account-1",
      "tenant_id": "tenant-a",
      "project_id": "project-a",
      "device_id": "device-1",
      "session_id": "session-1",
      "ts": 1733500000,
      "task_id": "task-9",
      "file_id": "file-9",
      "version": "3",
      "attrs": { "task_id": "task-9", "file_id": "file-9", "version": 3 },
      "service_id": "gateway",
      "received_at": 1733500001
    }
  ]
}
```

记录中的 `tenant_id` 和 `project_id` 是写入时的令牌值，不是调用方自选的作用域。

## 8. 存储与旧行

事件追加到 `AGENTOS_DATA_DIR`（默认 `data`）下的 `data/client_audit_events.jsonl`。在 Unix 上文件以 `0600` 创建。文件不存在时结果为空。不是合法 JSON 的行，或缺少 `id`、`type`、`account_id`、`tenant_id`、`project_id` 的行会被跳过。行上多出来的 JSON 字段会被忽略。因此半行或更早的行不会让查询失败。

追加失败时，文件会截回这次正文写入之前的长度，整批返回 `500 store_failed`（这些 id 不算已接受）。若文件末尾还不是换行，下一次追加会先写一个换行，避免残尾和下一条事件拼成一行。残尾本身仍然被跳过。

API 审计文件和护栏审计日志不会被修改。
