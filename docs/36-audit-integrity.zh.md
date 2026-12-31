# 36. 审计完整性与出站访问控制

> *English version: [36-audit-integrity.md](36-audit-integrity.md).*

Wild AgentOS 保存多份只追加日志：API 审计、客户端事件和护栏工具调用。
本文说明如何给这些日志加上封印，以便发现篡改、删除或重排，以及如何在
目标未被允许时拒绝由调用方影响的出站 HTTP。

## 哈希链审计日志

每次成功落盘都会向 `AGENTOS_DATA_DIR`（默认 `data`）下的
`audit_chain.jsonl` 追加一行 JSON。链上只保存哈希。源日志的查询形状不变。

| 字段 | 含义 |
| --- | --- |
| `v` | 链格式版本（`1`） |
| `seq` | 从 0 开始的序号，必须逐一递增 |
| `source` | `api_audit`、`client_audit`、`guard_audit`、`action_audit`、`privileged_audit` 或 `legacy:<source>` |
| `payload_hash` | 脱敏后规范 JSON 的 SHA-256 |
| `prev` | 上一条哈希；genesis 为 `null` |
| `hash` | 域分隔标签、`seq`、`source`、`payload_hash` 与 `prev` 的 SHA-256 |
| `sig` | 可选的、覆盖 `hash` 的 `hmac-sha256:…` |

可选签名密钥只从环境变量 `AGENTOS_AUDIT_SIGNING_KEY` 读取，长度至少
32 字节。密钥不会写入日志、校验报告或进程输出。设置密钥后，新记录必须
带签名；缺签名或签名不匹配则校验失败。未设置密钥时，已签名的链无法校验，
同样失败关闭。

启用哈希链之前已经存在的记录，由一条 `legacy:<source>` 快照覆盖该前缀的
条数与哈希。之后的记录位于尾部，并按链上顺序核对。

## 校验

```bash
scripts/audit-verify --data-root data
scripts/audit-verify --data-root data --json
```

`GET /api/v1/audit/integrity` 执行同一检查。调用方需要带明确 tenant 与
project 的已验证 JWT，以及 `DA` 角色。响应只报告 `ok`、`signed`、条数和
错误名，不返回载荷或租户标识。链损坏时返回 HTTP `409`。

`GET /api/v1/audit/actions` 返回调用方自己的 `ACTION_AUDIT` 历史。调用方
需要已验证的 isolation claims。记录按该 tenant 与 project 过滤。查询参数
`limit`（默认 50，最大 200）和 `offset`（默认 0）分页，最新记录在前。
响应包含 `total`、`limit`、`offset` 和 `events`。其他 tenant 或 project
看不到不属于自己的记录。匿名调用方得到 `401`。每条落盘记录先脱敏，再以
`action_audit` 封入审计链。

以下情况校验失败关闭：

- 链上某一行缺失、被改或被重排；
- 已封印的源日志行被改、被删或被重排；
- 源日志有记录，但既未封印也没有 legacy 快照；
- 存在签名，但环境密钥缺失或不匹配；
- `AGENTOS_AUDIT_SIGNING_KEY` 已设置且短于 32 字节。

## 威胁边界

未设置 `AGENTOS_AUDIT_SIGNING_KEY` 时，校验只重算 SHA-256 链。若整段哈希
被一并重算，这种改写检测不到。

没有外部锚点时，链与源日志被同步截尾，或数据目录被清空，校验检测不到。

“链上某一行缺失则失败关闭”只覆盖单边截断。链和源日志一起变短时，这项检查
覆盖不到。

## 落盘前脱敏

API 审计记录和护栏工具调用记录在写入前脱敏。看起来像凭据的字段名，以及
可识别的凭据值，会替换为 `[REDACTED]`。会话检查点历史在落盘前同样脱敏，
但只提到凭据词的普通叙述会保留。客户端事件写入仍拒绝属性中带凭据字段名
的条目，该规则不变。护栏审计读取会重新加载已落盘日志，进程重启后仍能看到
先前的工具调用记录。特权动作记录写入 `privileged_audit.jsonl` 并同样封印；重启后先重新加载该链，再追加下一条。

## 出站访问

由调用方影响的 HTTP（`web_fetch`、`web_search`、`knowledge_import_url`、
运行时 MCP HTTP、出站 A2A）走同一套策略：

- `AGENTOS_EGRESS_ALLOWED_ORIGINS` 是逗号分隔的精确 origin 列表。
- 当 `AGENTOS_AUTH_STRICT=true` 或 `AGENTOS_ENV=production` 时，该列表必填。
  未设置或含非法项时拒绝全部目标。
- 未设置该列表时，本地开发可以访问公网地址。私网、回环和链路本地地址会被
  拒绝，包括字面量地址和主机名解析结果。访问本地夹具时需要把该 origin
  列入名单。即使 origin 已列入名单，云元数据等永不许可的地址仍然拦截。
- 主机只解析一次，客户端固定到这些答案。禁用代理。不跟随重定向。

目录 MCP 出站调用在所有模式下都使用 `MCP_OUTBOUND_ALLOWED_ORIGINS`。
未设置或空名单时进程仍可启动，并拒绝该目标。provider 探测路由继续使用
`PROVIDER_OUTBOUND_ALLOWED_ORIGINS`。

API、guard 或特权动作审计写入若无法持久化，请求失败，而不是在没有记录的情况下继续。

## HTTP 认证

除 `GET /health` 与 `GET /ready` 外，HTTP 路由默认都要求凭证。匿名调用方在进入处理器前
得到 `401`。已验证 JWT、有效 API key，或非严格模式下的 `X-Identity`
视为已认证。

`GET /metrics` 默认关闭。抓取方可发送与 `AGENTOS_METRICS_SCRAPE_TOKEN`
一致的 `X-Metrics-Token`，已认证调用方也可以读取。仅在必须匿名抓取时设置
`AGENTOS_METRICS_PUBLIC=true`。默认关闭。

未签名的 `X-Identity` 与匿名身份回退，仅在严格模式关闭且绑定回环地址时接受。
非回环绑定会拒绝它们，除非设置 `AGENTOS_ALLOW_DEV_IDENTITY=true`。HTTP
默认绑定 `127.0.0.1:8080`。对外发布的部署应设置
`AGENT_OS_API_HTTP_ADDR=0.0.0.0:8080` 或其他明确地址。

`AGENTOS_ALLOW_ANONYMOUS_READS=true` 会恢复
`/api/v1/skills`、`/api/v1/prompts`、`/api/v1/ontology/types` 与
`/api/v1/memory/unified-stats` 的匿名 `GET`。默认关闭。客户端改为发送
凭证后应保持关闭。

## 严格认证默认值

`AGENTOS_AUTH_STRICT` 在未设置时保持关闭，只有设为 `true` 才开启。评估过
把严格模式改为默认开启，但没有改默认值。严格模式会拒绝开发用
`X-Identity`。未设置 `MCP_OUTBOUND_ALLOWED_ORIGINS` 不会拒绝启动；
在设置该名单之前，Catalog MCP 出站调用会被拒绝。已经发送已验证 JWT 或有效 API key 的客户端，在当前默认值下继续可用。

生产部署应设置 `AGENTOS_AUTH_STRICT=true`，并同时设置
`MCP_OUTBOUND_ALLOWED_ORIGINS` 与 `AGENTOS_EGRESS_ALLOWED_ORIGINS`。仍需
先前非严格行为的本地开发可以显式设置 `AGENTOS_AUTH_STRICT=false`。

## 兼容性

既有查询 API 与 JSONL 字段集不变。第一次封印写入后会出现
`audit_chain.jsonl`、`guard_audit.jsonl`、`action_audit.jsonl` 与 `privileged_audit.jsonl`。原先会
跟随重定向的工具抓取现在停在重定向响应。生产与严格模式部署必须列出出站
origin。原先未列入名单就能访问字面量私网或回环地址的本地开发，需要把该
origin 加入 `AGENTOS_EGRESS_ALLOWED_ORIGINS`。原先不带凭证读取 `GET /metrics` 的抓取方，需要发送抓取令牌、使用
已验证凭证，或设置 `AGENTOS_METRICS_PUBLIC=true`。原先不带凭证读取技能
列表、Prompt 列表、本体类型或统一统计的客户端，需要发送已验证 JWT，或
临时设置 `AGENTOS_ALLOW_ANONYMOUS_READS=true`。
