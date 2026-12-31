> *本文是 [17-isolation-contract.md](17-isolation-contract.md) 的中文翻译。*

---

# 17. 隔离契约

`src/isolation/` 是作用域身份和存储名称的内核契约。它不是身份提供商（IdP）、OIDC
或 Keycloak 集成、17 状态 IAM 工作流，也不是存储迁移。本文件说明 2026-09-14（v0.7.0）的
`main`：区分当前已接线的存储路径和仍在使用的历史路径；已 mint 名称不证明已有数据
已经迁移。

## 可信 claims 边界

唯一可信构造路径是：

```rust
IsolationClaims::from_verified(tenant_id, project_id, actor_id)
```

调用者在认证边界验证这些值；隔离模块不读取 HTTP 请求、不解析 JSON body、不检查
headers，也不校验 credentials。`X-Identity` 仅为开发模拟，不创建
`IsolationClaims`，不是生产租户身份来源。`AGENTOS_ENV=production` 强制要求
OIDC/JWKS 模式（`AGENTOS_AUTH_MODE=oidc`）；选择 HS256 时服务会拒绝启动。
OIDC 模式必须配置 `AGENTOS_OIDC_JWKS_URL`、
`AGENTOS_OIDC_ISSUER` 和 `AGENTOS_OIDC_AUDIENCE`；issuer 与 audience 是必填，
且只接受非对称 OIDC 算法。JWKS 从配置 endpoint 获取，短时缓存，遇到未知 key ID
会刷新一次。默认 `hs256` 模式用 `AGENTOS_JWT_SECRET` 验证，保留给本地开发。
HS256 启动时必须显式配置非默认值、且至少 32 字节的安全随机 secret。启动时会拒绝
不完整的 OIDC 配置；OIDC/JWKS 配置错误、缺少 key、签名无效、
issuer/audience 不匹配都会 fail closed。JWKS URL 必须是有效的 HTTPS URL；
仅本地开发与测试 fixture 可以使用 loopback HTTP，生产环境绝不允许。

无 claims 的请求不能使用 claims-scoped graph/blob 路径。`JwtClaims.project_id` 是
带 serde default 的 `Option<String>`；缺失或为空时 mint `default` project。非空值
传入 `IsolationClaims::from_verified`；`.`、`..`、路径分隔符（如 `a/b`）等不安全
值会 fail closed，`verify_jwt` 不产生 identity。

gRPC 使用同一套校验。每个方法都要求 metadata `authorization: Bearer <jwt>`；
不接受 `X-Identity`。拦截器与每个方法都会拒绝缺失或无效的 token。方法在读取
任务、订阅其事件或开始执行之前，任务上持久化的租户和项目必须与已验证 claims
一致。空 id、不存在的任务，以及作用域之外的任务，都返回 gRPC `NOT_FOUND`，
消息为 `not found`。该状态不包含 `request_id`。审批结果仅在事件的任务与正在
等待的任务一致时生效。

Bearer 在 RPC 被接受时校验，包括打开流的那一刻。流存续期间不会再次校验。
`ExecuteTaskStream` 或 `ChatStream` 已经打开后，令牌过期不会关闭该流。

`api.grpc_addr` 默认为 `127.0.0.1:50051`。`AGENT_OS_API_GRPC_ADDR` 可覆盖它。
监听其他网卡必须显式配置；随仓库提供的 `config.yaml` 使用 loopback 默认值。
无法解析为套接字地址的值会导致进程启动失败。

## 平台级配置不属于任何租户

`PUT /api/v1/config`（gateway、embedding、models、admin policies）和
`POST /api/v1/embedding/activate` 修改进程共享状态，仅允许 `PLATFORM_ADMIN`
写入，租户 `DA` 不可写。Bearer JWT 必须经配置的认证模式验证，明确携带非空
`tenant_id` 和 `project_id`，且 roles 包含大小写完全匹配的 `PLATFORM_ADMIN`。
`tenant_id` 必须与部署配置 `AGENTOS_PLATFORM_ADMIN_TENANT` 完全相同；该配置
未设置、为空白或为历史回退租户 `default` 时，任何人都不能取得此权限。
无需同时具备 `DA`。即使在非严格开发模式中仍强制此门禁：没有经验证的 JWT
返回 `401`；其余拒绝均返回 `403`，响应
仅为 `{"error":"platform_admin_required","message":"platform administrator required for <resource>"}`。
`GET /api/v1/config` 要求控制面 DA 或平台租户的 `PLATFORM_ADMIN`（#295）。

### 本地 HS256 实证检查

对已使用显式、非默认且至少 32 字节 `AGENTOS_JWT_SECRET` 配置为 HS256 的**运行中**
本地 kernel，执行：

```bash
AGENTOS_JWT_SECRET="$AGENTOS_JWT_SECRET" scripts/claims-smoke.sh
```

该脚本不会启动或部署服务器。它在进程内签发两个短时效本地 HS256 JWT，检查匿名请求
被拒绝，以及 user agent 与 task detail/list endpoint 的 tenant/project 隔离；不会打印
或存储 secret。这仅是本地开发的实证检查；生产环境仍使用上文所述 OIDC/JWKS 配置。

## 诚实范围：夹具与生产

夹具检查、本地实证检查和可选演示开关，对于它们实际覆盖的行为是有价值的证据，但不是
生产切换的证据。具体而言：

- 对夹具命名图的成功检查，不证明已部署服务及其生产数据上的实时 SPARQL 行为。
- 本地签发的 HS256 token 或测试夹具，不是实时 OIDC provider 或身份提供商集成。
- Mint 作用域名称，不证明数据已复制或迁移到这些名称。
- 将 API 描述为 production-grade，不代表每个历史 HTTP path 都已要求 verified claims；
  当前已强制 claims 的路径见[当前接线](#当前接线)。

## 业务 BFF 的 workload OIDC 契约 / Workload OIDC contract

业务 BFF 向 AgentOS 发起请求时，必须转发短时效的
workload OIDC access token：`Authorization: Bearer <token>`。BFF **不得**签发新的
AgentOS token。按以下方式配置 AgentOS HTTP 服务：

```bash
AGENTOS_ENV=production
AGENTOS_AUTH_MODE=oidc
AGENTOS_OIDC_JWKS_URL=https://issuer.example.com/.well-known/jwks.json
AGENTOS_OIDC_ISSUER=https://issuer.example.com/
AGENTOS_OIDC_AUDIENCE=wild-agentos
```

issuer 必须在该 JWKS URL 发布非对称签名公钥；token 的 `iss` 与 `aud` 必须和配置
精确匹配。只有验过签名、`exp`、`iss` 与 `aud` 后，AgentOS 才会 mint 隔离作用域。
业务 BFF 可直接采用以下检查表：

1. 从 BFF 现有 OIDC provider 获取短时效 workload token。
2. 将 token audience 设为 `AGENTOS_OIDC_AUDIENCE`。
3. 填入下列必需的 tenant 和 project claim。
4. 向包括 Agent chat 在内的 AgentOS HTTP API 原样转发 Bearer token；不得以请求
   body 中的 tenant/project 值替代认证授权。

最小 token claims：

```json
{
  "sub": "workload:example-bff",
  "tenant_id": "acme",
  "project_id": "capture-prod",
  "exp": 1798761600
}
```

验签成功后，`sub` 映射为 `IsolationClaims.actor_id`，`tenant_id` 映射为
`IsolationClaims.tenant_id`，`project_id` 映射为
`IsolationClaims.project_id`。因此会 mint
`graph://acme/capture-prod`、`vector://acme/capture-prod`、`acme/capture-prod/` object prefix
以及 `/data/l0/acme` L0 path。`tenant_id` 必填；缺失、空值、非法、过期、issuer
不匹配或 audience 不匹配的 token 都不会产生 `IsolationClaims`，并会被拒绝。
本 BFF 契约要求提供 `project_id`；旧版 AgentOS token 若缺失该字段，仍按已记录的兼容
行为使用 `default` project。

**生产禁令：** BFF 绝不能持有 `AGENTOS_JWT_SECRET`，也不能自行签发 HS256 token。
`AGENTOS_JWT_SECRET` 仅用于 AgentOS 本地开发；生产环境下 AgentOS 会拒绝以 HS256
模式启动。

## 命名契约，不是迁移

| Mint | 契约 |
| --- | --- |
| graph IRI | `graph://{tenant}/{project}` |
| object prefix | `{tenant}/{project}/` |
| vector namespace | `vector://{tenant}/{project}` |
| L0 path | `/data/l0/{tenant}` |

Minting 校验 tenant/project 为安全标识符段，拒绝空值、`.` / `..`、路径分隔符和其他
不安全字符；它不创建目录或访问后端。以下历史键空间仍在使用且未重映射、未改写：
`graph:world`、`tenant:<id>`、`./data/l0_store/l0.redb`、以及
`tenant:default/kb/...`。新隔离工作不得更改、删除或假定拥有这些路径；每项迁移须
单独定义范围。

## 诊断工具

`scripts/isolation-diagnose` 是只读本地文件系统诊断，不需要 JWT、HTTP endpoint 或
secret，也不会打开、创建、写入、合并、删除或迁移 graph、vector store、blob store
或 L0 database。

```bash
scripts/isolation-diagnose --data-root data
scripts/isolation-diagnose --data-root data --json
```

默认输出为隔离矩阵 Markdown（`路径 | 身份 | 期望 | 实测`），按 tenant/project 报告
`graph://{tenant}/{project}`、`vector://{tenant}/{project}` durable marker、
`blobs/{tenant}/{project}/` 下对象数、tenant L0 目录和历史键指标。JSON schema version 为 `1`；
`*_artifact_count` 只统计含 durable namespace marker 的常规存储文件，而非后端对象数。
超过 32 MiB 的文件不扫描 marker，并列入 `scan_warnings`。这是未来迁移的 inventory，
不是迁移工具；正的 mint 结果不证明迁移或完整多租户隔离。

公共 API-key chat 的无 tenant-RAG 不变量由
`public_api_key_chat_context_performs_no_tenant_rag` 覆盖：它没有 claims，绝不检索
tenant graph 或 vectors。

## 历史键迁移工具

`scripts/isolation-migrate` 是显式**离线**迁移工具，不是 HTTP endpoint，任何请求
hot path 都不能调用。仅含 `named_graphs` 的 schema version `1` plan 仍受支持；新的
schema version `2` 可迁移 named graph、已 checkpoint 的本地 Hyperspace vector、
共享本地 L0 database 与本地文件系统 blob：

```json
{
  "schema_version": 2,
  "named_graphs": [{
    "source_graph": "graph:world",
    "target": { "tenant": "acme", "project": "research" }
  }],
  "vectors": [{"source_tag": "tenant:acme", "target": {"tenant": "acme", "project": "research"}}],
  "l0": [{"source_path": "l0_store/l0.redb", "target": {"tenant": "acme", "project": "research"}}],
  "blobs": [{"source_prefix": "tenant:default/kb", "target": {"tenant": "acme", "project": "research"}}]
}
```

先运行默认只读 plan：

```bash
scripts/isolation-migrate --data-root data --plan migration.json
```

审阅 source/target quad count 后，执行固定顺序 `plan → copy → verify`：

```bash
scripts/isolation-migrate --data-root data --plan migration.json --execute
```

工具在复制前拒绝不安全 target、重复 target、非空 target 和无效 plan。Vector 要求已有
checkpoint 的 `vector_store/index.snapshot`，把匹配的 `tenant:<id>` vector 复制到
`vector://{tenant}/{project}` 并按 count 验证。L0 把声明的
`l0_store/l0.redb` 复制到 `l0/{tenant}/l0.redb`；本地 blob 把声明的
`blobs/tenant:<id>/kb` 树复制到 `blobs/{tenant}/kb`，均按文件数验证。此工具不迁移
远程对象存储后端。Graph 继续通过 Oxigraph SPARQL 复制并验证 quad count。成功 real
run 写入本地 `<data-root>/isolation-migrate-audit-<timestamp>.json`，仅记录
plan/verify 结果，不含 secret；source graph 默认保留。

删除已验证 source 是单独的破坏性操作，必须先备份和独立生产查询检查，并同时提供：

```bash
scripts/isolation-migrate --data-root data --plan migration.json --execute \
  --delete-source --confirm-delete-source
```

普通 copy 的 rollback 是停止使用新 target，并以人工审阅的 Oxigraph maintenance
action 清空它；原 source 仍可用。删除无法自动撤销，因而需要双重确认。刻意没有
来自 `graph:world` 的 `UNION`、fallback 或 read-through；vector、L0、blob 也无
同等行为。在每个历史 backend 被显式迁移和验证前，生产查询不得宣称隔离完成。

## 当前接线

### Runtime read list

`GET /api/v1/tasks` 要求已验证的 tenant/project `IsolationClaims`，且只列出调用方
持久化作用域内的任务。`GET /api/v1/guard/audit` 和
`GET /api/v1/guard/stats` 同样要求已验证 claims；audit entry 和 statistics 均受作用域
限制，敏感值会脱敏。黑板的 `GET /api/v1/blackboard/tasks` 和
`GET /api/v1/blackboard/nodes?task_iri=…` 要求已验证 claims，并排除没有匹配持久化
作用域的任务。

任务详情路径（`GET /tasks/:iri`、status、details 和 trends）共享同一 verified-claims
边界：单任务读取要求调用方的持久化作用域，且不会返回范围外任务数据；trends 仅聚合该作用域
任务的 checkpoint。没有完整持久化作用域的记录仍会被排除。

### Spend gate

tenant tool-call spend gate 仅在 `AGENTOS_TENANT_TOOL_CALL_CAP` 为有效 cap 时启用。
未设置时调用者不需要 `IsolationClaims`；设置后每个 metered tool call 都需要 verified
claims，超过 per-tenant cap 会被拒绝。这是 process-local counter，不是 billing ledger。

### Graph 与运行时工具

新生产 graph write 通过 `IsolationClaims::from_verified` 和 `graph_iri()` 定位
`graph://{tenant}/{project}`。兼容 write/query/entity-search/neighbour/delete API 没有
verified claims 时拒绝调用，不会静默读写 `graph:world`。HTTP knowledge-base graph
import、stats、catalog CRUD 都要求 JWT-verified claims，客户端 graph/namespace 字段
不是 write target；无 claims 返回 `401`。图查询仍是 Oxigraph 上的 SPARQL 1.1。

SA execution 将 boundary-verified `IsolationClaims` 传给 graph/vector builtins。其
`graph`、`named_graph`、`namespace` 参数永不选择 storage target；无 claims 时返回
显式错误。runtime tools 没有 read-only public ontology exception，也不迁移或读穿
历史 `graph:world`。

### Blob、Vector、Chat RAG 与 L0

`BlobStore::put`、`get`、`delete`、`exists` 接受 `IsolationClaims` 和 relative key；
backend 用 `object_key_prefix()` mint `{tenant}/{project}/`，新对象形如
`{tenant}/{project}/kb/<kbid>/<sha256>`。HTTP upload、raw-document retrieval、rebuild 先要求
JWT-verified claims。`tenant:default/kb/...` 仍为历史对象，没有 read-through 或迁移。

claims-scoped vector upsert/search/delete 使用 `vector_namespace()`
(`vector://{tenant}/{project}`)，并作用于 stored IRI 和 JSON-LD named-graph metadata。
HTTP vector ingest/search/upload/reindex 要求 verified claims；无 claims 返回 `401`；
unscoped API fail closed。历史 `tenant:<id>` rows 未迁移，也不会由 claims-scoped
search 返回。

内部 Agent chat RAG 需要 JWT-verified `IsolationClaims`。图/向量检索目标由 claims
mint；客户端 `named_graph`、`vector_namespace` 和 agent knowledge-pack target
configuration 被忽略。请求的 Agent 必须具有相同 tenant/project；缺失或不匹配的
legacy unscoped Agent 不再隐式共享。新 user Agent 创建时写入 verified scope；检索错误
直接返回。Public API-key chat 没有 tenant/project claims，完全不做 tenant RAG。

`L0Store::open_for_claims` 只在给定 L0 root 下创建和写入 `l0_path()` mint 的 tenant
目录（`/data/l0/{tenant}`）。生产 HTTP task execution 有 JWT-verified claims 时从进程级
`TenantL0Registry` 取得该 tenant directory 的句柄，PDCA persistence 使用该 tenant
directory。redb 对 `l0.redb` 加独占锁，因此同一 tenant 的所有并发 run（不论属于哪个
project）共用同一个已打开句柄，而不是各自再打开文件；没有 run 再使用时由 registry 关闭
句柄。该锁是进程级的：两个 Core 进程不得共用同一个 L0 root。无 claims 时保留由
`L0Store::new` read-only 打开的 startup L0 store；写历史共享数据库会 fail closed。
`./data/l0_store/l0.redb` 尚未迁移。

全新安装时 `memory.l0.path` 下没有历史 `l0.redb`。此时启动使用一个空的、内存中的
read-only legacy 视图，不在该路径创建任何文件；无 claims 的写入仍 fail closed，tenant
写入仍只经 `open_for_claims`。已存在但无法打开的 `l0.redb`（零字节或损坏）会让启动失败，
错误信息给出文件路径和处理办法；该文件不会被覆盖。

任务完成时，其 L2 脏节点刷入该 run 自己的 claims-verified tenant L0 句柄，不会刷入只读的
startup store。只刷完成任务自身子树的节点；其他 run（可能属于其他 tenant）的脏节点留在
L2。没有可写 tenant 句柄的 run 仍 fail closed，而不是静默丢弃写入。权限错误只说明动作和资源
`l0`，不包含文件系统路径，也不包含 tenant id。会话归档、经验归档、emphasis 和审批记录使用
同一个 tenant 句柄。没有已验证 claims 的写入返回该权限错误；runner 记录日志，并发出
`L0_WRITE_REJECTED`，载荷只有种类和次数，不含路径或错误原文。该次数是进程级的：进程内
每一次被拒绝的 L0 写入都累加到同一个计数器。

L0 隔离粒度是 tenant。同一 tenant 的各个 project 共用一个目录和一个已打开句柄。tenant id
含有 ASCII 大写字母时，在生成该目录时被拒绝，因此仅大小写不同的两个 id 不会落到同一目录。
拒绝使用同一条通用权限错误。`open_for_claims` 是 crate 私有的。生产打开都经过
`TenantL0Registry`。

registry 的 map 锁只负责插入或查找 slot。创建目录和打开数据库发生在释放该锁之后，并且只有
该路径在等待，因此一个 tenant 的打开或修复不会阻塞另一个 tenant。每个数据库缓存为 64 MiB。
registry 最多保留 32 个已打开的 tenant 句柄（先关闭空闲句柄；再打开则失败，错误是句柄上限，
不含路径）。run 持有一个 lease：run 返回、panic 或提前返回时都会释放空闲句柄。

节点第一次写入时 `dirty=false`。flush 只写脏节点，因此该节点不会被持久化。随后
`release_subtree` 会把它从 L2 清掉，包括这个干净节点。之后的更新把 `dirty` 设为 `true`，
下一次对该节点的 flush 才会持久化这次更新。write-through 一致性只把刚刚写入的那个节点刷入
调用方给出的 tenant 句柄，不会把进程里所有脏节点一起刷出去。

run 结束时只刷写并释放该任务自己的子树。共享黑板不会按 IRI 前缀清扫。生产环境的任务 IRI
是 `iri://task_<uuid>`，因此删除所有不以 `iri://task/` 开头的 IRI 会清掉其他正在运行的 run
的脏节点。session 和 memory 节点留在 L2，除非它们登记在结束的那个任务上。它们不会写入这个
tenant 的 L0。如果某个 run 需要清理游离节点，它只删除自己登记过的 IRI。失败、超时或取消的
run 仍会把自己的脏任务子树刷入自己的 tenant L0，然后释放该子树；即使 flush 失败也会释放，
以免 L2 留下这棵子树。共享的 startup store 保持只读。

Coding 制品的上传、列出与下载同样要求 JWT-verified claims。制品字节使用 mint 的
`{tenant}/artifacts/` blob 前缀；用于重放的元数据写入 mint 的 claims graph。每个
patch、运行轨迹或复现脚本以 task IRI 关联 checkpoint 执行。参见
[Claims 作用域 Coding 制品](20-coding-artifacts.zh.md)。

## 图接口

Wild AgentOS 图查询仍是 Oxigraph 上的 **SPARQL 1.1**。本契约不引入 Cypher、不替换
Oxigraph，也不改变图查询接口。
