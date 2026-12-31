# 39. 本体动作预览、审批与时间旅行

> *英文版见 [39-action-preview.md](39-action-preview.md)。*

智能体不能在未展示后果的情况下改写线上本体。本能力把带类型的动作放到隔离分支上执行，
先算出影响预览，再决定自动落地、等待人工审批，或拒绝变更。

它复用现有的动作类型、隔离声明、护栏和审计接口。这是数据分支叠加，不是进程或容器沙箱。

## 一次提案会发生什么

1. 调用方必须携带已验证的 `IsolationClaims`。缺少声明时以 HTTP 401 拒绝。租户、项目
   和图名称由服务端铸造。
2. 引擎把调用方的生产图复制到
   `graph://{tenant}/{project}/action-branch/{proposal_id}`。
3. 带类型的动作只在该分支上执行。生产图保持不变。
4. 引擎计算：
   - 对象、属性和链接差异
   - 沿本体链接到达的下游对象
   - 每个被改对象的权限检查
   - 提交条件结果
   - 针对变更集和分支结果的护栏结果
   - 动作类型声明的预估副作用
5. 预览以 `ResultHandle` 返回。ViewTree 只能使用展示白名单组件：`page`、`section`、
   `heading`、`text`、`badge`、`table`、`list`、`diff_row`、`key_value`、`warning`、
   `metric`。

## 策略

| 策略 | 行为 |
| --- | --- |
| `preview_only` | 保留分支和预览，不落地。高风险动作仍等待审批。 |
| `auto` | 动作不是高风险且全部检查通过时立即落地。 |
| `require_approval` | 一律等待人工决定。 |

`MarkRecall` 即使在 `auto` 或 `preview_only` 下也视为高风险。只要需要审批，提出该提案的
actor 就不能自行批准；在另一位持有 `DA` 角色的主体批准之前，`apply` 会拒绝落地。审批只记录
决定，落地是单独一步。

若两个提案改到同一批对象，先成功落地的一方生效。第二次落地返回 HTTP 409，且不写生产图。

## 落地、拒绝、回滚

落地把已保存的变更集一次性写入生产图，记录落地前后快照，追加日志，并通过现有动作审计
溯源路径写入审计记录。若生产写入之后的记账失败，引擎会写入反向变更集，避免留下只写了一半
的落地。落地、审批、回滚、驳回和撤回在审计记录无法写入时失败关闭。关闭审计失败时，提案和分支
保持不变。若审计已经写入，而随后的保存或丢弃分支失败，提案和分支会恢复原样。审计记录会保留，
因为溯源是追加写入。预览写入失败仍会记录并继续。

提出该提案的 actor 可以撤回自己的提案，包括已经 `Approved` 但尚未落地的提案。这次关闭记为
`withdrawn`。其他 actor 只有持有 `DA` 角色时才能驳回，包括已批准但尚未落地的提案。这次关闭
记为 `rejected`。关闭终态现在有 `rejected` 和 `withdrawn` 两种。只认识 `rejected` 的客户端
需要同时认识 `withdrawn`。`/reject` 继续作为这两种操作的路由。可选 JSON 正文可以带 `reason`
文本。reason 按原文保存，同一租户同一项目的调用方可以读取。如果 reason 看起来像密钥、token、
`Authorization` 头或密码，则以 HTTP 400 拒绝，并且不会保存。检查会拒绝 `token=...`、
`secret=...`、`client_secret`、`access_token` 这类赋值，以及 `sk-` 前缀和长 base64。
`token bucket resized`、`secret santa`、`secretary`、`tokenize` 这类普通说明可以通过。空正文对旧客户端仍然有效。同一作用域内的其他
调用方会收到 HTTP 403，提案保持不变。关闭会丢弃分支，生产图保持不变。若提案已经批准，
`decided_by` 仍是批准人。若在批准前关闭，`decided_by` 保持为空。关闭操作人另存在
`closed_by`。撤回或驳回之后再 apply 返回 HTTP 409。

提案锁只在单个进程内生效，不能协调从其他进程共享同一存储的写入方。

回滚仅在被改对象仍与落地后状态一致时写入反向变更集。否则以 HTTP 409 拒绝。回滚不改写
`decided_by`，原来的决定人保持不变，回滚人另存在 `reverted_by`。若反向写入之后的记账或审计
失败，引擎会恢复落地后的生产状态。提案和日志记录在一次图更新中替换，失败写入不会丢掉先前记录。

## 时间旅行

`GET /api/v1/ontology/action-proposals/:id/time-travel` 重建该提案落地后的本体快照。
之后的回滚不会改写该快照；时间旅行仍返回落地后的状态。

`POST /api/v1/ontology/action-proposals/:id/replay` 把落地前快照放到临时图上，重跑已保存
语句，并报告是否复现了当时记录的差异。

## HTTP API

所有路由都要求已验证的 JWT 隔离声明。

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| `POST` | `/api/v1/ontology/action-proposals` | 提出动作并计算预览 |
| `GET` | `/api/v1/ontology/action-proposals` | 列出调用方作用域内的提案 |
| `GET` | `/api/v1/ontology/action-proposals/:id` | 读取一条提案及其 ResultHandle |
| `POST` | `/api/v1/ontology/action-proposals/:id/approve` | 审批；要求 `DA` 角色且审批人与提出者不同 |
| `POST` | `/api/v1/ontology/action-proposals/:id/reject` | 提出者撤回记为 `withdrawn`；另一位 `DA` 驳回记为 `rejected` |
| `POST` | `/api/v1/ontology/action-proposals/:id/apply` | 落地一条已预览或已批准提案 |
| `POST` | `/api/v1/ontology/action-proposals/:id/revert` | 回滚一条已落地提案 |
| `POST` | `/api/v1/ontology/action-proposals/:id/replay` | 重放一条过去的提案 |
| `GET` | `/api/v1/ontology/action-proposals/:id/time-travel` | 重建该次落地后的状态 |

其他租户或项目的提案 id 与缺失 id 无法区分：两者都返回 404。

## 演示

新同事可以用一条命令跑完整条路径：

```bash
./scripts/demo_action_preview.sh
```

演示使用内存图，以及 `example-packs/action-preview-ev-repair/scenario.json` 中的虚构对象。
它不会连接线上服务。打印出来的走读顺序是：

1. **提案 → 分支。** 智能体提出 `GenerateRepairOrder`。引擎把生产图复制到
   `graph://demo-tenant/repair/action-branch/{id}`。预览前后的生产三元组数量相同。
2. **影响预览。** 演示打印新增/删除三元组、新建对象、属性和链接差异、经 `hasBattery`
   到达的下游对象、每条权限检查、每条提交条件结果、预估副作用，以及 ViewTree 根节点。
3. **审批。** `MarkRecall` 即使在 `auto` 下也停在 `PendingApproval`。提出该提案的
   actor 不能自行批准或落地。另一位持有 `DA` 角色的审核人可以批准，随后的落地才会写入生产图。
4. **带审计编号的原子落地。** 落地维修工单提案会写入生产图、日志序号和溯源活动 IRI。
5. **冲突。** 两个 `UpdateBatterySoh` 提案都改 `BAT-001`。演示同时落地这两条提案。一条落地成功，另一条被拒绝。
6. **回滚。** 回滚获胜的 SOH 提案会恢复电池的先前值。
7. **时间旅行重放。** 演示重建落地后快照并重放已保存语句。若未能复现当时记录的差异，运行失败。

## 边界

- 自定义动作类型在通用执行器落地前仍不可执行。
- 护栏仍是现有的 SPARQL ASK/COUNT 检查，不是完整 SHACL。
- 重放用已保存语句对照落地前快照，不会重新铸造生成标识。
- 原有的 `POST /api/v1/ontology/actions/:id/invoke` 仍然可用，行为不变。
- 权限检查确认已验证声明、本体词汇和已知对象类型，还不是完整的逐对象访问控制列表。
- 提案锁只在进程内生效，不覆盖多进程共享存储。
- 关闭终态有 `rejected` 和 `withdrawn` 两种。只认识 `rejected` 的客户端需要同时认识
  `withdrawn`。
- 拒绝和撤回在审计记录无法写入时失败关闭。
