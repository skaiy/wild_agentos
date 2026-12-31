# 34. 本体模型

> *English version: [34-ontology-model.md](34-ontology-model.md).*

本文对照 Foundry 风格的本体模型，说明 Wild AgentOS（WAO）当前能力，以及本里程碑
补上的部分。相关文档见
[知识图谱](07-knowledge-graph.zh.md)、
[本体动作数据沙箱](15-ontology-action-sandbox.zh.md)、
[本体知识工程流水线](21-ontology-knowledge-engineering-pipeline.zh.md)、
[本体问责](27-ontology-accountability.zh.md)。

公开类型位于 `src/knowledge_graph/ontology_layer.rs` 与
`src/knowledge_graph/ontology_schema.rs`。本体分支与提案不在本文范围内。

## 差距矩阵

| 概念 | Foundry 风格期望 | 本次改动前的 WAO | 本里程碑 |
|---|---|---|---|
| 对象类型 | 真实实体的 schema，含主键、标题、属性 | `ObjectType` 含属性、主键、标题 | 形状不变；新增可选 `implements` 与 `shared_properties` |
| 链接类型 | 带方向与基数的链接，含多对多 | `LinkType` 支持四种基数 | 不变；schema 校验拒绝未知端点 |
| 属性 | 具名类型字段、必填、枚举 | `PropertySpec` 含基础类型与枚举 | 可选 `value_type`、`shared_property`、`struct_type` |
| 共享属性 | 一份属性定义供多个对象类型复用 | 未建模 | 本体上的 `SharedProperty`，对象类型按 id 引用 |
| 值类型 | 带约束、可复用的基础类型包装 | 仅有枚举，无最小/最大/模式 | `ValueType` 支持范围、长度、正则、允许值 |
| 结构体 | 一个属性承载多个类型化字段 | 未建模 | `StructType`；禁止嵌套结构体 |
| 接口 | 多态契约，对象类型实现接口 | 未建模 | `InterfaceType` 支持 `extends` 与链接约束；实现方必须匹配属性与链接 |
| 动作类型 | 参数、规则、提交条件、副作用 | 参数、自由文本前置条件、副作用、护栏 | 结构化 `submission_criteria`，调用前校验，含当前用户与对象属性条件；`applies_to` 可以指向接口 |
| 函数 | 可执行的本体逻辑 | 带表达式字符串的声明式 `FunctionDef` | 不变；本里程碑仍不执行表达式 |
| 本体权限 | 资源与实例权限 | 运行时图使用隔离 claims；类型 CRUD 需要 JWT claims | 对象类型与动作类型可选 `permissions.view_roles` / `edit_roles`；空列表保持仅 claims 契约。`GET /api/v1/ontology/types` 需要已验证身份，并按 `view_roles` 过滤 |
| 包 / schema 加载 | 非法本体以字段级错误失败 | 示例包只检查锚点与 SHACL | 包加载时可选解析并校验 `ontology/schema.json`；解析失败给出文件路径与 JSON 行列 |
| 分支 / 提案 | 本体分支与提案评审 | 本线不做 | 留给分支/提案工作 |

## 已实现内容

### 类型化 schema 校验

`validate_ontology` 检查重复 id、未知的值类型 / 结构体 / 接口 / 共享属性引用、
接口实现、动作与函数的 `applies_to`，以及提交条件形状。失败时返回路径、稳定
代码，以及指出应修改字段的说明。

省略新集合的旧 JSON 仍可反序列化，缺省为空列表。

### 值类型与实例检查

值类型包装 `string`、`text`、`integer`、`number`、`boolean`、`date_time` 或
`enum`，并可附加：

- 数值 `min` / `max`
- 字符串 `min_length` / `max_length`
- 正则 `pattern`
- `allowed_values`

`validate_object_instance` 检查必填属性、基础类型、枚举、值类型与结构体字段。

### 共享属性、结构体、接口

- 共享属性只保存一份元数据，对象类型列出共享属性 id。
- 结构体组合字段；结构体字段本身不能再是结构体。
- 接口声明属性与可选链接约束。对象类型列出 `implements`。实现方必须提供同基础
  类型的接口属性，接口上的必填属性在对象类型上也必须必填，并且必须存在相同
  id、目标与基数的链接。

### 动作提交条件

动作类型可声明 `submission_criteria`：

- `param` 比较：`eq`、`ne`、`lt`、`lte`、`gt`、`gte`、`matches`、`in`、
  `is_empty`、`is_not_empty`
- `current_user`：检查已验证的 `actor_id`、`tenant_id`、`project_id` 或 `role`
- `object_property`：检查目标实例属性；invoke 从 claims 图加载这些属性，缺失则失败
- `all`、`any`、`not` 组合
- 失败时返回的 `failure_message`

`POST /api/v1/ontology/actions/:id/invoke` 在可执行动作检查、dry-run SPARQL
或 staging 写入 **之前** 评估这些条件以及参数值类型。种子动作 `UpdateBatterySoh`
要求 `soh` 位于 0 到 100。未通过这些检查的提交返回 HTTP 400，即使该动作目前
还不能执行。预览流程可使用同一 `SubmissionContext` 调用
`validate_action_submission_with_context`。

动作可以把 `applies_to` 设为接口。此时 invoke 需要 `object_type` 指出一个实现方。
`resolve_action_object_type` 是共享检查：该类型必须实现该接口，包括通过
`extends` 间接实现。即使省略 `target`，也会做这项实现方检查。若同时提供
`target`，`object_type` 必须与已存实例类型一致，否则 invoke 返回 HTTP 400。
通过这些检查的自定义接口动作仍返回 HTTP 422，并且不会写入。接口动作上的对象
属性条件必须引用该接口声明的属性。目标实例读不到时，这些条件整体失败关闭，
即使嵌在 `not` 下也不会被当成满足。

### 本体权限

对象类型与动作类型可声明 `permissions.view_roles` 与 `permissions.edit_roles`。
空列表保持原先仅 claims 的契约。设置了 `edit_roles` 时，类型 upsert、类型删除、
覆盖已有对象类型的草稿提升，以及动作 invoke 需要其中之一或 `PLATFORM_ADMIN`。
这些检查若读定义失败则返回 HTTP 500。草稿提升在草稿省略 `permissions` 时保留
已有权限。设置了 `view_roles` 时，`GET /api/v1/ontology/types` 会省略该对象类型
或动作类型，除非调用方持有其中之一或 `PLATFORM_ADMIN`。空的 `view_roles` 仍对
任何已验证身份可见。被隐藏的对象类型 id 也不会出现在链接的 `source`/`target`、
函数的 `applies_to`、接口链接的 `target`，以及仍可见动作的 `applies_to` 或
side-effect `target_object_type`。会点名隐藏对象类型的链接、函数或动作会被省略。

`GET /api/v1/ontology/types` 默认要求已验证身份。未认证请求返回 HTTP 401，不会
拿到角色名或条件比较值。响应是全局类型目录，不含租户实例数据。该路由没有匿名
只读兼容开关。

本体类型定义存放在全局固定的 domain 键（`ONT_DOMAIN`）下。该目录在租户之间
共享，不按租户分开。运行时实例数据仍在租户 claims 图上。

自由文本 `preconditions` 仍是说明文字。对象是否存在仍由现有动作处理器检查。

### 包加载

EV 维修示例包新增 `ontology/schema.json` 与 `package.ontology_schema`。包门控：

1. 校验种子 `ev-repair` 本体。
2. 若存在 `package.ontology_schema`，将其解析为 `OntologyDefinition`，失败时
   返回文件路径、应修改的字段，以及如何修复的说明。JSON 解析失败包含行号与列号。
3. 保留原有锚点、SHACL、Skill 与 golden 夹具检查。

省略 `ontology_schema` 的包仍可加载。示例包带上该文件，以便 CI 看到新模型。

## 兼容性

- 现有对象、链接、动作、函数 JSON 仍然有效。
- 省略 `ontology_schema` 的 knowledge-pack v1 清单仍然有效。
- `GET /api/v1/ontology/types` 新增 `value_types`、`shared_properties`、
  `interfaces`、`structs`。忽略未知字段的旧客户端仍可工作。
- 缺少新 domain 谓词的已存 meta 快照按空列表加载。
- **迁移：** `GET /api/v1/ontology/types` 原先无需凭据即可返回全部类型，包括
  角色名和条件比较值。调用方现在必须携带已验证身份。`view_roles` 不包含调用方
  的类型会从目录中省略。没有环境开关可以恢复该路由的匿名读取。

## 剩余差距

- 函数仍是声明，没有隔离的函数运行时。
- 本体权限是类型级角色列表，还不是 Foundry 风格的项目角色、标记或实例 ACL。
  运行时数据访问继续使用已验证的隔离 claims。
- 以接口为目标的动作每次 invoke 解析一个具体实现方，尚不会对全部实现方扇出。
- 当前用户组按已验证身份上的角色建模，没有独立的用户组目录。
- 本体分支与提案不在本文实现范围内。
- 图实例写入尚未在每次 SPARQL 更新时按值类型复检；当前强制点是动作提交与显式
  实例校验。
- 动作预览与回放留给预览线；本模块只提供可复用的校验类型。
