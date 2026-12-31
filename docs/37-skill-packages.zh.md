# 37. Skill 软件包

> *English version: [37-skill-packages.md](37-skill-packages.md).*

Skill 按软件包管理。内核加载包含 `skill.yaml`、入口文件和 golden 夹具的目录。
新软件包还要声明 SemVer 版本、能力、权限、精确依赖钉扎、输入/输出 Schema，
以及内容哈希锁文件。相同输入会得到可解释的解析记录。

## 软件包布局

```
my-skill/
  skill.yaml
  SKILL.md
  tests/golden-input.json
  tests/golden-output.json
  skill.lock.json      # v2 必填
  skill.sig.json       # 可选 Ed25519 签名
```

`package.schema` 可以是 `agentos.dev/skill-package/v1` 或
`agentos.dev/skill-package/v2`。

### v1 兼容

现有 v1 软件包仍可加载。缺少 SemVer、能力、权限、Schema 或锁文件时给出警告，
不会静默升级为 v2。

### v2 契约

v2 清单必须包含：

- `metadata.version`，精确 SemVer `MAJOR.MINOR.PATCH`
- `spec.capabilities` 与 `spec.permissions`（没有则写 `["none"]`）
- `spec.dependencies`，元素为 `{iri, version}` 精确钉扎；拒绝版本范围
- `spec.input_schema` 与 `spec.output_schema`
- `package.golden_input_sha256` 与 `package.golden_output_sha256`
- 与目录内容一致的 `skill.lock.json`

清单中的路径必须位于软件包目录内。拒绝 `..` 和绝对路径。

## 锁文件

`skill pack <dir>` 写入 `skill.lock.json`：

- 除锁文件和签名文件外的每个软件包文件
- 每个文件的 SHA-256
- 对排序后文件列表计算的 `content_sha256`

若文件被新增、删除或改写，`skill verify <dir>` 失败。

## 信任模型

内核在 `src/tools/default_skill_trust.rs` 中提交一把 Ed25519 **公钥**。八个内置技能
带有可用该公钥核验的签名。对应私钥在本地生成、用于签名后丢弃，不会提交到仓库。

发布自有技能时，另行生成密钥对：

```bash
cargo run --locked --bin skill -- trust-init
```

该命令写入 `data/skill-trust/publisher.key`（权限 600，已被 gitignore）和
`publisher.pub`。把公钥交给 `AGENTOS_SKILL_TRUSTED_KEYS` 或
`AGENTOS_SKILL_TRUSTED_KEYS_FILE`。若要在准入时签名，将
`AGENTOS_SKILL_SIGNING_KEY_FILE` 指向私钥路径。不要提交私钥。

信任锚分两类。内置 `iri://skills/*` 技能只用仓库中提交的内核公钥核验。
部署进程通过 `AGENTOS_SKILL_TRUSTED_KEYS` 或
`AGENTOS_SKILL_TRUSTED_KEYS_FILE` 追加的密钥只核验租户或软件包技能，
不能核验或签署内置技能。`AGENTOS_SKILL_SIGNING_KEY_FILE` 的准入签名
同样跳过内置技能。

`GET /api/v1/skills` 返回 `signature_status`、`publication_status`、`published`
和 `runtime_access`。只有核验通过的签名才是 `published` 且
`runtime_access: allowed`。未签名、无信任锚或签名无效的技能保持 `restricted`，
不能执行。工具执行器会拒绝签名未核验的技能。按名称调用且多个已注册技能
同名时，每一个都必须核验通过。`POST /mcp` 的 `tools/call` 会拒绝暴露记录
所指技能 IRI 上未核验的签名，不检查其他同名技能。没有接 registry 的独立
executor 会拒绝所有技能调用，包括不是默认技能、也不使用 `iri://` 或
`skill://` 前缀的自定义技能名称。无论该技能是通过 `register` 还是
`register_skill_handler` 登记，都会被拒绝。不是技能的普通内置工具仍可执行。缺少信任锚
不会跳过签名字节核验，也不会让技能变为可执行。若 invocation 记录了已解析
的技能钉扎，执行器会拒绝不同的修订或内容哈希。没有记录钉扎时，按当前修订
执行；新签名的修订会生效。普通 `POST /mcp` 不是 invocation：它没有已记录
的钉扎，调用方不能设置或清除钉扎，调用按当前已签名版本执行。

注册会拒绝可能与内置 `iri://skills/` 混淆的大小写、编码和空白变体。规范
内置 IRI 仍保留。租户 `skill://` IRI 不受影响。

运行时技能签名覆盖 `skill_iri`、`name`、`version`、`category`、
`security_level` 和 `compiled_template`。它不覆盖 `allowed_roles`、输入/
输出 Schema，以及输入/输出 mapping。改这个载荷会使已提交的内置签名失效，
而内核私钥不在仓库中。设置了 `AGENTOS_SKILL_SIGNING_KEY_FILE` 时，准入
可能为未签名的租户或软件包技能做服务端代签，包括租户 DA 的市场发布。这
仍是迁移路径。内置技能不会被代签。

准入 Lint 在信任技能之前还会检查 `compiled_template`：文本不得超过 512 KiB，
JSON 深度不得超过 64。该扫描不把模板反序列化成解析树。同一 Lint 阶段会编译
输入/输出 Schema；安全阶段必须核验 Ed25519 签名后，流水线才能发布或执行该技能。

## 兼容性：未签名的用户技能

信任规则生效前入库的技能可能仍以 `signature_status: unsigned` 留在目录中。
它们仍可列出，但是 `restricted`，在获得可核验签名之前不能执行。内置
`iri://skills/*` 技能已用提交的内核公钥签名。

发布已有的未签名用户技能：

1. 生成本地发布者密钥对。不要提交私钥。

```bash
cargo run --locked --bin skill -- trust-init
```

2. 信任该公钥，并把内核指向私钥，然后重启进程以加载新的信任根：

```bash
export AGENTOS_SKILL_TRUSTED_KEYS_FILE=data/skill-trust/publisher.pub
export AGENTOS_SKILL_SIGNING_KEY_FILE=data/skill-trust/publisher.key
```

3. 重新准入该技能，使准入流程为其签名。再次调用 `POST /api/v1/skills` 注册，
   或调用 `POST /api/v1/skills/pipeline-rerun` 并提交 `{"skill_iri":"<iri>"}`。
   仅当技能尚无签名且已设置 `AGENTOS_SKILL_SIGNING_KEY_FILE` 时，准入才会签名。

4. 确认 `GET /api/v1/skills` 返回 `signature_status: verified`、
   `publication_status: published` 和 `runtime_access: allowed`。

软件包目录也可以携带 `skill.sig.json`。导入前用
`skill verify <dir> --trusted-key <base64> --require-signature` 核验。

## 签名

可选的 `skill.sig.json` 使用现有 Ed25519 校验：

```json
{
  "algorithm": "ed25519",
  "public_key": "<base64>",
  "signature": "<base64>"
}
```

签名载荷为：

```
agentos.dev/skill-package-signature/v1
<content_sha256>
```

`skill verify --trusted-key <base64> --require-signature` 在签名缺失或不匹配受信公钥时失败关闭。

## 命令行

```bash
cargo run --locked --bin skill -- test path/to/skill
cargo run --locked --bin skill -- pack path/to/skill
cargo run --locked --bin skill -- verify path/to/skill
cargo run --locked --bin skill -- migrate path/to/skill
cargo run --locked --bin skill -- trust-init
```

`skill test` 检查清单、锁文件、冻结的 golden 哈希、golden 输入/输出的 JSON Schema，
以及可选的确定性 Judge 规则。它不执行软件包脚本。

## 迁移

```bash
./scripts/migrate_skill_packages.sh path/to/skill-or-parent
```

脚本补齐缺失的 v2 字段，必要时从 golden 夹具推断对象 Schema，把
`package.schema` 写成 v2，并生成锁文件。

## 解析与 `agent_id@revision`

创建 invocation 时记录 `resolution_manifest`：

- 钉扎的 `agent_id` 与 `agent_revision`
- 该修订系统提示词的 SHA-256
- 每个 Skill 的 IRI、版本和内容哈希
- 每个知识包的 id、版本和内容哈希
- 合并后的本体哈希
- 规范清单的 `resolution_sha256`

新的 Agent 修订会快照当时的 Skill 列表和知识包 id。没有该快照的旧修订回退到
Agent 当前列表，并记录警告。Skill 与知识包列表在哈希前排序，因此相同钉扎总是
得到相同摘要。

## 加载时校验

Git 导入、Skill 软件包门禁和知识包加载使用同一检查器。错误会指出缺失字段、
路径、哈希或签名问题。
