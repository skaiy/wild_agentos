# 十分钟快速上手

这是从全新 clone 到一名智能体回复一条消息的最短路径。
若同时设置了 `AGENT_OS_GATEWAY_BASE_URL` 和 `AGENT_OS_GATEWAY_API_KEY`，快速上手会使用该真实网关，并且不会掩盖提供方失败。若两者都未设置，则使用**本地回声模型**：一个很小的本地服务，原样返回你的消息，并在每条回答前标注 `[local-echo]`。它不是真正的语言模型。如果回声服务不可用，聊天会失败；快速上手脚本不会编造成功结果。

英文版见 [00-quickstart.md](00-quickstart.md)。

## 需要准备

| 需要 | Debian/Ubuntu | Fedora | Arch Linux | macOS |
| --- | --- | --- | --- | --- |
| Rust 1.92.0 | [rustup](https://rustup.rs)；`rust-toolchain.toml` 固定版本 | 相同 | 相同 | 相同 |
| C++ 编译器与标准库 | `sudo apt-get install -y build-essential cmake` | `sudo dnf install -y gcc gcc-c++ libstdc++-devel cmake` | `sudo pacman -S --needed base-devel cmake` | `xcode-select --install` |
| Protocol Buffers | `sudo apt-get install -y protobuf-compiler` | `sudo dnf install -y protobuf-compiler` | `sudo pacman -S --needed protobuf` | `brew install protobuf` |
| Python 3 与 curl | 通常已预装 | 通常已预装 | 通常已预装 | 通常已预装 |

原生 Windows 不是已文档化的上手路径。请使用 WSL，并安装 Debian/Ubuntu 软件包。

RocksDB 和 tree-sitter 需要能包含 `<memory>` 的 C++ 编译器，以及能找到 C++ 标准库的链接器（Linux 为 `libstdc++`，macOS 为 `libc++`）。若 `c++` 实际是 clang 且这些检查失败，`doctor` 会报告。只设置 `CXX=g++` 不够，因为默认链接器仍可能找不到 `libstdc++`。快速上手会同时改用 gcc/g++ 做编译和链接。

## 一条命令

```bash
git clone https://github.com/skaiy/wild_agentos.git
cd wild_agentos
./scripts/quickstart.sh
```

也可以运行 `make quickstart`。

若要让第一次回复走真实模型，先导出两个网关变量。不要把密钥写入 git：

```bash
export AGENT_OS_GATEWAY_BASE_URL="https://your-gateway.example"
export AGENT_OS_GATEWAY_API_KEY="your-key"
./scripts/quickstart.sh
```

脚本会：

1. 检查 C++ 编译器和链接器能否构建本地依赖。
2. 如有需要，构建 `wild-agent-os-core`。
3. 使用已配置的网关，或启动本地回声模型。
4. 用一次性本地 JWT 密钥启动 Core（密钥不会打印）。
5. 创建一个智能体并发送 `hello from quickstart`。
6. 打印回答，然后关闭进程。

若要保持服务运行：

```bash
./scripts/quickstart.sh --keep-running
```

## 先检查本机环境

首次构建之后，直接运行二进制，避免再次编译：

```bash
./target/debug/wild-agent-os-core --help
./target/debug/wild-agent-os-core doctor
```

`doctor` 会检查工具链、C++ 头文件与 `libstdc++` 链接、`config.yaml`、HTTP/gRPC 端口、embedding、LLM 网关，以及 `AGENTOS_AUTH_MODE` 指定的认证方式。本地 HS256 需要 `AGENTOS_JWT_SECRET`。OIDC 需要 `AGENTOS_OIDC_JWKS_URL`、`AGENTOS_OIDC_ISSUER` 和 `AGENTOS_OIDC_AUDIENCE`。它不会打印密钥内容。网关 URL 会去掉用户名、密码、query、fragment，以及 `;jsessionid=` 这类路径参数中的凭据。普通路径仍会显示。无法解析的 URL 不会按原文输出。本地 JWT 密钥缺失时记为 **FAIL**，并给出下一步命令。

## 自行启动 Core

本地开发使用 HS256。启动时必须提供至少 32 字节的显式密钥。密钥缺失时会报告为本地 HS256 开发错误，而不是 OIDC 错误。

```bash
export AGENTOS_JWT_SECRET="$(openssl rand -hex 32)"
./target/debug/wild-agent-os-core
```

`GET http://127.0.0.1:8080/health` 应返回 200。

本地 Core 进程的 gRPC 监听 `127.0.0.1:50051`。
`docker-compose.yml` 会发布该端口，并设置 `AGENT_OS_API_GRPC_ADDR=0.0.0.0:50051`。

仓库自带的 `config.yaml` 把 LLM 网关留空。此时聊天会以 `llm_not_configured` 失败，并给出提示。embedding 默认开启，除非另行配置，否则期望本机 11434 端口的 Ollama。embedding 不可用时聊天仍可运行，知识库索引不行。

`.env.example` 只作为本地清单。把 `AGENTOS_JWT_SECRET` 填成生成值。没有真实密钥时，网关字段保持为空。

## 与智能体对话

智能体接口需要带有 `tenant_id`、`project_id` 和 `DA` 角色的已验证 JWT。把令牌写入权限为 600 的文件；脚本不会打印令牌：

```bash
./scripts/mint_local_token.sh
```

默认文件是 `local-agent.jwt` 和 `auth.header`。Git 会忽略 `*.jwt`、`auth.header` 和 `*.auth.header`，也包括 `.JWT` 和 `.AUTH.HEADER` 这类大写后缀。若在仓库内使用 `--out` 或 `--header`，请使用这些后缀，这样生成的凭据仍会被忽略。

然后：

```bash
# 令牌放在权限为 600 的文件中，不要粘贴到命令行。
curl -sS -X POST http://127.0.0.1:8080/api/v1/agents \
  -H @./auth.header \
  -H 'Content-Type: application/json' \
  --data '{"name":"My first agent"}'
```

再向 `POST /api/v1/agents/<id>/chat` 发送 `{"message":"..."}`。

[28-demo-tenant.zh.md](28-demo-tenant.zh.md) 中的演示租户助手是另一条路径，用于虚构演示租户。

## 如果失败

| 现象 | 处理 |
| --- | --- |
| 找不到 `protoc` | 按操作系统安装 Protocol Buffers 软件包。 |
| `fatal error: 'memory' file not found` | 默认 `c++` 无法编译标准库。安装 `build-essential` 或对应系统的等价软件包。 |
| `unable to find library -lstdc++` | 默认链接器找不到 `libstdc++`。安装 g++/`libstdc++`，或让快速上手 / `make build` 改用 gcc 重试。 |
| `AGENTOS_JWT_SECRET must be configured` | 导出至少 32 字节的密钥，或运行快速上手脚本。 |
| 聊天返回 `llm_not_configured` | 配置真实网关，或使用本地回声模型。 |
| 8080 端口被占用 | 把 `AGENT_OS_HTTP_PORT` 设为空闲端口。 |
| 知识库上传后未建立索引 | 在 11434 端口启动 Ollama，配置其他 embedding 提供方，或设置 `AGENT_OS_EMBEDDING_ENABLED=false`。 |

生产环境身份使用 OIDC，而不是 HS256。见 [17-isolation-contract.zh.md](17-isolation-contract.zh.md)。
