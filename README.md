<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/header/graph.svg?title=codex-api-aggregator&subtitle=OpenAI-compatible+local+gateway+with+priority+failover+%26+quota+reserve&logo=docker&theme=blue&align=left&mode=dark" />
    <img alt="codex-api-aggregator" src="https://shieldcn.dev/header/graph.svg?title=codex-api-aggregator&subtitle=OpenAI-compatible+local+gateway+with+priority+failover+%26+quota+reserve&logo=docker&theme=blue&align=left&mode=light" />
  </picture>
</p>

<p align="center">
  <a href="https://github.com/Hello-Moeka/codex-api-aggregator/releases/tag/v0.1.0"><img alt="Release v0.1.0" src="https://shieldcn.dev/github/release/Hello-Moeka/codex-api-aggregator.svg?variant=branded&theme=blue" /></a>
  <a href="./LICENSE"><img alt="AGPL-3.0-or-later License" src="https://shieldcn.dev/github/license/Hello-Moeka/codex-api-aggregator.svg?variant=secondary" /></a>
  <img alt="Python 3.13" src="https://shieldcn.dev/badge/Python-3.13-blue.svg?variant=secondary&logo=python" />
  <img alt="Docker Compose" src="https://shieldcn.dev/badge/Docker-Compose-52525b.svg?variant=secondary&logo=docker" />
  <img alt="OpenAI-Compatible API" src="https://shieldcn.dev/badge/API-OpenAI--Compatible-52525b.svg?variant=secondary" />
</p>

<p align="center">
  把两个官方 OAuth 账号与多个兼容 API 聚成一个本机 OpenAI 兼容入口，按优先级自动故障转移并在官方额度不足时保护性跳过。
</p>

<p align="center">
  <a href="#架构与组件">架构与组件</a> ·
  <a href="#核心能力">核心能力</a> ·
  <a href="#快速开始">快速开始</a> ·
  <a href="#切换策略与文档">切换策略</a> ·
  <a href="#验证证据">验证证据</a> ·
  <a href="./AGENT_DEPLOY.md">AI Agent 部署手册</a>
</p>

---

适用于想用一个本机入口同时使用多个上游、又不想在客户端里逐个切换来源的场景。请求与回复正文、API Key、OAuth 凭据不写入日志，Docker Compose 默认仅向本机回环地址开放端口。

> [!IMPORTANT]
> 开源发行版不包含任何真实 API Key、OAuth 凭据、请求日志、额度数据、运行状态或本机网络配置，也不会替你创建供应商账号。镜像构建所需的 `docker/cli-proxy-api` 为外部组件（适配基线 CLIProxyAPI `v8.0.31`），需按其自身许可与校验和单独获取。

## 架构与组件

![codex-api-aggregator 本地网关架构与故障转移闭环](./assets/readme/architecture.svg)

| 服务 | 源码 / 镜像入口 | 作用 | 端口绑定 |
| --- | --- | --- | --- |
| `init` | [scripts/bootstrap_open_source.py](./scripts/bootstrap_open_source.py) | 首次生成随机客户端/管理 Key、缺失配置与网关配置文件后退出 | 一次性初始化服务 |
| `router` | [scripts/router.py](./scripts/router.py) | 统一 OpenAI 兼容入口（`/v1/models`、`/v1/responses`、`/v1/chat/completions`、`/health`），负责选路、熔断、预留与探测 | `127.0.0.1:18317` → 容器 `18319` |
| `panel` | [scripts/controller.py](./scripts/controller.py) + [web/](./web/index.html) | 中文深浅色控制面板，提供排序、启停、OAuth 设备授权、目录同步、余额刷新与请求元数据日志 | `127.0.0.1:18318` → 容器 `18318` |
| `gateway` | `docker/cli-proxy-api` | 外部 CLIProxyAPI 协议适配与 OAuth 登录（由 `panel` 热更新配置） | 仅 Docker 内部 `18317` |

## 核心能力

- **优先级故障转移与会话保持**：按配置顺序尝试候选来源；支持通过 `session_id`、`x-session-id`、`conversation_id` 或 `prompt_cache_key` 哈希绑定来源（1 小时闲置失效，最多 5,000 条），支持 `来源前缀/模型名` 定向请求。
- **官方恢复接管与中转回迁**：会话落在中转来源时，默认保持至少 10 分钟；靠前中转来源需完成 2 次恢复探测与默认 5 分钟观察期及额外探测后在下一请求边界回迁；官方账号恢复则在下一请求边界直接接管，且不主动抢占健康的 Plus B。
- **分级错误隔离与 1 小时闲置清理**：解析嵌套 JSON/SSE 结构化错误（最多 4 层），区分请求停止错误、来源级熔断（连续 3 次或最近 10 次至少 6 次，30s–900s 指数退避）、模型级不可用与能力指纹隔离（`capability-state.json`，工具/多模态失败不污染普通文本路由）。模型级与能力级错误连续 1 小时无真实业务尝试后自动过期，探测不续期。
- **官方额度保护与独立余额判断**：官方短窗口与周窗口独立校验，默认预留 10%（面板支持 1%–50% 整数配置），任一窗口已用 ≥90% 或查询未知时保护性跳过；中转余额只以 `topapi` / `newapi` 独立余额接口为准，推理返回的余额错误仅隔离当前来源的当前模型。
- **中文控制面板与脱敏日志**：支持深浅色切换、手动同步上游模型原名、单来源定向测试与并发批量测试（默认测试模型 `gpt-6.1-sol`）；`routing-requests.sqlite` 保留最近 5,000 条元数据（面板展示 300 条），不保存对话正文、上游原始错误正文或密钥。

## 快速开始

1. 复制 [compose.example.yaml](./compose.example.yaml) 为 `compose.yaml`，按需调整端口或挂载路径：

```powershell
Copy-Item compose.example.yaml compose.yaml
```

```bash
cp compose.example.yaml compose.yaml
```

2. 获取与目标 Docker Linux 架构一致的 CLIProxyAPI（适配基线 `v8.0.31`），核对官方 `checksums.txt` 后放入 `docker/cli-proxy-api`（详见 [docker/README.md](./docker/README.md)）。
3. 如需接入第三方兼容 API，参考 `private/upstreams.example.json` 创建本地 `private/upstreams.json`（真实地址与 Key 仅留存在本地 `private/` 中）；也可先空数组启动，后续按手册添加。
4. 构建镜像并启动服务：

```powershell
docker compose build
docker compose up -d
docker compose ps -a
```

5. 确认 `init` 正常退出（`Exited (0)`）、`gateway` 与 `router` 为 `healthy` 后，打开本机控制面板 `http://127.0.0.1:18318/` 完成 Plus 槽位设备码授权与上游模型同步。控制器和路由器代码不访问宿主机用户的 `.codex` 配置目录。

> [!NOTE]
> AI Agent 接手部署或验收请先完整阅读 [AGENT_DEPLOY.md](./AGENT_DEPLOY.md)。面板支持管理已有来源；新增或删除第三方供应商需编辑本地 `private/upstreams.json` 与 `private/control-settings.json` 并按部署手册重新生成配置。

<details>
<summary>展开查看：本地目录与 private/ 配置模板说明</summary>

| 路径 | 用途 | 是否入库 |
| --- | --- | --- |
| `private/secrets.json` | 由 `bootstrap_open_source.py` 自动生成随机 `client` / `management` Key | 否（已忽略） |
| `private/upstreams.json` | 参考 [private/upstreams.example.json](./private/upstreams.example.json) 配置兼容 API 上游、协议与余额接口 | 否（已忽略） |
| `private/control-settings.json` | 参考 [private/control-settings.example.json](./private/control-settings.example.json) 保存来源排序、启停、会话保持与预留比例 | 否（已忽略） |
| `private/official-models.json` | 参考 [private/official-models.example.json](./private/official-models.example.json) 缓存官方槽位模型目录 | 否（已忽略） |
| `private/auths/` | 存放 Plus A/B 设备授权凭据 | 否（仅 `.gitkeep` 入库） |

</details>

## 切换策略与文档

| 文档 | 内容说明 |
| --- | --- |
| [docs/切换逻辑说明.md](./docs/切换逻辑说明.md) | 默认选路顺序、输出前故障转移、10 分钟中转保持、官方接管、熔断与续接边界（`previous_response_id`） |
| [docs/错误分类与模型闲置清理.md](./docs/错误分类与模型闲置清理.md) | 多层结构化错误码识别、脱敏诊断字段、模型级与能力级 1 小时闲置过期规则 |
| [docs/代码与切换逻辑审计-20261017.md](./docs/代码与切换逻辑审计-20261017.md) | 2026-10-17 路由器、控制面板与 Docker 配置审计发现及设计限制 |
| [AGENT_DEPLOY.md](./AGENT_DEPLOY.md) | 面向 AI Agent 的部署边界、配置字段规则、分级验收顺序与升级回滚规范 |
| [docker/README.md](./docker/README.md) | 外部 `cli-proxy-api` 二进制准备、校验和与许可注意事项 |
| [RELEASE_NOTES.md](./RELEASE_NOTES.md) | 版本发布与审计修订说明 |

## 验证证据

- `reports/` 目录中保存了 9 份本地模拟与前端展示验证报告（共 **253** 项检查通过，`real_provider_calls = false` / 0 真实供应商调用）：路由 `26`、额度预留 `21`、恢复计时 `8`、回迁保持 `13`、审计回归 `23`、修复集成 `16`、模型闲置 `15`、错误分类 `94`、前端展示 `37`。
- `scripts/` 目录另提供能力隔离测试 [verify_capability_routing.py](./scripts/verify_capability_routing.py)、网关透传测试 [verify_api_passthrough.py](./scripts/verify_api_passthrough.py)（需本地 `cli-proxy-api` 二进制）及隔离上游对比脚本 [verify_live_api_cloaking.py](./scripts/verify_live_api_cloaking.py)（会连接本地配置的真实上游）。

> [!NOTE]
> 验证边界：开源独立实例的完整 Docker 构建、真实供应商请求及客户端行为尚未完成端到端验收；部署后请按 [AGENT_DEPLOY.md](./AGENT_DEPLOY.md) 第 6 节顺序完成结构、模拟与授权真实推理验收。

## 安全与发布检查

- `private/`、`reports/`、`runtime/`、`compose.yaml` 与 `*.sqlite*` 文件已加入 `.gitignore`，严禁提交到版本控制。
- 不提交或打印 API Key、OAuth token、Cookie、设备码或真实上游 URL。
- `secrets.json` 中的客户端 Key 与管理 Key 保持不同随机值；首次由 `init` 自动生成，勿将示例占位符用于生产。
- 控制面板无远程登录鉴权，仅绑定 `127.0.0.1:18318` 并校验 `Host` / `Origin` / `X-CSRF-Token`；是否将 `18317` API 端口开放到局域网由部署者自行评估。
- 仅在外部 CLIProxyAPI 的许可允许当前分发方式时才可随打包版本一起分发。

## 许可和第三方组件

本仓库自研的控制器、路由器、网页控制台、测试脚本与编排文件采用 **AGPL-3.0-or-later** 许可，详见 [LICENSE](./LICENSE)。外部网关（CLIProxyAPI）、供应商 SDK、模型服务等仍受各自许可约束；发布整合或网络服务版本时需按 AGPL 要求保留版权/许可声明（见 [NOTICE](./NOTICE)）并提供对应源码获取方式。
