# CLIProxyAPI 外部组件

本目录不包含 `cli-proxy-api` 二进制。请从其官方发布渠道（`https://github.com/router-for-me/CLIProxyAPI` Releases）获取与当前配置兼容的版本（适配基线 **CLIProxyAPI v8.0.31**，且必须为与容器 CPU 架构一致的 Linux 可执行文件，Windows 宿主同样使用 Linux 二进制），对照该版本 `checksums.txt` 验证 SHA256 并确认其许可允许本地构建或再分发后，再放置为：

```text
docker/cli-proxy-api
```

## 镜像构建说明

`docker/Dockerfile` 基于 `python:3.13-slim` 固定安装 `PyYAML==6.0.3` 与 `aiohttp==3.13.3`，并将 `docker/cli-proxy-api` 复制为容器内 `/usr/local/bin/cli-proxy-api`（权限 `755`）。

- 不要把带有个人配置、Key 或登录凭据的文件放入此目录。
- 随整合版本分发时，请保留上游版权与许可声明（参见 [../NOTICE](../NOTICE) 与 [../AGENT_DEPLOY.md](../AGENT_DEPLOY.md)）。
