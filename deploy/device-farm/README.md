# Device Farm (redroid + Flare httpapi)

将 Flare httpapi debug APK 跑在 redroid 容器里，组成最小双节点账号牧场。每个节点绑定
一个 X 账号（1 设备 : 1 账号，避免设备指纹连坐），对外暴露：

- adb 端口（5551/5552）：安装 APK、自动化操作
- Flare HTTP API 端口（8891/8892）：`/v1/accounts`、`/v1/accounts/credential`、
  `/v1/search/posts`——爬虫 worker 直连这两端口取 token 与搜索结果

## 宿主机前置条件（真部署机）

```sh
# 1. Android binder（redroid 硬依赖；5.18+ 内核 ashmem 已内置）
sudo modprobe binder_linux devices="binder,hwbinder,vndbinder"
ls /dev/binderfs 2>/dev/null || ls /dev/binder          # 验证

# 2. docker + compose 插件
docker compose version

# 3. adb（platform-tools）与 scrcpy（登录账号时操作屏幕用）
```

> 嵌套容器（K8s Pod/无特权容器）里跑不了 redroid：需要宿主内核 binder 模块和
> privileged 权限。本仓库的开发沙箱即属此类，编排产物只在真部署机执行。

## 启动

```sh
cd deploy/device-farm
docker compose up -d
docker ps                      # flare-node-1 / flare-node-2 都应为 running
./bootstrap.sh /path/to/flare-httpapi-v1.8.1-httpapi-debug.apk
```

bootstrap 脚本会：连接两个节点的 adb → 安装 APK → 打印手工步骤与验证命令。

## 账号登录（每节点 1 个，人工一次）

redroid 无触屏，用 scrcpy 操作宿主视图：

```sh
adb connect localhost:5551
scrcpy -s localhost:5551
```

在节点内完成：

1. Settings → 添加账号 → xQt → 输入该节点绑定的 X 账号（建议每节点一个独立 IP 出口，
   见下方"代理"）
2. Settings → HTTP API → 保持鉴权开启，记录 Bearer token

## 验证

```sh
# 节点 1：健康检查（免鉴权）
curl http://localhost:8891/health

# 节点 1：登录态账号列表
curl -H "Authorization: Bearer <node1-token>" http://localhost:8891/v1/accounts

# 节点 1：导出该账号的 web 会话凭证（auth_token + ct0）
curl -H "Authorization: Bearer <node1-token>" http://localhost:8891/v1/accounts/credential
```

凭证拿到后即可在无头 worker 里直接请求 X web API，无需节点在线；节点仅保留
"重新登录/刷新凭证"的兜底职责。

## 代理与扩容

- **出口 IP**：redroid 容器与宿主共享网络栈；给每个节点配独立住宅/移动出口
  （宿主层做分流的策略路由，或容器内 `settings put global http_proxy`）。
  同一 IP 挂多账号是牧场被连坐的头号原因。
- **扩容**：复制 compose 里的 service 块，改容器名/adb 端口/API 端口/数据卷即可；
  节点数 = 在线账号数，按存活率逐步加。

## 故障排查

| 现象 | 处理 |
|---|---|
| `docker compose up` 后节点重启循环 | 宿主 binder 模块未加载，见前置条件 1 |
| `/health` 无响应 | app 未启动或装的是 release 包（HTTP API 仅 debug 构建启动） |
| `/v1/accounts` 返回空数组 | 节点内尚未登录 X 账号 |
| adb connect 抖动 | 容器重建后 adb 序列号变化，重新 `adb connect localhost:555x` |
