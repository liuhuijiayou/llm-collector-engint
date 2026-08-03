# 前端开发与调试

## 当前页面

前端位于 `web/`，使用 React、Vite 和 Tailwind，包含 KV Cache 与 Metrics 两个页面。Metrics 页面按模型和时间窗口分页读取历史数据，并使用原生 SVG 叠加展示各实例的 `sglang:load0`、`sglang:load1` 曲线。

## Vite 开发

```bash
cd web
npm install
npm run dev
```

Vite 默认监听 `http://localhost:5173`，并把 `/v1/*` 和 `/healthz` 代理到 `http://localhost:8080`。

## Go 后端运行条件

后端除 Kconf 和平台端口外还要求 `MY_POD_NAME`：

```bash
MY_POD_NAME=lucario-local \
KWS_SERVICE_NAME=lucario \
KWS_SERVICE_PAZ=LOCAL \
KWS_SERVICE_STAGE=DEVELOPMENT \
KCONF_KEY=lucario.runtime \
AUTO_PORT0=8080 \
AUTO_PORT1=50051 \
go run ./cmd/lucario
```

日志路径固定为 `/home/web_server/kuaishou-runner/logs/$MY_POD_NAME/lucario.log`，所以本地用户必须对该目录具有写权限。后端还需要可访问的 Kconf、Redis、Kafka 和 Kubernetes kubeconfig。

## 容器构建

Docker 构建运行 `npm ci` 和 `npm run build`，将 `web/dist` 复制到 Go build stage，再通过 `embed` 打进 binary。开发模式不需要手动构建前端。
