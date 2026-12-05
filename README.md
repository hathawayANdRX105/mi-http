# mi-http

与业务无关的 HTTP/1.1 + h2c 服务库。

- 对外模块：`http_serve`
- 包名：`mi_http`
- 最低 Zig：0.17.1
- 依赖：std 与锁定版本的 httpx（仅 HTTP/2 协议引擎；服务端桥接
  `src/h2_server.zig` 改编自 httpx 并本地维护，见 NOTICE.md）

调用方通过 `Handler` 注入请求处理逻辑。库负责监听、协议嗅探、请求解码、
响应写入与连接生命周期，不包含路由、认证或存储逻辑。

## 能力

- HTTP/1.1：keep-alive、请求体上限、流式响应
- HTTP/2：h2c prior knowledge、多路复用、流式响应（SSE 等）
- 固定 worker 池（默认 CPU 数、上限 16）服务连接；已接受连接进入有界
  等待队列（默认 64），超过 `workers + queue_capacity` 的连接立即收到
  503 并关闭，线程数与在册连接数都有硬上限
- 中间件用数组管线：`Pipeline{ .stages = &.{ Stage.from(A, &a), Stage.from(B, &b) }, .terminal = handler }`
  按数组顺序执行，前级可改请求或短路；一次 for 循环、无每请求分配、无洋葱递归

## 构建

```sh
zig build test
```

## 依赖方式

```zig
const http_serve = @import("http_serve");
```

`build.zig` 暴露名为 `http_serve` 的模块；使用方按自身构建系统接入即可。
