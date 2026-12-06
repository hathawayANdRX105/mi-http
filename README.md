# mi-http

与业务无关的 HTTP/1.1 + h2c + HTTP/3 服务库。

- 对外模块：`http_serve`、`http_router`
- 包名：`mi_http`
- 最低 Zig：0.17.1
- 依赖：std 与锁定版本的 httpx（HTTP/2 与 HTTP/3 协议引擎；服务端桥接
  `src/http2_session.zig`、`src/http3.zig` 改编自 httpx 并本地维护，
  见 NOTICE.md）

`http_serve` 负责监听、协议嗅探、请求解码、响应写入与连接生命周期；
`http_router` 是独立的通用路径路由器。两者都不包含认证、数据库或业务词汇。

## 能力

- HTTP/1.1：keep-alive、请求体上限、流式响应
- HTTP/2：h2c prior knowledge、多路复用、流式响应（SSE 等）
- HTTP/3：h3c（QUIC + TLS 1.3）、多路复用、流式响应（SSE 等）
- 固定 worker 池（默认 CPU 数、上限 16）服务连接；已接受连接进入有界
  等待队列（默认 64），超过 `workers + queue_capacity` 的连接立即收到
  503 并关闭，线程数与在册连接数都有硬上限
- 中间件用数组管线：`Pipeline{ .stages = &.{ Stage.from(A, &a), Stage.from(B, &b) }, .terminal = handler }`
  按数组顺序执行，前级可改请求或短路；一次 for 循环、无每请求分配、无洋葱递归
- `http_router`：段树 segment trie 匹配。静态段先于 `:param`，`:param` 先于 `*catch-all`。支持回溯、参数提取、注册期冲突检查与 `Allow` 方法集合。

### HTTP/3 已知限制

- 需要调用方提供证书与私钥：QUIC 强制 TLS 1.3，无明文模式。
- **与 ngtcp2 客户端（curl `--http3-only`）尚不能互通**：TLS 握手能完成，
  但服务端收不到对端的请求数据。该问题在 httpx 自身的 HTTP/3 服务端上
  同样复现，属于 httpx QUIC 栈的上游缺陷，不是本库的桥接问题。与 httpx
  自带的 HTTP/3 客户端互操作正常。


## 构建

```sh
zig build test
```

## 依赖方式

```zig
const http_serve = @import("http_serve");
```

`build.zig` 暴露名为 `http_serve` 的模块；使用方按自身构建系统接入即可。

## 路由器

`http_router` 提供两层：

- `Router`：业务与产品入口直接使用的路由器，保存 handler、`meta` 和路径树。
- `PathIndex`：只做路径匹配的底层索引，供需要自己保存 handler 的调用方使用。

### Router

```zig
const http_router = @import("http_router");

fn listItems(a: std.mem.Allocator, req: *const http_router.Request, params: *const http_router.PathParams) !http_router.Response {
    _ = a;
    _ = req;
    _ = params;
    return .{ .status = 200, .body = "[]" };
}

const reads = [_]http_router.Route{
    .{ .method = .get, .path = "/items", .handler = listItems, .meta = 1 },
    .{ .method = .get, .path = "/items/:id", .handler = getItem, .meta = 1 },
};

const writes = [_]http_router.Route{
    .{ .method = .post, .path = "/items", .handler = createItem, .meta = 2 },
};

const groups = [_][]const http_router.Route{&reads, &writes};

var router = try http_router.Router.init(allocator, &groups);
defer router.deinit();

const matched = router.match(.get, "/items/42") orelse return notFound;
const id = matched.params.get("id").?;
return matched.route.handler(a, req, &matched.params);
```

`meta` 是 `u32`，路由器不解释它；认证策略、可见性或其它路由属性由调用方编码。
`Router.init` 复制路径并建立段树，`router.routes()` 按 `groups` 的展开顺序返回
全部路由，`match` 返回路由条目指针与参数。

### PathIndex

`PathIndex` 只保存 `RouteTemplate`，匹配后返回模板下标；handler 与 meta 由调用方
按下标对齐。它适合需要把路由数据与处理逻辑分开存储的场景。

```zig
const templates = [_]http_router.RouteTemplate{
    .{ .method = .get, .path = "/items" },
    .{ .method = .get, .path = "/items/:id" },
};

const groups = [_][]const http_router.RouteTemplate{&templates};

var path_index = try http_router.PathIndex.init(allocator, &groups);
defer path_index.deinit();

const matched = path_index.match(.get, "/items/42") orelse return notFound;
const id = matched.params.get("id").?;
```

### 匹配规则

- 静态段优先，静态分支失败后回溯到 `:param`，最后才尝试 `*catch-all`。
- 同一 method 下 `/items/:x` 与 `/items/:y` 视为同一形状，注册期返回 `DuplicateRoute`。
- `*catch-all` 只能在末尾，值为剩余路径，可为空。
- 参数与路径段上限固定，注册期超限直接报错。
- `allowedMethods(path)` 返回 `MethodSet`，用于构造 405 的 `Allow`。
- `HEAD` 没有显式路由时回退到 `GET`。

路径模板只做段级匹配。百分号解码、尾斜杠重定向、静态文件服务和 SPA
fallback 由调用方决定，路由器不内置这些策略。`/a/` 与 `/a` 是不同路径，
末尾空段不会匹配任何模板。需要合并时由调用方在入口归一。
