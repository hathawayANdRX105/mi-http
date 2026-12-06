# mi-http

与业务无关的 HTTP/1.1 + h2c 服务库。

- 对外模块：`http_serve`、`http_router`
- 包名：`mi_http`
- 最低 Zig：0.17.1
- 依赖：std 与锁定版本的 httpx（仅 HTTP/2 协议引擎）

`http_serve` 负责监听、协议嗅探、请求解码、响应写入与连接生命周期；
`http_router` 是独立的通用路径路由器。两者都不包含认证、数据库或业务词汇。

## 能力

- HTTP/1.1：keep-alive、请求体上限、流式响应
- HTTP/2：h2c prior knowledge、多路复用、完整字节响应
- HTTP/2 流式响应当前返回 501，并关闭调用方响应流
- 固定 worker 池（默认 CPU 数、上限 16）服务连接；已接受连接进入有界
  等待队列（默认 64），超过 `workers + queue_capacity` 的连接立即收到
  503 并关闭，线程数与在册连接数都有硬上限
- 中间件用数组管线：`Pipeline{ .stages = &.{ Stage.from(A, &a), Stage.from(B, &b) }, .terminal = handler }`
  按数组顺序执行，前级可改请求或短路；一次 for 循环、无每请求分配、无洋葱递归
- `http_router`：段树 segment trie 匹配。静态段先于 `:param`，`:param` 先于 `*catch-all`。支持回溯、参数提取、注册期冲突检查与 `Allow` 方法集合。

## 构建

```sh
zig build test
```

## 依赖方式

```zig
const http_serve = @import("http_serve");
```

`build.zig` 暴露名为 `http_serve` 的模块；使用方按自身构建系统接入即可。

## 路径索引

`http_router` 只做路径索引。它保存方法 + 路径模板，匹配后返回模板下标和
路径参数。handler 与 meta 留在调用方自己的顶层路由表里，按下标对齐。

```zig
const http_router = @import("http_router");

const route_templates = [_]http_router.RouteTemplate{
    .{ .method = .get, .path = "/items" },
    .{ .method = .get, .path = "/items/:id" },
};

const groups = [_][]const http_router.RouteTemplate{&route_templates};

const handlers = [_]Handler{ listItems, getItem };
const access = [_]Access{ .public, .user };

var path_index = try http_router.PathIndex.init(allocator, &groups);
defer path_index.deinit();

const matched = path_index.match(.get, "/items/42") orelse return notFound;
const id = matched.params.get("id").?;
return handlers[matched.template_index](id, access[matched.template_index]);
```

匹配规则：

- 静态段优先，静态分支失败后回溯到 `:param`，最后才尝试 `*catch-all`。
- 同一 method 下 `/items/:x` 与 `/items/:y` 视为同一形状，注册期返回 `DuplicateRoute`。
- `*catch-all` 只能在末尾，值为剩余路径，可为空。
- 参数与路径段上限固定，注册期超限直接报错。
- `allowedMethods(path)` 返回 `MethodSet`，用于构造 405 的 `Allow`。
- `HEAD` 没有显式路由时回退到 `GET`。
- `templates()` 与 `init` 的展开顺序一致，调用方用它对齐 handler 与 meta 表。
- `RouteMatch.template_index` 就是该下标，`RouteMatch.params` 按路径出现顺序保存参数。

路径模板只做段级匹配。百分号解码、尾斜杠重定向、静态文件服务和 SPA
fallback 由调用方决定，索引不内置这些策略。`/a/` 与 `/a` 是不同路径，
末尾空段不会匹配任何模板。需要合并时由调用方在入口归一。
