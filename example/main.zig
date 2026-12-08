//! mi-http 的最小服务：注册内置与自定义中间件，然后启动 HTTP/1.1 + h2c。
//!
//! 运行：`zig build run-example`
//! 编译：`zig build example`

const std = @import("std");
const http = @import("http_serve");
const custom = @import("middleware.zig");

const Allocator = std.mem.Allocator;

/// 应用状态；handler 通过指针访问它。
const App = struct {
    greeting: []const u8 = "hello from mi-http\n",

    /// 终端 handler；必须是 pub。
    pub fn handle(self: *App, allocator: Allocator, request: http.Request) !http.Response {
        const body = try std.fmt.allocPrint(allocator, "{s}path={s}\n", .{ self.greeting, request.path });
        return .{
            .status = 200,
            .content_type = "text/plain",
            .body = .{ .bytes = body },
        };
    }
};

pub fn main(init: std.process.Init) !void {
    const allocator = init.gpa;
    const io = init.io;

    // 中间件实例和有状态组件必须先于 server 构造，并活得比 server 久。
    var api_key = custom.ApiKey.init("dev-secret");
    var timing = custom.Timing{};
    var logger = http.RequestLogger.init(null);

    var limiter = try http.RateLimit.init(allocator, io, .{
        .requests_per_minute = 120,
        .max_clients = 1024,
    });
    defer limiter.deinit();

    var cache = try http.ResponseCache.init(allocator, io, .{});
    defer cache.deinit();

    // 注册器只做数组追加；执行顺序就是追加顺序。
    var registry = http.MiddlewareRegistry.init(allocator);
    defer registry.deinit();

    // 认证最先，避免未授权请求进入限流和缓存。
    try registry.append(http.defineMiddleware(custom.ApiKey, &api_key));
    try registry.append(limiter.stage());
    // 日志在缓存之前，缓存命中也才能被记录。
    try registry.appendWithFinish(custom.Timing, &timing);
    try registry.append(logger.stage());
    try registry.append(cache.stage());

    var app = App{};
    const options = http.Options{
        .listen = "127.0.0.1:3000",
        .handler = http.Handler.from(App, &app),
        .middlewares = registry.items(),
    };

    std.log.info("listening on http://{s}", .{options.listen});
    try http.run(allocator, io, options);
}
