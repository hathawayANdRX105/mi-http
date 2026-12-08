//! 中间件创建与使用的完整示例。
//!
//! 契约：
//! - `handle` 是必需入口，必须是 `pub`。
//! - `finish` 是可选的完成观察回调，也必须 `pub`；只有通过
//!   `Stage.withFinish` 或 `Registry.appendWithFinish` 注册时才会运行。
//! - 中间件只拿到只读 `Context`，不能改 `Request` 或 `Response`。
//!
//! 运行：`zig build run-middleware-example`
//! 编译：`zig build middleware-example`

const std = @import("std");
const http = @import("http_serve");

const Allocator = std.mem.Allocator;

/// 一个只处理请求的中间件。
pub const ApiKey = struct {
    expected: []const u8,
    header_name: []const u8 = "x-api-key",

    /// `expected` 必须比中间件和 server 活得久。
    pub fn init(expected: []const u8) ApiKey {
        return .{ .expected = expected };
    }

    /// 必需入口：读取只读上下文，继续或短路。
    pub fn handle(self: *ApiKey, _: Allocator, request_context: *const http.Context) !http.StageResult {
        const supplied = request_context.header(self.header_name) orelse {
            return .{ .respond = .{ .status = 401, .body = .{ .bytes = "missing api key" } } };
        };

        if (!std.mem.eql(u8, supplied, self.expected)) {
            return .{ .respond = .{ .status = 403, .body = .{ .bytes = "invalid api key" } } };
        }

        return .next;
    }
};

/// 一个带完成观察的中间件。
pub const Timing = struct {
    /// 必需入口；本示例不拦截请求。
    pub fn handle(_: *Timing, _: Allocator, _: *const http.Context) !http.StageResult {
        return .next;
    }

    /// 可选完成回调；只有 `appendWithFinish` 注册时运行。
    pub fn finish(_: *Timing, _: Allocator, request_context: *const http.Context, terminal_ran: bool) void {
        const request = request_context.request;
        const response = request_context.response orelse return;
        const elapsed_ns = request.finished_at_ns -| request.received_at_ns;

        std.log.info("{s} {s} -> {d} ({d}ns, terminal={})", .{
            request.method,
            request.path,
            response.status,
            elapsed_ns,
            terminal_ran,
        });
    }
};

/// 终端业务处理器。
const App = struct {
    pub fn handle(_: *App, allocator: Allocator, request: http.Request) !http.Response {
        const body = try std.fmt.allocPrint(allocator, "handled {s} {s}\n", .{ request.method, request.path });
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

    // 1. 创建中间件实例。状态归调用方所有，必须比 server/pipeline 活得久。
    var api_key = ApiKey.init("dev-secret");
    var timing = Timing{};
    var logger = http.RequestLogger.init(null);

    // 2. 注册到数组式 Registry。追加顺序就是执行顺序。
    var registry = http.MiddlewareRegistry.init(allocator);
    defer registry.deinit();

    try registry.appendWithFinish(Timing, &timing);
    try registry.append(logger.stage());
    try registry.append(http.defineMiddleware(ApiKey, &api_key));

    // 3. 组装线性管线：stage 数组 + 终端 handler。
    var app = App{};
    var pipeline = http.Pipeline{
        .stages = registry.items(),
        .terminal = http.Handler.from(App, &app),
        .io = io,
    };

    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();

    // 4. 缺 key：ApiKey 短路，后面的 stage 不再运行。
    const missing_headers = [_]http.Header{.{ .name = "host", .value = "localhost" }};
    const missing_request = http.Request{
        .method = "GET",
        .path = "/private",
        .headers = &missing_headers,
    };
    var denied = try pipeline.handle(arena.allocator(), missing_request);
    defer denied.deinit();

    // 5. 有 key：继续到终端 handler。
    const valid_headers = [_]http.Header{
        .{ .name = "host", .value = "localhost" },
        .{ .name = "x-api-key", .value = "dev-secret" },
    };
    const valid_request = http.Request{
        .method = "GET",
        .path = "/private",
        .headers = &valid_headers,
    };
    var allowed = try pipeline.handle(arena.allocator(), valid_request);
    defer allowed.deinit();

    std.debug.print("missing key -> {d}\nvalid key -> {d} {s}", .{
        denied.status,
        allowed.status,
        allowed.body.bytes,
    });
}
