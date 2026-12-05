const std = @import("std");
const protocol = @import("protocol.zig");
const transport = @import("httpx").protocols.http2.transport;

/// h2 —— HTTP/2 传输桥接（当前 h2c prior knowledge，后续 TLS-ALPN）。
///
/// 只用 httpx 的协议引擎：`serveStream` + Session + HPACK + 流控。
/// 不引入那棵树的 Router、Context 或中间件——
/// 洋葱层位于 httpx 自己的 httpServer.zig 外壳里，本包
/// 不使用它。下面每个请求都走与 HTTP/1.1 路径相同的
/// `protocol.Handler`，因此两个协议版本共享同一套分派，不会漂移。
///
/// 线程模型：`serveStream` 是阻塞的单连接循环；调用方负责每连接一线程。
/// httpx 当前只接受完整字节响应，因此 SSE/拉取式响应在 h2 上明确返回 501，
/// 不会静默整段缓冲或阻塞同一连接的其它流。
const ConnCtx = struct {
    /// 每请求用 `.retain_capacity` 重置：一个请求的分配
    /// 在连接保持打开期间即被回收（与 httpx 自己的 h2
    /// 桥接采用的策略相同）。
    arena: std.heap.ArenaAllocator,
    options: protocol.Options,
    peer: []const u8,
};

/// httpx 对每个完整 HTTP/2 请求调用一次的 handler：method、path、
/// 解码后的 header 字段、完整 body。运行注入的 handler，并把
/// 结果投影到传输层的响应形状上。
fn handle(
    ctxPtr: ?*anyopaque,
    method: []const u8,
    path: []const u8,
    headers: []const transport.Header,
    body: []const u8,
) anyerror!transport.HandlerResponse {
    const c: *ConnCtx = @ptrCast(@alignCast(ctxPtr.?));
    if (c.options.metrics) |metrics| {
        _ = metrics.requests_total.fetchAdd(1, .monotonic);
    }

    _ = c.arena.reset(.retain_capacity);
    const a = c.arena.allocator();

    const kh = try a.alloc(protocol.Header, headers.len);
    for (headers, 0..) |header, index| kh[index] = .{ .name = header.name, .value = header.value };

    const request = protocol.Request{
        .method = method,
        .path = stripQuery(path),
        .query = queryOf(path),
        .headers = kh,
        .body = body,
        .peer = c.peer,
    };

    var response = try c.options.handler.handle(a, request);
    defer response.deinit();

    const response_body = switch (response.body) {
        .empty => "",
        .bytes => |bytes| bytes,
        .stream => {
            // httpx 尚无流式响应出口；defer response.deinit 关闭上游流并释放许可。
            const error_headers = try a.alloc(transport.Header, 1);
            error_headers[0] = .{ .name = "content-type", .value = "application/json" };
            return .{
                .status = 501,
                .headers = error_headers,
                .body = "{\"error\":{\"code\":\"streaming_not_supported\",\"message\":\"streaming responses require HTTP/1.1\"}}",
            };
        },
    };

    return .{
        .status = response.status,
        .headers = try headersOf(a, response),
        .body = response_body,
    };
}

/// 两种传输的 JSON 响应策略：正确的 content type，绝不缓存。
fn headersOf(a: std.mem.Allocator, response: protocol.Response) ![]transport.Header {
    var out: std.ArrayListUnmanaged(transport.Header) = .empty;
    if (response.content_type) |content_type| {
        try out.append(a, .{ .name = "content-type", .value = content_type });
    }
    for (response.headers) |header| {
        try out.append(a, .{ .name = header.name, .value = header.value });
    }
    if (response.no_store) {
        try out.append(a, .{ .name = "cache-control", .value = "no-store" });
    }
    return out.items;
}

fn stripQuery(path: []const u8) []const u8 {
    if (std.mem.indexOfAny(u8, path, "?#")) |index| return path[0..index];
    return path;
}

/// 原始查询串（不含 `?`，也不含 `#` 之后的片段）。
fn queryOf(path: []const u8) []const u8 {
    const start = std.mem.indexOfScalar(u8, path, '?') orelse return "";
    const rest = path[start + 1 ..];
    if (std.mem.indexOfScalar(u8, rest, '#')) |hash| return rest[0..hash];
    return rest;
}

/// 把 std.Io socket 适配成传输层的阻塞字节流接口。
///
/// 读取走连接的 `std.Io.Reader`——而不是裸 socket——
/// 因为 serve.zig 的协议嗅探已把首批字节 peek 进该
/// 缓冲区；直接读 socket 会丢失它们。写入走
/// 连接带缓冲的 writer，每次调用都 flush，使控制帧
/// （SETTINGS、WINDOW_UPDATE）立即到达对端。
const SocketIo = struct {
    reader: *std.Io.Reader,
    writer: *std.Io.Writer,

    fn read(ctxPtr: ?*anyopaque, buf: []u8) anyerror!usize {
        const s: *SocketIo = @ptrCast(@alignCast(ctxPtr.?));
        // 每次调用只做一次 readVec：传输层每轮循环只需要“一些字节”。
        // 填满缓冲的调用（readSliceShort）会让握手死锁
        // ——客户端在等我们的 SETTINGS ACK，而我们在
        // 等一个完整的 16 KB 缓冲。
        var chunks = [_][]u8{buf};
        return s.reader.readVec(&chunks) catch return 0;
    }

    fn writeAll(ctxPtr: ?*anyopaque, bytes: []const u8) anyerror!void {
        const s: *SocketIo = @ptrCast(@alignCast(ctxPtr.?));
        try s.writer.writeAll(bytes);
        try s.writer.flush();
    }
};

/// HTTP/2 客户端连接前言（RFC 9113 §3.4），固定 24 字节。
/// serve.zig peek 这么多字节，并调用 `isH2Preface` 选择路径。
pub const h2_preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
pub const h2_preface_len = h2_preface.len;

/// `bytes` 以 HTTP/2 前言开头时为真。调用方恰好 peek
/// `h2_preface_len` 字节，所以这里的前缀匹配就是完整匹配。
pub fn isH2Preface(bytes: []const u8) bool {
    if (bytes.len < h2_preface_len) return false;
    return std.mem.startsWith(u8, bytes, h2_preface);
}

/// 服务一条 HTTP/2 连接：握手、多路复用流，阻塞
/// 直到对端离开或会话出错。
///
/// `reader` 持有连接的带缓冲 reader，其缓冲区里已包含
/// peek 到的前言（由 serve.zig 的嗅探放入）；传输层的
/// 首批读取会把它排空。`initial` 保持为空——前言由
/// 会话从流中校验，而不是重新喂入。
pub fn serve(
    a: std.mem.Allocator,
    reader: *std.Io.Reader,
    writer: *std.Io.Writer,
    options: protocol.Options,
    peer: []const u8,
) !void {
    var sock = SocketIo{ .reader = reader, .writer = writer };
    var ctx = ConnCtx{ .arena = std.heap.ArenaAllocator.init(a), .options = options, .peer = peer };
    defer ctx.arena.deinit();

    try transport.serveStream(a, .{
        .ctx = &sock,
        .readFn = SocketIo.read,
        .writeAllFn = SocketIo.writeAll,
    }, .{
        .handler = handle,
        .handlerCtx = &ctx,
        .maxBodySize = options.max_body_bytes,
    }, "");
}

test "检测 HTTP/2 前导字节" {
    try std.testing.expect(isH2Preface(h2_preface));
    try std.testing.expect(isH2Preface(h2_preface ++ "extra bytes"));
    try std.testing.expect(!isH2Preface("GET /resource HTTP/1.1\r\n"));
    try std.testing.expect(!isH2Preface("PRI * HTTP/2.0")); // 截断
    try std.testing.expect(!isH2Preface(""));
}

/// 注入给 `handle` 的探针处理器，回显请求路径。
const Http2ProbeHandler = struct {
    pub fn handle(_: *@This(), a: std.mem.Allocator, request: protocol.Request) anyerror!protocol.Response {
        const body = try std.fmt.allocPrint(a, "{{\"path\":\"{s}\"}}", .{request.path});
        return .{ .status = 200, .content_type = "application/json", .body = .{ .bytes = body } };
    }
};

test "`handle` 执行注入的处理器" {
    var probe: Http2ProbeHandler = .{};
    var ctx = ConnCtx{
        .arena = std.heap.ArenaAllocator.init(std.testing.allocator),
        .options = .{ .listen = "", .handler = protocol.Handler.from(Http2ProbeHandler, &probe) },
        .peer = "",
    };
    defer ctx.arena.deinit();
    const res = try handle(&ctx, "GET", "/resource?x=1", &.{}, "");
    try std.testing.expectEqual(@as(u16, 200), res.status);
    try std.testing.expect(std.mem.indexOf(u8, res.body, "/resource") != null);
}

test "从派发目标中分离路径与查询串" {
    try std.testing.expectEqualStrings("/resource/abc", stripQuery("/resource/abc?full=1"));
    try std.testing.expectEqualStrings("full=1", queryOf("/resource/abc?full=1"));
    try std.testing.expectEqualStrings("", queryOf("/resource/abc"));
}

const StubStream = struct {
    deinit_calls: usize = 0,

    pub fn next(_: *StubStream) anyerror!?[]const u8 {
        return null;
    }

    pub fn deinit(self: *StubStream) void {
        self.deinit_calls += 1;
    }
};

const StreamProbeHandler = struct {
    stream: StubStream = .{},

    pub fn handle(self: *StreamProbeHandler, _: std.mem.Allocator, _: protocol.Request) anyerror!protocol.Response {
        return .{
            .status = 200,
            .body = .{ .stream = protocol.ByteStream.from(StubStream, &self.stream) },
        };
    }
};

test "HTTP2 流式响应明确拒绝并关闭上游流" {
    var probe = StreamProbeHandler{};
    var ctx = ConnCtx{
        .arena = std.heap.ArenaAllocator.init(std.testing.allocator),
        .options = .{ .listen = "", .handler = protocol.Handler.from(StreamProbeHandler, &probe) },
        .peer = "",
    };
    defer ctx.arena.deinit();
    const res = try handle(&ctx, "POST", "/submit", &.{}, "{}");
    try std.testing.expectEqual(@as(u16, 501), res.status);
    try std.testing.expectEqual(@as(usize, 1), probe.stream.deinit_calls);
    try std.testing.expect(std.mem.indexOf(u8, res.body, "streaming_not_supported") != null);
}
