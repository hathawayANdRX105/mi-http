const std = @import("std");
const protocol = @import("protocol.zig");
const h2_server = @import("h2_server.zig");

/// h2 —— HTTP/2 传输桥接（当前 h2c prior knowledge，后续 TLS-ALPN）。
///
/// 协议引擎（Session、HPACK、帧、流控）来自 httpx；连接循环与流式
/// 响应出口在本文件旁边的 `h2_server.zig` 中自维护。每个请求都走与
/// HTTP/1.1 路径相同的 `protocol.Handler`，两个协议版本共享同一套分派。
///
/// 线程模型：`serveStream` 是阻塞的单连接循环；调用方负责每连接一线程。
const ConnCtx = struct {
    options: protocol.Options,
    peer: []const u8,
};

/// httpx 对每个完整 HTTP/2 请求调用一次：method、path、解码后的 header、
/// 完整 body。运行注入的 handler，并把结果投影到传输层的响应形状。
fn handle(
    ctxPtr: ?*anyopaque,
    a: std.mem.Allocator,
    method: []const u8,
    path: []const u8,
    headers: []const h2_server.Header,
    body: []const u8,
) anyerror!h2_server.HandlerResponse {
    const c: *ConnCtx = @ptrCast(@alignCast(ctxPtr.?));
    if (c.options.metrics) |metrics| {
        _ = metrics.requests_total.fetchAdd(1, .monotonic);
    }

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

    const response_body: h2_server.Body = switch (response.body) {
        .empty => .empty,
        .bytes => |bytes| .{ .bytes = bytes },
        .stream => |stream| .{ .stream = stream },
    };
    // 流的所有权移交给传输层；置空避免外层 deinit 二次释放。
    response.body = .empty;

    const response_headers = try a.alloc(h2_server.Header, response.headers.len);
    for (response.headers, 0..) |header, index| {
        response_headers[index] = .{ .name = header.name, .value = header.value };
    }

    return .{
        .status = response.status,
        .headers = response_headers,
        .body = response_body,
    };
}

fn stripQuery(path: []const u8) []const u8 {
    if (std.mem.indexOfAny(u8, path, "?#")) |index| return path[0..index];
    return path;
}

fn queryOf(path: []const u8) []const u8 {
    const query_start = std.mem.indexOfScalar(u8, path, '?') orelse return "";
    const rest = path[query_start + 1 ..];
    if (std.mem.indexOfScalar(u8, rest, '#')) |hash| return rest[0..hash];
    return rest;
}

/// 把 std.Io socket 适配成传输层的阻塞字节流接口。
const SocketIo = struct {
    reader: *std.Io.Reader,
    writer: *std.Io.Writer,

    fn read(ctxPtr: ?*anyopaque, buf: []u8) anyerror!usize {
        const s: *SocketIo = @ptrCast(@alignCast(ctxPtr.?));
        // 每次调用只做一次 readVec：传输层每轮循环只需要“一些字节”。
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
pub const h2_preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
pub const h2_preface_len = h2_preface.len;

/// `bytes` 以 HTTP/2 前言开头时为真。
pub fn isH2Preface(bytes: []const u8) bool {
    if (bytes.len < h2_preface_len) return false;
    return std.mem.startsWith(u8, bytes, h2_preface);
}

/// 服务一条 HTTP/2 连接：握手、多路复用流，阻塞到对端离开或会话出错。
pub fn serve(
    a: std.mem.Allocator,
    reader: *std.Io.Reader,
    writer: *std.Io.Writer,
    options: protocol.Options,
    peer: []const u8,
) !void {
    var sock = SocketIo{ .reader = reader, .writer = writer };
    var ctx = ConnCtx{ .options = options, .peer = peer };

    try h2_server.serveStream(a, .{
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
    var stream_arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer stream_arena.deinit();
    const arena_allocator = stream_arena.allocator();

    var ctx = ConnCtx{
        .options = .{ .listen = "", .handler = protocol.Handler.from(Http2ProbeHandler, &probe) },
        .peer = "",
    };
    const res = try handle(&ctx, arena_allocator, "GET", "/resource?x=1", &.{}, "");
    try std.testing.expectEqual(@as(u16, 200), res.status);
    const body = switch (res.body) {
        .bytes => |bytes| bytes,
        else => "",
    };
    try std.testing.expect(std.mem.indexOf(u8, body, "/resource") != null);
}

test "从派发目标中分离路径与查询串" {
    try std.testing.expectEqualStrings("/resource/abc", stripQuery("/resource/abc?full=1"));
    try std.testing.expectEqualStrings("full=1", queryOf("/resource/abc?full=1"));
    try std.testing.expectEqualStrings("", queryOf("/resource/abc"));
    try std.testing.expectEqualStrings("a=1", queryOf("/x?a=1#frag"));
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

test "HTTP2 流式响应移交给传输层" {
    var probe = StreamProbeHandler{};
    var stream_arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer stream_arena.deinit();
    const arena_allocator = stream_arena.allocator();

    var ctx = ConnCtx{
        .options = .{ .listen = "", .handler = protocol.Handler.from(StreamProbeHandler, &probe) },
        .peer = "",
    };

    const res = try handle(&ctx, arena_allocator, "POST", "/submit", &.{}, "{}");
    try std.testing.expectEqual(@as(u16, 200), res.status);
    try std.testing.expect(res.body == .stream);
    res.body.stream.deinit();
}
