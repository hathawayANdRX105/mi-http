//! 与传输无关的 HTTP 服务循环。
//!
//! 绑定监听器，每个 worker 线程接受一个连接，嗅探 HTTP/2 prior knowledge
//! 与 HTTP/1.1，解码请求，交给 [`protocol.Handler`]，再按连接所使用的
//! 协议写回响应。
//!
//! 调用方共用同一个 HTTP 协议栈，各自挂载处理器。本文件不包含应用
//! 规则，也不指名任何应用。
//!
//! 分层规则：仅依赖 `http_serve -> httpx`。

const std = @import("std");
const protocol = @import("protocol.zig");
const h2 = @import("http2.zig");

const Allocator = std.mem.Allocator;

pub const Header = protocol.Header;
pub const Request = protocol.Request;
pub const ByteStream = protocol.ByteStream;
pub const Body = protocol.Body;
pub const Response = protocol.Response;
pub const Handler = protocol.Handler;
pub const Options = protocol.Options;

/// 绑定 `options.listen`，应答连接直到进程停止。
///
/// 扇出为每连接一个 worker 线程：接受循环创建 worker 后立即继续接受。
/// 因此请求不会因另一个连接上的慢请求而排队。
pub fn run(a: Allocator, io: std.Io, options: Options) !void {
    const addr = try parseListen(options.listen);
    var listener = try addr.listen(io, .{ .reuse_address = true });
    defer listener.deinit(io);

    while (true) {
        const conn = try listener.accept(io);
        const worker = try std.Thread.spawn(.{}, serveConnection, .{ a, io, conn, options });
        worker.detach();
    }
}

fn serveConnection(a: Allocator, io: std.Io, conn: std.Io.net.Stream, options: Options) void {
    defer conn.close(io);
    serveConnectionInner(a, io, conn, options) catch {};
}

fn serveConnectionInner(a: Allocator, io: std.Io, conn: std.Io.net.Stream, options: Options) !void {
    var read_buf: [4096]u8 = undefined;
    var write_buf: [4096]u8 = undefined;

    var stream_reader = conn.reader(io, &read_buf);
    var stream_writer = conn.writer(io, &write_buf);
    const reader: *std.Io.Reader = &stream_reader.interface;
    const writer: *std.Io.Writer = &stream_writer.interface;

    var peer_buf: [64]u8 = undefined;
    const peer = formatPeer(&peer_buf, conn.socket.address);

    // 嗅探前 24 个字节而不消费：`peek` 会填充 reader 的缓冲区并保持 seek
    // 为零，因此 HTTP/1.1 路径将这些相同字节扫描为请求头，h2 路径则将
    // 它们作为连接前言排空（RFC 9113 §3.4）。
    const peeked = reader.peek(h2.h2_preface_len) catch |err| switch (err) {
        error.EndOfStream => return,
        else => return err,
    };
    if (h2.isH2Preface(peeked)) {
        try h2.serve(a, reader, writer, options, peer);
    } else {
        try serveHttp1(reader, writer, options, peer);
    }
}

fn formatPeer(buf: []u8, address: std.Io.net.IpAddress) []const u8 {
    var writer: std.Io.Writer = .fixed(buf);
    address.format(&writer) catch return "";
    const text = writer.buffered();
    if (text.len > 0 and text[0] == '[') {
        if (std.mem.indexOfScalar(u8, text, ']')) |end| return text[1..end];
    }
    if (std.mem.lastIndexOfScalar(u8, text, ':')) |end| return text[0..end];
    return text;
}

/// HTTP/1.1 路径：一个 `std.http.Server` 连接生命周期。
///
/// 请求体通过请求自身的 reader 读取 —— 这是 std 状态机唯一允许的路径
/// （`discardBody` 以此为前提）；改为读取裸 reader 会破坏状态机。
fn serveHttp1(
    reader: *std.Io.Reader,
    writer: *std.Io.Writer,
    options: Options,
    peer: []const u8,
) !void {
    var http_server = std.http.Server.init(reader, writer);
    var req = http_server.receiveHead() catch |err| {
        // 请求行或请求头格式错误（未知方法、语法错误）：
        // 返回 400 并关闭连接，而不是无声地断开。
        writer.print("HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n", .{}) catch {};
        writer.flush() catch {};
        return err;
    };

    var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena.deinit();
    const arena_allocator = arena.allocator();

    // 在读取请求体前复制 method/path/headers：`readerExpectNone` 会复用
    // 缓冲区，从而使 `Head` 内的字符串失效。这些必须是*副本* —— 指向
    // 请求头缓冲区的切片会在请求体 reader 重新填充时被覆盖，导致大型
    // POST 的路径变成垃圾数据（表现为莫名其妙的 404）。
    const target = req.head.target;
    const method = try arena_allocator.dupe(u8, @tagName(req.head.method));
    const path = try arena_allocator.dupe(u8, stripTarget(target));
    const query = try arena_allocator.dupe(u8, queryOf(target));

    var hdrs: std.ArrayListUnmanaged(Header) = .empty;
    var header_iterator = req.iterateHeaders();
    while (header_iterator.next()) |header| {
        try hdrs.append(arena_allocator, .{
            .name = try arena_allocator.dupe(u8, header.name),
            .value = try arena_allocator.dupe(u8, header.value),
        });
    }

    const body = readBody(&req, arena_allocator, options.max_body_bytes) catch |err| switch (err) {
        error.payload_too_large => {
            try respondBytes(&req, arena_allocator, .{
                .status = 413,
                .content_type = "application/json",
                .body = .{ .bytes = "{\"code\":\"payload_too_large\",\"message\":\"request body too large\"}" },
            });
            return;
        },
        error.unexpected_eof => {
            try respondBytes(&req, arena_allocator, .{
                .status = 400,
                .content_type = "application/json",
                .body = .{ .bytes = "{\"code\":\"bad_request\",\"message\":\"request body truncated\"}" },
            });
            return;
        },
        else => return err,
    };

    const request = Request{
        .method = method,
        .path = path,
        .query = query,
        .headers = hdrs.items,
        .body = body,
        .peer = peer,
    };

    const response = options.handler.handle(arena_allocator, request) catch |err| {
        // 处理器泄漏了未转换的错误：返回 500 错误信封，而不是断开 socket。
        var buf: [256]u8 = undefined;
        const body500 = std.fmt.bufPrint(
            &buf,
            "{{\"code\":\"internal\",\"message\":\"{s}\"}}",
            .{@errorName(err)},
        ) catch "{\"code\":\"internal\"}";
        try respondBytes(&req, arena_allocator, .{
            .status = 500,
            .content_type = "application/json",
            .body = .{ .bytes = body500 },
        });
        return;
    };

    try writeResponse(&req, arena_allocator, response);
}

/// 将整个请求体读入 `arena`，上限为 `max_bytes`。
///
/// 声明长度已超过上限时，在分配前返回 `error.PayloadTooLarge`，因此超大
/// 请求的客户端无法强制触发其所要求的分配。
fn readBody(req: *std.http.Server.Request, arena: Allocator, max_bytes: usize) ![]const u8 {
    if (req.head.content_length) |declared| {
        if (declared > max_bytes) return error.payload_too_large;
    }
    if (req.head.transfer_encoding == .none and
        (req.head.content_length == null or req.head.content_length.? == 0))
    {
        return &.{};
    }

    const body_reader = try req.readerExpectContinue(&.{});
    var body: std.ArrayListUnmanaged(u8) = .empty;
    var chunk: [4096]u8 = undefined;
    while (true) {
        // `readSliceShort` 在正常 EOF 时返回 0，不会返回错误；因此这里的
        // 错误一律是真实的读取失败，必须上抛而不是当成流结束。
        const read = try body_reader.readSliceShort(&chunk);
        if (read == 0) break;
        if (body.items.len + read > max_bytes) return error.payload_too_large;
        try body.appendSlice(arena, chunk[0..read]);
    }
    // 声明了长度却提前结束，说明连接被截断；不能把半个请求体交给处理器。
    // chunked 编码没有 content-length，跳过该检查。
    if (req.head.content_length) |declared| {
        if (body.items.len != declared) return error.unexpected_eof;
    }
    return body.items;
}

fn writeResponse(
    req: *std.http.Server.Request,
    a: Allocator,
    response: Response,
) !void {
    var res = response;
    defer res.deinit();

    switch (res.body) {
        .stream => |stream| {
            // 流式体的所有权在此处移交：先把 `res.body` 置空，否则外层
            // `res.deinit()` 会与内层 `defer stream.deinit()` 二次释放同一个
            // ByteStream（内层 defer 先执行，外层再对已释放对象调一次）。
            res.body = .empty;
            defer stream.deinit();
            var buffer: [4096]u8 = undefined;
            var body_writer = try req.respondStreaming(&buffer, .{
                .respond_options = .{
                    .status = statusOf(res.status),
                    .extra_headers = try headerList(a, res),
                    // std.http.BodyWriter 的 chunked flush 要等下一块才补 CRLF；
                    // SSE 用连接关闭定界，确保每个事件块立即写到 socket。
                    .transfer_encoding = .none,
                    .keep_alive = false,
                },
            });
            while (try stream.next()) |chunk| {
                try body_writer.writer.writeAll(chunk);
                // BodyWriter.flush 只刷新协议输出；小 SSE 块还停在 writer 缓冲。
                try body_writer.writer.flush();
                try body_writer.flush();
            }
            try body_writer.end();
        },
        else => {
            const bytes: []const u8 = switch (res.body) {
                .empty => "",
                .bytes => |slice| slice,
                .stream => unreachable,
            };
            try respondBytes(req, a, .{
                .status = res.status,
                .content_type = res.content_type,
                .headers = res.headers,
                .body = .{ .bytes = bytes },
                .no_store = res.no_store,
            });
        },
    }
}

fn respondBytes(
    req: *std.http.Server.Request,
    a: Allocator,
    response: Response,
) !void {
    const bytes = switch (response.body) {
        .empty => "",
        .bytes => |slice| slice,
        .stream => unreachable,
    };
    try req.respond(bytes, .{
        .status = statusOf(response.status),
        .extra_headers = try headerList(a, response),
        .keep_alive = response.status < 400,
    });
}

/// 先写 `content-type`，再写调用方的请求头，最后写缓存指令。调用方提供的
/// 同名请求头优先，因为它写在后面。
fn headerList(a: Allocator, response: Response) ![]const std.http.Header {
    var out: std.ArrayListUnmanaged(std.http.Header) = .empty;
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

fn statusOf(status: u16) std.http.Status {
    return @fromBackingInt(@intCast(status));
}

fn stripTarget(target: []const u8) []const u8 {
    if (std.mem.indexOfAny(u8, target, "?#")) |index| return target[0..index];
    return target;
}

/// 不含 `?` 和片段的原始查询串。
fn queryOf(target: []const u8) []const u8 {
    const start = std.mem.indexOfScalar(u8, target, '?') orelse return "";
    const rest = target[start + 1 ..];
    if (std.mem.indexOfScalar(u8, rest, '#')) |hash| return rest[0..hash];
    return rest;
}

/// 将 `host:port` 解析为 socket 层可以绑定的地址。
pub fn parseListen(listen: []const u8) !std.Io.net.IpAddress {
    var host_buf: [64]u8 = undefined;
    var port_buf: [8]u8 = undefined;
    const host = splitHost(listen, &host_buf);
    const port = try splitPort(listen, &port_buf);
    const ip4 = try std.Io.net.Ip4Address.parse(host, port);
    return .{ .ip4 = ip4 };
}

fn splitHost(listen: []const u8, buf: []u8) []const u8 {
    const index = std.mem.lastIndexOfScalar(u8, listen, ':') orelse {
        if (listen.len > buf.len) return buf[0..0];
        @memcpy(buf[0..listen.len], listen);
        return buf[0..listen.len];
    };
    if (index > buf.len) return buf[0..0];
    @memcpy(buf[0..index], listen[0..index]);
    return buf[0..index];
}

fn splitPort(listen: []const u8, buf: []u8) !u16 {
    const index = std.mem.lastIndexOfScalar(u8, listen, ':') orelse return 3000;
    const text = listen[index + 1 ..];
    if (text.len > buf.len) return error.NameTooLong;
    @memcpy(buf[0..text.len], text);
    return std.fmt.parseInt(u16, buf[0..text.len], 10);
}

test "解析监听主机与端口" {
    var host_buf: [64]u8 = undefined;
    var port_buf: [8]u8 = undefined;
    try std.testing.expectEqualStrings("127.0.0.1", splitHost("127.0.0.1:3000", &host_buf));
    try std.testing.expectEqual(@as(u16, 3000), try splitPort("127.0.0.1:3000", &port_buf));
}

test "解析监听地址" {
    const addr = try parseListen("127.0.0.1:3000");
    try std.testing.expectEqual(@as(u16, 3000), addr.getPort());
}

test "从路径中分离查询串与片段" {
    try std.testing.expectEqualStrings("/resource/abc", stripTarget("/resource/abc?full=1"));
    try std.testing.expectEqualStrings("full=1", queryOf("/resource/abc?full=1"));
    try std.testing.expectEqualStrings("", queryOf("/resource/abc"));
    try std.testing.expectEqualStrings("a=1", queryOf("/x?a=1#frag"));
}
