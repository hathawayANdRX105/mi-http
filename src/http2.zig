const std = @import("std");
const protocol = @import("protocol.zig");
const session_mod = @import("http2_session.zig");

/// h2 —— HTTP/2 传输桥接（当前 h2c prior knowledge，后续 TLS-ALPN）。
///
/// 协议引擎（Session、HPACK、帧、流控）来自 httpx；连接循环与流式
/// 响应出口在旁边的 `http2_session.zig` 中自维护，请求与响应直接使用
/// `protocol` 词汇。每个请求都走与 HTTP/1.1 路径相同的
/// `protocol.Handler`，两个协议版本共享同一套分派。
///
/// 线程模型：`serveStream` 是阻塞的单连接循环；调用方负责每连接一线程。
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
    try session_mod.serveStream(a, .{
        .ctx = &sock,
        .readFn = SocketIo.read,
        .writeAllFn = SocketIo.writeAll,
    }, .{
        .handler = options.handler,
        .max_body_size = options.max_body_bytes,
    }, peer, "");
}

test "检测 HTTP/2 前导字节" {
    try std.testing.expect(isH2Preface(h2_preface));
    try std.testing.expect(isH2Preface(h2_preface ++ "extra bytes"));
    try std.testing.expect(!isH2Preface("GET /resource HTTP/1.1\r\n"));
    try std.testing.expect(!isH2Preface("PRI * HTTP/2.0")); // 截断
    try std.testing.expect(!isH2Preface(""));
}
