const std = @import("std");
const protocol = @import("protocol");
const httpx = @import("httpx");

/// h2 —— HTTP/2 传输桥接（当前 h2c prior knowledge，后续 TLS-ALPN）。
///
/// 协议引擎（Session、HPACK、帧、流控）来自 httpx；会话循环、每流状态
/// 与流式响应出口在本文件自维护，请求与响应直接使用 `protocol` 词汇。
/// 每个请求都走与 HTTP/1.1 路径相同的 `protocol.Handler`，两个协议
/// 版本共享同一套分派。
///
/// 线程模型：连接循环阻塞在单连接上；调用方负责每连接一线程。
const Session = httpx.protocols.http2.Session;
const hpack = httpx.protocols.http2.hpack;
const Allocator = std.mem.Allocator;

pub const max_body_size: usize = 16 * 1024;

/// socket（或测试通道）适配成会话循环需要的读写端口。
///
/// 与 [`protocol.ByteStream`]（响应体流，pull 式）区分：这里是传输侧的
/// 读写对。
pub const StreamIo = struct {
    ctx: ?*anyopaque,
    readFn: *const fn (ctx: ?*anyopaque, buf: []u8) anyerror!usize,
    writeAllFn: *const fn (ctx: ?*anyopaque, bytes: []const u8) anyerror!void,

    pub fn read(self: StreamIo, buf: []u8) !usize {
        return self.readFn(self.ctx, buf);
    }

    pub fn writeAll(self: StreamIo, bytes: []const u8) !void {
        return self.writeAllFn(self.ctx, bytes);
    }
};

pub const ServerOptions = struct {
    dispatcher: protocol.RequestDispatcher,
    max_body_size: usize = max_body_size,
};

/// 每条流的状态。
const ServerStream = struct {
    sid: u31,
    allocator: Allocator,
    /// 每流独立 arena：多路复用下不能用连接级 arena，否则后一个请求
    /// reset 会把前一个流仍在使用的对象释放掉。
    arena: std.heap.ArenaAllocator,
    method: std.ArrayList(u8) = .empty,
    path: std.ArrayList(u8) = .empty,
    authority: std.ArrayList(u8) = .empty,
    hdrs: std.ArrayList(protocol.Header) = .empty,
    body: std.ArrayList(u8) = .empty,
    headersSeen: bool = false,
    requestEnded: bool = false,
    tooLarge: bool = false,
    responsePending: bool = false,
    /// 整段字节响应，按 offset 发送。
    respBody: ?[]u8 = null,
    respOffset: usize = 0,
    /// 流式响应源，由本结构持有。
    respStream: ?protocol.ByteStream = null,
    /// 已经拉取但还没发完的块，sendData 可能只发一部分。
    respChunk: ?[]u8 = null,
    respChunkOffset: usize = 0,
    /// 发送窗口耗尽，必须等 WINDOW_UPDATE 才能继续。
    windowBlocked: bool = false,

    fn deinit(self: *ServerStream) void {
        self.method.deinit(self.allocator);
        self.path.deinit(self.allocator);
        self.authority.deinit(self.allocator);

        for (self.hdrs.items) |h| {
            self.allocator.free(h.name);
            self.allocator.free(h.value);
        }
        self.hdrs.deinit(self.allocator);
        self.body.deinit(self.allocator);

        if (self.respBody) |b| self.allocator.free(b);
        if (self.respChunk) |b| self.allocator.free(b);
        if (self.respStream) |*stream| stream.deinit();
        self.arena.deinit();

        self.allocator.destroy(self);
    }
};

/// 连接级簿记。
const ConnectionState = struct {
    allocator: Allocator,
    session: *Session,
    options: ServerOptions,
    /// 对端 socket 地址文本；由入口从 TCP 连接带上。
    peer: []const u8 = "",
    streams: std.AutoHashMap(u31, *ServerStream),
    ready: std.ArrayList(u31) = .empty,

    fn deinit(self: *ConnectionState) void {
        var it = self.streams.valueIterator();
        while (it.next()) |sp| sp.*.deinit();

        self.streams.deinit();
        self.ready.deinit(self.allocator);
    }

    fn getOrCreate(self: *ConnectionState, sid: u31) !*ServerStream {
        if (self.streams.get(sid)) |st| return st;

        const st = try self.allocator.create(ServerStream);
        errdefer self.allocator.destroy(st);
        st.* = .{
            .sid = sid,
            .allocator = self.allocator,
            .arena = std.heap.ArenaAllocator.init(self.allocator),
        };
        try self.streams.put(sid, st);

        return st;
    }

    fn remove(self: *ConnectionState, sid: u31) void {
        if (self.streams.fetchRemove(sid)) |kv| kv.value.deinit();
    }

    /// 是否还有不需要等 WINDOW_UPDATE 就能发送的响应数据。
    ///
    /// 流式响应由本进程的事件源驱动，拉取一块就可以继续写；窗口耗尽
    /// 的流必须回到 read 等客户端确认。
    fn hasSendable(self: *ConnectionState) bool {
        var it = self.streams.valueIterator();
        while (it.next()) |sp| {
            if (!sp.*.responsePending) continue;
            if (sp.*.windowBlocked) continue;
            if (sp.*.respChunk != null) return true;
            if (sp.*.respStream != null) return true;
        }

        return false;
    }
};

fn appendCopiedHeader(a: Allocator, list: *std.ArrayList(protocol.Header), name: []const u8, value: []const u8) !void {
    const owned_name = try a.dupe(u8, name);
    errdefer a.free(owned_name);

    const owned_value = try a.dupe(u8, value);
    errdefer a.free(owned_value);

    try list.append(a, .{ .name = owned_name, .value = owned_value });
}

fn svrOnHeaders(ctx: ?*anyopaque, sid: u31, flds: []hpack.HeaderField, endStream: bool) anyerror!void {
    const s: *ConnectionState = @ptrCast(@alignCast(ctx.?));
    const st = try s.getOrCreate(sid);
    if (st.headersSeen) return;

    st.headersSeen = true;
    for (flds) |f| {
        if (std.mem.eql(u8, f.name, ":method")) {
            try st.method.appendSlice(s.allocator, f.value);
        } else if (std.mem.eql(u8, f.name, ":path")) {
            try st.path.appendSlice(s.allocator, f.value);
        } else if (std.mem.eql(u8, f.name, ":authority")) {
            try st.authority.appendSlice(s.allocator, f.value);
        } else if (f.name.len > 0 and f.name[0] == ':') {
            // :scheme 由传输层隐含。
        } else {
            try appendCopiedHeader(s.allocator, &st.hdrs, f.name, f.value);
        }
    }

    if (st.authority.items.len > 0) {
        var has_host = false;
        for (st.hdrs.items) |h| {
            if (std.ascii.eqlIgnoreCase(h.name, "host")) {
                has_host = true;
                break;
            }
        }
        if (!has_host) try appendCopiedHeader(s.allocator, &st.hdrs, "host", st.authority.items);
    }

    if (endStream) try markReady(s, sid);
}

fn svrOnData(ctx: ?*anyopaque, sid: u31, data: []const u8) anyerror!void {
    const s: *ConnectionState = @ptrCast(@alignCast(ctx.?));
    const st = try s.getOrCreate(sid);
    if (st.tooLarge) return;

    if (data.len > s.options.max_body_size -| st.body.items.len) {
        st.tooLarge = true;
        st.body.clearRetainingCapacity();
        return;
    }

    try st.body.appendSlice(s.allocator, data);
}

fn svrOnStreamEnd(ctx: ?*anyopaque, sid: u31) anyerror!void {
    const s: *ConnectionState = @ptrCast(@alignCast(ctx.?));
    const st = try s.getOrCreate(sid);
    st.requestEnded = true;

    try markReady(s, sid);
}

fn svrOnReset(ctx: ?*anyopaque, sid: u31, _: u32) void {
    const s: *ConnectionState = @ptrCast(@alignCast(ctx.?));
    s.remove(sid);
}

fn markReady(s: *ConnectionState, sid: u31) !void {
    const st = try s.getOrCreate(sid);
    if (!st.requestEnded) return;

    for (s.ready.items) |existing| {
        if (existing == sid) return;
    }

    try s.ready.append(s.allocator, sid);
}

/// 在已建立的连接上服务 h2 请求，直到关闭或 GOAWAY。
///
/// `initial` 是调用方已经读到的字节（例如协议嗅探读入的前言）。
pub fn serveStream(allocator: Allocator, io: StreamIo, options: ServerOptions, peer: []const u8, initial: []const u8) !void {
    var session = try Session.init(allocator, .server, .{});
    defer session.deinit();

    try session.startHandshake();
    io.writeAll(session.outbound.items) catch return error.WriteFailed;
    session.outbound.clearRetainingCapacity();

    var conn_state = ConnectionState{
        .allocator = allocator,
        .session = &session,
        .options = options,
        .peer = peer,
        .streams = std.AutoHashMap(u31, *ServerStream).init(allocator),
    };
    defer conn_state.deinit();

    session.cbs = .{
        .ctx = &conn_state,
        .onHeaders = svrOnHeaders,
        .onData = svrOnData,
        .onStreamEnd = svrOnStreamEnd,
        .onReset = svrOnReset,
    };

    if (initial.len > 0) {
        session.feed(initial) catch |err| {
            try flushOutbound(&session, io);
            return err;
        };
    }

    var buf: [16 * 1024]u8 = undefined;
    while (!session.closed) {
        // 1. 对请求已完整的流生成响应。
        try dispatchReady(&conn_state);

        // 2. 按窗口发送排队的响应体。
        try drainResponses(&conn_state);

        // 3. 刷新控制帧（SETTINGS ACK、WINDOW_UPDATE、RST）。
        try flushOutbound(&session, io);

        // 4. 还有可以立即发送的数据时继续发送，不要阻塞在 read。
        if (conn_state.hasSendable()) continue;

        // 5. 继续读取。
        const n = io.read(&buf) catch break;
        if (n == 0) break;

        session.feed(buf[0..n]) catch |err| {
            // 协议违规会排队 GOAWAY，先把它发出去。
            try flushOutbound(&session, io);
            return err;
        };
    }
}

fn flushOutbound(session: *Session, io: StreamIo) !void {
    if (session.outbound.items.len == 0) return;

    io.writeAll(session.outbound.items) catch return error.WriteFailed;
    session.outbound.clearRetainingCapacity();
}

/// 为每个请求已完整的流生成响应头。
fn dispatchReady(state: *ConnectionState) !void {
    while (state.ready.items.len > 0) {
        const sid = state.ready.orderedRemove(0);
        const st = state.streams.get(sid) orelse continue;
        if (st.responsePending) continue;

        var resp: protocol.Response = undefined;
        if (st.tooLarge) {
            resp = .{ .status = 413 };
        } else {
            _ = st.arena.reset(.retain_capacity);
            const target = st.path.items;
            const query_index = std.mem.indexOfScalar(u8, target, '?');
            const path = if (query_index) |index| target[0..index] else target;
            const query = if (query_index) |index| target[index + 1 ..] else "";
            const request = protocol.Request{
                .method = st.method.items,
                .path = path,
                .query = query,
                .headers = st.hdrs.items,
                .body = st.body.items,
                .peer = state.peer,
            };
            resp = state.options.dispatcher.handle(st.arena.allocator(), request) catch .{ .status = 500 };
        }
        defer resp.deinit();

        const is_head = std.mem.eql(u8, st.method.items, "HEAD");
        const is_connect = std.mem.eql(u8, st.method.items, "CONNECT");

        if (resp.status < 200 or resp.status > 599) resp.status = 500;

        const status_allows_body = resp.status != 204 and resp.status != 205 and resp.status != 304;
        const connect_tunnel = is_connect and resp.status < 300;

        var fields = std.ArrayList(hpack.HeaderField).empty;
        defer fields.deinit(state.allocator);

        var status_buf: [8]u8 = undefined;
        const status_str = std.fmt.bufPrint(&status_buf, "{d}", .{resp.status}) catch "500";
        try fields.append(state.allocator, .{ .name = ":status", .value = status_str });

        const send_body = status_allows_body and !is_head and !connect_tunnel;
        const has_stream = resp.body == .stream;

        if (send_body and !has_stream) {
            var length_buf: [20]u8 = undefined;
            const body_len = switch (resp.body) {
                .bytes => |bytes| bytes.len,
                else => 0,
            };
            const length = length_buf[0..std.fmt.printInt(&length_buf, body_len, 10, .lower, .{})];
            try fields.append(state.allocator, .{ .name = "content-length", .value = length });
        }

        if (resp.content_type) |content_type| {
            try fields.append(state.allocator, .{ .name = "content-type", .value = content_type });
        }
        for (resp.headers) |h| try appendResponseHeader(state, &fields, h);
        if (resp.cacheControl()) |header| {
            try fields.append(state.allocator, .{ .name = header.name, .value = header.value });
        }
        if (!send_body) {
            try state.session.sendHeaders(sid, fields.items, true);
            resp.deinit();
            state.remove(sid);
            continue;
        }

        const body_empty = responseBodyIsEmpty(resp);
        try state.session.sendHeaders(sid, fields.items, body_empty);
        if (body_empty) {
            state.remove(sid);
            continue;
        }
        st.responsePending = true;

        switch (resp.body) {
            .stream => |stream| {
                // 流的所有权移交给传输层；置空避免重复 deinit。
                st.respStream = stream;
                resp.body = .empty;
            },
            .bytes => |bytes| {
                // handler 的缓冲可能是 arena，发送前复制一份。
                st.respBody = try state.allocator.dupe(u8, bytes);
                st.respOffset = 0;
            },
            .empty => {},
        }
    }
}

/// 追加一个响应头，丢弃服务端自管的字段。
fn appendResponseHeader(state: *ConnectionState, fields: *std.ArrayList(hpack.HeaderField), h: protocol.Header) !void {
    if (h.name.len == 0) return;
    if (h.name[0] == ':') return;
    if (std.ascii.eqlIgnoreCase(h.name, "content-length")) return;
    if (std.ascii.eqlIgnoreCase(h.name, "connection")) return;
    if (std.ascii.eqlIgnoreCase(h.name, "transfer-encoding")) return;
    if (std.ascii.eqlIgnoreCase(h.name, "keep-alive")) return;
    if (std.ascii.eqlIgnoreCase(h.name, "upgrade")) return;
    if (std.ascii.eqlIgnoreCase(h.name, "proxy-connection")) return;

    try fields.append(state.allocator, .{ .name = h.name, .value = h.value });
}

/// 响应是否没有需要发送的 body 字节。
fn responseBodyIsEmpty(response: protocol.Response) bool {
    return switch (response.body) {
        .empty => true,
        .bytes => |bytes| bytes.len == 0,
        .stream => false,
    };
}

/// 按流量控制窗口发送响应体。
///
/// `sendData` 返回实际发送字节数；0 表示窗口耗尽，需要等客户端的
/// WINDOW_UPDATE，因此保留状态回到会话循环继续读帧。
fn drainResponses(state: *ConnectionState) !void {
    // 迭代中删除会破坏 AutoHashMap 的迭代器，先收集 sid。
    var ids = std.ArrayList(u31).empty;
    defer ids.deinit(state.allocator);

    var it = state.streams.valueIterator();
    while (it.next()) |sp| {
        if (sp.*.responsePending) try ids.append(state.allocator, sp.*.sid);
    }

    for (ids.items) |sid| {
        const st = state.streams.get(sid) orelse continue;

        if (st.respStream) |*stream| {
            // 先发完上一块未发送的剩余部分。
            if (st.respChunk) |chunk| {
                const n = try state.session.sendData(sid, chunk[st.respChunkOffset..], false);
                st.respChunkOffset += n;
                st.windowBlocked = n == 0;
                if (n == 0) continue;

                if (st.respChunkOffset >= chunk.len) {
                    state.allocator.free(chunk);
                    st.respChunk = null;
                    st.respChunkOffset = 0;
                }
            }
            if (st.respChunk != null) continue;

            const next_chunk = stream.next() catch {
                // 流本身出错：RST 这条流并继续服务其他多路复用流，
                // 终止整条连接会丢弃与之无关的流。
                stream.deinit();
                st.respStream = null;
                _ = state.session.sendData(sid, "", true) catch {};
                state.remove(sid);
                continue;
            };

            if (next_chunk) |data| {
                if (data.len == 0) continue;

                // 块的借用只在下次 next() 前有效，复制后再分片发送。
                const owned = try state.allocator.dupe(u8, data);
                st.respChunk = owned;
                st.respChunkOffset = 0;

                const n = try state.session.sendData(sid, owned, false);
                st.respChunkOffset += n;
                st.windowBlocked = n == 0;
                if (st.respChunkOffset >= owned.len) {
                    state.allocator.free(owned);
                    st.respChunk = null;
                    st.respChunkOffset = 0;
                }
                continue;
            }

            // 流结束：空 DATA 帧带 END_STREAM。
            stream.deinit();
            st.respStream = null;
            _ = try state.session.sendData(sid, "", true);
            state.remove(sid);
            continue;
        }

        const body = st.respBody orelse continue;
        if (st.respOffset >= body.len) {
            state.allocator.free(body);
            st.respBody = null;
            state.remove(sid);
            continue;
        }

        const n = try state.session.sendData(sid, body[st.respOffset..], true);
        st.respOffset += n;
        st.windowBlocked = n == 0;
        if (n == 0) continue;

        if (st.respOffset >= body.len) {
            state.allocator.free(body);
            st.respBody = null;
            state.remove(sid);
        }
    }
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
    try serveStream(a, .{
        .ctx = &sock,
        .readFn = SocketIo.read,
        .writeAllFn = SocketIo.writeAll,
    }, .{
        .dispatcher = options.dispatcher(),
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

test "空响应体应直接结束 HTTP/2 流" {
    try std.testing.expect(responseBodyIsEmpty(.{ .body = .empty }));
    try std.testing.expect(responseBodyIsEmpty(.{ .body = .{ .bytes = "" } }));
    try std.testing.expect(!responseBodyIsEmpty(.{ .body = .{ .bytes = "x" } }));
    const probe: protocol.ByteStream = undefined;
    try std.testing.expect(!responseBodyIsEmpty(.{ .body = .{ .stream = probe } }));
}
