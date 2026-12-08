//! h3 服务端桥接：在 httpx 的 QUIC 与 HTTP/3 协议引擎上实现请求分发与
//! 流式响应。
//!
//! 代码改编自 httpx.zig `src/server/httpServer.zig` 的 HTTP/3 服务端
//! 部分（MIT，见 NOTICE），去掉路由器与中间件，只保留连接循环、请求状态
//! 与响应发送，并新增拉取式响应体。
//!
//! QUIC 总是带 TLS 1.3，因此本模块需要调用方提供证书与私钥。

const std = @import("std");
const httpx = @import("httpx");
const protocol = @import("protocol");

const Allocator = std.mem.Allocator;
/// 单次 H3 发送分片，避免大响应被 QUIC 窗口整体阻塞。
const pending_chunk_bytes: usize = 8 * 1024;
const quic_conn = httpx.protocols.quic.connection;
const quic_hs = httpx.protocols.quic.handshake;
const quic_packet = httpx.protocols.quic.packet;
const quic_transport = httpx.protocols.quic.transport;
const h3_conn = httpx.protocols.http3.connection;
const h3_qpack = httpx.protocols.http3.qpack;
const clock = httpx.common.clock;

/// 服务端身份：PEM 文本的证书链与私钥。
pub const TlsIdentity = struct {
    cert_pem: []const u8,
    key_pem: []const u8,
};

/// 单个请求体上限，超限返回 413。
pub const max_body_size: usize = 16 * 1024 * 1024;

/// HTTP/3 连接参数。
pub const ConnectionOptions = struct {
    /// 是否启用 Retry。
    retry: bool = false,
    /// 连接空闲上限（毫秒）。
    max_idle_ms: u64 = 30_000,
    /// 连接级流控窗口。
    initial_max_data: u64 = 1 << 20,
    /// 流级流控窗口（双向本地/远端、单向）。
    initial_max_stream_data_bidi_local: u64 = 65_535,
    initial_max_stream_data_bidi_remote: u64 = 65_535,
    initial_max_stream_data_uni: u64 = 65_535,
    /// 允许的并发流数。
    max_streams_bidi: u64 = 128,
    max_streams_uni: u64 = 128,
    /// UDP 负载上限。
    max_udp_payload: usize = 1472,
};

/// 每条请求流的状态。
const RequestState = struct {
    sid: u64,
    peer_text: [64]u8 = @splat(0),
    peer_len: usize = 0,
    /// 请求头字符串的副本，回调返回后仍有效。
    fields_arena: std.heap.ArenaAllocator,
    allocator: Allocator,
    /// 该流的 QPACK 发送状态；同一流的 DATA 帧必须用同一个实例编码。
    request_stream: h3_conn.RequestStream,
    /// 请求头字段（QPACK 解码结果）。
    fields: std.ArrayList(h3_qpack.FieldLine) = .empty,
    /// 请求体。
    body: std.ArrayList(u8) = .empty,
    /// 请求侧结束。
    done: bool = false,
    /// 已入队等待响应。
    queued: bool = false,
    /// 请求体超限。
    too_large: bool = false,
    /// 协议层失败。
    failed: bool = false,
    /// 响应体来源：拉取式流。
    response_stream: ?protocol.ByteStream = null,
    /// 已拉取但还没发完的块。
    response_chunk: ?[]u8 = null,
    response_chunk_offset: usize = 0,
    /// 整段响应待发送字节与偏移。
    pending_bytes: ?[]u8 = null,
    pending_offset: usize = 0,
    /// 响应头已发送。
    headers_sent: bool = false,
    /// 流式响应 context 可能引用的请求 arena。
    response_arena: ?*std.heap.ArenaAllocator = null,
    /// 响应体已结束。
    response_done: bool = false,
    /// 最后一帧因窗口阻塞，等待重试。
    end_pending: bool = false,

    fn deinit(self: *RequestState) void {
        self.fields.deinit(self.allocator);
        self.fields_arena.deinit();
        self.body.deinit(self.allocator);
        if (self.response_chunk) |chunk| self.allocator.free(chunk);
        if (self.pending_bytes) |bytes| self.allocator.free(bytes);
        if (self.response_stream) |*stream| stream.deinit();
        if (self.response_arena) |arena| {
            arena.deinit();
            self.allocator.destroy(arena);
        }
        self.allocator.destroy(self);
    }
};

/// 连接级簿记：把 QUIC 流事件分派到请求状态。
const RequestPump = struct {
    io: std.Io,
    allocator: Allocator,
    max_body: usize,
    h3: *h3_conn.Connection,
    requests: *std.AutoHashMap(u64, *RequestState),
    ready: *std.ArrayList(u64),
    last_activity_ms: *u64,
    peer: ?std.Io.net.IpAddress = null,
    err: ?anyerror = null,

    fn getOrCreate(self: *RequestPump, sid: u64) ?*RequestState {
        if (self.requests.get(sid)) |state| return state;

        const state = self.allocator.create(RequestState) catch {
            self.err = error.OutOfMemory;
            return null;
        };
        state.* = .{
            .sid = sid,
            .allocator = self.allocator,
            .fields_arena = std.heap.ArenaAllocator.init(self.allocator),
            .request_stream = self.h3.createRequestStream(sid),
        };
        if (self.peer) |peer_address| {
            state.peer_len = formatPeerIp(&state.peer_text, peer_address);
        }
        self.requests.put(sid, state) catch {
            state.deinit();
            self.err = error.OutOfMemory;
            return null;
        };

        return state;
    }

    fn queue(self: *RequestPump, state: *RequestState) void {
        if (state.queued) return;

        state.queued = true;
        self.ready.append(self.allocator, state.sid) catch {
            state.queued = false;
            self.err = error.OutOfMemory;
        };
    }

    fn onStream(ctx: ?*anyopaque, sid: u64, data: []const u8, fin: bool) void {
        const self: *RequestPump = @ptrCast(@alignCast(ctx.?));
        self.last_activity_ms.* = @intCast(clock.monotonicMillis(self.io));

        self.h3.feedQuic(sid, data, fin) catch {
            if (self.h3.takeStreamError()) |stream_error| {
                if (self.getOrCreate(stream_error.sid)) |state| {
                    state.failed = true;
                    self.queue(state);
                }
            }
            if (self.h3.takeFatalError() != null) self.err = error.ProtocolViolation;
            return;
        };

        if (self.h3.takeStreamError()) |stream_error| {
            if (self.getOrCreate(stream_error.sid)) |state| {
                state.failed = true;
                self.queue(state);
            }
        }

        self.h3.retryBlockedStreams();
        if (self.h3.takeFatalError() != null) self.err = error.ProtocolViolation;
    }

    fn onHeaders(ctx: ?*anyopaque, sid: u64, fields: []const h3_qpack.FieldLine, interim: bool) void {
        if (interim) return;

        const self: *RequestPump = @ptrCast(@alignCast(ctx.?));
        const state = self.getOrCreate(sid) orelse return;
        for (fields) |field| {
            const name = state.fields_arena.allocator().dupe(u8, field.name) catch {
                state.failed = true;
                return;
            };
            const value = state.fields_arena.allocator().dupe(u8, field.value) catch {
                state.failed = true;
                return;
            };
            state.fields.append(self.allocator, .{ .name = name, .value = value }) catch {
                state.failed = true;
                return;
            };
        }
    }

    fn onData(ctx: ?*anyopaque, sid: u64, data: []const u8) void {
        const self: *RequestPump = @ptrCast(@alignCast(ctx.?));
        const state = self.getOrCreate(sid) orelse return;
        if (state.too_large) return;

        if (data.len > self.max_body -| state.body.items.len) {
            state.too_large = true;
            state.body.clearRetainingCapacity();
            return;
        }

        state.body.appendSlice(self.allocator, data) catch {
            state.failed = true;
        };
    }

    fn onMessageEnd(ctx: ?*anyopaque, sid: u64) void {
        const self: *RequestPump = @ptrCast(@alignCast(ctx.?));
        const state = self.getOrCreate(sid) orelse return;
        state.done = true;
        self.queue(state);
    }

    fn onH3Error(ctx: ?*anyopaque, sid: u64, _: httpx.protocols.http3.frame.H3Error) void {
        const self: *RequestPump = @ptrCast(@alignCast(ctx.?));
        const state = self.getOrCreate(sid) orelse return;
        state.failed = true;
        self.queue(state);
    }

    fn onReset(ctx: ?*anyopaque, sid: u64, code: u64) void {
        const self: *RequestPump = @ptrCast(@alignCast(ctx.?));
        self.h3.onQuicReset(sid, code);
        const state = self.getOrCreate(sid) orelse return;
        state.failed = true;
        self.queue(state);
    }
};

fn formatPeerIp(buffer: *[64]u8, address: std.Io.net.IpAddress) usize {
    var writer: std.Io.Writer = .fixed(buffer);
    switch (address) {
        .ip4 => |ip4| {
            for (ip4.bytes, 0..) |octet, index| {
                if (index != 0) writer.writeAll(".") catch unreachable;
                writer.print("{d}", .{octet}) catch unreachable;
            }
        },
        .ip6 => |ip6| {
            const value = std.Io.net.Ip6Address.Unresolved{ .bytes = ip6.bytes, .interface_name = null };
            writer.print("{f}", .{value}) catch unreachable;
        },
    }
    return writer.buffered().len;
}

/// 在 UDP 端点上服务 HTTP/3 请求，直到端点关闭。
///
/// 端点与 TCP 监听共用端口号（RFC 9114 §3）。每条 QUIC 连接一个会话，
/// 会话内多路复用请求流；流式响应逐块发送。
///
/// `stop` 为真时线程在至多一个 feedPumped 量子（200ms）内退出并关闭
/// UDP 端点；在册的 QUIC 连接随端点一并废弃。
pub fn serve(
    a: Allocator,
    io: std.Io,
    stop: *std.atomic.Value(bool),
    options: protocol.Options,
    identity: TlsIdentity,
    udp_port: u16,
    connection_options: ConnectionOptions,
) !void {
    var placeholder = try quic_conn.Connection.init(a, io, .{ .role = .server });
    defer placeholder.deinit();

    var endpoint = try quic_transport.Endpoint.init(a, io, placeholder, .{ .port = udp_port });
    defer endpoint.deinit();

    var pump = quic_transport.Pump{};
    try pump.start(&endpoint, a);
    defer pump.stop();
    while (!stop.load(.acquire)) {
        // 单条连接失败（握手超时、对端重置）后继续接待下一个客户端：
        // UDP 端点长期存在，握手只是其中一次尝试。
        serveOneConnection(a, io, &endpoint, &pump, stop, options, identity, connection_options) catch |err| {
            switch (err) {
                error.HandshakeTimeout, error.HandshakeFailed => {
                    std.log.err("http3 握手失败：{s}", .{@errorName(err)});
                },
                else => return err,
            }
        };
    }
}

/// 开始一条新的 QUIC 连接：换上新连接状态，并清空上一条连接留下的路由。
///
/// 端点在多条 QUIC 连接之间复用，但上一条连接的对等地址会留在端点上。
/// 新客户端的源端口不同，`receiveFrom` 会把它当作地址迁移候选丢弃，
/// 于是握手只能等到超时。每次连接尝试都从空路由开始：首个数据报重新
/// 钉住本次连接的对等地址。
fn beginConnection(endpoint: *quic_transport.Endpoint, quic: *quic_conn.Connection) void {
    endpoint.peer = null;
    endpoint.candidatePeer = null;
    endpoint.conn = quic;
}

/// 服务一条 QUIC 连接：握手、HTTP/3 会话、请求分发。
fn serveOneConnection(
    a: Allocator,
    io: std.Io,
    endpoint: *quic_transport.Endpoint,
    pump: *quic_transport.Pump,
    stop: *std.atomic.Value(bool),
    options: protocol.Options,
    identity: TlsIdentity,
    connection_options: ConnectionOptions,
) !void {
    const old_conn = endpoint.conn;

    var quic = try quic_conn.Connection.init(a, io, .{
        .role = .server,
        .retry = connection_options.retry,
        .maxIdleMs = connection_options.max_idle_ms,
        .initialMaxData = connection_options.initial_max_data,
        .initialMaxStreamDataBidiLocal = connection_options.initial_max_stream_data_bidi_local,
        .initialMaxStreamDataBidiRemote = connection_options.initial_max_stream_data_bidi_remote,
        .initialMaxStreamDataUni = connection_options.initial_max_stream_data_uni,
        .initialMaxStreamsBidi = connection_options.max_streams_bidi,
        .initialMaxStreamsUni = connection_options.max_streams_uni,
        .maxUdpPayload = connection_options.max_udp_payload,
    });
    defer {
        quic.deinit();
        endpoint.conn = old_conn;
    }
    beginConnection(endpoint, quic);

    var handshake = quic_hs.Handshake.init(a, io, .{
        .role = .server,
        .certChainPem = identity.cert_pem,
        .privateKeyPem = identity.key_pem,
        .maxEarlyData = 0,
    });
    defer handshake.deinit();

    handshake.attach(quic);

    var h3 = h3_conn.Connection.init(a, .{ .role = .server });
    defer h3.deinit();

    var requests = std.AutoHashMap(u64, *RequestState).init(a);
    defer {
        var it = requests.valueIterator();
        while (it.next()) |state| state.*.deinit();
        requests.deinit();
    }

    var ready = std.ArrayList(u64).empty;
    defer ready.deinit(a);

    var last_activity_ms: u64 = @intCast(clock.monotonicMillis(io));
    var pump_ctx = RequestPump{
        .io = io,
        .allocator = a,
        .max_body = options.max_body_bytes,
        .h3 = &h3,
        .requests = &requests,
        .ready = &ready,
        .last_activity_ms = &last_activity_ms,
        .peer = endpoint.peer,
    };

    h3.cbs = .{
        .ctx = &pump_ctx,
        .onHeaders = RequestPump.onHeaders,
        .onData = RequestPump.onData,
        .onMessageEnd = RequestPump.onMessageEnd,
        .onH3Error = RequestPump.onH3Error,
        .onStreamReset = RequestPump.onReset,
    };
    quic.cbs = .{
        .ctx = &pump_ctx,
        .onStreamData = RequestPump.onStream,
        .onStreamReset = RequestPump.onReset,
    };

    // 等客户端 Initial：自行引导，100ms 一次轮询之间检查停止标志，
    // 无客户端时 stop 在 100ms 内生效。不能反复调 quic_hs.serve 切片：
    // 每次 serve 开头会把端点路由清空（conn.state 恒为 initial），boot
    // 消费 Initial 之后的客户端 Handshake 包会在下一片被当垃圾丢弃。
    var booted = false;
    while (!stop.load(.acquire) and !booted) {
        const d = (try pump.next(100)) orelse continue;
        defer pump.allocator.free(d.data);
        const parsed = quic_packet.parseLongHeader(d.data) catch continue;
        if (parsed.header.type != .initial) continue;
        quic.acceptInitial(parsed.header.dcid) catch |err| return err;
        _ = endpoint.receiveFrom(d.data, d.from, @intCast(clock.monotonicMillis(io))) catch continue;
        pump_ctx.peer = endpoint.peer;
        booted = true;
    }
    if (stop.load(.acquire)) return;

    // boot 之后的握手收尾交给一次完整的 serve：客户端已在交互，无停止
    // 检查点，握手进行中的连接上 stop 最迟 10s 生效。
    quic_hs.serve(.{
        .ep = endpoint,
        .pump = pump,
        .hs = &handshake,
        .deadlineMs = 10_000,
    }) catch |err| switch (err) {
        // 客户端在握手中途安静：放弃这条连接，外层循环接待下一个。
        error.HandshakeTimeout => return,
        else => return err,
    };

    const start_ms: u64 = @intCast(clock.monotonicMillis(io));
    try h3.sendControl(quic, start_ms);
    try h3.sendQpackPrefixes(quic, start_ms);
    _ = try endpoint.flush(null);

    while (true) {
        // 服务端停止：立即放弃这条连接，让外层循环退出并关闭端点。
        if (stop.load(.acquire)) return;

        const now_ms: u64 = @intCast(clock.monotonicMillis(io));

        // 没有活跃流且长时间空闲时结束这条连接，让端点接待下一个客户端。
        if (requests.count() == 0 and now_ms -| last_activity_ms > 30_000) return;
        if (now_ms -| start_ms > 300_000) return;

        try quic_hs.feedPumped(.{
            .ep = endpoint,
            .pump = pump,
            .quantumMs = 200,
            .nowMs = now_ms,
        });
        if (pump_ctx.err) |err| return err;

        if (quic.state == .closing) {
            _ = endpoint.flush(null) catch {};
            return;
        }
        if (quic.state == .draining or quic.state == .closed) return;

        try h3.pumpQpack(quic, now_ms);
        _ = try endpoint.flush(null);

        // 处理已完整的请求。
        while (ready.items.len > 0) {
            const sid = ready.orderedRemove(0);
            const state = requests.get(sid) orelse continue;
            _ = requests.remove(sid);

            if (state.too_large) {
                h3.resetStream(quic, sid, .requestRejected, now_ms) catch {};
                h3.discardRequestStream(sid);
                state.deinit();
                continue;
            }
            if (state.failed) {
                h3.resetStream(quic, sid, .internalError, now_ms) catch {};
                h3.discardRequestStream(sid);
                state.deinit();
                continue;
            }
            if (!state.done) {
                state.queued = false;
                continue;
            }

            const outcome = dispatchRequest(a, io, &h3, quic, state, options) catch |err| {
                h3.resetStream(quic, sid, .internalError, now_ms) catch {};
                h3.discardRequestStream(sid);
                state.deinit();
                if (err == error.OutOfMemory) return err;
                continue;
            };

            // 流式响应留在连接里，由 drainStreams 继续推进。
            if (outcome == .streaming) {
                requests.put(sid, state) catch {
                    state.deinit();
                    return error.OutOfMemory;
                };
            } else {
                state.deinit();
            }
        }

        // 发送仍在推进的流式响应。
        try drainStreams(&h3, quic, &requests, now_ms);
    }
}

/// 一次请求的响应去向。
const DispatchOutcome = enum { complete, streaming };

/// 为一条完整请求生成响应头，并决定响应体是整段字节还是流。
fn dispatchRequest(
    a: Allocator,
    io: std.Io,
    h3: *h3_conn.Connection,
    quic: *quic_conn.Connection,
    state: *RequestState,
    options: protocol.Options,
) !DispatchOutcome {
    const arena = try a.create(std.heap.ArenaAllocator);
    arena.* = std.heap.ArenaAllocator.init(a);
    var arena_owned = false;
    defer if (!arena_owned) {
        arena.deinit();
        a.destroy(arena);
    };
    const arena_allocator = arena.allocator();

    var method: []const u8 = "GET";
    var path: []const u8 = "/";
    var authority: ?[]const u8 = null;
    var saw_host = false;

    var header_count: usize = 0;
    const headers = try arena_allocator.alloc(protocol.Header, state.fields.items.len + 1);
    for (state.fields.items) |field| {
        if (std.mem.eql(u8, field.name, ":method")) {
            method = field.value;
        } else if (std.mem.eql(u8, field.name, ":path")) {
            path = field.value;
        } else if (std.mem.eql(u8, field.name, ":authority")) {
            authority = field.value;
        } else if (!std.mem.startsWith(u8, field.name, ":")) {
            if (std.mem.eql(u8, field.name, "host")) saw_host = true;
            headers[header_count] = .{ .name = field.name, .value = field.value };
            header_count += 1;
        }
    }

    // 没有显式 host 时用 :authority 补齐，与 HTTP/1 的形态一致。
    if (!saw_host) {
        if (authority) |value| {
            headers[header_count] = .{ .name = "host", .value = value };
            header_count += 1;
        }
    }

    var clean_path = path;
    if (std.mem.indexOfAny(u8, clean_path, "?#")) |index| clean_path = clean_path[0..index];

    var query: []const u8 = "";
    if (std.mem.indexOfScalar(u8, path, '?')) |index| {
        var part = path[index + 1 ..];
        if (std.mem.indexOfScalar(u8, part, '#')) |hash| part = part[0..hash];
        query = part;
    }

    const request = protocol.Request{
        .method = method,
        .path = clean_path,
        .query = query,
        .headers = headers[0..header_count],
        .body = state.body.items,
        .scheme = "https",
        .peer = state.peer_text[0..state.peer_len],
    };

    if (options.metrics) |metrics| {
        _ = metrics.requests_total.fetchAdd(1, .monotonic);
    }

    var response = try options.handle(arena_allocator, request);
    defer response.deinit();

    var response_headers = std.ArrayList(h3_qpack.FieldLine).empty;
    defer response_headers.deinit(arena_allocator);

    var status_buf: [8]u8 = undefined;
    const status_text = std.fmt.bufPrint(&status_buf, "{d}", .{response.status}) catch "500";
    try response_headers.append(arena_allocator, .{ .name = ":status", .value = status_text });

    for (response.headers) |header| {
        if (header.name.len == 0 or header.name[0] == ':') continue;
        if (std.ascii.eqlIgnoreCase(header.name, "content-length") or
            std.ascii.eqlIgnoreCase(header.name, "connection") or
            std.ascii.eqlIgnoreCase(header.name, "keep-alive") or
            std.ascii.eqlIgnoreCase(header.name, "proxy-connection") or
            std.ascii.eqlIgnoreCase(header.name, "transfer-encoding") or
            std.ascii.eqlIgnoreCase(header.name, "upgrade"))
        {
            continue;
        }
        try response_headers.append(arena_allocator, .{ .name = header.name, .value = header.value });
    }
    if (response.content_type) |content_type| {
        try response_headers.append(arena_allocator, .{ .name = "content-type", .value = content_type });
    }
    if (response.cacheControl()) |header| {
        try response_headers.append(arena_allocator, .{ .name = header.name, .value = header.value });
    }

    const head = try state.request_stream.buildResponseHeaders(response.status, response_headers.items);
    defer a.free(head);

    const now_ms: u64 = @intCast(clock.monotonicMillis(io));
    try h3.pumpQpack(quic, now_ms);

    switch (response.body) {
        .empty => {
            state.pending_bytes = try a.dupe(u8, head);
            state.pending_offset = 0;
            state.headers_sent = true;
            return .streaming;
        },
        .bytes => |bytes| {
            const data = try state.request_stream.buildData(bytes);
            defer a.free(data);

            const wire = try a.alloc(u8, head.len + data.len);
            @memcpy(wire[0..head.len], head);
            @memcpy(wire[head.len..], data);
            state.pending_bytes = wire;
            state.pending_offset = 0;
            state.headers_sent = true;
            return .streaming;
        },
        .stream => |stream| {
            // 流式响应：先发头（不带 content-length），再逐块发 DATA。
            // 流的所有权移交给 state；置空避免 defer response.deinit
            // 与 state.deinit 对同一 ByteStream 二次释放。
            try h3.sendStreamBytes(quic, state.sid, head, false, now_ms);
            state.headers_sent = true;
            state.response_stream = stream;
            state.response_arena = arena;
            arena_owned = true;
            response.body = .empty;
            return .streaming;
        },
    }
}

/// 推进仍在发送中的流式响应。
fn drainStreams(
    h3: *h3_conn.Connection,
    quic: *quic_conn.Connection,
    requests: *std.AutoHashMap(u64, *RequestState),
    now_ms: u64,
) !void {
    var ids = std.ArrayList(u64).empty;
    defer ids.deinit(requests.allocator);

    var it = requests.valueIterator();
    while (it.next()) |state| {
        if (state.*.headers_sent and !state.*.response_done) try ids.append(requests.allocator, state.*.sid);
    }

    for (ids.items) |sid| {
        const state = requests.get(sid) orelse continue;

        // 整段响应按窗口可承受的分片推进，SendBlocked 时下一轮重试。
        if (state.pending_bytes) |wire| {
            const remaining = wire[state.pending_offset..];
            const send_len = @min(remaining.len, pending_chunk_bytes);
            const last = state.pending_offset + send_len == wire.len;

            h3.sendStreamBytes(quic, sid, remaining[0..send_len], last, now_ms) catch |err| {
                if (err == error.SendBlocked) continue;
                return err;
            };
            state.pending_offset += send_len;

            if (last) {
                requests.allocator.free(wire);
                state.pending_bytes = null;
                state.pending_offset = 0;
                state.response_done = true;
                h3.discardRequestStream(sid);
                _ = requests.remove(sid);
                state.deinit();
            }
            continue;
        }

        // 先发完上一块的剩余部分。
        if (state.response_chunk) |chunk| {
            const remaining = chunk[state.response_chunk_offset..];
            if (remaining.len > 0) {
                const data = state.request_stream.buildData(remaining) catch |err| {
                    if (err == error.SendBlocked) continue;
                    return err;
                };
                defer requests.allocator.free(data);

                h3.sendStreamBytes(quic, sid, data, false, now_ms) catch |err| {
                    if (err == error.SendBlocked) continue;
                    return err;
                };
                state.response_chunk_offset += remaining.len;
            }
            if (state.response_chunk_offset >= chunk.len) {
                requests.allocator.free(chunk);
                state.response_chunk = null;
                state.response_chunk_offset = 0;
            } else {
                continue;
            }
        }

        if (state.end_pending) {
            h3.sendStreamBytes(quic, sid, "", true, now_ms) catch |err| {
                if (err == error.SendBlocked) continue;
                return err;
            };
            state.end_pending = false;
            state.response_done = true;
            h3.discardRequestStream(sid);
            _ = requests.remove(sid);
            state.deinit();
            continue;
        }

        const stream = state.response_stream orelse {
            state.response_done = true;
            h3.discardRequestStream(sid);
            _ = requests.remove(sid);
            state.deinit();
            continue;
        };

        const next_chunk = stream.next() catch |err| {
            // 流本身出错：结束这条流。
            stream.deinit();
            state.response_stream = null;
            state.response_done = true;
            h3.sendStreamBytes(quic, sid, "", true, now_ms) catch {};
            h3.discardRequestStream(sid);
            _ = requests.remove(sid);
            state.deinit();
            return err;
        };

        const chunk = next_chunk orelse {
            stream.deinit();
            state.response_stream = null;
            h3.sendStreamBytes(quic, sid, "", true, now_ms) catch |err| {
                if (err == error.SendBlocked) {
                    state.end_pending = true;
                    continue;
                }
                return err;
            };
            state.response_done = true;
            h3.discardRequestStream(sid);
            _ = requests.remove(sid);
            state.deinit();
            continue;
        };

        if (chunk.len == 0) continue;

        // 借用只在下次 next() 前有效，复制后再发送。
        const owned = try requests.allocator.dupe(u8, chunk);
        const data = state.request_stream.buildData(owned) catch |err| {
            requests.allocator.free(owned);
            if (err == error.SendBlocked) continue;
            return err;
        };
        defer requests.allocator.free(data);

        h3.sendStreamBytes(quic, sid, data, false, now_ms) catch |err| {
            if (err == error.SendBlocked) {
                // 窗口或拥塞阻塞：保留这一块，下一轮重试。
                state.response_chunk = owned;
                state.response_chunk_offset = 0;
                continue;
            }
            // 非 SendBlocked 失败：块尚无归属，先释放再传播。
            requests.allocator.free(owned);
            return err;
        };
        requests.allocator.free(owned);
    }
}

test "HTTP/3：新连接开始后，第二个客户端的数据报不再被当作地址迁移丢弃" {
    const a = std.testing.allocator;

    var placeholder = try quic_conn.Connection.init(a, std.testing.io, .{ .role = .server });
    defer placeholder.deinit();
    var endpoint = try quic_transport.Endpoint.init(a, std.testing.io, placeholder, .{});
    defer endpoint.deinit();

    const first = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 40001);
    const second = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 40002);

    // 第一条连接建立后，端点记住了该客户端的源地址。
    endpoint.peer = first;

    // 新连接开始：生产路径经由 beginConnection 换上新连接并清空路由。
    var quic = try quic_conn.Connection.init(a, std.testing.io, .{ .role = .server });
    defer quic.deinit();
    beginConnection(&endpoint, quic);

    // 新客户端的数据报必须被路由，而不是被当成地址迁移候选丢弃：
    // 被丢弃时握手只能等到超时，客户端表现为连不上。
    const routed = endpoint.receiveFrom(&.{}, second, 0) catch false;
    try std.testing.expect(routed);
    try std.testing.expectEqual(second, endpoint.peer.?);
}
