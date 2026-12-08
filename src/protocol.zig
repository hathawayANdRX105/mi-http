//! 服务循环与两个协议桥共享的传输词汇表。
//!
//! 仅依赖 `http_serve -> httpx`：处理器由调用方注入，因此这里不出现
//! 任何应用词汇。请求字符串借用连接的请求 arena，仅在一次
//! 处理器调用期间有效。

const std = @import("std");

const Allocator = std.mem.Allocator;

pub const Header = struct {
    name: []const u8,
    value: []const u8,
};

/// 已解码的请求，仅在一次 [`Handler.handle`] 调用期间有效。
pub const Request = struct {
    method: []const u8,
    path: []const u8,
    query: []const u8 = "",
    headers: []const Header = &.{},
    body: []const u8 = "",
    /// 请求目标的 scheme，用于隔离共享缓存键。
    scheme: []const u8 = "http",
    /// 对端 IP 文本，传输层无法提供时为空。
    peer: []const u8 = "",
    /// 请求开始与响应完成的单调时钟纳秒数。
    received_at_ns: u64 = 0,
    finished_at_ns: u64 = 0,
    /// 请求开始与响应完成的真实时钟纳秒数。
    received_at_wall_ns: i128 = 0,
    finished_at_wall_ns: i128 = 0,

    pub fn header(self: *const Request, name: []const u8) ?[]const u8 {
        for (self.headers) |entry| {
            if (std.ascii.eqlIgnoreCase(entry.name, name)) return entry.value;
        }
        return null;
    }
};

fn ByteStreamImpl(comptime T: type) type {
    return struct {
        fn next(context: *anyopaque) anyerror!?[]const u8 {
            const self: *T = @ptrCast(@alignCast(context));
            return self.next();
        }
        fn deinit(context: *anyopaque) void {
            const self: *T = @ptrCast(@alignCast(context));
            self.deinit();
        }
    };
}

/// 拉取式响应体。返回的块在下次调用前均为借用，因此传输层必须在再次
/// 拉取前完成写入。
///
/// 形状保持通用：调用方可在自己的流类型之间转换，而无需本模块指名
/// 具体应用。
pub const ByteStream = struct {
    context: *anyopaque,
    vtable: *const Vtable,

    pub const Vtable = struct {
        next: *const fn (context: *anyopaque) anyerror!?[]const u8,
        deinit: *const fn (context: *anyopaque) void,
    };

    pub fn next(self: ByteStream) anyerror!?[]const u8 {
        return self.vtable.next(self.context);
    }

    pub fn deinit(self: ByteStream) void {
        self.vtable.deinit(self.context);
    }

    pub fn from(comptime T: type, instance: *T) ByteStream {
        const Impl = ByteStreamImpl(T);
        return .{ .context = instance, .vtable = &.{ .next = Impl.next, .deinit = Impl.deinit } };
    }
};

pub const Body = union(enum) {
    empty,
    bytes: []const u8,
    stream: ByteStream,

    pub fn deinit(self: *Body) void {
        switch (self.*) {
            .stream => |stream| stream.deinit(),
            else => {},
        }
        self.* = .empty;
    }
};

pub const Response = struct {
    status: u16 = 200,
    /// 非空时作为 `content-type` 发送。
    content_type: ?[]const u8 = null,
    /// 额外的响应头。
    headers: []const Header = &.{},
    body: Body = .empty,
    /// 默认发送 `cache-control: no-store`。调用方可按响应语义放宽此限制。
    no_store: bool = true,

    pub fn deinit(self: *Response) void {
        self.body.deinit();
        self.* = .{};
    }

    /// 返回传输层应追加的默认缓存控制头。
    pub fn cacheControl(self: Response) ?Header {
        if (!self.no_store) return null;
        return .{ .name = "cache-control", .value = "no-store" };
    }
};

/// 中间件可见的受限请求与响应视图。
pub const Context = struct {
    /// 只读请求视图；中间件不能替换或修改它。
    request: *const Request,
    /// 响应产生后由管线填入；运行阶段为空。
    response: ?*const Response = null,

    /// 按名字读取请求头。
    pub fn header(self: Context, name: []const u8) ?[]const u8 {
        return self.request.header(name);
    }
};

fn HandlerImpl(comptime T: type) type {
    return struct {
        fn handle(context: *anyopaque, allocator: Allocator, request: Request) anyerror!Response {
            const self: *T = @ptrCast(@alignCast(context));
            return self.handle(allocator, request);
        }
    };
}

/// 单个请求处理器。经过类型擦除，因此调用方可以挂载任意处理逻辑，
/// 而无需本模块导入它。
pub const Handler = struct {
    context: *anyopaque,
    handle_fn: *const fn (context: *anyopaque, allocator: Allocator, request: Request) anyerror!Response,

    pub fn handle(self: Handler, allocator: Allocator, request: Request) anyerror!Response {
        return self.handle_fn(self.context, allocator, request);
    }

    pub fn from(comptime T: type, instance: *T) Handler {
        const Impl = HandlerImpl(T);
        return .{ .context = instance, .handle_fn = Impl.handle };
    }
};

/// 一个 stage 在请求管线中的明确结果。
pub const StageResult = union(enum) {
    /// 继续交给下一级 stage。
    next,
    /// 直接返回响应并跳过后续 stage。
    respond: Response,
};

/// 中间件 stage。`handle` 是必需入口；`finish` 只有通过 `withFinish` 注册时才参与。
pub const Stage = struct {
    context: *anyopaque,
    run_fn: *const fn (*anyopaque, Allocator, *const Context) anyerror!StageResult,
    finish_fn: ?*const fn (*anyopaque, Allocator, *const Context, bool) void = null,

    /// 创建只处理请求的 stage。
    ///
    /// `T` 必须声明：
    /// `pub fn handle(self: *T, allocator: Allocator, ctx: *const Context) anyerror!StageResult`
    /// 实例必须比 server 活得久。
    pub fn from(comptime T: type, instance: *T) Stage {
        comptime requireHandle(T);
        return .{
            .context = instance,
            .run_fn = StageImpl(T).run,
        };
    }

    /// 创建同时观察最终响应的 stage。
    ///
    /// 除 `handle` 外，`T` 还必须声明：
    /// `pub fn finish(self: *T, allocator: Allocator, ctx: *const Context, terminal_ran: bool) void`
    pub fn withFinish(comptime T: type, instance: *T) Stage {
        comptime requireHandle(T);
        comptime requireFinish(T);
        return .{
            .context = instance,
            .run_fn = StageImpl(T).run,
            .finish_fn = StageImpl(T).finish,
        };
    }
};

fn requireHandle(comptime T: type) void {
    if (!@hasDecl(T, "handle")) {
        @compileError("中间件 " ++ @typeName(T) ++ " 必须声明公开的 handle 方法");
    }
}

fn requireFinish(comptime T: type) void {
    if (!@hasDecl(T, "finish")) {
        @compileError("Stage.withFinish 要求 " ++ @typeName(T) ++ " 声明公开的 finish 方法");
    }
}

fn StageImpl(comptime T: type) type {
    return struct {
        fn run(context: *anyopaque, allocator: Allocator, request_context: *const Context) anyerror!StageResult {
            const self: *T = @ptrCast(@alignCast(context));
            return self.handle(allocator, request_context);
        }

        fn finish(context: *anyopaque, allocator: Allocator, request_context: *const Context, terminal_ran: bool) void {
            const self: *T = @ptrCast(@alignCast(context));
            self.finish(allocator, request_context, terminal_ran);
        }
    };
}

/// 按数组下标逐个运行 stage，再调用终端 handler。
pub const Pipeline = struct {
    stages: []const Stage,
    terminal: Handler,
    io: ?std.Io = null,

    pub fn handle(self: *Pipeline, allocator: Allocator, request: Request) anyerror!Response {
        var current = request;
        if (self.io) |io| {
            if (current.received_at_ns == 0) {
                current.received_at_ns = monotonicNowNs(io);
                current.received_at_wall_ns = std.Io.Timestamp.now(io, .real).nanoseconds;
            }
        }

        var request_context = Context{ .request = &current };
        var entered: usize = 0;
        var short_circuited = false;
        var response: Response = undefined;
        var execution_error: ?anyerror = null;

        for (self.stages, 0..) |stage, index| {
            entered = index + 1;
            const result = stage.run_fn(stage.context, allocator, &request_context) catch |err| {
                execution_error = err;
                short_circuited = true;
                response = .{ .status = 500 };
                break;
            };

            switch (result) {
                .next => {},
                .respond => |short_response| {
                    response = short_response;
                    short_circuited = true;
                    break;
                },
            }
        }

        const terminal_ran = !short_circuited;
        if (terminal_ran) {
            response = self.terminal.handle(allocator, current) catch |err| blk: {
                execution_error = err;
                break :blk .{ .status = 500 };
            };
        }

        if (self.io) |io| {
            current.finished_at_ns = monotonicNowNs(io);
            current.finished_at_wall_ns = std.Io.Timestamp.now(io, .real).nanoseconds;
        }
        request_context.response = &response;
        for (self.stages[0..entered]) |stage| {
            if (stage.finish_fn) |finish| finish(stage.context, allocator, &request_context, terminal_ran);
        }

        if (execution_error) |err| return err;
        return response;
    }

    /// 创建借用此管线的 handler。
    pub fn handler(self: *Pipeline) Handler {
        return Handler.from(Pipeline, self);
    }
};

fn monotonicNowNs(io: std.Io) u64 {
    const timestamp = std.Io.Timestamp.now(io, .awake);
    return @intCast(@max(timestamp.nanoseconds, 0));
}

/// 只携带请求分派所需状态的窄接口。
pub const RequestDispatcher = struct {
    handler: Handler,
    middlewares: []const Stage = &.{},
    io: ?std.Io = null,

    /// 执行 stage 数组并返回终端或短路响应。
    pub fn handle(self: RequestDispatcher, allocator: Allocator, request: Request) anyerror!Response {
        var pipeline = Pipeline{
            .stages = self.middlewares,
            .terminal = self.handler,
            .io = self.io,
        };
        return pipeline.handle(allocator, request);
    }
};

/// 活跃流式响应的进程级预算。
///
/// 计数在 `tryAcquire` 与 `release` 之间配对；超过 `limit` 时拒绝新流。
/// 由 `run()` 按 `Options.max_streams` 创建，调用方不要自行分配。
pub const StreamBudget = struct {
    active: std.atomic.Value(usize) = .init(0),
    limit: usize,

    /// 尝试占用一个流名额，超限返回 false。
    pub fn tryAcquire(self: *StreamBudget) bool {
        var current = self.active.load(.monotonic);
        while (current < self.limit) {
            if (self.active.cmpxchgWeak(current, current + 1, .monotonic, .monotonic)) |actual| {
                current = actual;
            } else {
                return true;
            }
        }
        return false;
    }

    /// 释放一个流名额，调用方保证与一次成功的 `tryAcquire` 配对。
    ///
    /// 未配对释放会让计数回绕到 maxInt，之后所有流都会被拒绝。
    pub fn release(self: *StreamBudget) void {
        std.debug.assert(self.active.load(.monotonic) > 0);
        _ = self.active.fetchSub(1, .monotonic);
    }

    /// 当前活跃流数量。
    pub fn count(self: *const StreamBudget) usize {
        return self.active.load(.monotonic);
    }
};

/// HTTP 传输指标。
///
/// 全部为原子计数，可被任意线程并发读写；`snapshot` 生成一次性快照，
/// 供调用方序列化或打印。指标只做观测，不参与限流决策。
pub const Metrics = struct {
    /// 接受过的连接总数。
    connections_accepted: std.atomic.Value(u64) = .init(0),
    /// 已关闭的连接总数。
    connections_closed: std.atomic.Value(u64) = .init(0),
    /// 进入处理器的请求总数。
    requests_total: std.atomic.Value(u64) = .init(0),
    /// 因连接名额耗尽被 503 的请求数。
    requests_rejected_503: std.atomic.Value(u64) = .init(0),
    /// 当前活跃的流式响应数。
    streams_active: std.atomic.Value(u64) = .init(0),
    /// 因流预算耗尽被 429 的请求数。
    streams_rejected_429: std.atomic.Value(u64) = .init(0),
    /// 写超时次数。
    write_timeouts: std.atomic.Value(u64) = .init(0),
    /// 读等待超时次数（首次请求与 keep-alive 空闲）。
    idle_timeouts: std.atomic.Value(u64) = .init(0),
    /// 连接级错误次数，包含读、写与协议错误。
    connection_errors: std.atomic.Value(u64) = .init(0),
    /// 当前排队等待 worker 的连接数。
    queue_depth: std.atomic.Value(u64) = .init(0),

    /// 一次性快照，字段与计数器一一对应。
    pub const Snapshot = struct {
        connections_accepted: u64,
        connections_closed: u64,
        requests_total: u64,
        requests_rejected_503: u64,
        streams_active: u64,
        streams_rejected_429: u64,
        write_timeouts: u64,
        idle_timeouts: u64,
        connection_errors: u64,
        queue_depth: u64,
    };

    /// 读取当前计数。
    pub fn snapshot(self: *const Metrics) Snapshot {
        return .{
            .connections_accepted = self.connections_accepted.load(.monotonic),
            .connections_closed = self.connections_closed.load(.monotonic),
            .requests_total = self.requests_total.load(.monotonic),
            .requests_rejected_503 = self.requests_rejected_503.load(.monotonic),
            .streams_active = self.streams_active.load(.monotonic),
            .streams_rejected_429 = self.streams_rejected_429.load(.monotonic),
            .write_timeouts = self.write_timeouts.load(.monotonic),
            .idle_timeouts = self.idle_timeouts.load(.monotonic),
            .connection_errors = self.connection_errors.load(.monotonic),
            .queue_depth = self.queue_depth.load(.monotonic),
        };
    }
};

/// HTTP/3 配置。
///
/// 给出证书与私钥即启用 h3：QUIC 总是带 TLS 1.3，因此没有明文 h3。
/// UDP 端口默认与 TCP 监听端口相同（RFC 9114 §3）。
pub const Http3Options = struct {
    /// 证书链 PEM 文本。
    cert_pem: []const u8,
    /// 私钥 PEM 文本。
    key_pem: []const u8,
    /// UDP 端口；0 表示与 TCP 监听端口相同。
    udp_port: u16 = 0,
};

pub const Options = struct {
    /// 要绑定的 `host:port`。
    listen: []const u8,
    /// 请求体上限（字节）。超过上限的请求会在处理器运行前返回 413，
    /// 因此单个客户端无法耗尽进程资源。
    max_body_bytes: usize = 16 * 1024,
    /// 连接 worker（线程）数。0 为自动：CPU 数，上限 16。
    ///
    /// 每条连接独占一个 worker 直到关闭。超过
    /// `workers + queue_capacity` 的连接立即 503 关闭；介于两者之间的
    /// 连接在有界队列里等待空闲 worker，因此线程数始终封顶。
    workers: usize = 0,
    /// 等待队列容量（已接受但还没被 worker 取走的连接数上限）。
    ///
    /// 队列里的连接不占线程，只占一个 fd；0 表示不留缓冲，超额连接
    /// 立即 503。
    queue_capacity: usize = 64,
    /// 连接建立后等待首个请求字节的上限（毫秒），0 表示不设上限。
    ///
    /// 超时后服务端主动关闭连接并释放 worker，用于挡住只建连不发数据的
    /// 客户端。默认与 httpx 的 initialRequest 语义对齐。
    initial_timeout_ms: u32 = 10_000,
    /// keep-alive 空闲等待下一个请求的上限（毫秒），0 表示不设上限。
    ///
    /// 超时后关闭连接并释放 worker，避免浏览器的空闲标签页长期占坑。
    /// 默认与 httpx 的 keepAliveIdle 一致；只作用于 HTTP/1.1，h2 连接
    /// 由协议自身的 PING 保活。
    idle_timeout_ms: u32 = 30_000,
    /// 单次响应写入的阻塞上限（毫秒），0 表示不设上限。
    ///
    /// 超时后写入失败并关闭连接，避免不读数据的客户端永久占住 worker。
    write_timeout_ms: u32 = 30_000,
    /// 同时活跃的流式响应上限，0 表示不限制。
    ///
    /// 超限时 `.stream` 响应在开始流式前返回 429，普通请求不受影响。
    max_streams: usize = 0,
    /// 由 `start()` 按 `max_streams` 创建并注入；调用方不要设置。
    stream_budget: ?*StreamBudget = null,
    /// 可选的传输指标；为空时不统计。
    ///
    /// 指针由调用方持有，必须比 Server 活得久，直到 deinit 完成。
    metrics: ?*Metrics = null,
    /// 可选的 HTTP/3；为空时只提供 HTTP/1.1 与 h2c。
    http3: ?Http3Options = null,
    handler: Handler,
    /// 按数组顺序执行的中间件，实例必须比 server 活得久。
    middlewares: []const Stage = &.{},
    /// server 提供的 I/O 上下文，用于读取单调时钟与真实时钟。
    io: ?std.Io = null,

    /// 取只含请求分派状态的窄视图。
    pub fn dispatcher(self: *const Options) RequestDispatcher {
        return .{
            .handler = self.handler,
            .middlewares = self.middlewares,
            .io = self.io,
        };
    }

    /// 通过中间件数组分派一次请求。
    pub fn handle(self: *const Options, allocator: Allocator, request: Request) anyerror!Response {
        return self.dispatcher().handle(allocator, request);
    }
};
const PipelineTestStage = struct {
    order: *std.ArrayListUnmanaged(u8),
    tag: u8,
    deny: bool = false,

    pub fn handle(self: *PipelineTestStage, allocator: Allocator, _: *const Context) anyerror!StageResult {
        try self.order.append(allocator, self.tag);

        if (self.deny) {
            return .{ .respond = .{ .status = 401, .body = .{ .bytes = "" } } };
        }

        return .next;
    }
    pub fn finish(_: *PipelineTestStage, _: Allocator, _: *const Context, _: bool) void {}
};

const PipelineTestCore = struct {
    fn handle(self: *@This(), allocator: Allocator, request: Request) anyerror!Response {
        _ = self;
        const body = try std.fmt.allocPrint(allocator, "{s}", .{request.path});
        return .{ .status = 200, .body = .{ .bytes = body } };
    }
};

test "Pipeline：按数组顺序执行，短路时停止" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    const arena_allocator = arena.allocator();

    var order: std.ArrayListUnmanaged(u8) = .empty;

    var first_stage: PipelineTestStage = .{ .order = &order, .tag = 'a' };
    var second_stage: PipelineTestStage = .{ .order = &order, .tag = 'b' };
    var core: PipelineTestCore = .{};

    var pipeline = Pipeline{
        .stages = &.{
            Stage.from(PipelineTestStage, &first_stage),
            Stage.from(PipelineTestStage, &second_stage),
        },
        .terminal = Handler.from(PipelineTestCore, &core),
    };

    const response = try pipeline.handle(arena_allocator, .{ .method = "GET", .path = "/x" });
    try std.testing.expectEqual(@as(u16, 200), response.status);
    // 两级都执行，最后一级修改的 query 传给终端。
    try std.testing.expectEqualStrings("ab", order.items);
    try std.testing.expectEqualStrings("/x", response.body.bytes);

    // 中间级短路：后续 Stage 与终端都不运行。
    var deny_stage: PipelineTestStage = .{ .order = &order, .tag = 'd', .deny = true };
    order.clearRetainingCapacity();

    var denied_pipeline = Pipeline{
        .stages = &.{
            Stage.from(PipelineTestStage, &deny_stage),
            Stage.from(PipelineTestStage, &second_stage),
        },
        .terminal = Handler.from(PipelineTestCore, &core),
    };

    const denied = try denied_pipeline.handle(arena_allocator, .{ .method = "GET", .path = "/x" });
    try std.testing.expectEqual(@as(u16, 401), denied.status);
    try std.testing.expectEqualStrings("d", order.items);
}
test "Pipeline：完成回调按顺序观察短路响应" {
    const Observer = struct {
        order: *std.ArrayListUnmanaged(u8),
        marker: u8,
        deny: bool = false,

        pub fn handle(self: *@This(), _: Allocator, _: *const Context) anyerror!StageResult {
            if (self.deny) return .{ .respond = .{ .status = 429 } };
            return .next;
        }

        pub fn finish(self: *@This(), _: Allocator, _: *const Context, _: bool) void {
            self.order.append(std.testing.allocator, self.marker) catch unreachable;
        }
    };

    var order: std.ArrayListUnmanaged(u8) = .empty;
    defer order.deinit(std.testing.allocator);
    var first = Observer{ .order = &order, .marker = 'a' };
    var second = Observer{ .order = &order, .marker = 'b' };
    var terminal = PipelineTestCore{};
    var pipeline = Pipeline{
        .stages = &.{ Stage.withFinish(Observer, &first), Stage.withFinish(Observer, &second) },
        .terminal = Handler.from(PipelineTestCore, &terminal),
    };

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    _ = try pipeline.handle(arena.allocator(), .{ .method = "GET", .path = "/ordered" });
    try std.testing.expectEqualStrings("ab", order.items);

    order.clearRetainingCapacity();
    second.deny = true;
    const denied = try pipeline.handle(arena.allocator(), .{ .method = "GET", .path = "/denied" });
    try std.testing.expectEqual(@as(u16, 429), denied.status);
    try std.testing.expectEqualStrings("ab", order.items);
}

test "Stage：handle 必需，finish 只在 withFinish 注册" {
    const Probe = struct {
        pub fn handle(_: *@This(), _: Allocator, _: *const Context) anyerror!StageResult {
            return .next;
        }

        pub fn finish(_: *@This(), _: Allocator, _: *const Context, _: bool) void {}
    };

    var probe = Probe{};
    try std.testing.expect(Stage.from(Probe, &probe).finish_fn == null);
    try std.testing.expect(Stage.withFinish(Probe, &probe).finish_fn != null);
}

test "StreamBudget：占用、超限与释放" {
    var budget = StreamBudget{ .limit = 2 };

    try std.testing.expect(budget.tryAcquire());
    try std.testing.expect(budget.tryAcquire());
    try std.testing.expectEqual(@as(usize, 2), budget.count());

    // 超限不再发放名额。
    try std.testing.expect(!budget.tryAcquire());

    budget.release();
    try std.testing.expectEqual(@as(usize, 1), budget.count());
    try std.testing.expect(budget.tryAcquire());
    try std.testing.expectEqual(@as(usize, 2), budget.count());
}

test "Metrics：计数与快照" {
    var metrics = Metrics{};

    _ = metrics.connections_accepted.fetchAdd(3, .monotonic);
    _ = metrics.requests_total.fetchAdd(2, .monotonic);
    _ = metrics.streams_active.fetchAdd(1, .monotonic);
    _ = metrics.streams_rejected_429.fetchAdd(4, .monotonic);

    const snap = metrics.snapshot();
    try std.testing.expectEqual(@as(u64, 3), snap.connections_accepted);
    try std.testing.expectEqual(@as(u64, 2), snap.requests_total);
    try std.testing.expectEqual(@as(u64, 1), snap.streams_active);
    try std.testing.expectEqual(@as(u64, 4), snap.streams_rejected_429);
    try std.testing.expectEqual(@as(u64, 0), snap.write_timeouts);
}
