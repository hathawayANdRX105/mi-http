//! 与传输无关的 HTTP 服务循环。
//!
//! 绑定监听器，固定数量的 worker 线程（`Options.workers`，默认 CPU 数
//! 且上限 16）轮流从接受循环领取连接，一条连接独占一个 worker 嗅探
//! HTTP/2 prior knowledge 与 HTTP/1.1，解码请求，交给
//! [`protocol.Handler`]，再按连接所使用的协议写回响应。超出上限的
//! 连接立即 503 关闭，因此连接数与线程数都封顶。
//!
//! 调用方共用同一个 HTTP 协议栈，各自挂载处理器。本文件不包含应用
//! 规则，也不指名任何应用。
//!
//! 分层规则：仅依赖 `http_serve -> httpx`。

const std = @import("std");
const protocol = @import("protocol");
const h2 = @import("http2.zig");
const h3 = @import("http3.zig");

const middleware = @import("middleware");
const Allocator = std.mem.Allocator;

pub const Header = protocol.Header;
pub const Request = protocol.Request;
pub const ByteStream = protocol.ByteStream;
pub const Body = protocol.Body;
pub const Response = protocol.Response;
pub const Handler = protocol.Handler;
pub const Stage = protocol.Stage;
pub const StageResult = protocol.StageResult;
pub const Context = protocol.Context;
pub const Pipeline = protocol.Pipeline;
pub const Options = protocol.Options;
pub const Metrics = protocol.Metrics;
pub const StreamBudget = protocol.StreamBudget;
pub const RequestLogger = middleware.RequestLogger;
pub const RateLimit = middleware.RateLimit;
pub const ResponseCache = middleware.ResponseCache;
pub const MiddlewareRegistry = middleware.Registry;
pub const defineMiddleware = middleware.define;
pub const defineMiddlewareWithFinish = middleware.defineWithFinish;
pub const middleware_module = middleware;

/// 可停止的服务句柄。
///
/// `start` 绑定监听并启动 worker 后返回；`serve` 阻塞跑接受循环。
/// `stop(drain_ms)` 可从任意线程调用：先关闭监听让 accept 返回，再给在册
/// 连接 drain_ms 时间自然结束，到期强制 shutdown 剩余连接。
pub const Server = struct {
    allocator: Allocator,
    io: std.Io,
    listener: std.Io.net.Server,
    listener_fd: std.posix.socket_t,
    pool: Pool,
    options: Options,
    /// 只有 max_streams > 0 时才分配；deinit 负责释放。
    stream_budget: ?*protocol.StreamBudget,
    /// 接受循环是否仍在运行；stop 置 false 后 accept 错误不再上抛。
    running: std.atomic.Value(bool) = .init(true),
    /// HTTP/3 线程；启用 h3 时存在，deinit 时 join。
    h3_thread: ?std.Thread = null,
    /// HTTP/3 停止标志：stop 置位后 h3 线程在至多一个 feedPumped 量子
    /// 内退出，deinit 的 join 不会卡在活跃 QUIC 连接上。
    h3_stop: std.atomic.Value(bool) = .init(false),

    /// 阻塞跑接受循环直到 `stop`。
    ///
    /// accept 前先 poll 监听 fd（超时 `accept_poll_interval_ms`），
    /// 因此 stop 只需置位 running，循环在至多一个周期后退出，
    /// 监听 fd 只在 `deinit` 关闭。
    pub fn serve(self: *Server) !void {
        while (true) {
            if (!self.running.load(.acquire)) return;

            var poll_fds = [_]std.posix.pollfd{.{
                .fd = self.listener_fd,
                .events = std.posix.POLL.IN,
                .revents = 0,
            }};
            const ready = std.posix.poll(&poll_fds, accept_poll_interval_ms) catch |err| {
                if (!self.running.load(.acquire)) return;
                return err;
            };

            if (ready == 0) continue;

            const conn = self.listener.accept(self.io) catch |err| {
                if (!self.running.load(.acquire)) return;
                return err;
            };

            if (self.options.metrics) |metrics| {
                _ = metrics.connections_accepted.fetchAdd(1, .monotonic);
            }

            if (!self.pool.tryAcquire()) {
                if (self.options.metrics) |metrics| {
                    _ = metrics.requests_rejected_503.fetchAdd(1, .monotonic);
                }
                refuse(self.io, conn);
                if (self.options.metrics) |metrics| {
                    _ = metrics.connections_closed.fetchAdd(1, .monotonic);
                }
                continue;
            }

            self.pool.post(Connection{ .stream = conn, .options = self.options }) catch {
                // 队列只在关闭后才会拒绝；此时进程即将退出，直接关连接。
                self.pool.release();
                conn.close(self.io);
            };
        }
    }

    /// 停止接受新连接并等待在册连接结束。
    ///
    /// `drain_ms` 为 0 表示立即强制关闭所有在册连接。重复调用是幂等的。
    pub fn stop(self: *Server, drain_ms: u64) void {
        if (!self.running.swap(false, .acq_rel)) return;

        self.h3_stop.store(true, .release);

        const deadline = std.Io.Timestamp.now(self.io, .awake);

        while (self.pool.inFlight() > 0) {
            const now = std.Io.Timestamp.now(self.io, .awake);
            const elapsed_ms = @divTrunc(now.nanoseconds - deadline.nanoseconds, std.time.ns_per_ms);
            if (elapsed_ms >= @as(i96, @intCast(drain_ms))) break;
            std.Io.sleep(self.io, .{ .nanoseconds = 5 * std.time.ns_per_ms }, .awake) catch {};
        }

        // 到期仍未结束的连接强制 shutdown：worker 的阻塞读写会返回，
        // 随后走正常关闭路径释放名额。
        if (self.pool.inFlight() > 0) self.pool.shutdownActive();
    }

    /// 释放 listener 与连接池；只能在 `serve` 返回后调用。
    pub fn deinit(self: *Server) void {
        if (self.h3_thread) |thread| thread.join();
        self.listener.deinit(self.io);
        self.pool.deinit();
        if (self.stream_budget) |budget| self.allocator.destroy(budget);
        self.allocator.destroy(self);
    }
};

/// 绑定监听并启动 worker，返回可停止的句柄。
pub fn start(a: Allocator, io: std.Io, options: Options) !*Server {
    const addr = try parseListen(options.listen);
    var listener = try addr.listen(io, .{ .reuse_address = true });
    errdefer listener.deinit(io);

    const workers = resolveWorkerCount(options.workers);

    var stream_budget: ?*protocol.StreamBudget = null;
    if (options.max_streams > 0) {
        const budget = try a.create(protocol.StreamBudget);
        budget.* = .{ .limit = options.max_streams };
        stream_budget = budget;
    }
    errdefer if (stream_budget) |budget| a.destroy(budget);

    var effective_options = options;
    effective_options.stream_budget = stream_budget;
    effective_options.io = io;

    var server = try a.create(Server);
    errdefer a.destroy(server);

    server.* = .{
        .allocator = a,
        .io = io,
        .listener = listener,
        .listener_fd = listener.socket.handle,
        .pool = try Pool.init(a, io, workers, options.queue_capacity, options.metrics),
        .options = effective_options,
        .stream_budget = stream_budget,
    };

    // 失败时由 errdefer 链负责：pool.deinit 会 close 并 join 已启动的
    // worker，随后 listener/budget/server 依声明逆序释放。不要在 catch
    // 里重复清理，否则会二次释放。
    errdefer server.pool.deinit();
    try server.pool.start();

    // HTTP/3 走独立线程：UDP 端点与 TLS 握手不经过 TCP 接受循环。
    if (options.http3) |http3_options| {
        const udp_port = if (http3_options.udp_port != 0)
            http3_options.udp_port
        else
            listen_port(options.listen);

        errdefer server.h3_thread.?.join();
        server.h3_thread = try std.Thread.spawn(
            .{ .stack_size = worker_stack_bytes },
            h3ThreadMain,
            .{ a, io, &server.h3_stop, effective_options, http3_options, udp_port },
        );
    }

    return server;
}

/// HTTP/3 线程主体：阻塞服务 UDP 端点直到出错。
fn h3ThreadMain(
    a: Allocator,
    io: std.Io,
    stop: *std.atomic.Value(bool),
    options: Options,
    http3_options: protocol.Http3Options,
    udp_port: u16,
) void {
    h3.serve(a, io, stop, options, .{
        .cert_pem = http3_options.cert_pem,
        .key_pem = http3_options.key_pem,
    }, udp_port, .{}) catch |err| {
        std.log.err("http3 服务退出：{s}", .{@errorName(err)});
    };
}

/// 读取监听串里的端口；解析失败时返回 0（UDP 端点用临时端口）。
fn listen_port(listen: []const u8) u16 {
    const addr = parseListen(listen) catch return 0;
    return addr.getPort();
}

/// 绑定 `options.listen`，应答连接直到进程停止；等价于 start + serve。
///
/// 固定数量的 worker 线程从接受循环领取连接，一条连接独占一个 worker
/// 直到关闭。已接受的连接最多 `workers + queue_capacity` 条在册：
/// 超过 worker 数的部分在有界 FIFO 队列里等待，再超出的连接立即收到
/// 503 并关闭，因此线程数与在册连接数都有硬上限。
pub fn run(a: Allocator, io: std.Io, options: Options) !void {
    const server = try start(a, io, options);
    defer server.deinit();

    try server.serve();
}

/// 接受循环检查停止标志的周期（毫秒）。
const accept_poll_interval_ms: i32 = 100;

/// 自动 worker 数的硬上限，避免大核数机器上默认值过高。
const max_auto_workers: usize = 16;

/// 读取 CPU 数失败时的回退 worker 数。
const fallback_auto_workers: usize = 4;

/// worker 线程栈大小：连接循环只在栈上放两个 4 KiB 的读写缓冲，
/// h2c 桥接再深一层；512 KiB 留足余量且远小于默认 16 MiB。
const worker_stack_bytes: usize = 512 * 1024;

/// 拒绝响应写入用的栈缓冲，503 报文远小于该值。
const refuse_write_buffer_bytes: usize = 256;

const overload_body: []const u8 = "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nretry-after: 1\r\nconnection: close\r\n\r\n";

/// 解析 worker 数：0 表示自动，取 CPU 数并钳制到 1..max_auto_workers。
fn resolveWorkerCount(configured: usize) usize {
    if (configured != 0) return configured;

    const cpu_count = std.Thread.getCpuCount() catch fallback_auto_workers;
    return @min(@max(cpu_count, 1), max_auto_workers);
}

/// 池满时立即拒绝：写一个不含正文的 503 并关闭连接。
fn refuse(io: std.Io, conn: std.Io.net.Stream) void {
    defer conn.close(io);

    var write_buffer: [refuse_write_buffer_bytes]u8 = undefined;
    var writer = conn.writer(io, &write_buffer);
    writer.interface.writeAll(overload_body) catch return;
    writer.interface.flush() catch return;
}

/// 带写超时的 socket writer。
///
/// `std.Io.Threaded` 把 `EAGAIN` 映射为 errno bug，`SO_SNDTIMEO` 会让进程
/// panic，因此这里自己实现：每次写前 `poll(POLL.OUT)` 带 deadline，再用
/// `MSG_DONTWAIT` 发送，超时返回 `error.WriteFailed`（std 的 Writer 错误
/// 集只有这一种）。
const DeadlineWriter = struct {
    io: std.Io,
    socket: std.posix.socket_t,
    timeout_ms: u32,
    interface: std.Io.Writer,
    metrics: ?*protocol.Metrics,

    fn init(
        io: std.Io,
        socket: std.posix.socket_t,
        buffer: []u8,
        timeout_ms: u32,
        metrics: ?*protocol.Metrics,
    ) DeadlineWriter {
        return .{
            .io = io,
            .socket = socket,
            .timeout_ms = timeout_ms,
            .metrics = metrics,
            .interface = .{
                .buffer = buffer,
                .vtable = &.{ .drain = drain },
            },
        };
    }

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *DeadlineWriter = @fieldParentPtr("interface", w);

        if (w.end > 0) {
            try self.writeAll(w.buffer[0..w.end]);
            w.end = 0;
        }

        var consumed: usize = 0;
        for (data, 0..) |chunk, index| {
            const repeats = if (index == data.len - 1) splat else 1;
            var repeat: usize = 0;
            while (repeat < repeats) : (repeat += 1) {
                try self.writeAll(chunk);
            }
            if (index != data.len - 1) consumed += chunk.len;
        }
        if (data.len > 0) consumed += data[data.len - 1].len * splat;

        return consumed;
    }

    fn writeAll(self: *DeadlineWriter, bytes: []const u8) std.Io.Writer.Error!void {
        // 超时是整次写的绝对期限，不是每次 poll 的期限：慢速滴流客户端
        // 每次都让 poll 立即返回，用相对期限会让写永远不超时。
        const started = std.Io.Timestamp.now(self.io, .awake);

        var offset: usize = 0;
        while (offset < bytes.len) {
            const timeout = self.remainingTimeoutMs(started) orelse return self.timeoutFailure();

            var poll_fds = [_]std.posix.pollfd{.{
                .fd = self.socket,
                .events = std.posix.POLL.OUT,
                .revents = 0,
            }};

            const ready = std.posix.poll(&poll_fds, timeout) catch return error.WriteFailed;

            if (ready == 0) return self.timeoutFailure();

            // `sendto` 在 libc 与纯 Linux 两种构建下都存在（std.posix 没有
            // 公开 send），MSG_DONTWAIT 让单次写不阻塞，EAGAIN 交回 poll。
            const remaining = bytes[offset..];
            const rc = std.posix.system.sendto(
                self.socket,
                remaining.ptr,
                remaining.len,
                std.posix.MSG.DONTWAIT | std.posix.MSG.NOSIGNAL,
                null,
                0,
            );
            switch (std.posix.errno(rc)) {
                .SUCCESS => offset += @intCast(rc),
                .AGAIN, .INTR => continue,
                else => return error.WriteFailed,
            }
        }
    }

    /// 记录一次写超时并返回写失败。
    fn timeoutFailure(self: *DeadlineWriter) std.Io.Writer.Error {
        if (self.metrics) |metrics| {
            _ = metrics.write_timeouts.fetchAdd(1, .monotonic);
        }

        return error.WriteFailed;
    }

    /// 距绝对期限还剩多少毫秒；`null` 表示已经超时。
    ///
    /// `timeout_ms == 0` 表示不设上限，返回 -1 让 poll 永久等待。
    fn remainingTimeoutMs(self: *DeadlineWriter, started: std.Io.Timestamp) ?i32 {
        if (self.timeout_ms == 0) return -1;

        const now = std.Io.Timestamp.now(self.io, .awake);
        const elapsed_ns = now.nanoseconds - started.nanoseconds;
        const elapsed_ms: u64 = @intCast(@max(@divTrunc(elapsed_ns, std.time.ns_per_ms), 0));

        if (elapsed_ms >= self.timeout_ms) return null;

        return @intCast(self.timeout_ms - elapsed_ms);
    }
};

const Connection = struct {
    stream: std.Io.net.Stream,
    options: Options,
};

/// 服务中的连接与它的稳定身份。
const ActiveConnection = struct {
    id: u64,
    stream: std.Io.net.Stream,
};

/// 固定 worker 池：N 个线程消费一条 FIFO 队列。入队前必须先
/// `tryAcquire` 拿到名额，名额数 = worker 数 + `queue_capacity`，
/// 因此队列长度有上限、不接受超额连接。
///
/// 这不是通用线程池：任务只有"服务一条连接"一种，shutdown 也只由
/// `run` 的栈展开触发（进程退出路径），没有取消、统计或动态扩缩。
const Pool = struct {
    const PopError = error{Closed};

    allocator: Allocator,
    io: std.Io,
    worker_count: usize,
    /// 可同时在册的连接数 = worker 数 + 队列容量；超额连接被
    /// `tryAcquire` 拒绝并由接受循环回 503。
    permits: usize,
    /// 保护 permits 与队列，condition 只用于唤醒等待连接的 worker。
    mutex: std.Io.Mutex = .init,
    not_empty: std.Io.Condition = .init,
    /// 已接受但还没被 worker 取走的连接，长度不超过 queue_capacity。
    queue: std.ArrayListUnmanaged(Connection) = .empty,
    /// 队列头索引，出队 O(1)；队列空时整体回收。
    queue_head: usize = 0,
    /// 正在被 worker 服务的连接，用于停机时强制 shutdown。id 单调递增，
    /// 避免 fd 复用后按 handle 误删。
    active: std.ArrayListUnmanaged(ActiveConnection) = .empty,
    /// 下一个 active 连接的稳定 id。
    next_active_id: u64 = 0,
    /// 可选指标，停机与响应路径共用。
    metrics: ?*protocol.Metrics = null,
    /// 在册连接总数（worker 数 + 队列容量），用于计算 inFlight。
    total_permits: usize,
    /// worker 线程句柄，deinit 逐个 join 后才释放队列内存。
    threads: std.ArrayListUnmanaged(std.Thread) = .empty,
    /// 置位后 worker 从 pop 收到 error.Closed 并退出。
    closed: bool = false,

    fn init(
        allocator: Allocator,
        io: std.Io,
        worker_count: usize,
        queue_capacity: usize,
        metrics: ?*protocol.Metrics,
    ) !Pool {
        const permits = std.math.add(usize, worker_count, queue_capacity) catch
            return error.InvalidCapacity;

        return .{
            .allocator = allocator,
            .io = io,
            .worker_count = worker_count,
            .permits = permits,
            .total_permits = permits,
            .metrics = metrics,
        };
    }

    /// 关闭队列并 join 全部 worker：worker 醒来后看到 closed 即退出，
    /// 因此之后释放队列与线程表是安全的。
    ///
    /// 关闭会关闭仍在排队等待的连接。已经在服务连接上的 worker 必须等
    /// 该连接结束（keep-alive 空闲连接没有读超时），因此本函数可能长时间
    /// 阻塞；调用方应只在进程退出路径使用。
    fn deinit(self: *Pool) void {
        self.close();
        for (self.threads.items) |t| t.join();
        self.allocator.free(self.threads.allocatedSlice());
        self.allocator.free(self.queue.allocatedSlice());
        self.allocator.free(self.active.allocatedSlice());
    }

    /// 当前在册（排队 + 服务中）的连接数。
    fn inFlight(self: *Pool) usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        return self.total_permits - self.permits;
    }

    /// 停机到期：shutdown 所有排队与服务中的连接。
    ///
    /// 用 shutdown 而不是 close，避免与 worker 自己的 close 竞争导致
    /// 两次 close 同一个 fd。
    fn shutdownActive(self: *Pool) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        for (self.queue.items[self.queue_head..]) |conn| {
            conn.stream.shutdown(self.io, .both) catch {};
        }
        for (self.active.items) |entry| {
            entry.stream.shutdown(self.io, .both) catch {};
        }
    }

    fn start(self: *Pool) !void {
        // spawn 失败时 close() 让已启动的 worker 退出，deinit 负责 join。
        while (self.threads.items.len < self.worker_count) {
            const spawned = std.Thread.spawn(
                .{ .stack_size = worker_stack_bytes },
                workerMain,
                .{self},
            ) catch |err| {
                self.close();
                return err;
            };

            // 线程表扩容失败时先把刚 spawn 的线程 join 掉，否则它会
            // 逃出 deinit 的统计并在队列内存释放后继续访问 self。
            self.threads.append(self.allocator, spawned) catch |err| {
                self.close();
                spawned.join();
                return err;
            };
        }
    }

    fn close(self: *Pool) void {
        self.mutex.lockUncancelable(self.io);

        self.closed = true;

        // 排队中的连接从未被服务：关掉 socket、归还在册名额并递减队列计数。
        for (self.queue.items[self.queue_head..]) |conn| {
            conn.stream.close(self.io);
            self.permits += 1;
            if (self.metrics) |metrics| {
                _ = metrics.queue_depth.fetchSub(1, .monotonic);
            }
        }

        self.queue.clearRetainingCapacity();
        self.queue_head = 0;

        self.mutex.unlock(self.io);
        self.not_empty.broadcast(self.io);
    }

    /// 尝试占用一个并发名额。池满返回 false。
    fn tryAcquire(self: *Pool) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        if (self.permits == 0) return false;

        self.permits -= 1;
        return true;
    }

    fn release(self: *Pool) void {
        self.mutex.lockUncancelable(self.io);
        self.permits += 1;
        self.mutex.unlock(self.io);
    }

    /// 当前可用名额，仅用于测试与诊断。
    fn currentPermits(self: *Pool) usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        return self.permits;
    }

    /// 把连接放入队列并唤醒一个 worker。名额已在 `tryAcquire` 拿到。
    fn post(self: *Pool, conn: Connection) !void {
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);

            try self.queue.append(self.allocator, conn);
            if (self.metrics) |metrics| {
                _ = metrics.queue_depth.fetchAdd(1, .monotonic);
            }
        }

        self.not_empty.signal(self.io);
    }

    const Popped = struct {
        conn: Connection,
        active_id: u64,
    };

    fn pop(self: *Pool) PopError!Popped {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        while (!self.closed and self.queue_head == self.queue.items.len) {
            self.not_empty.waitUncancelable(self.io, &self.mutex);
        }

        // 关闭后不再服务新连接；worker 据此退出，`deinit` 才能安全
        // 释放队列内存（否则 worker 会在已释放的栈上继续等待）。
        if (self.queue_head == self.queue.items.len) return error.Closed;

        const conn = self.queue.items[self.queue_head];
        self.queue_head += 1;

        // 队列已空时整体回收，避免 head 无限增长。
        if (self.queue_head == self.queue.items.len) {
            self.queue.clearRetainingCapacity();
            self.queue_head = 0;
        }

        // 在锁内置入 active：出队与登记之间不能留空窗，否则停机时
        // shutdownActive 看不到这条连接。
        if (self.metrics) |metrics| {
            _ = metrics.queue_depth.fetchSub(1, .monotonic);
        }

        const active_id = self.next_active_id;
        self.next_active_id += 1;
        self.active.append(self.allocator, .{ .id = active_id, .stream = conn.stream }) catch {
            // 登记失败时连接不能进入服务，否则停机永远无法强制关闭它。
            conn.stream.close(self.io);
            self.permits += 1;
            return error.Closed;
        };

        return .{ .conn = conn, .active_id = active_id };
    }

    fn workerMain(self: *Pool) void {
        while (true) {
            const popped = self.pop() catch return;
            serveConnection(self.allocator, self.io, popped.conn.stream, popped.conn.options);

            self.mutex.lockUncancelable(self.io);
            for (self.active.items, 0..) |entry, index| {
                if (entry.id == popped.active_id) {
                    _ = self.active.swapRemove(index);
                    break;
                }
            }
            self.mutex.unlock(self.io);

            self.release();
        }
    }
};

fn serveConnection(a: Allocator, io: std.Io, conn: std.Io.net.Stream, options: Options) void {
    defer conn.close(io);
    defer if (options.metrics) |metrics| {
        _ = metrics.connections_closed.fetchAdd(1, .monotonic);
    };

    serveConnectionInner(a, io, conn, options) catch {
        if (options.metrics) |metrics| {
            _ = metrics.connection_errors.fetchAdd(1, .monotonic);
        }
    };
}

fn serveConnectionInner(a: Allocator, io: std.Io, conn: std.Io.net.Stream, options: Options) !void {
    var read_buf: [4096]u8 = undefined;
    var write_buf: [4096]u8 = undefined;

    var stream_reader = conn.reader(io, &read_buf);
    var deadline_writer = DeadlineWriter.init(io, conn.socket.handle, &write_buf, options.write_timeout_ms, options.metrics);
    const reader: *std.Io.Reader = &stream_reader.interface;
    const writer: *std.Io.Writer = &deadline_writer.interface;

    var peer_buf: [64]u8 = undefined;
    const peer = formatPeer(&peer_buf, conn.socket.address);

    // 嗅探前 24 个字节而不消费：`peek` 会填充 reader 的缓冲区并保持 seek
    // 为零，因此 HTTP/1.1 路径将这些相同字节扫描为请求头，h2 路径则将
    // 它们作为连接前言排空（RFC 9113 §3.4）。
    // 先等数据可读：只建连不发字节的客户端不应该无限期占住 worker。
    if (!waitForInput(io, conn, reader, options.initial_timeout_ms, options.metrics)) return;
    const peeked = reader.peek(h2.h2_preface_len) catch |err| switch (err) {
        error.EndOfStream => return,
        else => return err,
    };
    if (h2.isH2Preface(peeked)) {
        try h2.serve(a, reader, writer, options, peer);
    } else {
        try serveHttp1(io, conn, reader, writer, options, peer);
    }
}

/// 等待连接上出现可读数据，最多 `timeout_ms` 毫秒。
///
/// `timeout_ms == 0` 表示不设上限，直接返回 true。读取缓冲里已有数据
/// （pipelining 的下一个请求）时立即返回 true。超时或 poll 出错返回
/// false，调用方据此关闭连接并释放 worker。
fn waitForInput(
    io: std.Io,
    conn: ?std.Io.net.Stream,
    reader: *std.Io.Reader,
    timeout_ms: u32,
    metrics: ?*protocol.Metrics,
) bool {
    _ = io;

    if (timeout_ms == 0) return true;
    if (reader.bufferedLen() > 0) return true;

    const stream = conn orelse return true;

    var poll_fds = [_]std.posix.pollfd{.{
        .fd = stream.socket.handle,
        .events = std.posix.POLL.IN,
        .revents = 0,
    }};

    // poll 的毫秒参数是 i32，u32 配置钳制到可表示范围。
    const poll_timeout: i32 = @intCast(@min(timeout_ms, std.math.maxInt(i32)));
    const ready = std.posix.poll(&poll_fds, poll_timeout) catch return false;

    if (ready == 0) {
        if (metrics) |m| {
            _ = m.idle_timeouts.fetchAdd(1, .monotonic);
        }
        return false;
    }

    // 对端已关闭或出错也算"可读"：交给 receiveHead 走正常关闭路径。
    return true;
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

/// 响应能否让同一连接继续服务下一个请求。
///
/// 状态 >= 400 与拉取式流式响应都让 `respondBytes`/`respondStreaming`
/// 发出 `connection: close`，因此连接不可复用。
fn responseReusable(response: Response) bool {
    return response.status < 400 and switch (response.body) {
        .stream => false,
        else => true,
    };
}

/// HTTP/1.1 路径：一条连接上串行服务多个请求（keep-alive）。
///
/// 循环在以下任一条件成立时结束，随后连接关闭：
/// - 客户端请求 `connection: close`（`req.head.keep_alive` 为假）；
/// - 响应不能复用连接：状态 >= 400 或响应体是拉取式流（这两种情况
///   都已向客户端发出 `connection: close`）；
/// - 客户端正常关闭空闲连接（`error.HttpConnectionClosing`）。
///
/// 请求体通过请求自身的 reader 读取 —— 这是 std 状态机唯一允许的路径
/// （`discardBody` 以此为前提）；改为读取裸 reader 会破坏状态机。
fn serveHttp1(
    io: std.Io,
    conn: ?std.Io.net.Stream,
    reader: *std.Io.Reader,
    writer: *std.Io.Writer,
    options: Options,
    peer: []const u8,
) !void {
    var http_server = std.http.Server.init(reader, writer);
    var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena.deinit();
    const arena_allocator = arena.allocator();

    while (true) {
        // 上一轮的请求与响应都从该 arena 分配；在读取下一轮请求头前回收，
        // 并保留已成长的容量，避免每个请求重新向 page_allocator 要页。
        _ = arena.reset(.retain_capacity);

        // keep-alive 空闲：等不到下一个请求就关闭连接释放 worker。
        // 空闲标签页正是 worker 被长期占用的主要来源。
        if (!waitForInput(io, conn, reader, options.idle_timeout_ms, options.metrics)) return;

        var req = http_server.receiveHead() catch |err| switch (err) {
            // keep-alive 连接上客户端读完了响应并正常关闭：没有请求可读，
            // 不是协议错误，直接结束而不是回 400。
            error.HttpConnectionClosing => return,
            // 只有解析类错误才值得回 400。std 把所有请求头解析失败
            // （未知方法、超长头部）都归并为 `HttpHeadersInvalid`；
            // 读取失败与请求头被截断说明连接已经坏了，再写只会把
            // 垃圾响应发给一个死连接。
            error.HttpHeadersInvalid => {
                writer.print("HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n", .{}) catch {};
                writer.flush() catch {};
                return err;
            },
            else => return err,
        };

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
            .scheme = "http",
        };

        if (options.metrics) |metrics| {
            _ = metrics.requests_total.fetchAdd(1, .monotonic);
        }

        const response = options.handle(arena_allocator, request) catch |err| {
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

        const persistent = responseReusable(response);
        try writeResponse(&req, arena_allocator, response, options.stream_budget, options.metrics);
        // 客户端请求了 `connection: close`，或响应不可复用连接：结束循环，
        // 连接由 `serveConnection` 关闭。
        // 第三个条件是 std 的权威判定：`respond` 丢弃未读请求体失败时它会
        // 发 `connection: close` 并把 reader 置为 `.closing`，此时继续循环
        // 会在一个已经宣告关闭的连接上再读一次。
        if (!req.head.keep_alive or !persistent or http_server.reader.state != .ready) return;
    }
}

/// 将整个请求体读入 `arena`，上限为 `max_bytes`。
///
/// 声明长度已超过上限时，在分配前返回 `error.PayloadTooLarge`，因此超大
/// 请求的客户端无法强制触发其所要求的分配。
fn readBody(req: *std.http.Server.Request, arena: Allocator, max_bytes: usize) ![]const u8 {
    // 有 content-length 时精确读声明长度：读到流结束会把同一连接上的
    // 下一个请求字节吃进来（keep-alive 下表现为下一个请求变成 400）。
    if (req.head.content_length) |declared| {
        if (declared > max_bytes) return error.payload_too_large;
        const body_reader = try req.readerExpectContinue(&.{});
        const body = try arena.alloc(u8, declared);
        var filled: usize = 0;
        while (filled < declared) {
            // `readSliceShort` 在正常 EOF 时返回 0，不会返回错误；因此这里的
            // 错误一律是真实的读取失败，必须上抛而不是当成流结束。
            const read = try body_reader.readSliceShort(body[filled..]);
            if (read == 0) return error.unexpected_eof;
            filled += read;
        }
        return body;
    }
    if (req.head.transfer_encoding == .none) return &.{};

    // chunked：没有 content-length，只能读到流结束为止。
    const body_reader = try req.readerExpectContinue(&.{});
    var body: std.ArrayListUnmanaged(u8) = .empty;
    var chunk: [4096]u8 = undefined;
    while (true) {
        const read = try body_reader.readSliceShort(&chunk);
        if (read == 0) break;
        if (body.items.len + read > max_bytes) return error.payload_too_large;
        try body.appendSlice(arena, chunk[0..read]);
    }
    return body.items;
}

fn writeResponse(
    req: *std.http.Server.Request,
    a: Allocator,
    response: Response,
    stream_budget: ?*protocol.StreamBudget,
    metrics: ?*protocol.Metrics,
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

            // 预算在 `.stream` 分支作用域内释放：defer 必须写在分支块里，
            // 写在 if 块里会在 if 结束时立刻执行（那样等于没占名额）。
            var acquired_budget: ?*protocol.StreamBudget = null;
            if (stream_budget) |budget| {
                if (!budget.tryAcquire()) {
                    if (metrics) |m| {
                        _ = m.streams_rejected_429.fetchAdd(1, .monotonic);
                    }
                    try respondBytes(req, a, .{
                        .status = 429,
                        .content_type = "application/json",
                        .body = .{ .bytes = "{\"code\":\"too_many_streams\",\"message\":\"too many concurrent streams\"}" },
                    });
                    return;
                }
                acquired_budget = budget;
            }

            if (metrics) |m| {
                _ = m.streams_active.fetchAdd(1, .monotonic);
            }
            defer if (metrics) |m| {
                _ = m.streams_active.fetchSub(1, .monotonic);
            };
            defer if (acquired_budget) |budget| budget.release();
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
    if (response.cacheControl()) |header| {
        try out.append(a, .{ .name = header.name, .value = header.value });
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
    const query_start = std.mem.indexOfScalar(u8, target, '?') orelse return "";
    const rest = target[query_start + 1 ..];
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

test "响应决定连接是否可复用" {
    try std.testing.expect(responseReusable(.{ .status = 200, .body = .{ .bytes = "ok" } }));
    try std.testing.expect(!responseReusable(.{ .status = 500, .body = .{ .bytes = "boom" } }));
    try std.testing.expect(!responseReusable(.{ .status = 413, .body = .empty }));
    try std.testing.expect(responseReusable(.{ .status = 200, .body = .empty }));
    const probe: protocol.ByteStream = undefined;
    try std.testing.expect(!responseReusable(.{ .status = 200, .body = .{ .stream = probe } }));
}

/// 测试用接受循环线程：serve 的错误由测试忽略。
const ServeThread = struct {
    fn run(server: *Server) void {
        server.serve() catch {};
    }
};

const RecordingProbe = struct {
    calls: usize = 0,
    method_buf: [16]u8 = undefined,
    path_buf: [64]u8 = undefined,
    body_buf: [64]u8 = undefined,
    last_method: []const u8 = "",
    last_path: []const u8 = "",
    last_body: []const u8 = "",

    first_body_buf: [64]u8 = undefined,
    first_body: []const u8 = "",

    pub fn handle(self: *RecordingProbe, a: Allocator, request: Request) anyerror!Response {
        // 拷进探测结构自己的缓冲区：请求字符串只在本次 handle 期间有效，
        // 连接循环会在下一轮请求前 reset 请求 arena。
        _ = a;
        self.calls += 1;
        if (self.calls == 1) {
            const blen0 = @min(request.body.len, self.first_body_buf.len);
            @memcpy(self.first_body_buf[0..blen0], request.body[0..blen0]);
            self.first_body = self.first_body_buf[0..blen0];
        }
        const mlen = @min(request.method.len, self.method_buf.len);
        @memcpy(self.method_buf[0..mlen], request.method[0..mlen]);
        self.last_method = self.method_buf[0..mlen];
        const plen = @min(request.path.len, self.path_buf.len);
        @memcpy(self.path_buf[0..plen], request.path[0..plen]);
        self.last_path = self.path_buf[0..plen];
        const blen = @min(request.body.len, self.body_buf.len);
        @memcpy(self.body_buf[0..blen], request.body[0..blen]);
        self.last_body = self.body_buf[0..blen];
        return .{ .status = 200, .content_type = "application/json", .body = .{ .bytes = "{}" } };
    }
};

// keep-alive 的进程内回归测试：请求字节预先放在固定 reader 里，
// 不需要 socket（`std.testing.io` 的 Threaded 实现在测试里做 socket
// 会话会死锁）。
test "HTTP/1.1 keep-alive: 同一 reader 依次服务多个请求" {
    const input =
        "POST /submit HTTP/1.1\r\nhost: h\r\ncontent-length: 14\r\n\r\n{\"hello\":true}" ++
        "GET /ping HTTP/1.1\r\nhost: h\r\n\r\n";
    var reader: std.Io.Reader = .fixed(input);
    var out: [8192]u8 = undefined;
    var writer: std.Io.Writer = .fixed(&out);

    var probe: RecordingProbe = .{};
    const options = Options{
        .listen = "",
        .handler = Handler.from(RecordingProbe, &probe),
    };
    try serveHttp1(std.testing.io, null, &reader, &writer, options, "");
    const written = writer.buffered();

    // 两个请求都被处理：POST 读完 body 后连接复用，GET 正常解析。
    try std.testing.expectEqual(@as(usize, 2), probe.calls);
    try std.testing.expectEqualStrings("{\"hello\":true}", probe.first_body);
    try std.testing.expectEqualStrings("GET", probe.last_method);
    try std.testing.expectEqualStrings("/ping", probe.last_path);
    try std.testing.expectEqualStrings("", probe.last_body);
    var count_200: usize = 0;
    var scan: usize = 0;
    while (std.mem.indexOfPos(u8, written, scan, "200 OK")) |pos| {
        count_200 += 1;
        scan = pos + 1;
    }
    try std.testing.expectEqual(@as(usize, 2), count_200);
    // 中间不得出现 400：上一个请求体被精确读取，没有吃掉下一个请求。
    try std.testing.expect(std.mem.indexOf(u8, written, "400 Bad Request") == null);
}

test "HTTP/1.1 keep-alive: 请求体截断返回 400 并结束连接" {
    const input =
        "POST /submit HTTP/1.1\r\nhost: h\r\ncontent-length: 20\r\n\r\n{\"hello\":tru";
    var reader: std.Io.Reader = .fixed(input);
    var out: [8192]u8 = undefined;
    var writer: std.Io.Writer = .fixed(&out);

    var probe: RecordingProbe = .{};
    const options = Options{
        .listen = "",
        .handler = Handler.from(RecordingProbe, &probe),
    };
    try serveHttp1(std.testing.io, null, &reader, &writer, options, "");
    try std.testing.expectEqual(@as(usize, 0), probe.calls);
    try std.testing.expect(std.mem.indexOf(u8, writer.buffered(), "400 Bad Request") != null);
}

test "池：并发名额用尽后 tryAcquire 失败，release 后恢复" {
    const io = std.testing.io;
    var pool = try Pool.init(std.testing.allocator, io, 2, 0, null);
    defer pool.deinit();

    try std.testing.expect(pool.tryAcquire());
    try std.testing.expect(pool.tryAcquire());
    // 无名额缓冲：两个连接在服务时第三个必须被拒绝，而不是排队。
    try std.testing.expect(!pool.tryAcquire());
    pool.release();
    try std.testing.expect(pool.tryAcquire());
    pool.release();
    pool.release();

    // 队列容量扩大在册上限：1 个 worker + 2 个等待名额 = 3。
    var queued_pool = try Pool.init(std.testing.allocator, io, 1, 2, null);
    defer queued_pool.deinit();
    try std.testing.expect(queued_pool.tryAcquire());
    try std.testing.expect(queued_pool.tryAcquire());
    try std.testing.expect(queued_pool.tryAcquire());
    try std.testing.expect(!queued_pool.tryAcquire());
}

/// 测试用的已连接 socket 对。Pool.close 会真的关闭排队连接，
/// 因此必须用真实 fd，不能用 -1 假句柄。
const TestSocketPair = struct {
    server: std.Io.net.Stream,
    client: std.Io.net.Stream,

    fn init(io: std.Io) !TestSocketPair {
        _ = io;

        // `Io.net.Socket.createPair` 在当前 Io 实现上返回 EOPNOTSUPP，
        // 直接走 Linux socketpair，测试只在本机 Linux 跑。
        var fds: [2]std.posix.fd_t = undefined;
        const rc = std.os.linux.socketpair(std.posix.AF.UNIX, std.posix.SOCK.STREAM, 0, &fds);
        if (std.posix.errno(rc) != .SUCCESS) return error.SocketPairFailed;

        // address 只用于日志里的 peer 文本，给一个合法的环回地址。
        const address: std.Io.net.IpAddress = .{
            .ip4 = try std.Io.net.Ip4Address.parse("127.0.0.1", 0),
        };

        return .{
            .server = .{ .socket = .{ .handle = fds[0], .address = address } },
            .client = .{ .socket = .{ .handle = fds[1], .address = address } },
        };
    }

    fn deinit(self: *TestSocketPair, io: std.Io) void {
        self.client.close(io);
    }
};

test "池：入队与出队保持顺序，close 关闭排队连接" {
    const io = std.testing.io;

    var pool = try Pool.init(std.testing.allocator, io, 4, 1, null);
    defer pool.deinit();

    var pair = try TestSocketPair.init(io);
    defer pair.deinit(io);

    const opts = Options{
        .listen = "",
        .handler = Handler.from(ProbeHandler, &probe_handler),
    };

    _ = pool.tryAcquire();
    try pool.post(.{ .stream = pair.server, .options = opts });

    try std.testing.expectEqual(@as(usize, 1), pool.queue.items.len);

    const got = try pool.pop();
    try std.testing.expectEqual(pair.server.socket.handle, got.conn.stream.socket.handle);
    try std.testing.expectEqual(@as(usize, pool.queue.items.len), pool.queue_head);

    // close 必须关闭排队连接的 socket：对端读到 EOF 而不是继续挂着。
    _ = pool.tryAcquire();
    try pool.post(.{ .stream = pair.server, .options = opts });
    pool.close();

    var read_buffer: [4]u8 = undefined;
    var reader = pair.client.reader(io, &read_buffer);
    const read_count = try reader.interface.readSliceShort(&read_buffer);
    try std.testing.expectEqual(@as(usize, 0), read_count);
}

test "池：start 启动的 worker 消费连接并被 deinit join" {
    const io = std.testing.io;

    var pool = try Pool.init(std.testing.allocator, io, 1, 1, null);
    try pool.start();
    defer pool.deinit();

    var pair = try TestSocketPair.init(io);
    defer pair.deinit(io);

    const opts = Options{
        .listen = "",
        .handler = Handler.from(ProbeHandler, &probe_handler),
    };

    _ = pool.tryAcquire();
    try pool.post(.{ .stream = pair.server, .options = opts });

    // worker 读到对端未发送任何数据后的 EOF 即收尾并归还名额。
    var spins: usize = 0;
    while (pool.currentPermits() != 1 and spins < 2000) : (spins += 1) {
        try std.Io.sleep(io, .{ .nanoseconds = std.time.ns_per_ms }, .awake);
    }

    try std.testing.expectEqual(@as(usize, 1), pool.currentPermits());
}

const ProbeHandler = struct {
    pub fn handle(_: *ProbeHandler, a: Allocator, request: Request) anyerror!Response {
        _ = a;
        _ = request;
        return .{ .status = 200, .body = .empty };
    }
};

var probe_handler: ProbeHandler = .{};

test "waitForInput：空闲超时返回 false，数据到达返回 true" {
    const io = std.testing.io;

    var pair = try TestSocketPair.init(io);
    defer pair.deinit(io);

    var read_buffer: [16]u8 = undefined;
    var reader = pair.server.reader(io, &read_buffer);

    // 对端不说话：超过 50ms 必须放弃等待。
    try std.testing.expect(!waitForInput(io, pair.server, &reader.interface, 50, null));

    // 对端写入后立即可读。
    var write_buffer: [16]u8 = undefined;
    var writer = pair.client.writer(io, &write_buffer);
    try writer.interface.writeAll("x");
    try writer.interface.flush();

    try std.testing.expect(waitForInput(io, pair.server, &reader.interface, 500, null));

    // 未设置超时（0）时直接放行，不阻塞。
    try std.testing.expect(waitForInput(io, pair.server, &reader.interface, 0, null));
}

test "DeadlineWriter：正常写入与对端不读时超时" {
    const io = std.testing.io;

    var pair = try TestSocketPair.init(io);
    defer pair.deinit(io);

    // 正常写入：对端读走数据。
    var write_buffer: [256]u8 = undefined;
    var writer = DeadlineWriter.init(io, pair.server.socket.handle, &write_buffer, 100, null);
    try writer.interface.writeAll("hello");
    try writer.interface.flush();

    var read_buffer: [8]u8 = undefined;
    var reader = pair.client.reader(io, &read_buffer);
    var got: [5]u8 = undefined;
    try reader.interface.readSliceAll(&got);
    try std.testing.expectEqualStrings("hello", &got);

    // 对端不读：把发送缓冲压到 4 KiB，写 128 KiB 必然在 20ms 内超时。
    const small_send_buffer: c_int = 4096;
    try std.posix.setsockopt(
        pair.server.socket.handle,
        std.posix.SOL.SOCKET,
        std.posix.SO.SNDBUF,
        std.mem.asBytes(&small_send_buffer),
    );

    var blocked_writer = DeadlineWriter.init(io, pair.server.socket.handle, &write_buffer, 20, null);
    const payload: [4096]u8 = @splat('x');
    var sent: usize = 0;
    var failed = false;
    while (sent < 128 * 1024) : (sent += payload.len) {
        blocked_writer.interface.writeAll(&payload) catch {
            failed = true;
            break;
        };
    }
    try std.testing.expect(failed);
}

test "stop：关闭监听、drain 在册连接并返回" {
    const io = std.testing.io;

    var handler_state: ProbeHandler = .{};
    const options = Options{
        .listen = "127.0.0.1:39521",
        .handler = Handler.from(ProbeHandler, &handler_state),
        .workers = 2,
    };

    const server = try start(std.testing.allocator, io, options);
    defer server.deinit();

    const serve_thread = try std.Thread.spawn(.{}, ServeThread.run, .{server});
    defer serve_thread.join();

    // 建一条 keep-alive 连接并完成一次请求，让它处于空闲在册状态。
    const addr = std.Io.net.IpAddress{ .ip4 = try std.Io.net.Ip4Address.parse("127.0.0.1", 39521) };
    var conn = try addr.connect(io, .{ .mode = .stream });
    defer conn.close(io);

    var wbuf: [256]u8 = undefined;
    var wr = conn.writer(io, &wbuf);
    try wr.interface.writeAll("GET /ping HTTP/1.1\r\nHost: h\r\n\r\n");
    try wr.interface.flush();

    var rbuf: [512]u8 = undefined;
    var rd = conn.reader(io, &rbuf);
    _ = try rd.interface.readSliceShort(&rbuf);

    // stop 应让 serve 退出，drain 后强制 shutdown 空闲连接。
    const started = std.Io.Timestamp.now(io, .awake);
    server.stop(30);
    const elapsed_ms = @divTrunc(std.Io.Timestamp.now(io, .awake).nanoseconds - started.nanoseconds, std.time.ns_per_ms);
    try std.testing.expect(elapsed_ms < 2000);

    // 幂等：第二次 stop 直接返回。
    server.stop(30);
}

test "stop：drain 到期强制 shutdown 在册连接" {
    const io = std.testing.io;

    var pair = try TestSocketPair.init(io);
    defer pair.deinit(io);

    var pool = try Pool.init(std.testing.allocator, io, 1, 1, null);
    defer pool.deinit();

    _ = pool.tryAcquire();
    try pool.post(.{ .stream = pair.server, .options = .{ .listen = "", .handler = Handler.from(ProbeHandler, &probe_handler) } });

    // 连接在队列里：shutdownActive 必须让它对端读到 EOF。
    try std.testing.expectEqual(@as(usize, 1), pool.inFlight());
    pool.shutdownActive();

    var read_buffer: [4]u8 = undefined;
    var reader = pair.client.reader(io, &read_buffer);
    try std.testing.expectEqual(@as(usize, 0), try reader.interface.readSliceShort(&read_buffer));
}

test "HTTP1 中间件：缓存命中最短路径跳过终端 handler" {
    const Terminal = struct {
        calls: usize = 0,

        pub fn handle(self: *@This(), _: Allocator, _: Request) anyerror!Response {
            self.calls += 1;
            return .{
                .status = 200,
                .headers = &.{.{ .name = "cache-control", .value = "public, max-age=60" }},
                .body = .{ .bytes = "cached" },
                .no_store = false,
            };
        }
    };

    const input =
        "GET /item HTTP/1.1\r\nhost: h\r\n\r\n" ++
        "GET /item HTTP/1.1\r\nhost: h\r\nconnection: close\r\n\r\n";
    var reader: std.Io.Reader = .fixed(input);
    var output: [4096]u8 = undefined;
    var writer: std.Io.Writer = .fixed(&output);

    var terminal = Terminal{};
    var cache = try ResponseCache.init(std.testing.allocator, std.testing.io, .{
        .max_entries = 2,
        .max_bytes = 2048,
        .max_entry_bytes = 1024,
    });
    defer cache.deinit();

    const stages = [_]Stage{cache.stage()};
    const options = Options{
        .listen = "",
        .handler = Handler.from(Terminal, &terminal),
        .middlewares = &stages,
        .io = std.testing.io,
    };
    try serveHttp1(std.testing.io, null, &reader, &writer, options, "127.0.0.1");

    try std.testing.expectEqual(@as(usize, 1), terminal.calls);
    const written = writer.buffered();
    try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, written, "HTTP/1.1 200"));
    try std.testing.expect(std.mem.indexOf(u8, written, "age: 0") != null);
    try std.testing.expect(std.mem.indexOf(u8, written, "cached") != null);
}
