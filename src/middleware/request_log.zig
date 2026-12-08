//! 顺序执行的 HTTP 请求日志中间件。

const std = @import("std");
const protocol = @import("protocol");

const Allocator = std.mem.Allocator;

/// 一次已完成请求的观测值；路径不含查询串。
pub const Event = struct {
    method: []const u8,
    path: []const u8,
    peer: []const u8,
    status: u16,
    duration_ns: u64,
};

/// 可选的结构化请求事件回调。
pub const Sink = struct {
    context: *anyopaque,
    write_fn: *const fn (context: *anyopaque, event: Event) void,

    /// 包装一个带公开 `write(event: Event)` 方法的对象。
    pub fn from(comptime T: type, instance: *T) Sink {
        return .{ .context = instance, .write_fn = Impl(T).write };
    }
};

fn Impl(comptime T: type) type {
    return struct {
        fn write(context: *anyopaque, event: Event) void {
            const self: *T = @ptrCast(@alignCast(context));
            self.write(event);
        }
    };
}

/// 默认写 `std.log.info`，也可转发到注入的 sink。
pub const RequestLogger = struct {
    sink: ?Sink = null,

    /// sink 为空时使用标准日志。
    pub fn init(sink: ?Sink) RequestLogger {
        return .{ .sink = sink };
    }

    /// 需要记录响应时使用的 stage。
    pub fn stage(self: *RequestLogger) protocol.Stage {
        return .withFinish(RequestLogger, self);
    }

    /// 继续交给数组中的下一级。
    pub fn handle(_: *RequestLogger, _: Allocator, _: *const protocol.Context) anyerror!protocol.StageResult {
        return .next;
    }

    /// 响应确定后输出一次事件；只能读取上下文，不能修改请求或响应。
    pub fn finish(self: *RequestLogger, _: Allocator, request_context: *const protocol.Context, _: bool) void {
        const request = request_context.request;
        const response = request_context.response orelse return;
        const event = Event{
            .method = request.method,
            .path = request.path,
            .peer = request.peer,
            .status = response.status,
            .duration_ns = request.finished_at_ns -| request.received_at_ns,
        };

        if (self.sink) |sink| {
            sink.write_fn(sink.context, event);
            return;
        }

        std.log.info("http {s} {s} {d} {d}ns peer={s}", .{
            event.method,
            event.path,
            event.status,
            event.duration_ns,
            event.peer,
        });
    }
};

test "日志记录状态码和耗时但不记录查询串" {
    const Probe = struct {
        event: ?Event = null,
        pub fn write(self: *@This(), event: Event) void {
            self.event = event;
        }
    };

    var probe: Probe = .{};
    var logger = RequestLogger.init(Sink.from(Probe, &probe));
    const request = protocol.Request{
        .method = "GET",
        .path = "/items",
        .query = "token=hidden",
        .peer = "192.0.2.1",
        .received_at_ns = 10,
        .finished_at_ns = 210,
    };
    var response: protocol.Response = .{ .status = 404 };
    const request_context = protocol.Context{ .request = &request, .response = &response };

    logger.finish(std.testing.allocator, &request_context, true);
    try std.testing.expectEqual(@as(u16, 404), probe.event.?.status);
    try std.testing.expectEqual(@as(u64, 200), probe.event.?.duration_ns);
    try std.testing.expectEqualStrings("/items", probe.event.?.path);
}
