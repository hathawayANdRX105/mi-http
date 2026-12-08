//! 两种自定义中间件：只处理请求的，以及同时观察响应的。
//!
//! 中间件永远只拿到只读 `Context`，不能直接改 `Request` 或 `Response`。

const std = @import("std");
const http = @import("http_serve");

const Allocator = std.mem.Allocator;

/// 校验固定 API key。失败时短路返回 401/403。
pub const ApiKey = struct {
    expected: []const u8,
    header_name: []const u8 = "x-api-key",

    /// `expected` 必须比中间件和 server 活得久。
    pub fn init(expected: []const u8) ApiKey {
        return .{ .expected = expected };
    }

    /// Stage 的请求阶段；必须是 pub。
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

/// 记录每个请求的耗时；通过 `Registry.appendWithFinish` 注册。
pub const Timing = struct {
    /// 只读观察最终响应，不能修改它。
    pub fn handle(_: *Timing, _: Allocator, _: *const http.Context) !http.StageResult {
        return .next;
    }

    /// 完成阶段；必须是 pub。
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
