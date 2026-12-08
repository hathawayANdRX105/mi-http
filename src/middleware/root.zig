//! 聚合导出可挂到 HTTP server 的请求中间件。

const std = @import("std");
pub const RequestLogger = @import("request_log.zig").RequestLogger;
pub const RateLimit = @import("rpm_limit.zig").RateLimit;
pub const Registry = @import("registry.zig").Registry;
pub const define = @import("registry.zig").define;
pub const defineWithFinish = @import("registry.zig").defineWithFinish;
pub const ResponseCache = @import("response_cache.zig").ResponseCache;
test {
    std.testing.refAllDecls(@import("request_log.zig"));
    std.testing.refAllDecls(@import("rpm_limit.zig"));
    std.testing.refAllDecls(@import("response_cache.zig"));
    std.testing.refAllDecls(@import("registry.zig"));
}
