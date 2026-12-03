const std = @import("std");

// mi-http —— 与应用无关的 HTTP/1.1 + h2c 服务库。
//
// 依赖方向：http_serve -> httpx；调用方通过 Handler 注入请求处理逻辑。
// 本包不包含路由、认证、数据库或任何产品词汇。

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const httpx_dep = b.dependency("httpx", .{ .target = target, .optimize = optimize });
    const httpx_mod = httpx_dep.module("httpx");

    const http_serve = b.addModule("http_serve", .{
        .root_source_file = b.path("src/serve.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{ .name = "httpx", .module = httpx_mod }},
    });

    var test_step = b.step("test", "Run HTTP transport tests");
    const tests = b.addTest(.{ .root_module = http_serve });
    test_step.dependOn(&b.addRunArtifact(tests).step);

    const http2_tests = b.createModule(.{
        .root_source_file = b.path("src/http2.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{ .name = "httpx", .module = httpx_mod }},
    });
    const http2_test = b.addTest(.{ .root_module = http2_tests });
    test_step.dependOn(&b.addRunArtifact(http2_test).step);
}
