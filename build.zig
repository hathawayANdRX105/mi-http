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

    const protocol_mod = b.createModule(.{
        .root_source_file = b.path("src/protocol.zig"),
        .target = target,
        .optimize = optimize,
    });
    const middleware_mod = b.createModule(.{
        .root_source_file = b.path("src/middleware/root.zig"),
        .target = target,
        .optimize = optimize,
    });
    middleware_mod.addImport("protocol", protocol_mod);
    const http_serve = b.addModule("http_serve", .{
        .root_source_file = b.path("src/serve.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "httpx", .module = httpx_mod },
            .{ .name = "protocol", .module = protocol_mod },
            .{ .name = "middleware", .module = middleware_mod },
        },
    });

    // 通用路径路由器：不依赖 httpx，也不认识业务 handler 的具体类型。
    const http_router = b.addModule("http_router", .{
        .root_source_file = b.path("src/router.zig"),
        .target = target,
        .optimize = optimize,
    });

    // 示例只依赖对外 http_serve 模块，验证外部项目能这样使用本库。
    const example_exe = b.addExecutable(.{
        .name = "middleware-example",
        .root_module = b.createModule(.{
            .root_source_file = b.path("example/usage.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "http_serve", .module = http_serve }},
        }),
    });
    const example_step = b.step("example", "Build the middleware example");
    example_step.dependOn(&example_exe.step);
    const run_example = b.addRunArtifact(example_exe);
    const run_example_step = b.step("run-example", "Run the middleware example");
    run_example_step.dependOn(&run_example.step);

    const middleware_example_exe = b.addExecutable(.{
        .name = "middleware-demo",
        .root_module = b.createModule(.{
            .root_source_file = b.path("example/middleware.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "http_serve", .module = http_serve }},
        }),
    });
    const middleware_example_step = b.step("middleware-example", "Build the middleware demo");
    middleware_example_step.dependOn(&middleware_example_exe.step);
    const run_middleware_example = b.addRunArtifact(middleware_example_exe);
    const run_middleware_example_step = b.step("run-middleware-example", "Run the middleware demo");
    run_middleware_example_step.dependOn(&run_middleware_example.step);

    var test_step = b.step("test", "Run HTTP transport and router tests");
    const tests = b.addTest(.{ .root_module = http_serve });
    test_step.dependOn(&b.addRunArtifact(tests).step);

    const http2_tests = b.createModule(.{
        .root_source_file = b.path("src/http2.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "httpx", .module = httpx_mod },
            .{ .name = "protocol", .module = protocol_mod },
        },
    });
    const http2_test = b.addTest(.{ .root_module = http2_tests });
    test_step.dependOn(&b.addRunArtifact(http2_test).step);

    const router_test = b.addTest(.{ .root_module = http_router });
    test_step.dependOn(&b.addRunArtifact(router_test).step);

    const http3_tests = b.createModule(.{
        .root_source_file = b.path("src/http3.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "httpx", .module = httpx_mod },
            .{ .name = "protocol", .module = protocol_mod },
        },
    });
    const http3_test = b.addTest(.{ .root_module = http3_tests });
    test_step.dependOn(&b.addRunArtifact(http3_test).step);
    const middleware_tests = b.createModule(.{
        .root_source_file = b.path("src/middleware/root.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{ .name = "protocol", .module = protocol_mod }},
    });
    const middleware_test = b.addTest(.{ .root_module = middleware_tests });
    test_step.dependOn(&b.addRunArtifact(middleware_test).step);
}
