//! 线性中间件注册器与自定义 stage 工厂。

const std = @import("std");
const protocol = @import("protocol");

const Allocator = std.mem.Allocator;

/// 按追加顺序保存 stage 的注册器。
///
/// 注册只追加到数组，不包装下一级，也不形成洋葱调用链。`items` 返回的切片在
/// 下一次 `append` 或 `deinit` 之前有效，调用方必须让注册器和 server 活得一样久。
pub const Registry = struct {
    allocator: Allocator,
    stages: std.ArrayListUnmanaged(protocol.Stage) = .empty,

    /// `allocator` 只负责 stage 数组，不负责中间件实例本身。
    pub fn init(allocator: Allocator) Registry {
        return .{ .allocator = allocator };
    }

    /// 释放数组存储；不会释放中间件实例。
    pub fn deinit(self: *Registry) void {
        self.stages.deinit(self.allocator);
        self.stages = .empty;
    }

    /// 追加一个已构造的 stage。
    pub fn append(self: *Registry, stage: protocol.Stage) !void {
        try self.stages.append(self.allocator, stage);
    }

    /// 从带 `handle` 的类型追加 stage。
    pub fn appendFrom(self: *Registry, comptime T: type, instance: *T) !void {
        try self.append(protocol.Stage.from(T, instance));
    }

    /// 从带公开 `handle` 与 `finish` 的类型追加 stage。
    pub fn appendWithFinish(self: *Registry, comptime T: type, instance: *T) !void {
        try self.append(protocol.Stage.withFinish(T, instance));
    }

    /// 已注册 stage 的只读切片。
    pub fn items(self: *const Registry) []const protocol.Stage {
        return self.stages.items;
    }
};

/// 把带 `handle` 的类型包装成 stage。
pub fn define(comptime T: type, instance: *T) protocol.Stage {
    return protocol.Stage.from(T, instance);
}

/// 把带公开 `handle` 与 `finish` 的类型包装成 stage。
pub fn defineWithFinish(comptime T: type, instance: *T) protocol.Stage {
    return protocol.Stage.withFinish(T, instance);
}

test "注册器按追加顺序保存 stage" {
    const Noop = struct {
        pub fn handle(_: *@This(), _: Allocator, _: *const protocol.Context) anyerror!protocol.StageResult {
            return .next;
        }
    };

    var registry = Registry.init(std.testing.allocator);
    defer registry.deinit();

    var first = Noop{};
    var second = Noop{};
    try registry.appendFrom(Noop, &first);
    try registry.append(define(Noop, &second));

    try std.testing.expectEqual(@as(usize, 2), registry.items().len);
}
