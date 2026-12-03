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
    /// 对端 socket 地址文本（`ip:port`）；不可用时为空。
    peer: []const u8 = "",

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

pub const Options = struct {
    /// 要绑定的 `host:port`。
    listen: []const u8,
    /// 请求体上限（字节）。超过上限的请求会在处理器运行前返回 413，
    /// 因此单个客户端无法耗尽进程资源。
    max_body_bytes: usize = 16 * 1024,
    handler: Handler,
};
