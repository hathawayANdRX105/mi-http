//! 通用 HTTP 路由器。
//!
//! 本模块负责“方法 + 路径模板 -> handler + 路径参数”。业务路由表直接携带
//! handler 与调用方定义的 `meta`，产品入口把若干组路由表交给 `Router.init`；
//! 路由器自己持有段树、路径副本与路由条目。它不碰 HTTP 解码、认证、数据库
//! 或任何业务词汇，`meta` 的含义由调用方解释。
//!
//! 只关心路径匹配的调用方可以直接用底层的 `PathIndex`；业务产品用
//! `Router` 即可，不必自己组装索引。
//!
//! 匹配结构是段树 segment trie。静态段优先，其次 `:param`，最后
//! `*catch-all`。静态分支失败时会回溯到参数分支。
//!
//! 模板语法：
//!
//!   /items                  精确段
//!   /items/:id              单段参数，匹配任意一个非空段
//!   /files/*path            末尾 catch-all，匹配剩余路径，可为空
//!
//! 同一 method 下同一路径形状只能注册一次。`/items/:x` 与
//! `/items/:y` 视为同一形状，注册期直接报错，而不是运行期猜一个。

const std = @import("std");

/// HTTP 方法。路由模板按方法分树。HEAD 可回退到 GET。
pub const Method = enum {
    get,
    post,
    put,
    patch,
    delete,
    head,
    options,
};

const method_count: usize = @typeInfo(Method).@"enum".field_names.len;

comptime {
    if (method_count > @bitSizeOf(u8)) @compileError("MethodSet 的位宽小于 Method 数量");
}

/// 一个已提取的路径参数。`value` 直接切片请求路径，不复制。
pub const PathParam = struct {
    /// 模板中 `:name` 或 `*name` 的名字。
    name: []const u8,
    /// 请求路径中对应的段或剩余路径。
    value: []const u8,
};

/// 单条路由可提取的参数上限。
pub const max_path_params: usize = 8;

/// 单条路径参与匹配的段数上限。
const max_path_segments: usize = 32;

/// 一次匹配提取出的全部参数。
///
/// 固定容量，避免每个请求分配。超出的路由在注册期被拒绝。参数值直接
/// 切片请求路径，调用方必须保证路径在读取参数期间有效。
pub const PathParams = struct {
    /// 内部存储。用 `at`、`get`、`slice` 读取，不要直接改动。
    storage: [max_path_params]PathParam = @splat(PathParam{ .name = "", .value = "" }),
    /// 已写入 `storage` 的参数数量。
    len: usize = 0,

    /// 按名字取参数值。不存在返回 null。
    pub fn get(self: *const PathParams, name: []const u8) ?[]const u8 {
        for (self.storage[0..self.len]) |param| {
            if (std.mem.eql(u8, param.name, name)) return param.value;
        }
        return null;
    }

    /// 按出现顺序取参数。下标越界返回 null。
    pub fn at(self: *const PathParams, index: usize) ?PathParam {
        if (index >= self.len) return null;
        return self.storage[index];
    }

    /// 已提取参数的只读切片，顺序与路径中的出现顺序一致。
    pub fn slice(self: *const PathParams) []const PathParam {
        return self.storage[0..self.len];
    }

    fn push(self: *PathParams, name: []const u8, value: []const u8) bool {
        if (self.len >= max_path_params) return false;

        self.storage[self.len] = PathParam{ .name = name, .value = value };
        self.len += 1;
        return true;
    }
};

/// 某条路径允许的方法集合，用于构造 405 的 `Allow` 头。
pub const MethodSet = struct {
    /// 每个 bit 对应一个 `Method`，顺序由枚举定义。
    bits: u8 = 0,

    /// 加入一个允许的方法。
    pub fn add(self: *MethodSet, method: Method) void {
        self.bits |= bit(method);
    }

    /// 是否允许该方法。
    pub fn has(self: MethodSet, method: Method) bool {
        return self.bits & bit(method) != 0;
    }

    /// 是否没有任何方法。
    pub fn isEmpty(self: MethodSet) bool {
        return self.bits == 0;
    }

    /// 允许的方法数量。GET 自动带上的 HEAD 也计入。
    pub fn count(self: MethodSet) usize {
        return @intCast(@popCount(self.bits));
    }

    fn bit(method: Method) u8 {
        const one: u8 = 1;
        return one << @intCast(@backingInt(method));
    }
};

/// `PathIndex.init` 可能返回的错误。
pub const InitError = error{
    OutOfMemory,
    InvalidPath,
    EmptyParameter,
    DuplicateParameter,
    TooManyParameters,
    TooManySegments,
    CatchAllNotLast,
    DuplicateRoute,
};

/// 路由模板。只含索引需要的字段。handler 与 meta 留在调用方的路由表。
pub const RouteTemplate = struct {
    /// 该模板接受的 HTTP 方法。
    method: Method,
    /// 以 `/` 开头的路径模板。
    path: []const u8,
};

/// 一次命中。
pub const RouteMatch = struct {
    /// 在 `PathIndex.templates()` 中的下标，调用方用它取自己的 handler / meta。
    template_index: usize,
    /// 本次请求提取出的路径参数。
    params: PathParams,
};

/// 段树节点。只由 `PathIndex` 在注册期创建，匹配期只读。
const PathNode = struct {
    static_children: std.StringHashMapUnmanaged(*PathNode) = .empty,
    param_child: ?*PathNode = null,
    catch_all_child: ?*PathNode = null,
    param_name: []const u8 = "",
    catch_all_name: []const u8 = "",
    template_index: ?usize = null,
};

/// 路径索引。
///
/// 索引拥有所有节点与路径副本。`init` 后按指针传递，不要按值复制，
/// 否则两个副本各自 `deinit` 会重复释放。
pub const PathIndex = struct {
    /// 承担节点、路径副本与模板数组的分配器。
    allocator: std.mem.Allocator,
    /// 按注册顺序保存的模板。
    route_templates: []RouteTemplate,
    /// `route_templates` 中已经初始化的数量。
    template_count: usize,
    /// 每个方法一棵段树。
    roots: [method_count]?*PathNode,

    /// 用若干组路由模板构造索引。
    ///
    /// `allocator` 提供节点、路径副本与模板数组的内存。`groups` 本身
    /// 只需在调用期间有效。每条模板的路径会被复制并由索引持有。返回
    /// 的下标按 `groups` 的展开顺序编号，调用方的 handler/meta 表必须
    /// 用同一顺序对齐。
    ///
    /// 错误：`InvalidPath`、`EmptyParameter`、`DuplicateParameter`、
    /// `TooManyParameters`、`TooManySegments`、`CatchAllNotLast`、
    /// `DuplicateRoute`、`OutOfMemory`。任何错误都不会留下已获取的资源。
    pub fn init(allocator: std.mem.Allocator, groups: []const []const RouteTemplate) InitError!PathIndex {
        var total: usize = 0;
        for (groups) |group| total += group.len;

        const route_storage = try allocator.alloc(RouteTemplate, total);

        var self = PathIndex{
            .allocator = allocator,
            .route_templates = route_storage,
            .template_count = 0,
            .roots = @splat(null),
        };
        errdefer self.deinit();

        var index: usize = 0;
        for (groups) |group| {
            for (group) |template| {
                const owned_path = try allocator.dupe(u8, template.path);
                errdefer allocator.free(owned_path);

                const owned_template = RouteTemplate{ .method = template.method, .path = owned_path };
                try self.insert(index, owned_template);

                self.route_templates[index] = owned_template;
                self.template_count += 1;
                index += 1;
            }
        }
        return self;
    }

    /// 释放全部节点、路径副本与模板数组。只能对 `init` 成功的实例调用一次。
    pub fn deinit(self: *PathIndex) void {
        for (self.roots) |maybe_root| {
            if (maybe_root) |root| self.freePathNode(root);
        }
        for (self.route_templates[0..self.template_count]) |template| self.allocator.free(template.path);
        self.allocator.free(self.route_templates);
    }

    /// 注册顺序的全部模板，供诊断和测试遍历。下标与 `RouteMatch.template_index` 对齐。
    pub fn templates(self: *const PathIndex) []const RouteTemplate {
        return self.route_templates[0..self.template_count];
    }

    /// 路径 -> 路由下标 + 参数。HEAD 没有显式路由时回退到 GET。
    ///
    /// `path` 必须不含 query/fragment 且以 `/` 开头。返回参数的切片借用
    /// `path`，调用方必须保证路径在读取参数期间有效。
    pub fn match(self: *const PathIndex, method: Method, path: []const u8) ?RouteMatch {
        var segments: [max_path_segments][]const u8 = undefined;
        var starts: [max_path_segments]usize = undefined;
        const count = splitPath(path, &segments, &starts) orelse return null;
        if (self.matchSegments(method, path, segments[0..count], starts[0..count])) |found| {
            return found;
        }
        if (method == .head) {
            return self.matchSegments(.get, path, segments[0..count], starts[0..count]);
        }
        return null;
    }

    /// 该路径允许的方法。GET 存在时自动包含 HEAD。
    pub fn allowedMethods(self: *const PathIndex, path: []const u8) MethodSet {
        var result = MethodSet{};
        var segments: [max_path_segments][]const u8 = undefined;
        var starts: [max_path_segments]usize = undefined;
        const count = splitPath(path, &segments, &starts) orelse return result;

        inline for (@typeInfo(Method).@"enum".field_values) |value| {
            const method: Method = @fromBackingInt(@intCast(value));
            if (self.matchSegments(method, path, segments[0..count], starts[0..count]) != null) {
                result.add(method);
            }
        }
        if (result.has(.get)) result.add(.head);
        return result;
    }

    fn matchSegments(
        self: *const PathIndex,
        method: Method,
        path: []const u8,
        segments: []const []const u8,
        starts: []const usize,
    ) ?RouteMatch {
        const root = self.roots[@backingInt(method)] orelse return null;
        var params = PathParams{};
        const node = matchNode(root, path, segments, starts, 0, &params) orelse return null;
        const index = node.template_index orelse return null;
        return RouteMatch{ .template_index = index, .params = params };
    }

    fn insert(self: *PathIndex, index: usize, template: RouteTemplate) InitError!void {
        const path = template.path;
        if (path.len == 0 or path[0] != '/') return error.InvalidPath;
        if (std.mem.indexOfAny(u8, path, "?#") != null) return error.InvalidPath;

        const root = try self.rootForMethod(template.method);
        if (std.mem.eql(u8, path, "/")) {
            if (root.template_index != null) return error.DuplicateRoute;
            root.template_index = index;
            return;
        }

        var it = std.mem.splitScalar(u8, path, '/');
        _ = it.next(); // 去掉前导 '/'

        var node = root;
        var saw_catch_all = false;
        var segment_count: usize = 0;
        var param_names: [max_path_params][]const u8 = @splat("");
        var param_count: usize = 0;

        while (it.next()) |segment| {
            if (saw_catch_all) return error.CatchAllNotLast;
            if (segment.len == 0) return error.InvalidPath;
            segment_count += 1;
            if (segment_count > max_path_segments) return error.TooManySegments;

            if (segment[0] == ':') {
                const name = segment[1..];
                if (name.len == 0) return error.EmptyParameter;
                for (param_names[0..param_count]) |existing| {
                    if (std.mem.eql(u8, existing, name)) return error.DuplicateParameter;
                }
                if (param_count >= max_path_params) return error.TooManyParameters;
                param_names[param_count] = name;
                param_count += 1;

                if (node.param_child) |child| {
                    node = child;
                } else {
                    const child = try self.createPathNode();
                    child.param_name = name;
                    node.param_child = child;
                    node = child;
                }
            } else if (segment[0] == '*') {
                const name = segment[1..];
                if (name.len == 0) return error.EmptyParameter;
                for (param_names[0..param_count]) |existing| {
                    if (std.mem.eql(u8, existing, name)) return error.DuplicateParameter;
                }
                if (param_count >= max_path_params) return error.TooManyParameters;
                param_names[param_count] = name;
                param_count += 1;

                if (node.catch_all_child != null) return error.DuplicateRoute;
                const child = try self.createPathNode();
                child.catch_all_name = name;
                node.catch_all_child = child;
                node = child;
                saw_catch_all = true;
            } else {
                if (node.static_children.get(segment)) |child| {
                    node = child;
                } else {
                    const child = try self.createPathNode();
                    node.static_children.put(self.allocator, segment, child) catch |err| {
                        self.allocator.destroy(child);
                        return err;
                    };
                    node = child;
                }
            }
        }

        if (node.template_index != null) return error.DuplicateRoute;
        node.template_index = index;
    }

    fn rootForMethod(self: *PathIndex, method: Method) InitError!*PathNode {
        const index = @backingInt(method);
        if (self.roots[index]) |root| return root;
        const root = try self.createPathNode();
        self.roots[index] = root;
        return root;
    }

    fn createPathNode(self: *PathIndex) InitError!*PathNode {
        const node = try self.allocator.create(PathNode);
        node.* = PathNode{};
        return node;
    }

    fn freePathNode(self: *PathIndex, node: *PathNode) void {
        var it = node.static_children.iterator();
        while (it.next()) |entry| self.freePathNode(entry.value_ptr.*);
        node.static_children.deinit(self.allocator);
        if (node.param_child) |child| self.freePathNode(child);
        if (node.catch_all_child) |child| self.freePathNode(child);
        self.allocator.destroy(node);
    }
};

/// 传输层与业务层共享的请求头。
pub const Header = struct {
    /// 头名，按 HTTP 惯例大小写不敏感比较。
    name: []const u8,
    /// 头值。
    value: []const u8,
};

/// 路由器交给 handler 的请求。
///
/// 只包含传输层的通用字段。业务上下文（数据库句柄、认证结果、配置）放在
/// `context` 里，由调用方解释；路由器不读取它。
pub const Request = struct {
    /// HTTP 方法。
    method: Method,
    /// 不含查询串的路径。
    path: []const u8,
    /// 原始查询串，不含 `?`。
    query: []const u8 = "",
    /// 请求头。
    headers: []const Header = &.{},
    /// 请求体。
    body: []const u8 = "",
    /// 调用方上下文。
    context: ?*anyopaque = null,

    /// 按名字取请求头，大小写不敏感；不存在返回 null。
    pub fn header(self: *const Request, name: []const u8) ?[]const u8 {
        for (self.headers) |candidate| {
            if (std.ascii.eqlIgnoreCase(candidate.name, name)) return candidate.value;
        }
        return null;
    }
};

/// 通用流式响应体。
pub const Stream = struct {
    /// 流状态。
    context: *anyopaque,
    /// 取下一块；null 表示结束。
    next_fn: *const fn (context: *anyopaque) anyerror!?[]const u8,
    /// 释放流状态；只能调用一次。
    deinit_fn: *const fn (context: *anyopaque) void,
};

/// 路由器接受的响应。
pub const Response = struct {
    /// HTTP 状态码。
    status: u16 = 200,
    /// 响应类型。null 表示不设置 content-type。
    content_type: ?[]const u8 = null,
    /// 一次性响应体。
    body: []const u8 = "",
    /// 拉取式流式体。null 表示非流式响应。
    stream: ?Stream = null,
};

/// 业务 handler。
///
/// `params` 由路由器提取，生命周期与本次请求一致。
pub const Handler = *const fn (
    a: std.mem.Allocator,
    req: *const Request,
    params: *const PathParams,
) anyerror!Response;

/// 一条已注册的路由。
pub const Route = struct {
    /// 该路由接受的 HTTP 方法。
    method: Method,
    /// 以 `/` 开头的路径模板；由路由器持有。
    path: []const u8,
    /// 直接调用的业务 handler。
    handler: Handler,
    /// 调用方定义的标记，路由器不解释。认证策略可放这里。
    /// 必填：没有默认值，避免漏写时静默落到默认权限。
    meta: u32,
};

/// 一次路由命中。
pub const Match = struct {
    /// 命中的路由。
    route: *const Route,
    /// 本次请求提取出的路径参数。
    params: PathParams,
};

/// 路由器：注册一组业务路由并负责路径匹配。
///
/// `Router` 拥有路由路径与段树。`init` 后按指针传递，不要按值复制，
/// 否则两个副本各自 `deinit` 会重复释放。
pub const Router = struct {
    allocator: std.mem.Allocator,
    path_index: PathIndex,
    route_entries: []Route,
    route_count: usize,

    /// 用若干组路由构造路由器。
    ///
    /// `groups` 的顺序决定 `routes()` 的顺序。每条路由的 `path` 会被复制
    /// 并由路由器持有，因此调用方的静态路由表可以在 `init` 后释放。
    ///
    /// 错误：`InitError` 中的路径/冲突错误，以及 `OutOfMemory`。任何错误
    /// 都不会留下已获取的资源。
    pub fn init(allocator: std.mem.Allocator, groups: []const []const Route) InitError!Router {
        var total: usize = 0;
        for (groups) |group| total += group.len;

        const route_templates = try allocator.alloc(RouteTemplate, total);
        defer allocator.free(route_templates);

        var route_index: usize = 0;
        for (groups) |group| {
            for (group) |route| {
                route_templates[route_index] = .{ .method = route.method, .path = route.path };
                route_index += 1;
            }
        }

        var path_index = try PathIndex.init(allocator, &.{route_templates});
        errdefer path_index.deinit();

        const route_entries = try allocator.alloc(Route, total);
        route_index = 0;
        for (groups) |group| {
            for (group) |route| {
                route_entries[route_index] = .{
                    .method = route.method,
                    .path = path_index.templates()[route_index].path,
                    .handler = route.handler,
                    .meta = route.meta,
                };
                route_index += 1;
            }
        }

        return .{
            .allocator = allocator,
            .path_index = path_index,
            .route_entries = route_entries,
            .route_count = total,
        };
    }

    /// 释放全部路由、路径副本与段树。只能对 `init` 成功的实例调用一次。
    pub fn deinit(self: *Router) void {
        self.path_index.deinit();
        self.allocator.free(self.route_entries);
    }

    /// 注册顺序的全部路由。
    pub fn routes(self: *const Router) []const Route {
        return self.route_entries[0..self.route_count];
    }

    /// 路径 -> 路由 + 参数。HEAD 没有显式路由时回退到 GET。
    ///
    /// `path` 必须不含 query/fragment 且以 `/` 开头。返回参数的切片借用
    /// `path`，调用方必须保证路径在读取参数期间有效。
    pub fn match(self: *const Router, method: Method, path: []const u8) ?Match {
        const matched = self.path_index.match(method, path) orelse return null;
        return Match{
            .route = &self.route_entries[matched.template_index],
            .params = matched.params,
        };
    }

    /// 该路径允许的方法。GET 存在时自动包含 HEAD。
    pub fn allowedMethods(self: *const Router, path: []const u8) MethodSet {
        return self.path_index.allowedMethods(path);
    }
};

fn matchNode(
    node: *const PathNode,
    path: []const u8,
    segments: []const []const u8,
    starts: []const usize,
    index: usize,
    params: *PathParams,
) ?*const PathNode {
    if (index == segments.len) {
        if (node.template_index != null) return node;
        if (node.catch_all_child) |child| {
            if (child.template_index != null) {
                if (params.push(child.catch_all_name, "")) return child;
            }
        }
        return null;
    }

    const segment = segments[index];
    if (node.static_children.get(segment)) |child| {
        if (matchNode(child, path, segments, starts, index + 1, params)) |found| return found;
    }

    if (node.param_child) |child| {
        const saved = params.len;
        if (params.push(child.param_name, segment)) {
            if (matchNode(child, path, segments, starts, index + 1, params)) |found| return found;
        }
        params.len = saved;
    }

    if (node.catch_all_child) |child| {
        if (child.template_index != null) {
            const rest = path[starts[index]..];
            if (params.push(child.catch_all_name, rest)) return child;
        }
    }
    return null;
}

fn splitPath(
    path: []const u8,
    segments: *[max_path_segments][]const u8,
    starts: *[max_path_segments]usize,
) ?usize {
    if (path.len == 0 or path[0] != '/') return null;
    if (std.mem.indexOfAny(u8, path, "?#") != null) return null;
    if (path.len == 1) return 0;

    var count: usize = 0;
    var pos: usize = 1;
    while (pos <= path.len) {
        if (count == max_path_segments) return null;
        const start = pos;
        const relative_slash = std.mem.indexOfScalar(u8, path[pos..], '/');
        const slash = if (relative_slash) |offset| pos + offset else path.len;
        const segment = path[start..slash];
        if (segment.len == 0) return null;
        segments[count] = segment;
        starts[count] = start;
        count += 1;
        if (slash == path.len) break;
        pos = slash + 1;
    }
    return count;
}

fn testHandlerList(a: std.mem.Allocator, req: *const Request, params: *const PathParams) !Response {
    _ = a;
    _ = req;
    _ = params;
    return .{ .status = 200, .body = "list" };
}

fn testHandlerGet(a: std.mem.Allocator, req: *const Request, params: *const PathParams) !Response {
    _ = a;
    _ = req;
    _ = params;
    return .{ .status = 200, .body = "get" };
}

fn testHandlerCreate(a: std.mem.Allocator, req: *const Request, params: *const PathParams) !Response {
    _ = a;
    _ = req;
    _ = params;
    return .{ .status = 201, .body = "create" };
}

const router_test_list = [_]Route{
    .{ .method = .get, .path = "/items", .handler = testHandlerList, .meta = 1 },
    .{ .method = .get, .path = "/items/:id", .handler = testHandlerGet, .meta = 2 },
};

const router_test_write = [_]Route{
    .{ .method = .post, .path = "/items", .handler = testHandlerCreate, .meta = 3 },
};

const router_test_groups = [_][]const Route{ &router_test_list, &router_test_write };

test "Router 组装多组路由并保留 handler 与 meta" {
    var router = try Router.init(std.testing.allocator, &router_test_groups);
    defer router.deinit();

    const registered = router.routes();
    try std.testing.expectEqual(3, registered.len);
    try std.testing.expectEqualStrings("/items", registered[0].path);
    try std.testing.expectEqualStrings("/items/:id", registered[1].path);
    try std.testing.expectEqualStrings("/items", registered[2].path);

    const list_match = router.match(.get, "/items") orelse return error.TestExpectedMatch;
    try std.testing.expect(list_match.route.handler == testHandlerList);
    try std.testing.expectEqual(1, list_match.route.meta);

    const get_match = router.match(.get, "/items/42") orelse return error.TestExpectedMatch;
    try std.testing.expect(get_match.route.handler == testHandlerGet);
    try std.testing.expectEqual(2, get_match.route.meta);
    try std.testing.expectEqualStrings("42", get_match.params.get("id").?);

    const create_match = router.match(.post, "/items") orelse return error.TestExpectedMatch;
    try std.testing.expect(create_match.route.handler == testHandlerCreate);
    try std.testing.expectEqual(3, create_match.route.meta);
}

test "Router 的 allowedMethods 与路径参数来自同一棵树" {
    var router = try Router.init(std.testing.allocator, &router_test_groups);
    defer router.deinit();

    const allowed = router.allowedMethods("/items");
    try std.testing.expect(allowed.has(.get));
    try std.testing.expect(allowed.has(.post));
    try std.testing.expect(allowed.has(.head));
    try std.testing.expect(!allowed.has(.delete));
}

fn initRouterThenDeinit(allocator: std.mem.Allocator) !void {
    var router = try Router.init(allocator, &router_test_groups);
    router.deinit();
}

test "Router.init 的分配失败路径释放已获取资源" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, initRouterThenDeinit, .{});
}

test "Router 空路由表可以初始化和释放" {
    const empty_groups = [_][]const Route{};
    var router = try Router.init(std.testing.allocator, &empty_groups);
    defer router.deinit();

    try std.testing.expectEqual(0, router.routes().len);
    try std.testing.expect(router.match(.get, "/") == null);
}

test "静态段优先于参数段" {
    const route_templates = [_]RouteTemplate{
        .{ .method = .get, .path = "/items/me" },
        .{ .method = .get, .path = "/items/:id" },
    };
    const groups = [_][]const RouteTemplate{&route_templates};

    var path_index = try PathIndex.init(std.testing.allocator, &groups);
    defer path_index.deinit();

    const static_match = path_index.match(.get, "/items/me") orelse return error.TestExpectedMatch;
    try std.testing.expectEqual(0, static_match.template_index);

    const param_match = path_index.match(.get, "/items/42") orelse return error.TestExpectedMatch;
    try std.testing.expectEqual(1, param_match.template_index);
    try std.testing.expectEqualStrings("42", param_match.params.get("id").?);
}

test "静态分支失败后回溯到参数分支" {
    const route_templates = [_]RouteTemplate{
        .{ .method = .get, .path = "/a/b/c" },
        .{ .method = .get, .path = "/a/:x/d" },
    };
    const groups = [_][]const RouteTemplate{&route_templates};

    var path_index = try PathIndex.init(std.testing.allocator, &groups);
    defer path_index.deinit();

    const matched = path_index.match(.get, "/a/b/d") orelse return error.TestExpectedMatch;
    try std.testing.expectEqual(1, matched.template_index);
    try std.testing.expectEqualStrings("b", matched.params.get("x").?);
}

test "catch-all 取剩余路径且优先级最低" {
    const route_templates = [_]RouteTemplate{
        .{ .method = .get, .path = "/files/*path" },
        .{ .method = .get, .path = "/files/index" },
        .{ .method = .get, .path = "/files" },
    };
    const groups = [_][]const RouteTemplate{&route_templates};

    var path_index = try PathIndex.init(std.testing.allocator, &groups);
    defer path_index.deinit();

    const static_match = path_index.match(.get, "/files/index") orelse return error.TestExpectedMatch;
    try std.testing.expectEqual(1, static_match.template_index);

    const exact_match = path_index.match(.get, "/files") orelse return error.TestExpectedMatch;
    try std.testing.expectEqual(2, exact_match.template_index);

    const catch_all_match = path_index.match(.get, "/files/a/b.txt") orelse return error.TestExpectedMatch;
    try std.testing.expectEqual(0, catch_all_match.template_index);
    try std.testing.expectEqualStrings("a/b.txt", catch_all_match.params.get("path").?);
}

test "同一 method 的相同形状在注册期拒绝" {
    const route_templates = [_]RouteTemplate{
        .{ .method = .get, .path = "/items/:id" },
        .{ .method = .get, .path = "/items/:name" },
    };
    const groups = [_][]const RouteTemplate{&route_templates};

    try std.testing.expectError(error.DuplicateRoute, PathIndex.init(std.testing.allocator, &groups));
}

test "不同 method 可以注册同一路径" {
    const route_templates = [_]RouteTemplate{
        .{ .method = .get, .path = "/items/:id" },
        .{ .method = .put, .path = "/items/:id" },
        .{ .method = .delete, .path = "/items/:id" },
    };
    const groups = [_][]const RouteTemplate{&route_templates};

    var path_index = try PathIndex.init(std.testing.allocator, &groups);
    defer path_index.deinit();

    try std.testing.expectEqual(0, path_index.match(.get, "/items/1").?.template_index);
    try std.testing.expectEqual(1, path_index.match(.put, "/items/1").?.template_index);
    try std.testing.expectEqual(2, path_index.match(.delete, "/items/1").?.template_index);
    try std.testing.expect(path_index.match(.post, "/items/1") == null);
}

test "HEAD 没有显式路由时回退到 GET" {
    const route_templates = [_]RouteTemplate{
        .{ .method = .get, .path = "/health" },
    };
    const groups = [_][]const RouteTemplate{&route_templates};

    var path_index = try PathIndex.init(std.testing.allocator, &groups);
    defer path_index.deinit();

    try std.testing.expectEqual(0, path_index.match(.head, "/health").?.template_index);
}

test "根路径、非法模板与重复参数" {
    const route_templates = [_]RouteTemplate{
        .{ .method = .get, .path = "/" },
        .{ .method = .get, .path = "/files/*path" },
    };
    const groups = [_][]const RouteTemplate{&route_templates};

    var path_index = try PathIndex.init(std.testing.allocator, &groups);
    defer path_index.deinit();

    try std.testing.expectEqual(0, path_index.match(.get, "/").?.template_index);
    try std.testing.expect(path_index.match(.get, "") == null);
    try std.testing.expect(path_index.match(.get, "relative") == null);
    try std.testing.expect(path_index.match(.get, "/files/") == null);

    const invalid = [_]RouteTemplate{
        .{ .method = .get, .path = "/a/*rest/b" },
    };
    const invalid_groups = [_][]const RouteTemplate{&invalid};
    try std.testing.expectError(error.CatchAllNotLast, PathIndex.init(std.testing.allocator, &invalid_groups));

    const duplicate_param = [_]RouteTemplate{
        .{ .method = .get, .path = "/a/:x/:x" },
    };
    const duplicate_param_groups = [_][]const RouteTemplate{&duplicate_param};
    try std.testing.expectError(error.DuplicateParameter, PathIndex.init(std.testing.allocator, &duplicate_param_groups));

    const too_many_params = [_]RouteTemplate{
        .{ .method = .get, .path = "/:one/:two/:three/:four/:five/:six/:seven/:eight/:nine" },
    };
    const too_many_param_groups = [_][]const RouteTemplate{&too_many_params};
    try std.testing.expectError(error.TooManyParameters, PathIndex.init(std.testing.allocator, &too_many_param_groups));
}

test "allowedMethods 返回允许的方法并补 HEAD" {
    const route_templates = [_]RouteTemplate{
        .{ .method = .get, .path = "/items" },
        .{ .method = .post, .path = "/items" },
    };
    const groups = [_][]const RouteTemplate{&route_templates};

    var path_index = try PathIndex.init(std.testing.allocator, &groups);
    defer path_index.deinit();

    const allowed_methods = path_index.allowedMethods("/items");
    try std.testing.expect(allowed_methods.has(.get));
    try std.testing.expect(allowed_methods.has(.post));
    try std.testing.expect(allowed_methods.has(.head));
    try std.testing.expect(!allowed_methods.has(.delete));
    try std.testing.expectEqual(3, allowed_methods.count());
}

test "注册期拒绝不以斜杠开头或带 query 的路径" {
    const relative = [_]RouteTemplate{
        .{ .method = .get, .path = "relative" },
    };
    const relative_groups = [_][]const RouteTemplate{&relative};
    try std.testing.expectError(error.InvalidPath, PathIndex.init(std.testing.allocator, &relative_groups));

    const with_query = [_]RouteTemplate{
        .{ .method = .get, .path = "/items?page=1" },
    };
    const with_query_groups = [_][]const RouteTemplate{&with_query};
    try std.testing.expectError(error.InvalidPath, PathIndex.init(std.testing.allocator, &with_query_groups));
}

test "显式 HEAD 优先于 GET 回退" {
    const route_templates = [_]RouteTemplate{
        .{ .method = .head, .path = "/health" },
        .{ .method = .get, .path = "/health" },
    };
    const groups = [_][]const RouteTemplate{&route_templates};

    var path_index = try PathIndex.init(std.testing.allocator, &groups);
    defer path_index.deinit();

    try std.testing.expectEqual(0, path_index.match(.head, "/health").?.template_index);
    try std.testing.expectEqual(1, path_index.match(.get, "/health").?.template_index);
}

test "catch-all 也计入参数上限且名字不能重复" {
    const duplicate_catch_all = [_]RouteTemplate{
        .{ .method = .get, .path = "/a/:name/*name" },
    };
    const duplicate_groups = [_][]const RouteTemplate{&duplicate_catch_all};
    try std.testing.expectError(error.DuplicateParameter, PathIndex.init(std.testing.allocator, &duplicate_groups));

    const too_many = [_]RouteTemplate{
        .{ .method = .get, .path = "/:one/:two/:three/:four/:five/:six/:seven/:eight/*rest" },
    };
    const too_many_groups = [_][]const RouteTemplate{&too_many};
    try std.testing.expectError(error.TooManyParameters, PathIndex.init(std.testing.allocator, &too_many_groups));

    const duplicate_routes = [_]RouteTemplate{
        .{ .method = .get, .path = "/files/*first" },
        .{ .method = .get, .path = "/files/*second" },
    };
    const duplicate_route_groups = [_][]const RouteTemplate{&duplicate_routes};
    try std.testing.expectError(error.DuplicateRoute, PathIndex.init(std.testing.allocator, &duplicate_route_groups));
}

test "参数按出现顺序保存" {
    const route_templates = [_]RouteTemplate{
        .{ .method = .get, .path = "/:owner/:repo/*path" },
    };
    const groups = [_][]const RouteTemplate{&route_templates};

    var path_index = try PathIndex.init(std.testing.allocator, &groups);
    defer path_index.deinit();

    const matched = path_index.match(.get, "/alpha/beta/src/main.zig") orelse return error.TestExpectedMatch;
    const extracted_params = matched.params.slice();
    try std.testing.expectEqual(3, extracted_params.len);
    try std.testing.expectEqualStrings("owner", extracted_params[0].name);
    try std.testing.expectEqualStrings("alpha", extracted_params[0].value);
    try std.testing.expectEqualStrings("repo", extracted_params[1].name);
    try std.testing.expectEqualStrings("beta", extracted_params[1].value);
    try std.testing.expectEqualStrings("path", extracted_params[2].name);
    try std.testing.expectEqualStrings("src/main.zig", extracted_params[2].value);
    try std.testing.expectEqualStrings("repo", matched.params.at(1).?.name);
    try std.testing.expect(matched.params.at(3) == null);
}

fn initThenDeinit(allocator: std.mem.Allocator) !void {
    const route_templates = [_]RouteTemplate{
        .{ .method = .get, .path = "/a/:id" },
        .{ .method = .post, .path = "/a/:id" },
        .{ .method = .get, .path = "/a/*rest" },
    };
    const groups = [_][]const RouteTemplate{&route_templates};

    var path_index = try PathIndex.init(allocator, &groups);
    path_index.deinit();
}

test "init 的分配失败路径释放已获取资源" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, initThenDeinit, .{});
}

test "空路由表可以初始化和释放" {
    const groups = [_][]const RouteTemplate{};
    var path_index = try PathIndex.init(std.testing.allocator, &groups);
    defer path_index.deinit();

    try std.testing.expectEqual(0, path_index.templates().len);
    try std.testing.expect(path_index.match(.get, "/") == null);
    try std.testing.expect(path_index.allowedMethods("/").isEmpty());
}

test "templates 保持注册顺序" {
    const route_templates = [_]RouteTemplate{
        .{ .method = .get, .path = "/a" },
        .{ .method = .post, .path = "/b" },
    };
    const groups = [_][]const RouteTemplate{&route_templates};

    var path_index = try PathIndex.init(std.testing.allocator, &groups);
    defer path_index.deinit();

    const registered_templates = path_index.templates();
    try std.testing.expectEqual(2, registered_templates.len);
    try std.testing.expectEqualStrings("/a", registered_templates[0].path);
    try std.testing.expectEqualStrings("/b", registered_templates[1].path);
}
