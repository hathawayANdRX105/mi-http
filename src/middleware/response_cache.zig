//! 仅缓存显式 fresh 的 GET 响应的有界共享缓存。

const std = @import("std");
const protocol = @import("protocol");

const Allocator = std.mem.Allocator;
const Header = protocol.Header;

const CacheKey = struct {
    scheme: []const u8,
    host: []const u8,
    path: []const u8,
    query: []const u8,
};

const Entry = struct {
    storage: []u8,
    key: CacheKey,
    headers: []Header,
    content_type: ?[]const u8,
    body: []const u8,
    status: u16,
    stored_at_ns: u64,
    ttl_ns: u64,
    initial_age_seconds: u64,
    byte_size: usize,
};

/// 限制缓存响应数量与保留的负载存储。
pub const Config = struct {
    /// 同时保留的响应上限。
    max_entries: usize = 256,
    /// 全部保留负载与 header 描述符的字节上限。
    max_bytes: usize = 8 * 1024 * 1024,
    /// 单个响应保留的字节上限。
    max_entry_bytes: usize = 256 * 1024,
};

/// 按 bounded LRU-by-age 策略只缓存显式 fresh 的公开 GET 响应。
pub const ResponseCache = struct {
    allocator: Allocator,
    io: std.Io,
    config: Config,
    mutex: std.Io.Mutex = .init,
    entries: []?Entry,
    used_bytes: usize = 0,

    /// 分配固定缓存索引；server 停止后调用 `deinit`。`io` 必须与 server 使用同一个 `std.Io`。
    pub fn init(allocator: Allocator, io: std.Io, config: Config) !ResponseCache {
        if (config.max_entries == 0 or config.max_bytes == 0 or config.max_entry_bytes == 0) {
            return error.InvalidConfig;
        }

        const entries = try allocator.alloc(?Entry, config.max_entries);
        @memset(entries, null);
        return .{ .allocator = allocator, .io = io, .config = config, .entries = entries };
    }
    /// 需要观察并保存缓存响应的 stage。
    pub fn stage(self: *ResponseCache) protocol.Stage {
        return .withFinish(ResponseCache, self);
    }

    /// 释放缓存条目与固定槽表。
    pub fn deinit(self: *ResponseCache) void {
        for (self.entries) |*slot| self.removeEntry(slot);
        self.allocator.free(self.entries);
        self.entries = &.{};
        self.used_bytes = 0;
    }

    /// fresh 命中时返回缓存响应，否则交给下一级。
    pub fn handle(self: *ResponseCache, allocator: Allocator, request_context: *const protocol.Context) anyerror!protocol.StageResult {
        const request = request_context.request.*;
        if (!cacheableRequest(request)) return .next;
        const key = cacheKey(request) orelse return .next;

        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        for (self.entries) |*slot| {
            const entry = if (slot.*) |*cached| cached else continue;
            if (!keysEqual(entry.key, key)) continue;

            const resident_ns = request.received_at_ns -| entry.stored_at_ns;
            const initial_age_ns = std.math.mul(u64, entry.initial_age_seconds, std.time.ns_per_s) catch std.math.maxInt(u64);
            const current_age_ns = resident_ns +| initial_age_ns;
            if (current_age_ns >= entry.ttl_ns) {
                self.removeEntry(slot);
                return .next;
            }

            return .{ .respond = try cloneResponse(allocator, entry.*, current_age_ns) };
        }

        return .next;
    }

    /// 终端响应完成后，只有 HTTP 元数据声明 fresh 才保留。
    pub fn finish(self: *ResponseCache, _: Allocator, request_context: *const protocol.Context, terminal_ran: bool) void {
        const request = request_context.request.*;
        const response = request_context.response orelse return;
        if (!terminal_ran or !cacheableRequest(request)) return;
        if (response.status != 200 or response.no_store) return;

        const body = switch (response.body) {
            .empty => "",
            .bytes => |bytes| bytes,
            .stream => return,
        };
        const key = cacheKey(request) orelse return;
        const ttl_ns = responseTtl(response.headers) orelse return;
        const initial_age_seconds = responseInitialAge(response.headers, request);
        if (initial_age_seconds == null) return;

        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        var new_entry = self.createEntry(
            key,
            response,
            body,
            request.finished_at_ns,
            ttl_ns,
            initial_age_seconds.?,
        ) catch return;
        if (new_entry.byte_size > self.config.max_bytes) {
            self.freeEntry(&new_entry);
            return;
        }

        var destination: ?*?Entry = null;
        for (self.entries) |*slot| {
            if (slot.*) |*existing| {
                if (keysEqual(existing.key, key)) {
                    destination = slot;
                    break;
                }
            } else if (destination == null) {
                destination = slot;
            }
        }

        if (destination) |slot| {
            self.removeEntry(slot);
        } else {
            destination = self.oldestEntry() orelse unreachable;
            self.removeEntry(destination.?);
        }

        while (self.used_bytes > self.config.max_bytes - new_entry.byte_size) {
            const oldest = self.oldestEntry() orelse break;
            self.removeEntry(oldest);
        }

        const slot = destination.?;
        slot.* = new_entry;
        self.used_bytes += new_entry.byte_size;
    }

    fn createEntry(
        self: *ResponseCache,
        key: CacheKey,
        response: *const protocol.Response,
        body: []const u8,
        now_ns: u64,
        ttl_ns: u64,
        initial_age_seconds: u64,
    ) !Entry {
        var stored_headers: std.ArrayListUnmanaged(Header) = .empty;
        defer stored_headers.deinit(self.allocator);

        for (response.headers) |header| {
            if (isHopByHop(header.name) or std.ascii.eqlIgnoreCase(header.name, "age")) continue;
            try stored_headers.append(self.allocator, header);
        }

        var byte_size: usize = 0;
        byte_size = try addSize(byte_size, key.scheme.len);
        byte_size = try addSize(byte_size, key.host.len);
        byte_size = try addSize(byte_size, key.path.len);
        byte_size = try addSize(byte_size, key.query.len);
        byte_size = try addSize(byte_size, body.len);
        if (response.content_type) |content_type| byte_size = try addSize(byte_size, content_type.len);
        for (stored_headers.items) |header| {
            byte_size = try addSize(byte_size, header.name.len);
            byte_size = try addSize(byte_size, header.value.len);
        }
        const header_bytes = std.math.mul(usize, stored_headers.items.len, @sizeOf(Header)) catch return error.EntryTooLarge;
        byte_size = try addSize(byte_size, header_bytes);
        if (byte_size > self.config.max_entry_bytes) return error.EntryTooLarge;

        const storage = try self.allocator.alloc(u8, byte_size);
        errdefer self.allocator.free(storage);
        const headers = try self.allocator.alloc(Header, stored_headers.items.len);
        errdefer self.allocator.free(headers);

        var offset: usize = 0;
        const key_copy = CacheKey{
            .scheme = copyInto(storage, &offset, key.scheme),
            .host = copyInto(storage, &offset, key.host),
            .path = copyInto(storage, &offset, key.path),
            .query = copyInto(storage, &offset, key.query),
        };
        const body_copy = copyInto(storage, &offset, body);
        const content_type_copy = if (response.content_type) |content_type|
            copyInto(storage, &offset, content_type)
        else
            null;

        for (stored_headers.items, 0..) |header, index| {
            headers[index] = .{
                .name = copyInto(storage, &offset, header.name),
                .value = copyInto(storage, &offset, header.value),
            };
        }

        return .{
            .storage = storage,
            .key = key_copy,
            .headers = headers,
            .content_type = content_type_copy,
            .body = body_copy,
            .status = response.status,
            .stored_at_ns = now_ns,
            .ttl_ns = ttl_ns,
            .initial_age_seconds = initial_age_seconds,
            .byte_size = byte_size,
        };
    }

    fn oldestEntry(self: *ResponseCache) ?*?Entry {
        var oldest: ?*?Entry = null;
        var oldest_time: u64 = std.math.maxInt(u64);
        for (self.entries) |*slot| {
            if (slot.*) |entry| {
                if (entry.stored_at_ns < oldest_time) {
                    oldest = slot;
                    oldest_time = entry.stored_at_ns;
                }
            }
        }
        return oldest;
    }

    fn removeEntry(self: *ResponseCache, slot: *?Entry) void {
        if (slot.*) |*entry| {
            self.used_bytes -= entry.byte_size;
            self.freeEntry(entry);
            slot.* = null;
        }
    }

    fn freeEntry(self: *ResponseCache, entry: *Entry) void {
        self.allocator.free(entry.storage);
        self.allocator.free(entry.headers);
    }
};

fn addSize(total: usize, amount: usize) error{EntryTooLarge}!usize {
    const sum, const overflow = @addWithOverflow(total, amount);
    if (overflow != 0) return error.EntryTooLarge;
    return sum;
}

fn copyInto(storage: []u8, offset: *usize, value: []const u8) []const u8 {
    const start = offset.*;
    @memcpy(storage[start .. start + value.len], value);
    offset.* += value.len;
    return storage[start..offset.*];
}

fn cacheKey(request: protocol.Request) ?CacheKey {
    return .{
        .scheme = request.scheme,
        .host = request.header("host") orelse return null,
        .path = request.path,
        .query = request.query,
    };
}

fn keysEqual(left: CacheKey, right: CacheKey) bool {
    return std.ascii.eqlIgnoreCase(left.scheme, right.scheme) and
        std.ascii.eqlIgnoreCase(left.host, right.host) and
        std.mem.eql(u8, left.path, right.path) and
        std.mem.eql(u8, left.query, right.query);
}

fn cacheableRequest(request: protocol.Request) bool {
    if (!std.mem.eql(u8, request.method, "GET") or request.body.len != 0) return false;
    if (request.header("authorization") != null or request.header("cookie") != null) return false;
    if (request.header("range") != null or request.header("cache-control") != null or request.header("pragma") != null) return false;
    for ([_][]const u8{ "if-match", "if-none-match", "if-modified-since", "if-unmodified-since", "if-range" }) |name| {
        if (request.header(name) != null) return false;
    }
    return request.header("host") != null;
}

fn responseTtl(headers: []const Header) ?u64 {
    var max_age: ?u64 = null;
    var shared_max_age: ?u64 = null;
    for (headers) |header| {
        if (std.ascii.eqlIgnoreCase(header.name, "set-cookie") or std.ascii.eqlIgnoreCase(header.name, "vary")) return null;
        if (std.ascii.eqlIgnoreCase(header.name, "connection")) return null;
        if (!std.ascii.eqlIgnoreCase(header.name, "cache-control")) continue;

        var directives = std.mem.splitScalar(u8, header.value, ',');
        while (directives.next()) |part| {
            const directive = std.mem.trim(u8, part, " \t");
            if (directiveEquals(directive, "no-store") or directiveEquals(directive, "no-cache") or directiveEquals(directive, "private")) return null;
            const equals = std.mem.indexOfScalar(u8, directive, '=') orelse continue;
            const name = std.mem.trim(u8, directive[0..equals], " \t");
            if (!std.ascii.eqlIgnoreCase(name, "s-maxage") and !std.ascii.eqlIgnoreCase(name, "max-age")) continue;
            const value = std.mem.trim(u8, directive[equals + 1 ..], " \t\"");
            const parsed = std.fmt.parseInt(u64, value, 10) catch return null;
            const target = if (std.ascii.eqlIgnoreCase(name, "s-maxage")) &shared_max_age else &max_age;
            if (target.*) |previous| if (previous != parsed) return null;
            target.* = parsed;
        }
    }

    const seconds = shared_max_age orelse max_age orelse return null;
    if (seconds == 0) return null;
    return std.math.mul(u64, seconds, std.time.ns_per_s) catch null;
}

fn responseInitialAge(headers: []const Header, request: protocol.Request) ?u64 {
    var age_header: ?u64 = null;
    var date_ns: ?i128 = null;
    for (headers) |header| {
        if (std.ascii.eqlIgnoreCase(header.name, "age")) {
            if (age_header != null) return null;
            age_header = std.fmt.parseInt(u64, header.value, 10) catch return null;
        } else if (std.ascii.eqlIgnoreCase(header.name, "date")) {
            if (date_ns != null) return null;
            date_ns = parseImfFixdate(header.value) orelse return null;
        }
    }

    const apparent_age_ns = if (date_ns) |date| @max(@as(i128, 0), request.finished_at_wall_ns - date) else 0;
    const apparent_age: u64 = @intCast(@divFloor(apparent_age_ns, std.time.ns_per_s));
    const response_delay = (request.finished_at_ns -| request.received_at_ns) / std.time.ns_per_s;
    const corrected_age = (age_header orelse 0) +| response_delay;
    return @max(apparent_age, corrected_age);
}

fn parseImfFixdate(value: []const u8) ?i128 {
    if (value.len != 29 or value[3] != ',' or value[4] != ' ' or value[7] != ' ' or value[11] != ' ' or
        value[16] != ' ' or value[19] != ':' or value[22] != ':' or !std.mem.eql(u8, value[25..], " GMT")) return null;
    const weekday = parseWeekday(value[0..3]) orelse return null;
    const day = std.fmt.parseInt(u8, value[5..7], 10) catch return null;
    const month = parseMonth(value[8..11]) orelse return null;
    const year = std.fmt.parseInt(std.time.epoch.Year, value[12..16], 10) catch return null;
    const hour = std.fmt.parseInt(u8, value[17..19], 10) catch return null;
    const minute = std.fmt.parseInt(u8, value[20..22], 10) catch return null;
    const second = std.fmt.parseInt(u8, value[23..25], 10) catch return null;
    if (year < std.time.epoch.epoch_year or day == 0 or day > std.time.epoch.getDaysInMonth(year, month) or hour > 23 or minute > 59 or second > 60) return null;

    var days: i128 = 0;
    var current_year: std.time.epoch.Year = std.time.epoch.epoch_year;
    while (current_year < year) : (current_year += 1) days += std.time.epoch.getDaysInYear(current_year);
    var current_month: std.time.epoch.Month = .jan;
    while (current_month != month) : (current_month = @fromBackingInt(@intCast(@backingInt(current_month) + 1))) {
        days += std.time.epoch.getDaysInMonth(year, current_month);
    }
    days += day - 1;
    if (@mod(days + 4, 7) != weekday) return null;
    const seconds_since_epoch = days * std.time.epoch.secs_per_day + @as(i128, hour) * 3600 + @as(i128, minute) * 60 + @min(second, 59);
    return seconds_since_epoch * std.time.ns_per_s;
}

fn parseWeekday(value: []const u8) ?u3 {
    if (std.mem.eql(u8, value, "Sun")) return 0;
    if (std.mem.eql(u8, value, "Mon")) return 1;
    if (std.mem.eql(u8, value, "Tue")) return 2;
    if (std.mem.eql(u8, value, "Wed")) return 3;
    if (std.mem.eql(u8, value, "Thu")) return 4;
    if (std.mem.eql(u8, value, "Fri")) return 5;
    if (std.mem.eql(u8, value, "Sat")) return 6;
    return null;
}
fn findHeader(headers: []const Header, name: []const u8) ?[]const u8 {
    for (headers) |header| {
        if (std.ascii.eqlIgnoreCase(header.name, name)) return header.value;
    }
    return null;
}

fn parseMonth(value: []const u8) ?std.time.epoch.Month {
    if (std.mem.eql(u8, value, "Jan")) return .jan;
    if (std.mem.eql(u8, value, "Feb")) return .feb;
    if (std.mem.eql(u8, value, "Mar")) return .mar;
    if (std.mem.eql(u8, value, "Apr")) return .apr;
    if (std.mem.eql(u8, value, "May")) return .may;
    if (std.mem.eql(u8, value, "Jun")) return .jun;
    if (std.mem.eql(u8, value, "Jul")) return .jul;
    if (std.mem.eql(u8, value, "Aug")) return .aug;
    if (std.mem.eql(u8, value, "Sep")) return .sep;
    if (std.mem.eql(u8, value, "Oct")) return .oct;
    if (std.mem.eql(u8, value, "Nov")) return .nov;
    if (std.mem.eql(u8, value, "Dec")) return .dec;
    return null;
}

fn directiveEquals(directive: []const u8, name: []const u8) bool {
    const equals = std.mem.indexOfScalar(u8, directive, '=') orelse directive.len;
    return std.ascii.eqlIgnoreCase(std.mem.trim(u8, directive[0..equals], " \t"), name);
}

fn isHopByHop(name: []const u8) bool {
    for ([_][]const u8{ "connection", "keep-alive", "proxy-connection", "transfer-encoding", "upgrade", "content-length" }) |excluded| {
        if (std.ascii.eqlIgnoreCase(name, excluded)) return true;
    }
    return false;
}

fn cloneResponse(allocator: Allocator, entry: Entry, age_ns: u64) !protocol.Response {
    const headers = try allocator.alloc(Header, entry.headers.len + 1);
    var initialized: usize = 0;
    errdefer {
        for (headers[0..initialized]) |header| {
            allocator.free(header.name);
            allocator.free(header.value);
        }
        allocator.free(headers);
    }
    for (entry.headers, 0..) |header, index| {
        const name = try allocator.dupe(u8, header.name);
        errdefer allocator.free(name);
        const value = try allocator.dupe(u8, header.value);
        headers[index] = .{ .name = name, .value = value };
        initialized += 1;
    }
    const age_seconds = entry.initial_age_seconds +| age_ns / std.time.ns_per_s;
    const age_name = try allocator.dupe(u8, "age");
    const age_text = std.fmt.allocPrint(allocator, "{d}", .{age_seconds}) catch |err| {
        allocator.free(age_name);
        return err;
    };
    headers[initialized] = .{ .name = age_name, .value = age_text };
    initialized += 1;
    const content_type = if (entry.content_type) |value| try allocator.dupe(u8, value) else null;
    errdefer if (content_type) |value| allocator.free(value);
    const body = if (entry.body.len == 0) &.{} else try allocator.dupe(u8, entry.body);
    return .{
        .status = entry.status,
        .content_type = content_type,
        .headers = headers,
        .body = if (body.len == 0) .empty else .{ .bytes = body },
        .no_store = false,
    };
}

test "缓存重用显式公开响应并区分 host 与 query" {
    var cache = try ResponseCache.init(std.testing.allocator, std.testing.io, .{
        .max_entries = 2,
        .max_bytes = 4096,
        .max_entry_bytes = 1024,
    });
    defer cache.deinit();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    const headers = [_]Header{.{ .name = "host", .value = "api.example.test" }};
    const request = protocol.Request{
        .method = "GET",
        .path = "/items",
        .query = "page=1",
        .headers = &headers,
        .received_at_ns = 1_000_000_000,
        .finished_at_ns = 1_000_000_000,
        .finished_at_wall_ns = 1_700_000_000 * std.time.ns_per_s,
    };
    var request_context = protocol.Context{ .request = &request };
    try std.testing.expect((try cache.handle(arena.allocator(), &request_context)) == .next);

    var response = protocol.Response{
        .status = 200,
        .content_type = "text/plain",
        .headers = &.{
            .{ .name = "cache-control", .value = "public, max-age=60" },
            .{ .name = "date", .value = "Tue, 14 Nov 2023 22:13:20 GMT" },
        },
        .body = .{ .bytes = "item" },
        .no_store = false,
    };
    request_context.response = &response;
    cache.finish(arena.allocator(), &request_context, true);

    var later = request;
    later.received_at_ns += 5 * std.time.ns_per_s;
    const later_context = protocol.Context{ .request = &later };
    const hit = try cache.handle(arena.allocator(), &later_context);
    var cached_response = hit.respond;
    defer cached_response.deinit();
    try std.testing.expectEqual(@as(u16, 200), cached_response.status);
    try std.testing.expectEqualStrings("item", cached_response.body.bytes);
    try std.testing.expectEqualStrings("5", findHeader(cached_response.headers, "age").?);

    var other_query = later;
    other_query.query = "page=2";
    const other_query_context = protocol.Context{ .request = &other_query };
    try std.testing.expect((try cache.handle(arena.allocator(), &other_query_context)) == .next);

    var other_host = later;
    other_host.headers = &.{.{ .name = "host", .value = "other.example.test" }};
    const other_host_context = protocol.Context{ .request = &other_host };
    try std.testing.expect((try cache.handle(arena.allocator(), &other_host_context)) == .next);
}

test "缓存绕过私有请求、Vary 响应并于 TTL 到期后 miss" {
    var cache = try ResponseCache.init(std.testing.allocator, std.testing.io, .{
        .max_entries = 1,
        .max_bytes = 2048,
        .max_entry_bytes = 1024,
    });
    defer cache.deinit();
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    const public_headers = [_]Header{.{ .name = "host", .value = "api.example.test" }};
    const request = protocol.Request{
        .method = "GET",
        .path = "/item",
        .headers = &public_headers,
        .received_at_ns = 1_000_000_000,
        .finished_at_ns = 1_000_000_000,
        .finished_at_wall_ns = 1_700_000_000 * std.time.ns_per_s,
    };
    var request_context = protocol.Context{ .request = &request };
    var vary_response = protocol.Response{
        .status = 200,
        .headers = &.{
            .{ .name = "cache-control", .value = "public, max-age=60" },
            .{ .name = "vary", .value = "accept-language" },
        },
        .body = .{ .bytes = "variant" },
        .no_store = false,
    };
    request_context.response = &vary_response;
    cache.finish(arena.allocator(), &request_context, true);
    request_context.response = null;
    try std.testing.expect((try cache.handle(arena.allocator(), &request_context)) == .next);

    var fresh_response = protocol.Response{
        .status = 200,
        .headers = &.{.{ .name = "cache-control", .value = "public, max-age=1" }},
        .body = .{ .bytes = "fresh" },
        .no_store = false,
    };
    request_context.response = &fresh_response;
    cache.finish(arena.allocator(), &request_context, true);

    var expired = request;
    expired.received_at_ns += 2 * std.time.ns_per_s;
    const expired_context = protocol.Context{ .request = &expired };
    try std.testing.expect((try cache.handle(arena.allocator(), &expired_context)) == .next);

    var private_request = request;
    private_request.headers = &.{
        .{ .name = "host", .value = "api.example.test" },
        .{ .name = "authorization", .value = "Bearer private" },
    };
    const private_context = protocol.Context{ .request = &private_request };
    try std.testing.expect((try cache.handle(arena.allocator(), &private_context)) == .next);
}
