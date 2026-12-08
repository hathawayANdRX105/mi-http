//! 有界的按 peer 令牌桶 RPM 限流中间件。

const std = @import("std");
const protocol = @import("protocol");

const Allocator = std.mem.Allocator;
const Header = protocol.Header;
const ns_per_second: u128 = std.time.ns_per_s;
const ns_per_minute: u128 = 60 * ns_per_second;
const milli_tokens: u128 = 1000;
const peer_capacity = 128;

/// 令牌桶与有界 client 表配置。
pub const Config = struct {
    /// 每个 peer 每分钟最多放行的请求数。
    requests_per_minute: u32,
    /// 最多记住的 peer 数；表满且无过期项时失败关闭。
    max_clients: usize = 4096,
};

const Client = struct {
    peer: [peer_capacity]u8 = undefined,
    peer_len: usize = 0,
    tokens_milli: u128 = 0,
    updated_at_ns: u64 = 0,
    updated_token_time_ns: u64 = 0,
    refill_remainder: u128 = 0,
    occupied: bool = false,
};

/// 以 peer IP 为键的并发有界令牌桶。
pub const RateLimit = struct {
    allocator: Allocator,
    io: std.Io,
    config: Config,
    mutex: std.Io.Mutex = .init,
    clients: []Client,

    /// 分配固定 client 表；server 停止后调用 `deinit`。`io` 必须与 server 使用同一个 `std.Io`。
    pub fn init(allocator: Allocator, io: std.Io, config: Config) !RateLimit {
        if (config.requests_per_minute == 0 or config.max_clients == 0) return error.InvalidConfig;
        const clients = try allocator.alloc(Client, config.max_clients);
        @memset(clients, .{});
        return .{ .allocator = allocator, .io = io, .config = config, .clients = clients };
    }
    /// 只参与请求准入的 stage。
    pub fn stage(self: *RateLimit) protocol.Stage {
        return .from(RateLimit, self);
    }

    /// 释放固定 client 表。
    pub fn deinit(self: *RateLimit) void {
        self.allocator.free(self.clients);
        self.clients = &.{};
    }

    /// 放行请求，超额返回带 Retry-After 的 429，表满则返回 503。
    pub fn handle(self: *RateLimit, allocator: Allocator, request_context: *const protocol.Context) anyerror!protocol.StageResult {
        const request = request_context.request.*;
        const peer = if (request.peer.len == 0) "unknown" else request.peer;
        if (peer.len > peer_capacity) return .{ .respond = .{ .status = 503 } };

        var retry_after: u64 = 0;
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);

            const client = self.findClient(peer, request.received_at_ns) orelse return .{ .respond = .{ .status = 503 } };
            if (consumeToken(client, self.config.requests_per_minute, request.received_at_ns)) {
                return .next;
            }
            retry_after = retryAfterSeconds(client.tokens_milli, self.config.requests_per_minute);
        }

        const retry_text = try std.fmt.allocPrint(allocator, "{d}", .{retry_after});
        errdefer allocator.free(retry_text);
        const response_headers = try allocator.alloc(Header, 1);
        errdefer allocator.free(response_headers);
        const header_name = try allocator.dupe(u8, "retry-after");
        errdefer allocator.free(header_name);
        response_headers[0] = .{ .name = header_name, .value = retry_text };
        return .{ .respond = .{
            .status = 429,
            .headers = response_headers,
        } };
    }

    fn findClient(self: *RateLimit, peer: []const u8, now_ns: u64) ?*Client {
        var free_slot: ?*Client = null;
        var expired_slot: ?*Client = null;

        for (self.clients) |*client| {
            if (client.occupied and std.mem.eql(u8, client.peer[0..client.peer_len], peer)) return client;
            if (!client.occupied) {
                if (free_slot == null) free_slot = client;
                continue;
            }
            if (now_ns -| client.updated_at_ns >= ns_per_minute and expired_slot == null) expired_slot = client;
        }

        const slot = free_slot orelse expired_slot orelse return null;
        @memcpy(slot.peer[0..peer.len], peer);
        slot.peer_len = peer.len;
        slot.tokens_milli = @as(u128, self.config.requests_per_minute) * milli_tokens;
        slot.updated_token_time_ns = now_ns;
        slot.refill_remainder = 0;
        slot.updated_at_ns = now_ns;
        slot.occupied = true;
        return slot;
    }
};

fn consumeToken(client: *Client, rpm: u32, now_ns: u64) bool {
    const elapsed_ns = now_ns -| client.updated_token_time_ns;
    const numerator = @as(u128, elapsed_ns) * rpm * milli_tokens + client.refill_remainder;
    const refill = numerator / ns_per_minute;
    const capacity = @as(u128, rpm) * milli_tokens;
    const total = client.tokens_milli +| refill;
    client.tokens_milli = @min(capacity, total);
    client.refill_remainder = if (total >= capacity) 0 else numerator % ns_per_minute;
    client.updated_token_time_ns = now_ns;
    client.updated_at_ns = now_ns;

    if (client.tokens_milli < milli_tokens) return false;
    client.tokens_milli -= milli_tokens;
    return true;
}

fn retryAfterSeconds(tokens: u128, rpm: u32) u64 {
    const missing = milli_tokens -| tokens;
    const rate = @as(u128, rpm) * milli_tokens;
    const delay_ns = (missing * ns_per_minute + rate - 1) / rate;
    return @intCast(@max(@as(u128, 1), (delay_ns + ns_per_second - 1) / ns_per_second));
}

test "RPM 桶按 peer 隔离并在超额时返回 Retry-After" {
    var limiter = try RateLimit.init(std.testing.allocator, std.testing.io, .{
        .requests_per_minute = 2,
        .max_clients = 2,
    });
    defer limiter.deinit();

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    const request = protocol.Request{ .method = "GET", .path = "/", .peer = "192.0.2.1", .received_at_ns = 1 };
    const request_context = protocol.Context{ .request = &request };
    const first = try limiter.handle(allocator, &request_context);
    const second = try limiter.handle(allocator, &request_context);
    const denied = try limiter.handle(allocator, &request_context);

    try std.testing.expect(first == .next);
    try std.testing.expect(second == .next);
    try std.testing.expectEqual(@as(u16, 429), denied.respond.status);
    try std.testing.expectEqualStrings("30", denied.respond.headers[0].value);

    const other_request = protocol.Request{ .method = "GET", .path = "/", .peer = "192.0.2.2", .received_at_ns = 1 };
    const other_context = protocol.Context{ .request = &other_request };
    const other_peer = try limiter.handle(allocator, &other_context);
    try std.testing.expect(other_peer == .next);
}

test "亚毫秒间隔的 refill 余数会累积成一个令牌" {
    var client = Client{};
    var successes: usize = 0;
    var now_ns: u64 = std.time.ns_per_ms;
    while (now_ns <= std.time.ns_per_s) : (now_ns += std.time.ns_per_ms) {
        if (consumeToken(&client, 60, now_ns)) successes += 1;
    }

    try std.testing.expectEqual(@as(usize, 1), successes);
}
