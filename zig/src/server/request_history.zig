//! One read-only, owner-only snapshot per connection. Never send history over the inference listener.
const std = @import("std");
const Listener = @import("listener.zig").Listener;
const Conn = @import("http_conn.zig").Conn;
const Value = @import("json").Value;
const Trace = @import("request_trace.zig").Trace;
const log = @import("log.zig");
const Allocator = std.mem.Allocator;
const capacity = 50;
pub const excerpt_limit = 1024;

pub const History = struct {
    io: std.Io,
    gpa: Allocator,
    capture: bool,
    listener: Listener,
    thread: std.Thread = undefined,
    stop: std.atomic.Value(bool) = .init(false),
    mutex: std.Io.Mutex = .init,
    rows: [capacity][]const u8 = undefined,
    count: usize = 0,
    next: usize = 0,

    pub fn start(a: Allocator, gpa: Allocator, io: std.Io, home: []const u8, port: u16, mode: []const u8) !*History {
        const capture = std.mem.eql(u8, mode, "text");
        if (!capture and !std.mem.eql(u8, mode, "metadata")) return error.ExpectedMetadataOrText;
        if (port == 0 or !std.fs.path.isAbsolute(home)) return error.InvalidEndpoint;
        const path = try std.fmt.allocPrintSentinel(a, "{s}/.tensorfold-history-{d}.sock", .{ home, port }, 0);
        const h = try a.create(History);
        h.* = .{ .io = io, .gpa = gpa, .capture = capture, .listener = try Listener.openUnix(path) };
        errdefer h.listener.close();
        h.thread = try std.Thread.spawn(.{}, serve, .{h});
        log.line("request history: {s}, last 50 requests, local account only", .{mode});
        return h;
    }

    pub fn stopReader(h: *History) void {
        if (h.stop.swap(true, .acq_rel)) return;
        h.thread.join();
        h.listener.close();
    }

    pub fn close(h: *History) void {
        h.stopReader();
        for (h.rows[0..h.count]) |row| h.gpa.free(row);
    }

    pub fn record(h: *History, trace: *const Trace, conn: *const Conn, body: Value, start_ms: i64, tick: i64) void {
        const timing = trace.timing;
        const row = std.json.Stringify.valueAlloc(h.gpa, .{
            .id = trace.id,
            .started_ms = start_ms,
            .duration_ms = std.Io.Clock.awake.now(h.io).toMilliseconds() - tick,
            .status = trace.status,
            .outcome = @as([]const u8, if (trace.failed) "failed" else if (!trace.done) "interrupted" else if (trace.status >= 400) "refused" else "completed"),
            .stream = trace.stream,
            .client = client(conn),
            .peer = conn.peer,
            .prompt_tokens = if (timing) |m| @as(i64, @intCast(m.prompt)) else trace.prompt_tokens,
            .completion_tokens = if (timing) |m| @as(i64, @intCast(m.completion)) else trace.completion_tokens,
            .ttft_ms = if (timing) |m| m.ttft_ms else null,
            .message = if (h.capture) lastUser(body) else null,
            .reply = if (h.capture and trace.text.items.len > 0) excerpt(trace.text.items) else null,
        }, .{}) catch return;
        h.mutex.lockUncancelable(h.io);
        defer h.mutex.unlock(h.io);
        if (h.count == capacity) h.gpa.free(h.rows[h.next]) else h.count += 1;
        h.rows[h.next] = row;
        h.next = (h.next + 1) % capacity;
    }

    fn snapshot(h: *History, a: Allocator) ![]const u8 {
        h.mutex.lockUncancelable(h.io);
        defer h.mutex.unlock(h.io);
        var ordered: [capacity][]const u8 = undefined;
        for (0..h.count) |i| ordered[i] = h.rows[(h.next + capacity - 1 - i) % capacity];
        const rows = try std.mem.join(a, ",", ordered[0..h.count]);
        return std.fmt.allocPrint(a, "{{\"capture\":{},\"requests\":[{s}]}}", .{ h.capture, rows });
    }

    fn serve(h: *History) void {
        while (h.listener.accept(&h.stop)) |c| {
            defer _ = std.c.close(c.fd);
            var arena: std.heap.ArenaAllocator = .init(h.gpa);
            defer arena.deinit();
            var data = h.snapshot(arena.allocator()) catch continue;
            const deadline = std.Io.Clock.awake.now(h.io).toMilliseconds() + 1000;
            while (data.len > 0 and !h.stop.load(.acquire)) {
                if (std.Io.Clock.awake.now(h.io).toMilliseconds() >= deadline) break;
                var fds = [_]std.posix.pollfd{.{ .fd = c.fd, .events = std.posix.POLL.OUT, .revents = 0 }};
                if ((std.posix.poll(&fds, 200) catch break) == 0) continue;
                const n = std.c.send(c.fd, data.ptr, data.len, std.posix.MSG.DONTWAIT | std.posix.MSG.NOSIGNAL);
                if (n <= 0) break;
                data = data[@intCast(n)..];
            }
        }
    }
};

fn client(conn: *const Conn) ?[]const u8 {
    const header = conn.header("X-App-Name") orelse conn.header("User-Agent") orelse return null;
    const product = if (conn.header("X-App-Name") != null) header else std.mem.sliceTo(header, ' ');
    if (product.len == 0 or product.len > 64 or sensitive(product)) return null;
    for (product) |c| if (!std.ascii.isAlphanumeric(c) and std.mem.indexOfScalar(u8, " ._/-+", c) == null) return null;
    return product;
}

fn lastUser(body: Value) ?[]const u8 {
    const messages = body.get("messages") orelse return null;
    if (messages != .array) return null;
    var n = messages.array.len;
    while (n > 0) {
        n -= 1;
        const msg = messages.array[n];
        if (!std.mem.eql(u8, msg.strField("role") orelse "", "user")) continue;
        const content = msg.get("content") orelse return null;
        if (content == .string) return excerpt(content.string);
        if (content == .array) for (content.array) |part| {
            if (std.mem.eql(u8, part.strField("type") orelse "", "text")) return excerpt(part.strField("text") orelse continue);
        };
        return null;
    }
    return null;
}

fn excerpt(text: []const u8) []const u8 {
    const prefix = @import("request_log.zig").cutTo(text, excerpt_limit);
    return if (sensitive(prefix)) "[redacted]" else prefix;
}

// Drop the whole excerpt on a credential marker, including one split across streaming deltas.
fn sensitive(text: []const u8) bool {
    for ([_][]const u8{ "authorization", "bearer", "password", "passwd", "secret", "api_key", "api-key", "apikey", "api key", "token", "cookie", "private key", "sk-", "ghp_", "github_pat_", "glpat-", "xox", "AKIA", "eyJ", "://", "data:" }) |marker| {
        if (std.ascii.findIgnoreCase(text, marker) != null) return true;
    }
    var run: usize = 0;
    for (text) |c| {
        run = if (std.ascii.isAlphanumeric(c) or c == '_' or c == '-') run + 1 else 0;
        if (run >= 28) return true;
    }
    return false;
}

test "request history: only the last user text, never instructions, tools or attachment data" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const raw =
        \\{"messages":[{"role":"system","content":"instructions"},{"role":"user","content":"old"},
        \\{"role":"user","content":[{"type":"image_url","url":"image"},{"type":"text","text":"new"}]},
        \\{"role":"tool","content":"tool result"}]}
    ;
    const body = (try @import("json").parse(arena.allocator(), raw)).ok;
    try std.testing.expectEqualStrings("new", lastUser(body).?);
    try std.testing.expectEqualStrings("[redacted]", excerpt("use aUtHoRiZaTiOn: Bearer example"));
    try std.testing.expectEqualStrings("[redacted]", excerpt("my api_key = example"));
    const spaces: [excerpt_limit - 1]u8 = @splat(' ');
    try std.testing.expectEqual(excerpt_limit - 1, excerpt(spaces ++ "€").len);
}

test "request history: metadata snapshot evicts the oldest request and never includes text" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var h: History = .{ .io = t.io, .gpa = t.allocator, .capture = false, .listener = undefined, .stop = .init(true) };
    defer h.close();
    const conn: Conn = .{ .fd = -1, .peer = "127.0.0.1", .buf = &.{}, .gpa = a };
    const body = (try @import("json").parse(a,
        \\{"messages":[{"role":"user","content":"private question"}]}
    )).ok;
    var trace: Trace = .{ .journal = null, .a = a, .id = "", .parent = undefined };
    try trace.text.appendSlice(a, "private answer");
    for (0..51) |i| {
        trace.id = try std.fmt.allocPrint(a, "row-{d}", .{i});
        h.record(&trace, &conn, body, 0, 0);
    }
    const snapshot = try h.snapshot(a);
    try t.expect(std.mem.indexOf(u8, snapshot, "private") == null);
    const rows = (try @import("json").parse(a, snapshot)).ok.get("requests").?.array;
    try t.expectEqual(50, rows.len);
    try t.expectEqualStrings("row-50", rows[0].strField("id").?);
    try t.expectEqualStrings("row-1", rows[49].strField("id").?);
}
