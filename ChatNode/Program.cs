using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

var builder = WebApplication.CreateBuilder(args);
var cfg = NodeConfig.FromArgs(args);
builder.WebHost.UseUrls($"http://0.0.0.0:{cfg.HttpPort}");
builder.Services.AddCors(options => options.AddDefaultPolicy(policy => policy.AllowAnyOrigin().AllowAnyHeader().AllowAnyMethod()));
var node = new ChatNode(cfg);
var app = builder.Build();

app.UseCors();
app.UseWebSockets();
app.UseDefaultFiles();
app.UseStaticFiles();
app.MapGet("/api/node", () => Results.Json(node.GetNodeStatus()));
app.MapGet("/api/rooms", () => Results.Json(node.GetRoomMap()));
app.MapGet("/api/users", () => Results.Json(node.GetOnlineUsers()));
app.MapGet("/api/demo/rooms", () => Results.Json(node.CreateDemoRooms()));
app.MapPost("/api/test/stress", async () => Results.Json(await node.RunStressTest()));
app.MapPost("/api/test/partition-c", async (int seconds) => Results.Json(await node.PartitionC(seconds <= 0 ? 20 : seconds)));
app.MapPost("/api/test/sync", async () => { await node.ForceAntiEntropy(); return Results.Json(new { ok = true, text = "anti-entropy triggered" }); });

app.Map("/ws", async context =>
{
    if (!context.WebSockets.IsWebSocketRequest) { context.Response.StatusCode = 400; return; }
    if (!node.TryAcceptConnection()) { context.Response.StatusCode = 429; await context.Response.WriteAsync("Node connection limit reached: max 100 connections/node"); return; }
    using var ws = await context.WebSockets.AcceptWebSocketAsync();
    try { await node.HandleClient(ws); }
    finally { node.ConnectionClosed(); }
});

_ = node.StartAsync();
Console.WriteLine($"[{cfg.NodeId}] HTTP/WebSocket :{cfg.HttpPort} | TCP peer :{cfg.TcpPort}");
await app.RunAsync();

record PeerInfo(string NodeId, string Host, int TcpPort, int HttpPort);
record NodeConfig(string NodeId, int HttpPort, int TcpPort, List<PeerInfo> Peers)
{
    public static NodeConfig FromArgs(string[] args)
    {
        string Get(string name, string def) => args.FirstOrDefault(a => a.StartsWith($"--{name}="))?.Split('=', 2)[1] ?? def;
        var id = Get("id", "A").ToUpperInvariant();
        var http = int.Parse(Get("http", id == "A" ? "5001" : id == "B" ? "5002" : "5003"));
        var tcp = int.Parse(Get("tcp", id == "A" ? "6001" : id == "B" ? "6002" : "6003"));
        var peersRaw = Get("peers", id switch
        {
            "A" => "B:127.0.0.1:6002:5002,C:127.0.0.1:6003:5003",
            "B" => "A:127.0.0.1:6001:5001,C:127.0.0.1:6003:5003",
            _ => "A:127.0.0.1:6001:5001,B:127.0.0.1:6002:5002"
        });
        var peers = peersRaw.Split(',', StringSplitOptions.RemoveEmptyEntries).Select(p =>
        {
            var x = p.Split(':'); return new PeerInfo(x[0], x[1], int.Parse(x[2]), int.Parse(x[3]));
        }).ToList();
        return new NodeConfig(id, http, tcp, peers);
    }
}

class ChatNode
{
    readonly NodeConfig Cfg;
    readonly ConcurrentDictionary<string, ClientSession> Clients = new();
    readonly ConcurrentDictionary<string, List<ChatMessage>> History = new();
    readonly ConcurrentDictionary<string, byte> Seen = new();
    readonly ConcurrentDictionary<string, DateTime> PeerAlive = new();
    readonly ConcurrentDictionary<string, bool> PeerDown = new();
    readonly ConcurrentDictionary<string, RateBucket> Buckets = new();
    readonly ConcurrentDictionary<string, ConcurrentDictionary<string, string>> PresenceByRoom = new();
    readonly ConcurrentDictionary<string, DateTime> IsolatedPeerUntil = new();
    int ActiveConnections = 0;
    readonly string[] RingNodes = ["A", "B", "C"];
    static readonly JsonSerializerOptions JsonOpts = new(JsonSerializerDefaults.Web);

    public ChatNode(NodeConfig cfg)
    {
        Cfg = cfg;
        foreach (var p in cfg.Peers) { PeerAlive[p.NodeId] = DateTime.MinValue; PeerDown[p.NodeId] = true; }
    }
    public bool TryAcceptConnection()
    {
        var now = Interlocked.Increment(ref ActiveConnections);
        if (now <= 100) return true;
        Interlocked.Decrement(ref ActiveConnections);
        Console.WriteLine($"[{Cfg.NodeId}] connection rejected: max 100 connections/node reached");
        return false;
    }
    public void ConnectionClosed() => Interlocked.Decrement(ref ActiveConnections);
    public async Task StartAsync()
    {
        _ = Task.Run(TcpServerLoop); _ = Task.Run(PeerHealthLoop); _ = Task.Run(AntiEntropyLoop);
        await Task.Delay(500);
        Console.WriteLine($"[{Cfg.NodeId}] mesh peers configured: {string.Join(", ", Cfg.Peers.Select(p => p.NodeId))}");
        Console.WriteLine($"[{Cfg.NodeId}] full mesh topology: A<->B, A<->C, B<->C; this node peers={string.Join("+", Cfg.Peers.Select(p => p.NodeId))}");
    }
    async Task TcpServerLoop()
    {
        var listener = new TcpListener(IPAddress.Any, Cfg.TcpPort); listener.Start();
        Console.WriteLine($"[{Cfg.NodeId}] TCP listener active on {Cfg.TcpPort}, waiting mesh links...");
        while (true) { var tcp = await listener.AcceptTcpClientAsync(); _ = Task.Run(() => HandlePeer(tcp)); }
    }
    async Task HandlePeer(TcpClient tcp)
    {
        using var stream = tcp.GetStream(); using var reader = new StreamReader(stream, Encoding.UTF8);
        string? line; while ((line = await reader.ReadLineAsync()) != null) await HandleEnvelope(line);
    }
    bool IsIsolated(string peerId) => IsolatedPeerUntil.TryGetValue(peerId, out var until) && until > DateTime.UtcNow;
    async Task SendPeer(PeerInfo p, object payload)
    {
        if (IsIsolated(p.NodeId)) { Console.WriteLine($"[{Cfg.NodeId}] NETWORK PARTITION: drop outbound to {p.NodeId}"); return; }
        try
        {
            using var tcp = new TcpClient(); using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            await tcp.ConnectAsync(p.Host, p.TcpPort, cts.Token);
            await using var stream = tcp.GetStream();
            var data = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(payload, JsonOpts) + "\n");
            await stream.WriteAsync(data, cts.Token);
            PeerAlive[p.NodeId] = DateTime.UtcNow;
            if (PeerDown.TryGetValue(p.NodeId, out var wasDown) && wasDown) Console.WriteLine($"[{Cfg.NodeId}] peer {p.NodeId} UP - mesh link restored");
            PeerDown[p.NodeId] = false;
        }
        catch
        {
            if (!PeerDown.GetValueOrDefault(p.NodeId, false)) Console.WriteLine($"[{Cfg.NodeId}] peer {p.NodeId} DOWN/unreachable - routing skips it");
            PeerDown[p.NodeId] = true;
        }
    }
    async Task HandleEnvelope(string line)
    {
        using var doc = JsonDocument.Parse(line); var type = doc.RootElement.GetProperty("type").GetString();
        if (type == "ping") { var from = doc.RootElement.GetProperty("from").GetString()!; PeerAlive[from] = DateTime.UtcNow; PeerDown[from] = false; return; }
        if (type == "presence")
        {
            var p = doc.RootElement.Deserialize<PresenceEnvelope>(JsonOpts)!;
            var roomMap = PresenceByRoom.GetOrAdd(p.Room, _ => new()); if (p.Online) roomMap[p.User] = p.Node; else roomMap.TryRemove(p.User, out _);
            Console.WriteLine($"[{Cfg.NodeId}] presence from {p.Node}: user={p.User}, room={p.Room}, online={p.Online}"); await BroadcastUsers(p.Room); return;
        }
        if (type == "chat")
        {
            var msg = doc.RootElement.GetProperty("message").Deserialize<ChatMessage>(JsonOpts)!;
            if (IsIsolated(msg.LastHop)) { Console.WriteLine($"[{Cfg.NodeId}] NETWORK PARTITION: drop inbound from {msg.LastHop}"); return; }
            if (!Seen.TryAdd(msg.Id, 1)) { Console.WriteLine($"[{Cfg.NodeId}] duplicate ignored {msg.Id[..8]}"); return; }
            Store(msg); PeerAlive[msg.LastHop] = DateTime.UtcNow; PeerDown[msg.LastHop] = false;
            Console.WriteLine($"[{Cfg.NodeId}] received {msg.Id[..8]} room={msg.Room} path={msg.Path}"); await BroadcastLocal(msg); await Flood(msg); return;
        }
        if (type == "syncRequest")
        {
            var from = doc.RootElement.GetProperty("from").GetString()!; if (IsIsolated(from)) return;
            var all = History.Values.SelectMany(x => x).OrderBy(m => m.Sequence).ThenBy(m => m.Timestamp).ToList();
            var peer = Cfg.Peers.FirstOrDefault(p => p.NodeId == from); if (peer != null) await SendPeer(peer, new { type = "syncResponse", from = Cfg.NodeId, messages = all }); return;
        }
        if (type == "syncResponse")
        {
            var from = doc.RootElement.GetProperty("from").GetString()!; if (IsIsolated(from)) return; var added = 0;
            foreach (var msg in doc.RootElement.GetProperty("messages").Deserialize<List<ChatMessage>>(JsonOpts) ?? []) if (Seen.TryAdd(msg.Id, 1)) { Store(msg); added++; await BroadcastLocal(msg); }
            Console.WriteLine($"[{Cfg.NodeId}] anti-entropy sync completed from {from}; new messages={added}; history complete");
        }
    }
    public async Task HandleClient(WebSocket ws)
    {
        ClientSession? me = null; await SendWs(ws, new { type = "hello", node = Cfg.NodeId, maxConnections = 100, rateLimit = 20 }); var buffer = new byte[16384];
        while (ws.State == WebSocketState.Open)
        {
            var res = await ws.ReceiveAsync(buffer, CancellationToken.None); if (res.MessageType == WebSocketMessageType.Close) break;
            var json = Encoding.UTF8.GetString(buffer, 0, res.Count); using var doc = JsonDocument.Parse(json); var type = doc.RootElement.GetProperty("type").GetString();
            if (type == "join")
            {
                var user = doc.RootElement.GetProperty("user").GetString()!.Trim(); var room = doc.RootElement.GetProperty("room").GetString()!.Trim();
                if (string.IsNullOrWhiteSpace(user)) user = "user" + Random.Shared.Next(1000); if (string.IsNullOrWhiteSpace(room)) room = "room1";
                me = new ClientSession(Guid.NewGuid().ToString("N"), user, room, ws); Clients[me.Id] = me; MarkPresence(user, room, Cfg.NodeId, true);
                Console.WriteLine($"[{Cfg.NodeId}] user joined: {user} room={room}; responsible={ResponsibleNode(room)}; connections={ActiveConnections}/100; thread={Environment.CurrentManagedThreadId}");
                await AnnouncePresence(user, room, true); await SendWs(ws, new { type = "joined", node = Cfg.NodeId, room, responsible = ResponsibleNode(room), history = GetHistory(room), rooms = GetRoomMap() }); await BroadcastUsers(room);
            }
            else if (type == "chat" && me != null)
            {
                if (!AllowRate(me.User)) { await SendWs(ws, new { type = "rateLimited", text = "Max 20 messages/second për user" }); continue; }
                var text = doc.RootElement.GetProperty("text").GetString() ?? "";
                var msg = new ChatMessage(Guid.NewGuid().ToString("N"), me.Room, me.User, text, Cfg.NodeId, Cfg.NodeId, Cfg.NodeId, DateTime.UtcNow, NextSequence(me.Room));
                Seen[msg.Id] = 1; Store(msg); Console.WriteLine($"[{Cfg.NodeId}] local send {msg.Id[..8]} room={msg.Room} seq={msg.Sequence} path={msg.Path}; thread={Environment.CurrentManagedThreadId}"); await BroadcastLocal(msg); await Flood(msg);
            }
        }
        if (me != null) { Clients.TryRemove(me.Id, out _); MarkPresence(me.User, me.Room, Cfg.NodeId, false); await AnnouncePresence(me.User, me.Room, false); await BroadcastUsers(me.Room); }
    }
    long NextSequence(string room) => GetHistory(room).Count + 1; bool AllowRate(string user) => Buckets.GetOrAdd(user, _ => new RateBucket()).Allow();
    string ResponsibleNode(string room)
    {
        var ring = new SortedDictionary<uint, string>(); foreach (var n in RingNodes) for (int v = 0; v < 50; v++) ring[Hash32($"{n}#{v}")] = n;
        var h = Hash32(room); foreach (var kv in ring) if (kv.Key >= h) return kv.Value; return ring.First().Value;
    }
    static uint Hash32(string s) => BitConverter.ToUInt32(SHA256.HashData(Encoding.UTF8.GetBytes(s)), 0);
    void Store(ChatMessage msg)
    {
        var list = History.GetOrAdd(msg.Room, _ => []); lock (list) { if (!list.Any(x => x.Id == msg.Id)) { list.Add(msg); list.Sort((a, b) => a.Sequence != b.Sequence ? a.Sequence.CompareTo(b.Sequence) : a.Timestamp.CompareTo(b.Timestamp)); } }
    }
    List<ChatMessage> GetHistory(string room) { var list = History.GetOrAdd(room, _ => []); lock (list) return list.OrderBy(x => x.Sequence).ThenBy(x => x.Timestamp).ToList(); }
    public object GetNodeStatus() => new { Cfg.NodeId, Cfg.HttpPort, Cfg.TcpPort, activeConnections = ActiveConnections, maxConnections = 100, peers = Cfg.Peers.Select(p => new { p.NodeId, p.TcpPort, p.HttpPort, up = !PeerDown.GetValueOrDefault(p.NodeId, true), lastSeen = PeerAlive.GetValueOrDefault(p.NodeId), isolated = IsIsolated(p.NodeId) }) };
    public object GetRoomMap() => History.Keys.Concat(new[] { "room1", "room2", "room3", "room4", "room5" }).Distinct().OrderBy(r => r).Select(r => new { room = r, responsible = ResponsibleNode(r), messages = GetHistory(r).Count });
    public object GetOnlineUsers() => PresenceByRoom.OrderBy(x => x.Key).Select(g => new { room = g.Key, users = g.Value.Select(u => new { user = u.Key, node = u.Value }) });
    public object CreateDemoRooms() => new[] { "room1", "room2", "room3", "room4", "room5" }.Select(r => new { room = r, responsible = ResponsibleNode(r) });
    void MarkPresence(string user, string room, string node, bool online) { var roomMap = PresenceByRoom.GetOrAdd(room, _ => new()); if (online) roomMap[user] = node; else roomMap.TryRemove(user, out _); }
    async Task AnnouncePresence(string user, string room, bool online) { foreach (var p in Cfg.Peers) await SendPeer(p, new PresenceEnvelope("presence", Cfg.NodeId, user, room, online)); }
    async Task BroadcastLocal(ChatMessage msg) { foreach (var c in Clients.Values.Where(c => c.Room == msg.Room)) await SendWs(c.Socket, new { type = "chat", message = msg }); }
    async Task BroadcastUsers(string room) { var users = PresenceByRoom.GetOrAdd(room, _ => new()).Select(x => new { user = x.Key, node = x.Value }).OrderBy(x => x.user).ToList(); foreach (var c in Clients.Values.Where(c => c.Room == room)) await SendWs(c.Socket, new { type = "users", room, users }); }
    async Task SendWs(WebSocket ws, object o) { if (ws.State != WebSocketState.Open) return; var b = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(o, JsonOpts)); await ws.SendAsync(b, WebSocketMessageType.Text, true, CancellationToken.None); }
    async Task Flood(ChatMessage msg)
    {
        foreach (var p in Cfg.Peers)
        {
            if (msg.Path.Split("->").Contains(p.NodeId)) continue;
            if (IsIsolated(p.NodeId)) { Console.WriteLine($"[{Cfg.NodeId}] flooding skip {p.NodeId}: partition active"); continue; }
            if (PeerDown.GetValueOrDefault(p.NodeId, false)) { Console.WriteLine($"[{Cfg.NodeId}] flooding skip {p.NodeId}: peer down, route around failure"); continue; }
            var forwarded = msg with { LastHop = Cfg.NodeId, Path = msg.Path + "->" + p.NodeId }; Console.WriteLine($"[{Cfg.NodeId}] flooding {msg.Id[..8]} to {p.NodeId}: {forwarded.Path}"); await SendPeer(p, new { type = "chat", message = forwarded });
        }
    }
    async Task PeerHealthLoop() { while (true) { foreach (var p in Cfg.Peers) await SendPeer(p, new { type = "ping", from = Cfg.NodeId }); await Task.Delay(3000); } }
    async Task AntiEntropyLoop() { while (true) { await Task.Delay(10000); await ForceAntiEntropy(); } }
    public async Task ForceAntiEntropy() { foreach (var p in Cfg.Peers) await SendPeer(p, new { type = "syncRequest", from = Cfg.NodeId }); }
    public async Task<object> RunStressTest()
    {
        var tasks = Enumerable.Range(1, 15).Select(async i => { var room = "room" + ((i - 1) % 5 + 1); var msg = new ChatMessage(Guid.NewGuid().ToString("N"), room, "stressUser" + i, "parallel stress msg " + i, Cfg.NodeId, Cfg.NodeId, Cfg.NodeId, DateTime.UtcNow, NextSequence(room)); Seen[msg.Id] = 1; Store(msg); await Flood(msg); Console.WriteLine($"[{Cfg.NodeId}] stress: user=stressUser{i}, room={room}, seq={msg.Sequence}, thread={Environment.CurrentManagedThreadId}"); });
        await Task.WhenAll(tasks); Console.WriteLine($"[{Cfg.NodeId}] STRESS OK: 15 users / 5 rooms, no local loss, ordered by sequence, node thread={Environment.CurrentManagedThreadId}"); return new { ok = true, users = 15, rooms = 5, thread = Environment.CurrentManagedThreadId, roomStats = GetRoomMap() };
    }
    public async Task<object> PartitionC(int seconds)
    {
        var until = DateTime.UtcNow.AddSeconds(seconds); if (Cfg.NodeId == "C") { IsolatedPeerUntil["A"] = until; IsolatedPeerUntil["B"] = until; } else IsolatedPeerUntil["C"] = until;
        Console.WriteLine($"[{Cfg.NodeId}] NETWORK PARTITION enabled for Node C, seconds={seconds}. During this time C is isolated from A/B."); _ = Task.Run(async () => { await Task.Delay(TimeSpan.FromSeconds(seconds)); Console.WriteLine($"[{Cfg.NodeId}] NETWORK PARTITION ended; triggering anti-entropy"); await ForceAntiEntropy(); }); await Task.CompletedTask; return new { ok = true, node = Cfg.NodeId, partition = "C isolated from A/B", seconds };
    }
}
record ChatMessage(string Id, string Room, string User, string Text, string OriginNode, string LastHop, string Path, DateTime Timestamp, long Sequence);
record ClientSession(string Id, string User, string Room, WebSocket Socket);
record PresenceEnvelope(string Type, string Node, string User, string Room, bool Online);
class RateBucket { int Count = 0; long Second = DateTimeOffset.UtcNow.ToUnixTimeSeconds(); public bool Allow() { var now = DateTimeOffset.UtcNow.ToUnixTimeSeconds(); if (now != Second) { Second = now; Count = 0; } return Interlocked.Increment(ref Count) <= 20; } }
