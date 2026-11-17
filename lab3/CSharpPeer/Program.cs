using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

// All network traffic uses raw UDP Socket APIs, not UdpClient or a discovery framework.
internal static class Program
{
    private const string GroupAddress = "239.255.42.99";
    private const int MaxDatagram = 4096;
    private const int MaxTextCharacters = 500;
    private static readonly TimeSpan PeerTimeout = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan HeartbeatInterval = TimeSpan.FromSeconds(5);
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
    };

    private sealed class Packet
    {
        public int V { get; set; } = 1;
        public string Kind { get; set; } = "";
        public string Id { get; set; } = "";
        public string Name { get; set; } = "";
        public int PrivatePort { get; set; }
        public string Mid { get; set; } = "";
        public string? Text { get; set; }
        public string? To { get; set; }
        public string? Nonce { get; set; }
        public string? Cipher { get; set; }
    }

    private sealed record Peer(string Id, string Name, IPAddress Address, int PrivatePort, DateTime LastSeenUtc);
    private static readonly object Gate = new();
    private static readonly Dictionary<string, Peer> Peers = new(StringComparer.Ordinal);
    private static readonly Dictionary<string, DateTime> SeenMessages = new(StringComparer.Ordinal);
    private static readonly object OutputGate = new();
    private static readonly object LogGate = new();
    private static Socket multicast = null!;
    private static Socket privateSocket = null!;
    private static IPAddress group = null!;
    private static byte[] key = null!;
    private static string user = "", id = "", logPath = "";
    private static int port, privatePort;
    private static volatile bool conflict;
    private static volatile bool joined;
    private static volatile bool running = true;

    private static int Main(string[] args)
    {
        if (args.Length != 3 || !ValidName(args[0]) || !int.TryParse(args[1], out port) || port < 1024 || port > 65535 || string.IsNullOrWhiteSpace(args[2]))
        {
            Console.WriteLine("Usage: dotnet run -- <name> <port> <passphrase>");
            Console.WriteLine("Example: dotnet run -- Ana 50000 my-shared-passphrase");
            return 1;
        }
        user = args[0];
        id = Guid.NewGuid().ToString("N");
        group = IPAddress.Parse(GroupAddress);
        // A deterministic per-chat salt lets every peer derive the same key.
        // PBKDF2 slows guessing compared with directly using password bytes.
        key = Rfc2898DeriveBytes.Pbkdf2(args[2], Encoding.UTF8.GetBytes($"LanChat-v1-port-{port}"), 210_000, HashAlgorithmName.SHA256, 32);
        Directory.CreateDirectory("logs");
        logPath = Path.Combine("logs", $"{user}-{id[..8]}.log");
        try
        {
            multicast = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
            multicast.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);
            multicast.SetSocketOption(SocketOptionLevel.IP, SocketOptionName.MulticastTimeToLive, 1);
            multicast.SetSocketOption(SocketOptionLevel.IP, SocketOptionName.MulticastLoopback, true);
            multicast.Bind(new IPEndPoint(IPAddress.Any, port));
            multicast.SetSocketOption(SocketOptionLevel.IP, SocketOptionName.AddMembership, new MulticastOption(group, IPAddress.Any));
            multicast.ReceiveTimeout = 800;

            privateSocket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
            privateSocket.Bind(new IPEndPoint(IPAddress.Any, 0));
            privatePort = ((IPEndPoint)privateSocket.LocalEndPoint!).Port;
            privateSocket.ReceiveTimeout = 800;
        }
        catch (SocketException ex)
        {
            Console.Error.WriteLine($"Could not open UDP sockets: {ex.Message}");
            return 2;
        }

        Thread groupReceiver = new(() => ReceiveLoop(multicast)) { IsBackground = true, Name = "MulticastReceiver" };
        Thread privateReceiver = new(() => ReceiveLoop(privateSocket)) { IsBackground = true, Name = "PrivateReceiver" };
        Thread maintenance = new(MaintenanceLoop) { IsBackground = true, Name = "Maintenance" };
        groupReceiver.Start();
        privateReceiver.Start();
        Print($"Starting as {user}; group {GroupAddress}:{port}; private UDP port {privatePort}");
        SendMulticast(NewPacket("join"));
        Thread.Sleep(1100); // collect immediate discovery replies and name-conflict announcements
        if (conflict)
        {
            Print($"Username '{user}' is already in use. Not joining.");
            running = false;
            CloseSockets();
            return 3;
        }
        joined = true;
        Print("Connected. Type text, /msg NAME TEXT, /users or /quit.");
        maintenance.Start();
        while (running)
        {
            string? line = Console.ReadLine();
            if (line is null || line == "/quit") break;
            if (line == "/users") { ShowUsers(); continue; }
            if (line.StartsWith("/msg ", StringComparison.Ordinal)) { SendPrivateCommand(line[5..]); continue; }
            if (line.StartsWith('/')) { Print("Unknown command. Use /msg, /users or /quit."); continue; }
            if (!ValidText(line)) { Print("Message must contain 1–500 characters."); continue; }
            Packet packet = NewPacket("general");
            packet.Text = line;
            if (SendMulticast(packet)) Print($"[general] {user}: {line}");
        }
        if (!conflict) SendMulticast(NewPacket("leave"));
        running = false;
        CloseSockets();
        return 0;
    }

    private static Packet NewPacket(string kind) => new()
    {
        Kind = kind, Id = id, Name = user, PrivatePort = privatePort, Mid = Guid.NewGuid().ToString("N")
    };

    private static void SendPrivateCommand(string command)
    {
        int space = command.IndexOf(' ');
        if (space < 1 || space == command.Length - 1) { Print("Usage: /msg NAME TEXT"); return; }
        string target = command[..space], text = command[(space + 1)..];
        if (!ValidText(text)) { Print("Message must contain 1–500 characters."); return; }
        Peer? peer;
        lock (Gate) peer = Peers.Values.FirstOrDefault(p => p.Name == target && DateTime.UtcNow - p.LastSeenUtc < PeerTimeout);
        if (peer is null) { Print($"User '{target}' is not online."); return; }
        Packet packet = NewPacket("private");
        packet.To = peer.Id;
        byte[] nonce = RandomNumberGenerator.GetBytes(12);
        byte[] plaintext = Encoding.UTF8.GetBytes(text);
        byte[] ciphertext = new byte[plaintext.Length];
        byte[] tag = new byte[16];
        using (AesGcm aes = new(key, 16))
            aes.Encrypt(nonce, plaintext, ciphertext, tag, AssociatedData(packet));
        packet.Nonce = Convert.ToBase64String(nonce);
        packet.Cipher = Convert.ToBase64String(ciphertext.Concat(tag).ToArray());
        if (SendPacket(privateSocket, packet, new IPEndPoint(peer.Address, peer.PrivatePort)))
            Print($"[private -> {target}] {user}: {text}");
    }

    private static byte[] AssociatedData(Packet p) => Encoding.UTF8.GetBytes($"{p.Id}|{p.To}|{p.Mid}");
    private static bool SendMulticast(Packet p) => SendPacket(multicast, p, new IPEndPoint(group, port));

    private static bool SendPacket(Socket socket, Packet p, IPEndPoint endpoint)
    {
        try
        {
            byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(p, JsonOptions);
            if (bytes.Length > MaxDatagram) { Print("Message too large for a datagram."); return false; }
            socket.SendTo(bytes, endpoint);
            Log("SEND", endpoint, p.Kind, bytes.Length);
            return true;
        }
        catch (Exception ex) when (ex is SocketException or ObjectDisposedException)
        {
            Print($"Network send error: {ex.Message}");
            return false;
        }
    }

    private static void ReceiveLoop(Socket socket)
    {
        byte[] buffer = new byte[MaxDatagram + 1];
        while (running)
        {
            EndPoint remote = new IPEndPoint(IPAddress.Any, 0);
            try
            {
                int size = socket.ReceiveFrom(buffer, ref remote);
                IPEndPoint sender = (IPEndPoint)remote;
                if (size > MaxDatagram) { Log("DROP", sender, "oversized", size); continue; }
                Packet? p;
                try { p = JsonSerializer.Deserialize<Packet>(buffer.AsSpan(0, size), JsonOptions); }
                catch (Exception ex) when (ex is JsonException or DecoderFallbackException)
                { Log("DROP", sender, "invalid-json", size); continue; }
                if (!Validate(p)) { Log("DROP", sender, "invalid-packet", size); continue; }
                Log("RECV", sender, p!.Kind, size);
                ProcessPacket(p, sender, ReferenceEquals(socket, privateSocket));
            }
            catch (SocketException ex) when (ex.SocketErrorCode == SocketError.TimedOut || ex.SocketErrorCode == SocketError.WouldBlock) { }
            catch (Exception ex) when (ex is SocketException or ObjectDisposedException)
            {
                if (running) Print($"Receive error: {ex.Message}");
            }
        }
    }

    private static bool Validate(Packet? p)
    {
        if (p is null || p.V != 1 || !ValidName(p.Name) || !IsHex32(p.Id) || !IsHex32(p.Mid) || p.PrivatePort is < 1 or > 65535) return false;
        if (p.Kind is not ("join" or "hello" or "heartbeat" or "leave" or "general" or "private" or "conflict")) return false;
        if (p.Kind == "general" && !ValidText(p.Text)) return false;
        if (p.Kind == "private" && (!IsHex32(p.To) || p.Nonce is null || p.Cipher is null || p.Nonce.Length > 32 || p.Cipher.Length > 3000)) return false;
        return true;
    }
    private static bool ValidName(string? name) => name is { Length: >= 1 and <= 32 } && name.All(c => char.IsAsciiLetterOrDigit(c) || c is '_' or '-');
    private static bool ValidText(string? message) => !string.IsNullOrEmpty(message) && message.EnumerateRunes().Count() <= MaxTextCharacters;
    private static bool IsHex32(string? s) => s is { Length: 32 } && s.All(Uri.IsHexDigit);

    private static void ProcessPacket(Packet p, IPEndPoint sender, bool privateChannel)
    {
        if (p.Id == id) return;
        if (p.Kind == "conflict")
        {
            // Any matching targeted refusal wins during our join grace period.
            // A peer that has already joined must not lose its name later.
            if (!joined && p.To == id && p.Name == user) conflict = true;
            return;
        }
        if (p.Name == user)
        {
            // An established peer always keeps its name. Only simultaneous
            // join attempts are resolved by lexicographical peer ID.
            if (!joined && string.CompareOrdinal(p.Id, id) < 0)
                conflict = true;
            else
            {
                Packet refusal = NewPacket("conflict");
                refusal.To = p.Id;
                SendPacket(privateSocket, refusal, new IPEndPoint(sender.Address, p.PrivatePort));
            }
            return;
        }
        if (conflict) return;
        if (p.Kind == "private")
        {
            if (!privateChannel || p.To != id) { Log("DROP", sender, "wrong-private-target", 0); return; }
            if (!RememberMessage(p)) return;
            try
            {
                byte[] nonce = Convert.FromBase64String(p.Nonce!);
                byte[] payload = Convert.FromBase64String(p.Cipher!);
                if (nonce.Length != 12 || payload.Length < 16 || payload.Length > 2048) throw new FormatException("Invalid encrypted payload size");
                byte[] plaintext = new byte[payload.Length - 16];
                using (AesGcm aes = new(key, 16))
                    aes.Decrypt(nonce, payload.AsSpan(0, plaintext.Length), payload.AsSpan(plaintext.Length, 16), plaintext, AssociatedData(p));
                string message = new UTF8Encoding(false, true).GetString(plaintext);
                if (!ValidText(message)) throw new FormatException("Invalid private text");
                UpsertPeer(p, sender);
                Print($"[private] {p.Name}: {message}");
            }
            catch (Exception ex) when (ex is FormatException or CryptographicException or DecoderFallbackException)
            { Log("DROP", sender, "invalid-authenticated-private", 0); }
            return;
        }
        // General and presence datagrams must arrive on the multicast socket;
        // 'hello' replies are the one allowed unicast presence packet.
        if (privateChannel && p.Kind != "hello") { Log("DROP", sender, "wrong-channel", 0); return; }
        if (!privateChannel && p.Kind == "hello") { Log("DROP", sender, "wrong-channel", 0); return; }
        if (!RememberMessage(p)) return;
        if (p.Kind == "leave")
        {
            Peer? removed;
            lock (Gate) { Peers.TryGetValue(p.Id, out removed); Peers.Remove(p.Id); }
            if (removed is not null) Print($"* {removed.Name} left the chat");
            return;
        }
        bool isNew = UpsertPeer(p, sender);
        if (isNew) Print($"* {p.Name} joined the chat");
        if (p.Kind == "join")
            SendPacket(privateSocket, NewPacket("hello"), new IPEndPoint(sender.Address, p.PrivatePort));
        if (p.Kind == "general") Print($"[general] {p.Name}: {p.Text}");
    }

    private static bool UpsertPeer(Packet p, IPEndPoint sender)
    {
        lock (Gate)
        {
            bool exists = Peers.ContainsKey(p.Id);
            Peers[p.Id] = new Peer(p.Id, p.Name, sender.Address, p.PrivatePort, DateTime.UtcNow);
            return !exists;
        }
    }
    private static bool RememberMessage(Packet p)
    {
        lock (Gate)
        {
            if (SeenMessages.ContainsKey(p.Mid)) return false;
            SeenMessages[p.Mid] = DateTime.UtcNow;
            return true;
        }
    }
    private static void MaintenanceLoop()
    {
        while (running)
        {
            Thread.Sleep(1000);
            if (!running) break;
            DateTime now = DateTime.UtcNow;
            if ((now - lastHeartbeat) >= HeartbeatInterval)
            {
                SendMulticast(NewPacket("heartbeat"));
                lastHeartbeat = now;
            }
            List<Peer> departed = new();
            lock (Gate)
            {
                foreach (Peer peer in Peers.Values.Where(p => now - p.LastSeenUtc >= PeerTimeout).ToList())
                { departed.Add(peer); Peers.Remove(peer.Id); }
                foreach (string mid in SeenMessages.Where(kv => now - kv.Value > TimeSpan.FromMinutes(1)).Select(kv => kv.Key).ToList()) SeenMessages.Remove(mid);
            }
            foreach (Peer peer in departed) Print($"* {peer.Name} left the chat (timeout)");
        }
    }
    private static DateTime lastHeartbeat = DateTime.UtcNow;
    private static void ShowUsers()
    {
        Print($"Online: {user} (you; UDP {privatePort})");
        List<Peer> others;
        lock (Gate) others = Peers.Values.OrderBy(p => p.Name).ToList();
        foreach (Peer peer in others) Print($"  {peer.Name} — {peer.Address}:{peer.PrivatePort}");
    }
    private static void Log(string action, EndPoint endpoint, string kind, int size)
    {
        lock (LogGate)
        {
            try { File.AppendAllText(logPath, $"{DateTimeOffset.Now:O} {action} {endpoint} kind={kind} bytes={size}{Environment.NewLine}"); }
            catch (IOException) { /* logging must not crash network input processing */ }
        }
    }
    private static void Print(string text)
    {
        lock (OutputGate) Console.WriteLine(text);
    }
    private static void CloseSockets()
    {
        try { multicast.Close(); } catch { }
        try { privateSocket.Close(); } catch { }
    }
}
