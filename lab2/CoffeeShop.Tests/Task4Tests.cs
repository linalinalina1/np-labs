using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using CoffeeShop.Common;
using CoffeeShop.Server;

internal static class Task4Tests
{
    public static async Task Run(string scenario = "all")
    {
        Console.WriteLine($"Task 4 resilience checks / {scenario}");
        if (scenario is "all" or "cancellation")
        {
            await PreparingAndQueued();
            CompletionRaces();
            DeliveryCancellationRace();
            await FullPreparationAgain();
            QueuedTcpDemo();
            DisconnectedSockets();
            KilledClientProcess();
        }
        if (scenario is "all" or "provider") ProviderDisconnect();
        if (scenario is "all" or "invalid") InvalidMessages();
        if (scenario is "all" or "shutdown")
        {
            await ServerDisappears();
            await GracefulServerStop();
            InputStop();
        }
        if (scenario is not ("all" or "cancellation" or "provider" or "invalid" or "shutdown"))
            throw new ArgumentException("Choose all, cancellation, provider, invalid, or shutdown.");
        Console.WriteLine($"All Task 4 {scenario} checks passed.");
    }

    private static async Task PreparingAndQueued()
    {
        using var shop = new CoffeeShop.Server.CoffeeShop(20, 20, 20);
        using var owner = new SessionFixture(shop);
        using var other = new SessionFixture(shop);
        var first = shop.PlaceOrder(["coffee=3", "tea=2"], owner.Session).Order!;
        var second = shop.PlaceOrder(["coffee=2"], owner.Session).Order!;
        var third = shop.PlaceOrder(["croissant=1"], owner.Session).Order!;
        var valid = shop.PlaceOrder(["tea=1"], other.Session).Order!;
        using var started = new ManualResetEventSlim();
        using var nextStarted = new ManualResetEventSlim();
        using var pool = new WorkerPool(1, (order, worker) =>
        {
            if (ReferenceEquals(order, first)) started.Set();
            if (ReferenceEquals(order, valid)) nextStarted.Set();
            WorkerPool.Prepare(order, worker);
        });
        pool.Enqueue(first);
        Verify.That(started.Wait(TimeSpan.FromSeconds(5)), "Preparing order started on the controlled worker");
        pool.Enqueue(second); pool.Enqueue(third); pool.Enqueue(valid);
        owner.Session.Disconnect("Demo owner disconnected");
        Verify.That(new[] { first, second, third }.All(order => order.State == OrderState.Cancelled),
            "Disconnect cancels all queued and preparing orders for its owner");
        Verify.That(shop.Menu() == "MENU coffee=20(4s) tea=19(3s) croissant=20(2s)",
            "Every reserved product is restored in full without undoing another client's order");
        owner.Session.Disconnect("Duplicate failure");
        shop.CancelOrder(first, "Duplicate cancellation");
        Verify.That(Verify.Stock(shop.Menu(), "coffee") == 20 && shop.ActiveSessionCount == 1,
            "Cleanup is idempotent and removes only the disconnected session");
        Verify.That(nextStarted.Wait(TimeSpan.FromSeconds(2)), "Cancellation interrupts the 18-second delay and frees the same worker promptly");
        Verify.That(pool.PendingCount == 0 && owner.Messages.Receive() == null, "Cancelled queue entries are skipped and no cancelled READY is sent");
        string ready = await Verify.Background(() => other.Messages.Receive()!);
        Verify.That(ready == $"READY id={valid.Id}" && valid.State == OrderState.Completed, "Another client's order still completes normally");
        other.Session.Disconnect("After READY");
        Verify.That(Verify.Stock(shop.Menu(), "tea") == 19, "Completed orders are never refunded after disconnect");
    }

    private static void CompletionRaces()
    {
        for (int run = 0; run < 32; run++)
        {
            using var shop = new CoffeeShop.Server.CoffeeShop(10, 10, 10);
            using var owner = new SessionFixture(shop);
            var order = shop.PlaceOrder(["coffee=1"], owner.Session).Order!;
            shop.TryStart(order);
            bool completed;
            if (run == 0) { owner.Session.Disconnect("Cancellation wins"); completed = owner.Session.CompleteOrder(order, 1); }
            else if (run == 1) { completed = owner.Session.CompleteOrder(order, 1); owner.Session.Disconnect("Completion wins"); }
            else
            {
                using var start = new ManualResetEventSlim();
                var finish = Verify.Background(() => { start.Wait(); return owner.Session.CompleteOrder(order, 1); });
                var disconnect = Verify.Background(() => { start.Wait(); owner.Session.Disconnect("Race"); return true; });
                start.Set(); Task.WaitAll(finish, disconnect); completed = finish.Result;
            }
            int expected = completed ? 9 : 10;
            if (order.State != (completed ? OrderState.Completed : OrderState.Cancelled) || Verify.Stock(shop.Menu(), "coffee") != expected)
                throw new Exception("Completion/cancellation did not choose exactly one terminal state.");
            shop.CancelOrder(order, "Repeated cancel"); owner.Session.Disconnect("Repeated disconnect");
            if (Verify.Stock(shop.Menu(), "coffee") != expected || owner.Session.CompleteOrder(order, 1)) throw new Exception("Terminal state changed twice.");
            if (!completed && owner.Messages.Receive() != null) throw new Exception("READY escaped a winning cancellation.");
        }
        Verify.That(true, "Forced boundary cases and 30 simultaneous completion/disconnect races choose one terminal state, without double refunds or late READY");
    }

    private static void DeliveryCancellationRace()
    {
        using var shop = new CoffeeShop.Server.CoffeeShop(int.MaxValue - 3, 10, 10);
        using var owner = new SessionFixture(shop);
        using var provider = new SessionFixture(shop);
        shop.RegisterProvider(provider.Session);
        Verify.That(provider.Messages.Receive() == "ROLE ACCEPTED PROVIDER", "Provider registered for refund/delivery overflow test");
        var order = shop.PlaceOrder(["coffee=3", "tea=2"], owner.Session).Order!;
        shop.Deliver(provider.Session, ["coffee=4"]);
        Verify.That(provider.Messages.Receive()!.StartsWith("ERROR "), "Delivery reserves integer headroom for every possible full refund");
        using var start = new ManualResetEventSlim();
        var delivery = Verify.Background(() => { start.Wait(); shop.Deliver(provider.Session, ["coffee=3"]); return true; });
        var cancel = Verify.Background(() => { start.Wait(); owner.Session.Disconnect("Concurrent delivery"); return true; });
        start.Set(); Task.WaitAll(delivery, cancel);
        Verify.That(provider.Messages.Receive()!.StartsWith("DELIVERED coffee=3:") &&
            Verify.Stock(shop.Menu(), "coffee") == int.MaxValue && Verify.Stock(shop.Menu(), "tea") == 10,
            "Concurrent delivery and full refund both survive without integer overflow or lost stock");
        shop.CancelOrder(order, "Again");
        Verify.That(Verify.Stock(shop.Menu(), "coffee") == int.MaxValue, "A repeated refund at maximum stock is a no-op");

        using var threshold = new CoffeeShop.Server.CoffeeShop(5, 5, 5);
        using var p = new SessionFixture(threshold);
        using var a = new SessionFixture(threshold);
        using var b = new SessionFixture(threshold);
        threshold.RegisterProvider(p.Session); p.Messages.Receive();
        threshold.PlaceOrder(["coffee=1"], a.Session);
        Verify.That(p.Messages.Receive() == "ALERT coffee=4", "Reserved low stock triggers the existing provider alert");
        a.Session.Disconnect("Restock by cancellation");
        threshold.PlaceOrder(["coffee=1"], b.Session);
        Verify.That(p.Messages.Receive() == "ALERT coffee=4", "Full refund crossing back to 5 rearms the next low-stock alert");
    }

    private static async Task FullPreparationAgain()
    {
        using var shop = new CoffeeShop.Server.CoffeeShop(10, 10, 10);
        using var first = new SessionFixture(shop);
        using var second = new SessionFixture(shop);
        var cancelled = shop.PlaceOrder(["coffee=1"], first.Session).Order!;
        using var started = new ManualResetEventSlim();
        using var pool = new WorkerPool(1, (order, worker) => { started.Set(); WorkerPool.Prepare(order, worker); });
        pool.Enqueue(cancelled);
        Verify.That(started.Wait(TimeSpan.FromSeconds(5)), "Partial-preparation example started");
        await Task.Delay(250); // Deliberately allow partial work; not used to infer any thread ordering.
        first.Session.Disconnect("Partial work is lost");
        var replacement = shop.PlaceOrder(["coffee=1"], second.Session).Order!;
        var timer = Stopwatch.StartNew(); pool.Enqueue(replacement);
        string ready = await Verify.Background(() => second.Messages.Receive()!);
        Verify.That(ready == $"READY id={replacement.Id}" && timer.Elapsed.TotalSeconds >= 3.8 && cancelled.State == OrderState.Cancelled,
            "Reordered refunded coffee requires its full original four-second preparation");
    }

    private static bool Event(string line, string category, int id) => line.Contains($" {category} ") &&
        System.Text.RegularExpressions.Regex.IsMatch(line, $@"Order #{id}\b");

    private static void QueuedTcpDemo()
    {
        int workers = Environment.ProcessorCount;
        using var server = new TestServer(initialStock: workers * 10 + 50);
        using var observer = new TestPeer("127.0.0.1", server.Port);
        var occupied = new List<TestPeer>();
        try
        {
            for (int i = 0; i < workers; i++)
            {
                var peer = new TestPeer("127.0.0.1", server.Port); occupied.Add(peer);
                Verify.Id(peer.Request("ORDER coffee=10"));
            }
            server.WaitForLogs(logs => logs.Count(line => line.Contains(" STARTED ")) == workers);
            string before = observer.Request("MENU");
            using var victim = new TestPeer("127.0.0.1", server.Port);
            int queued = Verify.Id(victim.Request("ORDER coffee=1 tea=2"));
            server.WaitForLogs(logs => logs.Any(line => Event(line, "QUEUED", queued)));
            Verify.That(victim.Request("QUIT") == "BYE" && observer.Request("MENU") == before,
                $"Scenario A: all {workers} production workers occupied; queued owner's QUIT restores all reserved items");
            server.WaitForLogs(logs => logs.Any(line => Event(line, "CANCELLED", queued) && line.Contains("Queued")));
            int next = Verify.Id(observer.Request("ORDER croissant=1"));
            occupied[0].Request("QUIT");
            server.WaitForLogs(logs => logs.Any(line => Event(line, "STARTED", next)));
            observer.WaitReady(next);
            Verify.That(!server.Logs.Any(line => Event(line, "STARTED", queued) || Event(line, "READY", queued)),
                "Cancelled queued order never starts; another client's valid queued order reaches READY");
        }
        finally { foreach (var peer in occupied) peer.Dispose(); }
    }

    private static void DisconnectedSockets()
    {
        using var server = new TestServer(initialStock: 10);
        using var observer = new TestPeer("127.0.0.1", server.Port);
        string initial = observer.Request("MENU");
        foreach (string mode in new[] { "QUIT", "FIN", "RESET" })
        {
            using var owner = new TestPeer("127.0.0.1", server.Port);
            int id = Verify.Id(owner.Request("ORDER coffee=3 tea=2"));
            server.WaitForLogs(logs => logs.Any(line => Event(line, "STARTED", id)));
            if (mode == "QUIT") Verify.That(owner.Request("QUIT") == "BYE", "Normal QUIT receives BYE");
            else
            {
                if (mode == "RESET") owner.Socket.LingerState = new LingerOption(true, 0);
                owner.Dispose();
            }
            server.WaitForLogs(logs => logs.Any(line => Event(line, "RESTORED", id)));
            Verify.That(observer.Request("MENU") == initial && !server.Logs.Any(line => Event(line, "READY", id)),
                $"Scenario B: {mode} disconnect cancels preparing work and restores the complete multi-product order");
        }
    }

    private static void KilledClientProcess()
    {
        using var server = new TestServer(initialStock: 10);
        using var observer = new TestPeer("127.0.0.1", server.Port);
        using var client = new TestConsole("CoffeeShop.Client", server.Port);
        client.WaitForText("Connected to"); client.Send("ORDER coffee=3 tea=2");
        client.WaitForText("ORDER ACCEPTED");
        server.WaitForLogs(logs => logs.Any(line => line.Contains(" STARTED ")));
        client.Kill();
        server.WaitForLogs(logs => logs.Any(line => line.Contains(" RESTORED ")));
        Verify.That(observer.Request("MENU") == "MENU coffee=10(4s) tea=10(3s) croissant=10(2s)",
            "Terminating the actual client process cancels its work while other clients remain responsive");
    }

    private static void ProviderDisconnect()
    {
        using var server = new TestServer(initialStock: 5);
        using var buyer = new TestPeer("127.0.0.1", server.Port);
        int id = Verify.Id(buyer.Request("ORDER coffee=1"));
        using var provider = new TestPeer("127.0.0.1", server.Port);
        provider.Request("ROLE PROVIDER"); Verify.That(provider.WaitAlert() == "ALERT coffee=4", "Provider receives current low stock");
        string endpoint = provider.Socket.LocalEndPoint!.ToString()!;
        provider.Socket.LingerState = new LingerOption(true, 0); provider.Dispose();
        server.WaitForLogs(logs => logs.Any(line => line.Contains(" DISCONNECTED ") && line.Contains(endpoint)));
        using var replacement = new TestPeer("127.0.0.1", server.Port);
        Verify.That(replacement.Request("ROLE PROVIDER") == "ROLE ACCEPTED PROVIDER" && replacement.WaitAlert() == "ALERT coffee=4",
            "Scenario C: new provider receives current low stock after the old provider resets its socket");
        buyer.WaitReady(id);
        Verify.That(Verify.Stock(buyer.Request("MENU"), "coffee") == 4,
            "Provider failure neither resets stock nor interrupts another client's preparation");
    }

    private static void InvalidMessages()
    {
        using var server = new TestServer(initialStock: 10);
        using var observer = new TestPeer("127.0.0.1", server.Port);
        using var peer = new TestPeer("127.0.0.1", server.Port);
        string initial = observer.Request("MENU");
        foreach (string command in new[] { "", "UNKNOWN", "MENU extra", "QUIT extra", "ROLE", "ROLE BUYER", "ORDER", "ORDER coffee", "ORDER cake=1",
            "ORDER coffee=0", "ORDER tea=-1", "ORDER coffee=abc", "ORDER coffee=2147483648", "ORDER tea=1 coffee=1=2",
            "ORDER tea=1 coffee=1 coffee=2147483647", "MENU\0" })
        {
            string response = peer.Request(command);
            Verify.That((response.StartsWith("ERROR ") || response.StartsWith("REFUSED ")) && observer.Request("MENU") == initial,
                $"Recoverable invalid request '{command.Replace("\0", "<NUL>")}' is rejected without changing stock");
        }
        Verify.That(peer.Request("MENU" + new string(' ', LineConnection.MaximumMessageBytes - 4)) == initial,
            "A valid line at the exact 8192-byte boundary is accepted");
        Verify.That(peer.Request("ORDER " + new string('x', LineConnection.MaximumMessageBytes - 6)).StartsWith("REFUSED ") && peer.Request("MENU") == initial,
            "An unknown item at the size boundary has a bounded error and the connection remains usable");
        foreach (byte value in Encoding.UTF8.GetBytes("CAFÉ\n")) peer.Socket.Send([value]);
        Verify.That(peer.Connection.Receive()!.StartsWith("ERROR ") && peer.Request("MENU") == initial,
            "Fragmented multibyte UTF-8 is decoded as a full line and a recoverable unknown command");
        peer.Connection.Send("MENU\nORDER coffee=0\nMENU");
        Verify.That(peer.Connection.Receive() == initial && peer.Connection.Receive()!.StartsWith("REFUSED ") && peer.Connection.Receive() == initial,
            "Combined command lines remain independently framed");
        foreach (byte[] bytes in new[] { Enumerable.Repeat((byte)'x', LineConnection.MaximumMessageBytes + 1).ToArray(),
            new byte[] { 0xC3, 0x28, 10 }, new byte[] { 0xFF, 0xFE, 10 } })
        {
            using var malformed = new TestPeer("127.0.0.1", server.Port);
            malformed.Socket.ReceiveTimeout = 5000;
            int sent = 0;
            while (sent < bytes.Length) sent += malformed.Socket.Send(bytes, sent, bytes.Length - sent, SocketFlags.None);
            Verify.That(malformed.Connection.Receive()!.StartsWith("ERROR "), "Unrecoverable framing error receives a safe error response");
            Verify.That(malformed.Connection.Receive() == null && observer.Request("MENU") == initial,
                "Only the malformed connection closes; healthy clients and stock remain intact");
        }
        using (var incomplete = new TestPeer("127.0.0.1", server.Port))
        {
            incomplete.Socket.Send("MEN"u8.ToArray()); incomplete.Socket.Shutdown(SocketShutdown.Send);
            Verify.That(incomplete.Connection.Receive()!.StartsWith("ERROR ") && incomplete.Connection.Receive() == null,
                "Incomplete line at graceful EOF is diagnosed and only that connection is closed");
        }
        using (var faultyOwner = new TestPeer("127.0.0.1", server.Port))
        {
            int id = Verify.Id(faultyOwner.Request("ORDER coffee=3"));
            faultyOwner.Socket.Send(new byte[] { 0xFF, 10 });
            Verify.That(faultyOwner.Connection.Receive()!.StartsWith("ERROR ") && observer.Request("MENU") == initial,
                "Fatal protocol errors cancel and refund that connection's unfinished orders before the final error response");
            server.WaitForLogs(logs => logs.Any(line => Event(line, "CANCELLED", id)));
        }
        int accepted = Verify.Id(observer.Request("ORDER croissant=1"));
        observer.WaitReady(accepted);
        Verify.That(Verify.Stock(observer.Request("MENU"), "croissant") == 9,
            "Scenario D: valid orders still complete after malformed and oversized traffic");
    }

    private static async Task ServerDisappears()
    {
        using var server = new TestServer(initialStock: 10);
        using var client = new TestConsole("CoffeeShop.Client", server.Port);
        using var provider = new TestConsole("CoffeeShop.Provider", server.Port);
        client.WaitForText("Connected to"); provider.WaitForText("Active");
        server.Stop();
        await Task.WhenAll(client.WaitForExit(), provider.WaitForExit());
        Verify.That(client.ExitCode == 0 && provider.ExitCode == 0 && client.Output.Contains("SERVER DISCONNECTED") &&
            provider.Output.Contains("SERVER DISCONNECTED") && client.Output.Contains("Client session ended.") && provider.Output.Contains("Provider session ended."),
            "Scenario E: both real console applications report server loss and exit without input or hanging ReadLine");
    }

    private static async Task GracefulServerStop()
    {
        using var shutdown = new CancellationTokenSource();
        using var probe = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        probe.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        int port = ((IPEndPoint)probe.LocalEndPoint!).Port; probe.Close();
        using var shop = new CoffeeShop.Server.CoffeeShop(10, 10, 10);
        var server = Verify.Background(() => { new ShopServer(port, shop).Run(shutdown.Token); return true; });
        // The server's live port is signalled by a successful connection, not a fixed startup sleep.
        TestPeer? peer = null;
        var timer = Stopwatch.StartNew();
        while (peer == null && timer.Elapsed < TimeSpan.FromSeconds(5))
        {
            try { peer = new TestPeer("127.0.0.1", port); }
            catch (SocketException) { await Task.Delay(25); }
        }
        if (peer == null) throw new Exception("Cancellable server did not start.");
        using (peer)
        {
            Verify.Id(peer.Request("ORDER coffee=3"));
            shutdown.Cancel();
            await server.WaitAsync(TimeSpan.FromSeconds(5));
            Verify.That(shop.ActiveSessionCount == 0 && Verify.Stock(shop.Menu(), "coffee") == 10,
                "Graceful server stop cancels outstanding work, clears sessions, and drains workers promptly");
        }
    }

    private static void InputStop()
    {
        using var capture = new StringWriter(); var previous = Console.Out;
        var input = new ConsoleInput(interactive: true);
        try
        {
            Console.SetOut(capture); input.BeginInput();
            input.HandleKey(new ConsoleKeyInfo('M', ConsoleKey.M, false, false, false), out _);
            input.Stop(); Terminal.ServerDisconnected("Client");
            if (input.ReadCommand() != null) throw new Exception("Stopped input accepted another command.");
        }
        finally { Console.SetOut(previous); }
        Verify.That(input.IsStopped && capture.ToString().Contains("SERVER DISCONNECTED") && !capture.ToString().EndsWith("  > "),
            "Shutdown clears the active prompt and prevents another prompt or command");
    }

    private sealed class SessionFixture : IDisposable
    {
        private readonly Socket peer;
        public ClientSession Session { get; }
        public LineConnection Messages { get; }
        public SessionFixture(CoffeeShop.Server.CoffeeShop shop)
        {
            using var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            listener.Bind(new IPEndPoint(IPAddress.Loopback, 0)); listener.Listen(1);
            peer = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveTimeout = 10000 };
            peer.Connect(listener.LocalEndPoint!);
            Session = new ClientSession(listener.Accept()); shop.AddSession(Session);
            Messages = new LineConnection(peer);
        }
        public void Dispose() { Session.Dispose(); peer.Dispose(); }
    }
}
