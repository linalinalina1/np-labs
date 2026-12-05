using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text.RegularExpressions;
using CoffeeShop.Common;
using CoffeeShop.Server;

internal static class Task2Tests
{
    public static async Task Run()
    {
        Console.WriteLine("Task 2 concurrency checks");
        StockRace();
        WorkerQueue();
        ConcurrentSends();
        SocketRace();
        await MultipleClients();
        using var server = new TestServer(demoInventory: true);
        await ConcurrencyDemo.Run("127.0.0.1", server.Port);
        server.WaitForLogs(logs => logs.Count(line => line.Contains(" READY ")) == Environment.ProcessorCount + 2);
        string[] queued = OrderIds(server.Logs, "QUEUED");
        string[] started = OrderIds(server.Logs, "STARTED");
        Verify.That(queued.SequenceEqual(started), "Real TCP server dequeues every accepted order in FIFO enqueue order");
        string[] logs = server.Logs.ToArray();
        int firstReady = Array.FindIndex(logs, line => line.Contains(" READY "));
        Verify.That(logs.Take(firstReady).Count(line => line.Contains(" QUEUED ")) > Environment.ProcessorCount,
            "Real server has more accepted orders than workers before the first completion");
    }

    private static string[] OrderIds(IEnumerable<string> logs, string category) => logs
        .Where(line => line.Contains($" {category} "))
        .Select(line => Regex.Match(line, @"Order #(\d+)").Groups[1].Value).ToArray();

    public static void StockRace()
    {
        for (int repeat = 0; repeat < 20; repeat++)
        {
            var shop = new CoffeeShop.Server.CoffeeShop(10, 10, 1);
            using var start = new ManualResetEventSlim();
            var contenders = Enumerable.Range(0, 2).Select(_ => Verify.Background(() =>
            {
                start.Wait();
                return shop.PlaceOrder(["croissant=1"]);
            })).ToArray();
            start.Set();
            Task.WaitAll(contenders);
            if (contenders.Count(t => t.Result.Accepted) != 1 || !shop.Menu().Contains("croissant=0(2s)"))
                throw new Exception("Last-item race lost atomicity.");
            string before = shop.Menu();
            if (shop.PlaceOrder(["tea=1", "croissant=1"]).Accepted || shop.Menu() != before)
                throw new Exception("Rejected multi-product order changed stock.");
        }
        Verify.That(true, "20 last-croissant races: one acceptance, one refusal, zero remaining, atomic rejection");

        var many = new CoffeeShop.Server.CoffeeShop(50, 50, 50);
        var results = new ConcurrentBag<OrderResult>();
        Parallel.For(0, 100, _ => results.Add(many.PlaceOrder(["coffee=1"])));
        var ids = results.Where(r => r.Accepted).Select(r => r.Id).Order().ToArray();
        Verify.That(ids.SequenceEqual(Enumerable.Range(1, 50)) && many.Menu().Contains("coffee=0(4s)"),
            "Concurrent stock never becomes negative and accepted IDs are unique and sequential");
    }

    private static void WorkerQueue()
    {
        using var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        listener.Bind(new IPEndPoint(IPAddress.Loopback, 0)); listener.Listen(1);
        using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        client.Connect(listener.LocalEndPoint!);
        using var session = new ClientSession(listener.Accept());
        var order = new QueuedOrder(1, 0, session);
        var queue = new OrderQueue();
        queue.Enqueue(order); queue.Enqueue(order with { Id = 2 }); queue.Enqueue(order with { Id = 3 });
        Verify.That(queue.Take(1)!.Id == 1 && queue.Take(2)!.Id == 2 && queue.Take(1)!.Id == 3,
            "FIFO dequeue order is independent of worker identity");
        queue.Complete();
        Verify.That(queue.Take(1) == null, "Completed empty queue releases idle consumers");

        using (var production = new WorkerPool())
            Verify.That(production.WorkerCount == Environment.ProcessorCount, "Production worker count equals Environment.ProcessorCount");

        using var started = new CountdownEvent(2);
        using var release = new ManualResetEventSlim();
        var processed = new ConcurrentBag<int>();
        using (var pool = new WorkerPool(2, (item, _) =>
        {
            if (item.Id <= 2) { started.Signal(); release.Wait(); }
            processed.Add(item.Id);
        }))
        {
            try
            {
                pool.Enqueue(order); pool.Enqueue(order with { Id = 2 });
                Verify.That(started.Wait(TimeSpan.FromSeconds(5)), "Two fixed workers prepare orders simultaneously");
                pool.Enqueue(order with { Id = 3 }); pool.Enqueue(order with { Id = 4 });
                Verify.That(pool.PendingCount == 2 && processed.IsEmpty,
                    "Orders remain queued while every worker is busy (event-gated, no timing guess)");
            }
            finally { release.Set(); }
        }
        Verify.That(processed.Order().SequenceEqual([1, 2, 3, 4]), "Persistent workers drain queued orders and are reused");
    }

    private static void ConcurrentSends()
    {
        using var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        listener.Bind(new IPEndPoint(IPAddress.Loopback, 0)); listener.Listen(1);
        using var receiver = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveTimeout = 10000 };
        receiver.Connect(listener.LocalEndPoint!);
        using var sender = listener.Accept();
        var send = new LineConnection(sender);
        var receive = new LineConnection(receiver);
        var writers = Enumerable.Range(0, 4).Select(writer => Verify.Background(() =>
        {
            for (int i = 0; i < 25; i++) send.Send($"{writer}:{i}:" + new string((char)('é' + writer), 3000));
            return true;
        })).ToArray();
        var messages = new HashSet<string>();
        for (int i = 0; i < 100; i++) messages.Add(receive.Receive()!);
        Task.WaitAll(writers);
        Verify.That(messages.Count == 100 && Enumerable.Range(0, 4).All(writer => Enumerable.Range(0, 25).All(i =>
            messages.Contains($"{writer}:{i}:" + new string((char)('é' + writer), 3000)))),
            "Four simultaneous socket writers preserve 100 complete UTF-8 framed messages");
    }

    public static void SocketRace()
    {
        using var server = new TestServer();
        using var first = new TestPeer("127.0.0.1", server.Port);
        using var second = new TestPeer("127.0.0.1", server.Port);
        string initial = first.Request("MENU");
        int coffee = Verify.Stock(initial, "coffee");
        Verify.Id(first.Request($"ORDER coffee={coffee - 1}"));
        using var start = new ManualResetEventSlim();
        var contenders = new[] { first, second }.Select(peer => Verify.Background(() =>
        {
            start.Wait(); return peer.Request("ORDER coffee=1");
        })).ToArray();
        start.Set(); Task.WaitAll(contenders);
        Verify.That(contenders.Count(t => t.Result.StartsWith("ACCEPTED ")) == 1 &&
            contenders.Count(t => t.Result.Contains("available=0")) == 1, "Real TCP last-item race accepts exactly one client");
        string menu = first.Request("MENU");
        Verify.That(Verify.Stock(menu, "coffee") == 0 && Verify.Stock(menu, "tea") == Verify.Stock(initial, "tea"),
            "Real TCP race leaves zero coffee and other stock unchanged");
        Verify.That(first.Request("ORDER tea=1 coffee=1").StartsWith("REFUSED ") && first.Request("MENU") == menu,
            "Real TCP rejected multi-product order leaves shared stock unchanged");
    }

    private static async Task MultipleClients()
    {
        using var server = new TestServer();
        var peers = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => Verify.Background(() => new TestPeer("127.0.0.1", server.Port))));
        try
        {
            var menus = await Task.WhenAll(peers.Select(peer => Verify.Background(() => peer.Request("MENU"))));
            Verify.That(menus.Distinct().Count() == 1, "Four simultaneous clients receive consistent shared menus");
            var ids = await Task.WhenAll(peers.Select(peer => Verify.Background(() => Verify.Id(peer.Request("ORDER croissant=1")))));
            Verify.That(ids.Distinct().Count() == 4, "Concurrent clients receive distinct accepted order IDs");
            int second = Verify.Id(peers[0].Request("ORDER tea=1"));
            Verify.That(Verify.Stock(peers[0].Request("MENU"), "croissant") == Verify.Stock(menus[0], "croissant") - 4,
                "Client can order again and request MENU while previous orders prepare");
            using var slow = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            slow.Connect(IPAddress.Loopback, server.Port);
            slow.Send("MEN"u8.ToArray()); // An unfinished request must not hold other sessions.
            Verify.That(peers[1].Request("MENU").StartsWith("MENU "), "A stalled client does not block another client's commands");
            await Task.WhenAll(peers.Select((peer, index) => Verify.Background(() =>
            {
                peer.WaitReady(ids[index]);
                if (index == 0) peer.WaitReady(second);
                return true;
            })));
            Verify.That(peers.Select((peer, index) => peer.Ready.SetEquals(index == 0 ? new[] { ids[index], second } : new[] { ids[index] })).All(x => x),
                "Each client receives only its own READY notifications");
            if (Environment.ProcessorCount > 1)
            {
                var logs = server.Logs.ToArray();
                int ready = Array.FindIndex(logs, line => line.Contains(" READY "));
                Verify.That(logs.Take(ready).Count(line => line.Contains(" STARTED ")) >= 2,
                    "Real preparation starts on multiple workers before any order completes");
            }
            Verify.That(server.Logs.Any(line => line.Contains($"Workers         {Environment.ProcessorCount}")),
                "Server startup reports the actual logical-processor worker count");
        }
        finally { foreach (var peer in peers) peer.Dispose(); }
    }
}
