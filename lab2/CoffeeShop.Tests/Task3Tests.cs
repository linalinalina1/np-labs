using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using CoffeeShop.Common;
using CoffeeShop.Provider;
using CoffeeShop.Server;

internal static class Task3Tests
{
    public static async Task Run()
    {
        Console.WriteLine("Task 3 provider checks");
        DeliveryAndAlerts();
        OrderedRaces();
        AlertFraming();
        await ConcurrentStock();
        ProviderPresentation();
        await ProviderApplication();
        using var demo = new TestServer();
        ProviderDemo.Run("127.0.0.1", demo.Port);
        Console.WriteLine("All Task 3 tests passed.");
    }

    private static void DeliveryAndAlerts()
    {
        using var server = new TestServer(initialStock: 5);
        using var buyer = new TestPeer("127.0.0.1", server.Port);
        string initial = buyer.Request("MENU");
        Verify.That(buyer.Request("DELIVER coffee=20").Contains("Register with ROLE PROVIDER") && buyer.Request("MENU") == initial,
            "Unregistered clients cannot deliver or change stock");
        using var provider = new TestPeer("127.0.0.1", server.Port);
        Verify.That(provider.Request("ROLE PROVIDER") == "ROLE ACCEPTED PROVIDER", "Provider explicitly registers over TCP");
        using var duplicate = new TestPeer("127.0.0.1", server.Port);
        Verify.That(duplicate.Request("ROLE PROVIDER").StartsWith("ERROR ") &&
            duplicate.Request("DELIVER tea=1").StartsWith("ERROR "), "Only one provider is admitted; rejected connection stays ordinary");
        Verify.That(provider.Request("DELIVER coffee=1") == "DELIVERED coffee=1:6", "Single-product delivery confirms added quantity and new stock");
        Verify.That(provider.Request("DELIVER coffee=2 tea=3 croissant=4") == "DELIVERED coffee=2:8 tea=3:8 croissant=4:9",
            "Multi-product delivery updates every product atomically");
        string before = buyer.Request("MENU");
        foreach (string item in new[] { "", "coffee", "coffee=", "cake=1", "coffee=0", "coffee=-1", "coffee=abc", "coffee=2147483648",
            "tea=1 coffee=0", "tea=1 coffee=2147483647", "tea=1 coffee=2147483640 coffee=20", "tea=1 coffee=1=2" })
        {
            Verify.That(provider.Request("DELIVER " + item).StartsWith("ERROR ") && buyer.Request("MENU") == before,
                $"Invalid delivery '{item}' refuses the entire update");
        }
        Verify.That(provider.Request("DELIVER tea=1 tea=1") == "DELIVERED tea=2:10", "Repeated delivery products aggregate correctly");

        Verify.Id(buyer.Request("ORDER coffee=3")); // 8 -> 5
        Flush(provider);
        Verify.That(provider.Alerts.Count == 0, "Stock of exactly 5 does not trigger an alert");
        Verify.Id(buyer.Request("ORDER coffee=1")); // 5 -> 4
        Verify.That(provider.WaitAlert() == "ALERT coffee=4", "Crossing from 5 to 4 produces an unsolicited provider alert");
        Verify.Id(buyer.Request("ORDER coffee=1")); // 4 -> 3
        Flush(provider);
        Verify.That(provider.Alerts.Count == 0, "Further depletion within low state does not duplicate alerts");
        Verify.That(provider.Request("DELIVER coffee=2") == "DELIVERED coffee=2:5", "Restocking to 5 rearms the threshold");
        Verify.Id(buyer.Request("ORDER coffee=1"));
        Verify.That(provider.WaitAlert() == "ALERT coffee=4", "A new threshold crossing alerts again after restocking");
        Verify.Id(buyer.Request("ORDER tea=7 croissant=6")); // 10 -> 3, 9 -> 3
        var multiple = new HashSet<string> { provider.WaitAlert(), provider.WaitAlert() };
        Verify.That(multiple.SetEquals(["ALERT tea=3", "ALERT croissant=3"]), "One order can notify for several low products");
        buyer.Request("MENU"); duplicate.Request("MENU");
        Verify.That(buyer.Alerts.Count == 0 && duplicate.Alerts.Count == 0, "Provider alerts never reach ordinary clients");
        Verify.That(provider.Request("QUIT") == "BYE", "Provider disconnects cleanly");
        Verify.Id(buyer.Request("ORDER coffee=1")); // low persists at 3, no provider
        Verify.That(duplicate.Request("ROLE PROVIDER") == "ROLE ACCEPTED PROVIDER", "Another provider registers after previous provider leaves");
        var snapshot = new HashSet<string> { duplicate.WaitAlert(), duplicate.WaitAlert(), duplicate.WaitAlert() };
        Verify.That(snapshot.SetEquals(["ALERT coffee=3", "ALERT tea=3", "ALERT croissant=3"]),
            "Late provider immediately receives every current low-stock condition");
        Flush(duplicate);
        Verify.That(duplicate.Alerts.Count == 0, "Registration snapshot does not generate duplicate alerts");
        Verify.That(duplicate.Request("QUIT") == "BYE", "Replacement provider can also leave");

        // Framing remains byte-stream based for provider commands as well.
        using var fragmented = new TestPeer("127.0.0.1", server.Port);
        foreach (byte value in Encoding.UTF8.GetBytes("ROLE PROVIDER\n")) fragmented.Socket.Send([value]);
        Verify.That(fragmented.Connection.Receive() == "ROLE ACCEPTED PROVIDER", "Fragmented role identification is framed correctly");
        for (int i = 0; i < 3; i++) fragmented.WaitAlert();
        fragmented.Connection.Send("DELIVER coffee=2\nDELIVER tea=2");
        Verify.That(fragmented.Connection.Receive() == "DELIVERED coffee=2:5" && fragmented.Connection.Receive() == "DELIVERED tea=2:5",
            "Combined provider commands produce distinct complete delivery messages");
        string endpoint = fragmented.Socket.LocalEndPoint!.ToString()!;
        fragmented.Dispose();
        server.WaitForLogs(logs => logs.Any(line => line.Contains(" PROVIDER ") && line.Contains(endpoint) && line.Contains("Disconnected")));
        using var replacement = new TestPeer("127.0.0.1", server.Port);
        Verify.That(replacement.Request("ROLE PROVIDER") == "ROLE ACCEPTED PROVIDER", "Provider slot is released after an unexpected socket close");
        server.WaitForLogs(logs => logs.Any(line => line.Contains(" DELIVERY ")) && logs.Any(line => line.Contains(" ALERT ")));
    }

    private static void Flush(TestPeer provider) => Verify.That(provider.Request("DELIVER coffee=0").StartsWith("ERROR "),
        "Ordered provider response barrier reached");

    private static void OrderedRaces()
    {
        for (int repeat = 0; repeat < 20; repeat++)
        {
            using var fixture = new StockFixture();
            using var start = new ManualResetEventSlim();
            var register = Verify.Background(() => { start.Wait(); return fixture.Shop.RegisterProvider(fixture.Session); });
            var order = Verify.Background(() => { start.Wait(); return fixture.Shop.PlaceOrder(["coffee=1"]); });
            start.Set(); Task.WaitAll(register, order);
            VerifyMessage(fixture.Messages, "ROLE ACCEPTED PROVIDER");
            VerifyMessage(fixture.Messages, "ALERT coffee=4");
            fixture.Shop.Deliver(fixture.Session, ["coffee=0"]);
            if (fixture.Messages.Receive()?.StartsWith("ERROR ") != true) throw new Exception("Registration race duplicated/lost an alert.");
        }
        Verify.That(true, "20 registration/order races preserve exactly one snapshot-or-crossing alert");

        using var f = new StockFixture();
        f.Shop.RegisterProvider(f.Session); VerifyMessage(f.Messages, "ROLE ACCEPTED PROVIDER");
        for (int repeat = 0; repeat < 20; repeat++)
        {
            using var start = new ManualResetEventSlim();
            var order = Verify.Background(() => { start.Wait(); return f.Shop.PlaceOrder(["coffee=1"]); });
            var delivery = Verify.Background(() => { start.Wait(); f.Shop.Deliver(f.Session, ["coffee=1"]); return true; });
            start.Set(); Task.WaitAll(order, delivery);
            f.Shop.Deliver(f.Session, ["coffee=0"]);
            var events = new List<string>();
            string? line;
            while ((line = f.Messages.Receive())?.StartsWith("ERROR ") != true) events.Add(line ?? throw new IOException());
            if (!(events.SequenceEqual(["ALERT coffee=4", "DELIVERED coffee=1:5"]) || events.SequenceEqual(["DELIVERED coffee=1:6"])))
                throw new Exception("Stock/alert events escaped synchronized mutation order.");
            if (Verify.Stock(f.Shop.Menu(), "coffee") != 5) throw new Exception("Concurrent mutation was lost.");
        }
        Verify.That(true, "20 delivery/order races preserve stock totals and alert/confirmation order");
        f.Shop.Deliver(f.Session, [$"coffee={int.MaxValue - 5}"]);
        VerifyMessage(f.Messages, $"DELIVERED coffee={int.MaxValue - 5}:{int.MaxValue}");
        f.Shop.Deliver(f.Session, ["tea=1", "coffee=1"]);
        Verify.That(f.Messages.Receive()!.StartsWith("ERROR ") && Verify.Stock(f.Shop.Menu(), "tea") == 5,
            "Stock addition at Int32.MaxValue refuses overflow atomically");
        var large = f.Shop.PlaceOrder([$"coffee={int.MaxValue}"]);
        Verify.That(large.Accepted && large.Seconds == (long)int.MaxValue * 4,
            "Preparation arithmetic remains correct after large deliveries");
    }

    private static async Task ConcurrentStock()
    {
        using var server = new TestServer(initialStock: 1000);
        using var provider = new TestPeer("127.0.0.1", server.Port);
        provider.Request("ROLE PROVIDER");
        var buyers = Enumerable.Range(0, 3).Select(_ => new TestPeer("127.0.0.1", server.Port)).ToArray();
        using var start = new ManualResetEventSlim();
        try
        {
            var orders = buyers.Select(peer => Verify.Background(() =>
            {
                start.Wait();
                for (int i = 0; i < 20; i++) Verify.Id(peer.Request("ORDER coffee=1"));
                return true;
            })).ToArray();
            var deliveries = Verify.Background(() =>
            {
                start.Wait();
                for (int i = 0; i < 60; i++)
                    if (!provider.Request("DELIVER coffee=1").StartsWith("DELIVERED coffee=1:")) throw new Exception("Delivery framing corrupted.");
                return true;
            });
            start.Set();
            await Task.WhenAll(orders.Append(deliveries));
            Verify.That(Verify.Stock(provider.Request("MENU"), "coffee") == 1000,
                "60 concurrent TCP orders and 60 deliveries preserve every addition and deduction");
        }
        finally { foreach (var buyer in buyers) buyer.Dispose(); }
    }

    private static void AlertFraming()
    {
        using var fixture = new StockFixture();
        fixture.Shop.RegisterProvider(fixture.Session);
        VerifyMessage(fixture.Messages, "ROLE ACCEPTED PROVIDER");
        const string menu = "MENU coffee=5(4s) tea=5(3s) croissant=5(2s)";
        var events = Verify.Background(() =>
        {
            for (int i = 0; i < 25; i++)
            {
                fixture.Shop.PlaceOrder(["coffee=1"]);
                fixture.Shop.Deliver(fixture.Session, ["coffee=1"]);
            }
            return true;
        });
        var responses = Verify.Background(() =>
        {
            for (int i = 0; i < 25; i++)
                if (!fixture.Session.SendProviderMessage(menu)) throw new IOException("Concurrent response send failed.");
            return true;
        });
        var received = new List<string>();
        for (int i = 0; i < 75; i++) received.Add(fixture.Messages.Receive()!);
        Task.WaitAll(events, responses);
        Verify.That(received.Count(line => line == "ALERT coffee=4") == 25 &&
            received.Count(line => line == "DELIVERED coffee=1:5") == 25 && received.Count(line => line == menu) == 25,
            "Provider command responses and simultaneous alerts/delivery confirmations remain completely framed");
    }

    private static void ProviderPresentation()
    {
        using var capture = new StringWriter();
        var original = Console.Out;
        string? submitted;
        try
        {
            Console.SetOut(capture);
            var input = new ConsoleInput(interactive: true);
            var display = new ProviderDisplay(input);
            input.BeginInput(); input.BeginInput();
            foreach (char character in "DELIVER coffee=") input.HandleKey(new ConsoleKeyInfo(character, 0, false, false, false), out _);
            display.Response("ALERT tea=4");
            display.Response("ALERT croissant=2");
            input.HandleKey(new ConsoleKeyInfo('2', 0, false, false, false), out _);
            input.HandleKey(new ConsoleKeyInfo('\r', ConsoleKey.Enter, false, false, false), out submitted);
            display.Response("DELIVERED coffee=2:6");
            input.Stop();
        }
        finally { Console.SetOut(original); }
        var screen = new List<string>();
        var current = new StringBuilder(); int column = 0;
        foreach (char character in capture.ToString())
        {
            if (character == '\r') column = 0;
            else if (character == '\n') { screen.Add(current.ToString().TrimEnd()); current.Clear(); column = 0; }
            else { while (current.Length <= column) current.Append(' '); current[column++] = character; }
        }
        Verify.That(submitted == "DELIVER coffee=2" && !screen.Any(line => line.Trim() == ">") &&
            screen.Count(line => line == "  > DELIVER coffee=2") == 1 && screen.Count(line => line.Contains("LOW STOCK ALERT")) == 2,
            "Provider alerts preserve typed input without duplicate or abandoned prompt lines");
        Verify.That(screen.Any(line => line.Contains("DELIVERY ACCEPTED")) && screen.Any(line => line.Contains($"{"Coffee",-16}{"2",8}{"6",12}")),
            "Provider delivery table displays actual added and new-stock quantities");
    }

    private static async Task ProviderApplication()
    {
        using var server = new TestServer(initialStock: 5);
        using var buyer = new TestPeer("127.0.0.1", server.Port);
        Verify.Id(buyer.Request("ORDER coffee=1"));
        string configuration = new DirectoryInfo(AppContext.BaseDirectory).Parent!.Name;
        string root = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "../../../.."));
        string dll = Path.Combine(root, "CoffeeShop.Provider", "bin", configuration, "net8.0", "CoffeeShop.Provider.dll");
        using var process = new Process { StartInfo = new ProcessStartInfo("dotnet", $"\"{dll}\" 127.0.0.1 {server.Port}")
        { RedirectStandardInput = true, RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false, CreateNoWindow = true } };
        var lateAlert = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var accepted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondAlert = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var transcript = new StringBuilder(); int alerts = 0;
        process.OutputDataReceived += (_, e) =>
        {
            if (e.Data == null) return;
            transcript.AppendLine(e.Data);
            if (e.Data.Contains("LOW STOCK ALERT")) { if (++alerts == 1) lateAlert.TrySetResult(); else secondAlert.TrySetResult(); }
            if (e.Data.Contains("DELIVERY ACCEPTED")) accepted.TrySetResult();
        };
        process.Start(); process.BeginOutputReadLine();
        Task<string> errors = process.StandardError.ReadToEndAsync();
        try
        {
            await lateAlert.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await process.StandardInput.WriteLineAsync("DELIVER coffee=2"); await process.StandardInput.FlushAsync();
            await accepted.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Verify.Id(buyer.Request("ORDER coffee=2"));
            await secondAlert.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await process.StandardInput.WriteLineAsync("QUIT"); await process.StandardInput.FlushAsync();
            await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(10));
            process.WaitForExit(); // Drain the final asynchronous output callbacks.
            Verify.That(process.ExitCode == 0 && string.IsNullOrEmpty(await errors) && transcript.ToString().Contains("Goodbye."),
                "Real provider app registers, displays late/automatic alerts, delivers, and quits successfully");
        }
        finally { if (!process.HasExited) { process.Kill(true); process.WaitForExit(); } }
    }

    private static void VerifyMessage(LineConnection connection, string expected)
    {
        if (connection.Receive() != expected) throw new Exception($"Expected provider message: {expected}");
    }

    private sealed class StockFixture : IDisposable
    {
        public CoffeeShop.Server.CoffeeShop Shop { get; } = new(5, 5, 5);
        private readonly Socket peer;
        public ClientSession Session { get; }
        public LineConnection Messages { get; }
        public StockFixture()
        {
            using var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            listener.Bind(new IPEndPoint(IPAddress.Loopback, 0)); listener.Listen(1);
            peer = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { ReceiveTimeout = 5000 };
            peer.Connect(listener.LocalEndPoint!);
            Session = new ClientSession(listener.Accept()); Messages = new LineConnection(peer);
        }
        public void Dispose() { Shop.Dispose(); Session.Dispose(); peer.Dispose(); }
    }
}
