using CoffeeShop.Common;

internal static class ConcurrencyDemo
{
    public static async Task Run(string host, int port)
    {
        int workers = Environment.ProcessorCount;
        int count = workers + 2;
        using var observer = new TestPeer(host, port);
        string menu = observer.Request("MENU");
        string[] products = ["coffee", "tea", "croissant"];
        int[] remaining = products.Select(product => Verify.Stock(menu, product)).ToArray();
        if (remaining.Sum() < count)
            throw new InvalidOperationException($"Demo needs at least {count} total units for {count} clients but only {remaining.Sum()} remain. " +
                "Use a fresh server. If logical processors exceed available random stock, the stock limit prevents a full queue demonstration; " +
                "the event-gated worker tests still verify queue saturation without changing production workers or stock.");
        int unitsPerOrder = remaining.Sum() >= count * 2 ? 2 : 1;
        string[] commands = Enumerable.Range(0, count).Select(_ =>
        {
            var quantities = new int[3];
            for (int unit = 0; unit < unitsPerOrder; unit++)
            {
                int product = Array.FindIndex(remaining, quantity => quantity > 0);
                quantities[product]++; remaining[product]--;
            }
            return "ORDER " + string.Join(" ", products.Select((product, i) => quantities[i] > 0 ? $"{product}={quantities[i]}" : null)
                .Where(item => item != null));
        }).ToArray();

        Terminal.Line($"TCP concurrency demo | Workers: {workers} | Ordering clients: {count}", ConsoleColor.Cyan);
        Terminal.Line("Use a fresh local server with the same processor-count environment as this harness.", ConsoleColor.Gray);
        Terminal.Line("Watch QUEUED, STARTED, and READY in the server console; dequeue order is FIFO.", ConsoleColor.Gray);
        var peers = await Task.WhenAll(Enumerable.Range(0, count).Select(_ => Verify.Background(() => new TestPeer(host, port))));
        try
        {
            using var start = new ManualResetEventSlim();
            using var prepared = new CountdownEvent(count);
            var acknowledgements = peers.Select((peer, index) => Verify.Background(() =>
            {
                prepared.Signal(); start.Wait();
                string response = peer.Request(commands[index]);
                int id = Verify.Id(response);
                Terminal.Line($"Client {index + 1,-3} | Order #{id,-4} | {commands[index]}");
                return id;
            })).ToArray();
            try
            {
                if (!prepared.Wait(TimeSpan.FromSeconds(10))) throw new TimeoutException("Demo clients did not start.");
            }
            finally { start.Set(); }
            int[] ids = await Task.WhenAll(acknowledgements);
            Verify.That(ids.Distinct().Count() == count, "More clients than workers receive unique order acceptances");
            Verify.That(observer.Request("MENU").StartsWith("MENU "), "MENU remains available while the worker pool is occupied");
            await Task.WhenAll(peers.Select((peer, index) => Verify.Background(() =>
            {
                peer.WaitReady(ids[index]);
                Verify.That(peer.Ready.SetEquals([ids[index]]), $"Client {index + 1} receives its own READY #{ids[index]}");
                return true;
            })));
            Terminal.Line("Demo complete. Waiting orders have been consumed and all READY notifications delivered.", ConsoleColor.Green);
        }
        finally { foreach (var peer in peers) peer.Dispose(); }
    }
}
