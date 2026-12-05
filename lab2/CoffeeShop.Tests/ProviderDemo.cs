using CoffeeShop.Common;

internal static class ProviderDemo
{
    public static void Run(string host, int port)
    {
        using var buyer = new TestPeer(host, port);
        using var provider = new TestPeer(host, port);
        Verify.That(provider.Request("ROLE PROVIDER") == "ROLE ACCEPTED PROVIDER", "Scenario A: provider registered (use a fresh server with no provider)");
        string before = buyer.Request("MENU");
        string delivery = provider.Request("DELIVER coffee=20 croissant=10");
        Verify.That(delivery == $"DELIVERED coffee=20:{Verify.Stock(before, "coffee") + 20} croissant=10:{Verify.Stock(before, "croissant") + 10}",
            "Scenario A: delivery increases shared stock by 20 coffees and 10 croissants");
        Terminal.Line(buyer.Request("MENU"));
        int coffee = Verify.Stock(buyer.Request("MENU"), "coffee");
        Verify.Id(buyer.Request($"ORDER coffee={coffee - 5}"));
        Verify.Id(buyer.Request("ORDER coffee=1"));
        Verify.That(provider.WaitAlert() == "ALERT coffee=4", "Scenario B: provider receives automatic coffee=4 alert without a request");
        Verify.That(provider.Request("QUIT") == "BYE", "Provider leaves before Scenario C");
        int tea = Verify.Stock(buyer.Request("MENU"), "tea");
        Verify.Id(buyer.Request($"ORDER tea={tea - 2}"));
        using var late = new TestPeer(host, port);
        Verify.That(late.Request("ROLE PROVIDER") == "ROLE ACCEPTED PROVIDER", "Scenario C: late provider registered");
        var snapshot = new HashSet<string> { late.WaitAlert(), late.WaitAlert() };
        Verify.That(snapshot.SetEquals(["ALERT coffee=4", "ALERT tea=2"]), "Scenario C: late provider automatically receives coffee=4 and tea=2");
        late.Request("QUIT");
        Terminal.Line("Task 3 scenarios complete. Task 4 cancels and refunds unfinished demo orders when its buyer disconnects.", ConsoleColor.Green);
    }
}
