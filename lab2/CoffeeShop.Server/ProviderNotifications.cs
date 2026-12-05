using System.Collections.Concurrent;

namespace CoffeeShop.Server;

// Posts occur under the stock lock; one consumer preserves that order without
// ever acquiring the stock lock or performing network I/O on a stock writer.
internal sealed class ProviderNotifications : IDisposable
{
    private readonly BlockingCollection<(ClientSession Client, string Message, string? Category)> pending = new();
    private Thread? sender;

    public void Post(ClientSession client, string message, string? category = null)
    {
        pending.Add((client, message, category));
        if (sender != null) return;
        sender = new Thread(() =>
        {
            foreach (var item in pending.GetConsumingEnumerable())
                if (item.Client.SendProviderMessage(item.Message) && item.Category != null)
                    ServerDisplay.ProviderEvent(item.Category, item.Client.Endpoint, item.Message);
        }) { IsBackground = true, Name = "Provider notifications" };
        sender.Start();
    }

    public void Dispose()
    {
        pending.CompleteAdding();
        sender?.Join();
        pending.Dispose();
    }
}
