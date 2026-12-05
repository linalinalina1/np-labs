namespace CoffeeShop.Server;

public sealed class WorkerPool : IDisposable
{
    private readonly OrderQueue queue = new();
    private readonly Thread[] workers;
    public int WorkerCount => workers.Length;
    internal int PendingCount => queue.Count;

    public WorkerPool() : this(Environment.ProcessorCount, Prepare) { }

    // Test-only preparation substitutes event gates for real multi-second sleeps.
    internal WorkerPool(int count, Action<QueuedOrder, int> prepare)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(count, 1);
        workers = Enumerable.Range(1, count).Select(id => new Thread(() =>
        {
            while (queue.Take(id) is { } order)
            {
                try { prepare(order, id); }
                catch (OperationCanceledException) when (order.State == OrderState.Cancelled) { }
                catch (Exception ex)
                {
                    ServerDisplay.OrderEvent("ERROR", order.Client, order.Id, id, ex.Message);
                    order.Shop?.CancelOrder(order, "Preparation failed");
                }
                finally { order.Shop?.ReleaseSignal(order); }
            }
        }) { IsBackground = true, Name = $"Coffee worker {id}" }).ToArray();
        foreach (var worker in workers) worker.Start();
    }

    public void Enqueue(QueuedOrder order) => queue.Enqueue(order);

    internal static void Prepare(QueuedOrder order, int workerId)
    {
        // Deliveries can grow inventory beyond the original 50-unit bound.
        long milliseconds = order.Seconds * 1000;
        while (milliseconds > 0)
        {
            int slice = (int)Math.Min(int.MaxValue, milliseconds);
            Task.Delay(slice, order.Cancellation).GetAwaiter().GetResult();
            milliseconds -= slice;
        }
        order.Client.CompleteOrder(order, workerId);
    }

    public void Dispose()
    {
        queue.Complete();
        foreach (var worker in workers) worker.Join();
    }
}
