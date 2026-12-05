namespace CoffeeShop.Server;

internal sealed class OrderQueue
{
    private readonly Queue<QueuedOrder> orders = new();
    private readonly object sync = new();
    private bool completed;

    internal int Count { get { lock (sync) return orders.Count(o => o.State != OrderState.Cancelled); } }

    public void Enqueue(QueuedOrder order)
    {
        lock (sync)
        {
            if (order.State == OrderState.Cancelled) { order.Shop?.ReleaseSignal(order); return; }
            if (completed) throw new InvalidOperationException("Order queue is closed.");
            orders.Enqueue(order);
            ServerDisplay.OrderEvent("QUEUED", order.Client, order.Id);
            Monitor.Pulse(sync);
        }
    }

    public QueuedOrder? Take(int workerId)
    {
        lock (sync)
        {
            // Monitor.Wait releases the lock while idle; there is no polling.
            while (true)
            {
                while (orders.Count == 0 && !completed) Monitor.Wait(sync);
                if (orders.Count == 0) return null;
                var order = orders.Dequeue();
                // Lock order is queue -> stock; stock operations never acquire queue.
                if (order.Shop != null && !order.Shop.TryStart(order))
                {
                    order.Shop.ReleaseSignal(order);
                    continue;
                }
                ServerDisplay.OrderEvent("STARTED", order.Client, order.Id, workerId);
                return order;
            }
        }
    }

    public void Complete()
    {
        lock (sync)
        {
            completed = true;
            Monitor.PulseAll(sync);
        }
    }
}
