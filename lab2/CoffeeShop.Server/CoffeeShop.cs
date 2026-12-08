namespace CoffeeShop.Server;

public sealed record OrderResult(bool Accepted, string Message, int Id = 0, long Seconds = 0, QueuedOrder? Order = null);

public sealed class CoffeeShop : IDisposable
{
    private static readonly Dictionary<string, int> Times = new()
    {
        ["coffee"] = 4, ["tea"] = 3, ["croissant"] = 2, ["juice"] =4,
    };
    private readonly Dictionary<string, int> stock;
    private readonly object stockLock = new();
    private int nextId = 1;
    private readonly ProviderNotifications notifications = new();
    private ClientSession? provider;
    private readonly Dictionary<string, long> reserved = new() { ["coffee"] = 0, ["tea"] = 0, ["croissant"] = 0, ["juice"] = 0};
    private readonly Dictionary<ClientSession, HashSet<QueuedOrder>> sessions = new();
    private bool stopping;
    private int disposed;
    private static string Preview(string value) => value.Length <= 80 ? value : value[..77] + "...";
    internal int ActiveSessionCount { get { lock (stockLock) return sessions.Count; } }

    internal bool AddSession(ClientSession session)
    {
        session.Attach(this);
        lock (stockLock)
        {
            if (stopping || session.IsDisconnected) return false;
            sessions.TryAdd(session, new HashSet<QueuedOrder>(ReferenceEqualityComparer.Instance));
            return true;
        }
    }

    public CoffeeShop() : this(Random.Shared.Next(10, 51), Random.Shared.Next(10, 51), Random.Shared.Next(10, 51)) { }
    public CoffeeShop(int coffee, int tea, int croissant, int juice) => stock = new()
    {
        ["coffee"] = coffee, ["tea"] = tea, ["croissant"] = croissant, ["juice"] = juice,
    };

    public string Menu()
    {
        lock (stockLock)
            return "MENU " + string.Join(" ", stock.Select(p => $"{p.Key}={p.Value}({Times[p.Key]}s)"));
    }

    public OrderResult PlaceOrder(string[] items, ClientSession? source = null)
    {
        if (items.Length == 0) return new(false, "REFUSED Specify product=quantity.");
        var requested = new Dictionary<string, int>();
        foreach (string item in items)
        {
            string[] parts = item.Split('=');
            if (parts.Length != 2 || !Times.ContainsKey(parts[0]))
                return new(false, $"REFUSED Unknown product or invalid item: {Preview(item)}");
            if (!int.TryParse(parts[1], out int quantity) || quantity <= 0)
                return new(false, $"REFUSED Invalid quantity for {parts[0]}; use a positive integer.");
            long total = (long)requested.GetValueOrDefault(parts[0]) + quantity;
            if (total > int.MaxValue) return new(false, "REFUSED Quantity is too large.");
            requested[parts[0]] = (int)total;
        }
        // Check every product, deduct all quantities, and assign the ID atomically.
        lock (stockLock)
        {
            if (stopping || source?.IsDisconnected == true)
                return new(false, "ERROR Session is closed.");
            if (source != null && !AddSession(source)) return new(false, "ERROR Session is closed.");
            foreach (var item in requested)
                if (item.Value > stock[item.Key])
                    return new(false, $"REFUSED Insufficient stock: {item.Key} available={stock[item.Key]} requested={item.Value}");

            long seconds = requested.Sum(p => (long)p.Value * Times[p.Key]);
            foreach (var item in requested)
            {
                int previous = stock[item.Key];
                stock[item.Key] -= item.Value;
                if (previous >= 5 && stock[item.Key] < 5)
                {
                    if (source != null) ServerDisplay.ProviderEvent("LOW STOCK", source.Endpoint, $"{item.Key} remaining={stock[item.Key]}");
                    if (provider != null) Alert(provider, item.Key, stock[item.Key]);
                }
            }
            int id = nextId++;
            QueuedOrder? order = null;
            if (source != null)
            {
                order = new QueuedOrder(id, seconds, source) { Shop = this, Products = requested };
                sessions[source].Add(order);
                foreach (var item in requested) reserved[item.Key] += item.Value;
            }
            return new(true, $"ACCEPTED id={id} seconds={seconds}", id, seconds, order);
        }
    }

    public bool RegisterProvider(ClientSession session)
    {
        lock (stockLock)
        {
            if (!AddSession(session)) return false;
            if (provider != null)
            {
                ServerDisplay.ProviderEvent("REFUSED", session.Endpoint, "A provider is already registered.");
                notifications.Post(session, "ERROR A provider is already registered.");
                return false;
            }
            provider = session;
            session.Role = ConnectionRole.Provider;
            ServerDisplay.ProviderEvent("PROVIDER", session.Endpoint, "Registered");
            notifications.Post(session, "ROLE ACCEPTED PROVIDER");
            foreach (var item in stock)
                if (item.Value < 5) Alert(session, item.Key, item.Value);
            return true;
        }
    }

    public void UnregisterProvider(ClientSession session)
    {
        lock (stockLock)
        {
            if (!ReferenceEquals(provider, session)) return;
            provider = null;
            session.Role = ConnectionRole.Client;
            ServerDisplay.ProviderEvent("PROVIDER", session.Endpoint, "Disconnected");
        }
    }

    public void Deliver(ClientSession session, string[] items)
    {
        lock (stockLock)
        {
            if (stopping || session.IsDisconnected) return;
            void Refuse(string reason)
            {
                ServerDisplay.ProviderEvent("REFUSED", session.Endpoint, "Delivery: " + reason);
                notifications.Post(session, "ERROR Delivery refused: " + reason);
            }
            if (!ReferenceEquals(provider, session) || session.Role != ConnectionRole.Provider)
            {
                Refuse("Register with ROLE PROVIDER before using DELIVER.");
                return;
            }
            if (items.Length == 0) { Refuse("Specify product=quantity."); return; }
            var delivered = new Dictionary<string, int>();
            foreach (string item in items)
            {
                string[] parts = item.Split('=');
                if (parts.Length != 2 || !Times.ContainsKey(parts[0]))
                { Refuse($"Unknown product or malformed item: {Preview(item)}"); return; }
                if (!int.TryParse(parts[1], out int quantity) || quantity <= 0)
                { Refuse($"Invalid quantity for {parts[0]}; use a positive integer."); return; }
                long total = (long)delivered.GetValueOrDefault(parts[0]) + quantity;
                if (total > int.MaxValue || total + stock[parts[0]] + reserved[parts[0]] > int.MaxValue)
                { Refuse($"Stock overflow for {parts[0]}."); return; }
                delivered[parts[0]] = (int)total;
            }
            foreach (var item in delivered) stock[item.Key] += item.Value;
            string confirmation = "DELIVERED " + string.Join(" ", delivered.Select(item => $"{item.Key}={item.Value}:{stock[item.Key]}"));
            ServerDisplay.ProviderEvent("DELIVERY", session.Endpoint, confirmation);
            // Confirmations use the same FIFO as alerts, preserving stock-event order.
            notifications.Post(session, confirmation);
        }
    }

    private void Alert(ClientSession session, string product, int remaining) =>
        notifications.Post(session, $"ALERT {product}={remaining}", "ALERT");

    internal bool TryStart(QueuedOrder order)
    {
        lock (stockLock)
        {
            if (order.State != OrderState.Queued) return false;
            if (order.Client.IsDisconnected) { CancelLocked(order, "Owner disconnected"); return false; }
            order.SetState(OrderState.Preparing);
            return true;
        }
    }

    internal bool TryComplete(QueuedOrder order)
    {
        lock (stockLock)
        {
            if (order.State != OrderState.Preparing) return false;
            order.SetState(OrderState.Completed);
            foreach (var item in order.Products) reserved[item.Key] -= item.Value;
            if (sessions.TryGetValue(order.Client, out var orders)) orders.Remove(order);
            return true;
        }
    }

    internal void CancelOrder(QueuedOrder order, string reason)
    {
        lock (stockLock) CancelLocked(order, reason);
    }

    private void CancelLocked(QueuedOrder order, string reason)
    {
        if (order.State is OrderState.Completed or OrderState.Cancelled) return;
        OrderState previous = order.State;
        order.SetState(OrderState.Cancelled);
        foreach (var item in order.Products)
        {
            // Deliveries include reservations in their capacity check, so refunds always fit.
            stock[item.Key] = checked(stock[item.Key] + item.Value);
            reserved[item.Key] -= item.Value;
        }
        if (sessions.TryGetValue(order.Client, out var orders)) orders.Remove(order);
        order.SignalCancellation(); // Only cancellable delay registrations; never socket callbacks.
        ServerDisplay.OrderEvent("CANCELLED", order.Client, order.Id, detail: $"{previous} | {reason}");
        ServerDisplay.OrderEvent("RESTORED", order.Client, order.Id,
            detail: string.Join(" ", order.Products.Select(p => $"{p.Key} +{p.Value}")));
    }

    internal void RemoveSession(ClientSession session, string reason)
    {
        lock (stockLock)
        {
            if (sessions.Remove(session, out var orders))
                foreach (var order in orders.ToArray()) CancelLocked(order, reason);
            UnregisterProvider(session);
        }
    }

    internal void ReleaseSignal(QueuedOrder order)
    {
        lock (stockLock) order.ReleaseSignal();
    }

    public void DisconnectAll(string reason)
    {
        ClientSession[] active;
        lock (stockLock) { stopping = true; active = sessions.Keys.ToArray(); }
        // Lock order: session lifecycle -> stock. Never acquire a session lock under stock.
        foreach (var session in active) session.Disconnect(reason);
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0) return;
        DisconnectAll("Server stopping");
        notifications.Dispose();
    }
}
