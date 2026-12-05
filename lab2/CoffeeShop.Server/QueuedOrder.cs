namespace CoffeeShop.Server;

public enum OrderState { Queued, Preparing, Completed, Cancelled }

public sealed record QueuedOrder(int Id, long Seconds, ClientSession Client)
{
    private int state;
    private readonly CancellationTokenSource cancellation = new();
    public OrderState State => (OrderState)Volatile.Read(ref state);
    internal CoffeeShop? Shop { get; init; }
    internal IReadOnlyDictionary<string, int> Products { get; init; } = new Dictionary<string, int>();
    internal CancellationToken Cancellation => cancellation.Token;
    internal void SetState(OrderState value) => Volatile.Write(ref state, (int)value);
    internal void SignalCancellation() => cancellation.Cancel();
    internal void ReleaseSignal() => cancellation.Dispose();
}
