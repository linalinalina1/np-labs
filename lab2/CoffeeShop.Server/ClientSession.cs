using System.Net.Sockets;
using System.Text;
using CoffeeShop.Common;

namespace CoffeeShop.Server;

public enum ConnectionRole { Client, Provider }

public sealed class ClientSession : IDisposable
{
    private readonly Socket socket;
    private readonly LineConnection connection;
    private readonly object lifecycle = new();
    private CoffeeShop? shop;
    private int disconnected;
    public bool IsDisconnected => Volatile.Read(ref disconnected) != 0;
    public string Endpoint { get; }
    public ConnectionRole Role { get; internal set; } = ConnectionRole.Client;

    public ClientSession(Socket socket)
    {
        this.socket = socket;
        Endpoint = socket.RemoteEndPoint!.ToString()!;
        socket.SendTimeout = 5000;
        SocketSettings.EnableKeepAlive(socket);
        connection = new LineConnection(socket);
    }

    internal void Attach(CoffeeShop owner) => Interlocked.CompareExchange(ref shop, owner, null);

    public void Run(CoffeeShop owner, WorkerPool workers)
    {
        if (!owner.AddSession(this)) { Disconnect("Server stopping"); return; }
        void Log(string message) => ServerDisplay.Event(Endpoint, message);
        Log("Connected");
        string reason = "Peer closed the connection";
        try
        {
            if (!SendMessage("WELCOME Commands: MENU | ORDER coffee=1 tea=2 croissant=1 | QUIT")) return;
            string? line;
            while (!IsDisconnected && (line = connection.Receive()) != null)
            {
                if (line.Any(char.IsControl))
                {
                    Log("Error: Control character in request");
                    if (!SendMessage("ERROR Control characters are not allowed in commands.")) return;
                    continue;
                }
                string[] parts = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                if (parts is ["QUIT"])
                {
                    Disconnect("QUIT", sendBye: true);
                    return;
                }
                if (parts is ["MENU"])
                {
                    Log("Menu requested");
                    if (!SendMessage(owner.Menu())) return;
                }
                else if (parts.Length > 0 && parts[0] == "ORDER")
                {
                    OrderResult result = owner.PlaceOrder(parts[1..], this);
                    Log(result.Message);
                    // Accepted work is tracked before ACK, including failed ACK/refund races.
                    if (!SendMessage(result.Message)) return;
                    if (result.Order != null)
                    {
                        try { workers.Enqueue(result.Order); }
                        catch (InvalidOperationException) { owner.CancelOrder(result.Order, "Server stopping"); }
                    }
                }
                else if (parts is ["ROLE", "PROVIDER"]) owner.RegisterProvider(this);
                else if (parts.Length > 0 && parts[0] == "DELIVER") owner.Deliver(this, parts[1..]);
                else
                {
                    Log($"Invalid command: {line}");
                    if (!SendMessage("ERROR Use MENU, ORDER product=quantity ..., ROLE PROVIDER, DELIVER product=quantity ..., or QUIT.")) return;
                }
            }
        }
        catch (Exception ex) when (ex is ProtocolException or DecoderFallbackException)
        {
            reason = ex is DecoderFallbackException ? "Invalid UTF-8 message" : ex.Message;
            Log($"Error: {reason}");
            Disconnect(reason, finalMessage: $"ERROR {reason} Connection closed.");
        }
        catch (Exception ex) when (ex is SocketException or IOException or ObjectDisposedException)
        {
            reason = ex is SocketException se ? $"Socket error: {se.SocketErrorCode}" : "Connection ended";
        }
        finally { Disconnect(reason); }
    }

    private bool SendMessage(string message)
    {
        try
        {
            lock (lifecycle)
            {
                if (IsDisconnected) return false;
                connection.Send(message);
                return true;
            }
        }
        catch (Exception ex) when (ex is SocketException or IOException or ObjectDisposedException)
        {
            Disconnect("Socket send failed");
            return false;
        }
    }

    public bool SendProviderMessage(string message) => SendMessage(message);

    internal bool CompleteOrder(QueuedOrder order, int workerId)
    {
        bool sendFailed = false;
        lock (lifecycle)
        {
            // Completion/send and disconnect share this gate. No READY begins after finalization.
            if (IsDisconnected || order.Shop?.TryComplete(order) != true) return false;
            ServerDisplay.OrderEvent("READY", this, order.Id, workerId, "Completed");
            try { connection.Send($"READY id={order.Id}"); }
            catch (Exception ex) when (ex is SocketException or IOException or ObjectDisposedException) { sendFailed = true; }
        }
        if (sendFailed) Disconnect("READY send failed after completion");
        return true;
    }

    public void Disconnect(string reason, bool sendBye = false, string? finalMessage = null)
    {
        // Interrupt a blocked Send/Receive before waiting for the lifecycle gate.
        if (!sendBye && finalMessage == null) socket.Dispose();
        lock (lifecycle)
        {
            if (IsDisconnected) return;
            Volatile.Write(ref disconnected, 1);
            // Lock order: lifecycle -> stock. Socket I/O happens only after stock is released.
            shop?.RemoveSession(this, reason);
            if (sendBye || finalMessage != null)
            {
                try { connection.Send(finalMessage ?? "BYE"); }
                catch (Exception ex) when (ex is SocketException or IOException or ObjectDisposedException) { }
            }
            socket.Dispose();
            ServerDisplay.Disconnected(Endpoint, reason);
        }
    }

    public void Dispose() => Disconnect("Session disposed");
}
