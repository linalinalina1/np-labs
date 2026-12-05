using System.Net;
using System.Net.Sockets;

namespace CoffeeShop.Server;

public sealed class ShopServer
{
    private readonly int port;
    private readonly CoffeeShop shop;

    public ShopServer(int port) : this(port, new CoffeeShop()) { }
    internal ShopServer(int port, CoffeeShop shop)
    {
        this.port = port;
        this.shop = shop;
    }

    public void Run(CancellationToken stoppingToken = default)
    {
        using var stockLifetime = shop;
        using var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        listener.Bind(new IPEndPoint(IPAddress.Any, port));
        listener.Listen(128);
        using var shutdown = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        using var closeListener = shutdown.Token.Register(listener.Dispose);
        ConsoleCancelEventHandler onCancel = (_, e) => { e.Cancel = true; shutdown.Cancel(); };
        Console.CancelKeyPress += onCancel;
        using var workers = new WorkerPool();
        ServerDisplay.Startup((IPEndPoint)listener.LocalEndPoint!, shop.Menu(), workers.WorkerCount);
        try
        {
            while (!shutdown.IsCancellationRequested)
            {
                var session = new ClientSession(listener.Accept());
                new Thread(() => session.Run(shop, workers))
                {
                    IsBackground = true,
                    Name = $"Client {session.Endpoint}"
                }.Start();
            }
        }
        catch (Exception ex) when (shutdown.IsCancellationRequested && ex is SocketException or ObjectDisposedException) { }
        finally
        {
            Console.CancelKeyPress -= onCancel;
            shop.DisconnectAll("Server shutdown");
        }
    }
}
