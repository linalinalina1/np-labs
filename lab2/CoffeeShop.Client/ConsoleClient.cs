using System.Net;
using System.Net.Sockets;
using System.Text;
using CoffeeShop.Common;

namespace CoffeeShop.Client;

public sealed class ConsoleClient
{
    public void Run(IPAddress address, int port)
    {
        using var socket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp);
        socket.Connect(new IPEndPoint(address, port));
        SocketSettings.EnableKeepAlive(socket);
        var connection = new LineConnection(socket);
        var display = new ClientDisplay();
        display.Startup(socket.RemoteEndPoint!.ToString()!);
        // The background input thread cannot prevent exit if the server disconnects.
        var input = new Thread(() =>
        {
            try
            {
                while (true)
                {
                    string? command = display.ReadCommand();
                    if (display.IsStopped) return;
                    connection.Send(command ?? "QUIT");
                    if (command is null or "QUIT") return;
                }
            }
            catch (Exception ex) when (ex is SocketException or IOException or ObjectDisposedException)
            {
                display.Stop();
                socket.Close();
            }
        }) { IsBackground = true };
        input.Start();
        bool goodbye = false;
        try
        {
            string? response;
            while ((response = connection.Receive()) != null)
            {
                display.Response(response);
                if (response == "BYE") { goodbye = true; break; }
            }
        }
        catch (Exception ex) when (ex is SocketException or IOException or DecoderFallbackException or ObjectDisposedException)
        {
            display.Stop();
        }
        display.Stop();
        if (goodbye) Terminal.Line("Disconnected.", ConsoleColor.Gray);
        else Terminal.ServerDisconnected("Client");
    }
}
