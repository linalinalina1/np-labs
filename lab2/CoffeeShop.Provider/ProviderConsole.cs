using System.Net;
using System.Net.Sockets;
using System.Text;
using CoffeeShop.Common;

namespace CoffeeShop.Provider;

public sealed class ProviderConsole
{
    public int Run(IPAddress address, int port)
    {
        using var socket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp);
        socket.Connect(new IPEndPoint(address, port));
        SocketSettings.EnableKeepAlive(socket);
        var connection = new LineConnection(socket);
        if (connection.Receive()?.StartsWith("WELCOME ") != true) throw new IOException("Missing server welcome.");
        connection.Send("ROLE PROVIDER");
        string? registration = connection.Receive();
        if (registration != "ROLE ACCEPTED PROVIDER")
        {
            Terminal.Error(registration?.Replace("ERROR ", "") ?? "Server disconnected during registration.");
            return 1;
        }
        var display = new ProviderDisplay();
        display.Startup(socket.RemoteEndPoint!.ToString()!);
        new Thread(() =>
        {
            try
            {
                while (true)
                {
                    string? command = display.Input.ReadCommand();
                    if (display.Input.IsStopped) return;
                    connection.Send(command ?? "QUIT");
                    if (command is null or "QUIT") return;
                }
            }
            catch (Exception ex) when (ex is SocketException or IOException or ObjectDisposedException)
            {
                display.Input.Stop(); socket.Close();
            }
        }) { IsBackground = true, Name = "Provider input" }.Start();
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
            display.Input.Stop();
        }
        display.Input.Stop();
        if (goodbye) Terminal.Line("Disconnected.", ConsoleColor.Gray);
        else Terminal.ServerDisconnected("Provider");
        return 0;
    }
}
