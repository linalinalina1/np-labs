using System.Net;
using System.Net.Sockets;
using CoffeeShop.Client;
using CoffeeShop.Common;

if (args.Length != 2 || !IPAddress.TryParse(args[0], out var address) ||
    !int.TryParse(args[1], out int port) || port is < 1 or > 65535)
{
    Terminal.Error("Usage: CoffeeShop.Client <server-IP> <port:1-65535>");
    return 1;
}
try { new ConsoleClient().Run(address, port); return 0; }
catch (Exception ex) when (ex is SocketException or IOException)
{
    Terminal.Error(ex.Message);
    return 1;
}
