using System.Net;
using System.Net.Sockets;
using CoffeeShop.Common;
using CoffeeShop.Provider;

if (args.Length != 2 || !IPAddress.TryParse(args[0], out var address) ||
    !int.TryParse(args[1], out int port) || port is < 1 or > 65535)
{
    Terminal.Error("Usage: CoffeeShop.Provider <server-IP> <port:1-65535>");
    return 1;
}
try { return new ProviderConsole().Run(address, port); }
catch (Exception ex) when (ex is SocketException or IOException or System.Text.DecoderFallbackException)
{
    Terminal.Error(ex.Message);
    return 1;
}
