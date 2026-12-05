using CoffeeShop.Server;
using CoffeeShop.Common;

if (args.Length != 1 || !int.TryParse(args[0], out int port) || port is < 1 or > 65535)
{
    Terminal.Error("Usage: CoffeeShop.Server <port:1-65535>");
    return 1;
}
try { new ShopServer(port).Run(); return 0; }
catch (Exception ex) when (ex is System.Net.Sockets.SocketException or IOException)
{
    Terminal.Error(ex.Message);
    return 1;
}
