using System.Text.RegularExpressions;
using CoffeeShop.Common;

namespace CoffeeShop.Client;

public sealed class ClientDisplay
{
    private readonly ConsoleInput consoleInput;

    public ClientDisplay() : this(!Console.IsInputRedirected && !Console.IsOutputRedirected) { }
    internal ClientDisplay(bool interactive) => consoleInput = new ConsoleInput(interactive);

    public void Startup(string endpoint)
    {
        lock (Terminal.Sync)
        {
            Terminal.Line();
            Terminal.Line("COFFEE SHOP  /  CLIENT", ConsoleColor.Cyan);
            Terminal.Rule();
            Terminal.Line();
            Terminal.Line($"Connected to {endpoint}", ConsoleColor.Green);
            Terminal.Line();
            Terminal.Line("Commands", ConsoleColor.Cyan);
            Terminal.Line("MENU   View available products");
            Terminal.Line("ORDER  Place a new order");
            Terminal.Line("QUIT   Disconnect from server");
            Terminal.Line();
            Terminal.Line("Example: ORDER coffee=1 tea=1 croissant=2", ConsoleColor.Gray);
            Terminal.Line("Commands are case sensitive. READY appears automatically.", ConsoleColor.Gray);
            Terminal.Rule();
        }
    }

    public string? ReadCommand() => consoleInput.ReadCommand();
    internal void BeginInput() => consoleInput.BeginInput();
    internal bool HandleKey(ConsoleKeyInfo key, out string? command) => consoleInput.HandleKey(key, out command);
    public void Stop() => consoleInput.Stop();
    public bool IsStopped => consoleInput.IsStopped;

    public void Response(string message)
    {
        if (message.StartsWith("WELCOME ")) return; // Startup already lists the same commands.
        consoleInput.Display(() =>
        {
            Terminal.Line();
            Match accepted = Regex.Match(message, @"^ACCEPTED id=(\d+) seconds=(\d+)$");
            Match ready = Regex.Match(message, @"^READY id=(\d+)$");
            Match stock = Regex.Match(message, @"^REFUSED Insufficient stock: (\w+) available=(\d+) requested=(\d+)$");
            if (message.StartsWith("MENU ")) Terminal.Menu(message);
            else if (accepted.Success)
            {
                Terminal.Line($"{Terminal.Success} ORDER ACCEPTED", ConsoleColor.Green);
                Terminal.Line();
                Terminal.Field("Order ID", "#" + accepted.Groups[1].Value);
                Terminal.Field("Preparation", accepted.Groups[2].Value + " seconds");
                Terminal.Field("Status", "Preparing...");
            }
            else if (ready.Success)
            {
                Terminal.Rule();
                Terminal.Line();
                Terminal.Line($"{Terminal.Success} ORDER #{ready.Groups[1].Value} READY", ConsoleColor.Green);
                Terminal.Line();
                Terminal.Line("  Your order is ready for pickup.");
                Terminal.Line();
                Terminal.Rule();
            }
            else if (stock.Success)
            {
                Terminal.Line("! ORDER REFUSED", ConsoleColor.Yellow);
                Terminal.Line();
                Terminal.Field("Product", Terminal.Product(stock.Groups[1].Value));
                Terminal.Field("Requested", stock.Groups[3].Value);
                Terminal.Field("Available", stock.Groups[2].Value);
                Terminal.Line();
                Terminal.Line("  Reason: Insufficient stock.");
            }
            else if (message.StartsWith("REFUSED ") || message.StartsWith("ERROR "))
            {
                bool warning = message.StartsWith("REFUSED Busy");
                Terminal.Line(warning ? "! ORDER REFUSED" : $"{Terminal.Invalid} INVALID REQUEST",
                    warning ? ConsoleColor.Yellow : ConsoleColor.Red);
                Terminal.Line();
                Terminal.Line("  " + message[(message.IndexOf(' ') + 1)..]);
            }
            else if (message == "BYE")
            {
                Terminal.Line("Goodbye.", ConsoleColor.Gray);
            }
            else Terminal.Line(message);
            Terminal.Line();
        }, notification: message.StartsWith("READY id="), close: message == "BYE");
    }
}
