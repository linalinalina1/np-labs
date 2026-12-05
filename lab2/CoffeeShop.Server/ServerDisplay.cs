using System.Net;
using System.Text.RegularExpressions;
using CoffeeShop.Common;

namespace CoffeeShop.Server;

public static class ServerDisplay
{
    public static void Startup(IPEndPoint endpoint, string menu, int? workerCount = null)
    {
        lock (Terminal.Sync)
        {
            Terminal.Line();
            Terminal.Line("COFFEE SHOP  /  SERVER", ConsoleColor.Cyan);
            Terminal.Rule();
            Terminal.Line();
            Terminal.Field("Status", "Listening");
            Terminal.Field("Address", endpoint.Address.ToString());
            Terminal.Field("Port", endpoint.Port.ToString());
            Terminal.Field("Mode", "Multiple clients (Task 2)");
            Terminal.Field("Workers", (workerCount ?? Environment.ProcessorCount).ToString());
            Terminal.Field("Queue", "FIFO");
            Terminal.Field("Provider", "Single provider (Task 3)");
            Terminal.Field("Recovery", "Cancellation + refunds (Task 4)");
            Terminal.Menu(menu, initialStock: true);
            Terminal.Line("Waiting for client connections...", ConsoleColor.Gray);
            Terminal.Line();
            Terminal.Line("SERVER ACTIVITY", ConsoleColor.Cyan);
            Terminal.Rule();
            Terminal.Line();
        }
    }

    public static void OrderEvent(string category, ClientSession client, int orderId,
        int? workerId = null, string? detail = null)
    {
        var color = category == "ERROR" ? ConsoleColor.Red :
            category == "CANCELLED" ? ConsoleColor.Yellow :
            category is "READY" or "RESTORED" ? ConsoleColor.Green : ConsoleColor.Cyan;
        string text = (workerId.HasValue ? $"Worker {workerId} | " : "") + $"Order #{orderId}" +
            (detail == null ? "" : " | " + detail);
        Write(category, client.Endpoint, text, color);
    }

    public static void ProviderEvent(string category, string endpoint, string detail) =>
        Write(category, endpoint, detail, category switch
        {
            "DELIVERY" => ConsoleColor.Green,
            "ALERT" or "LOW STOCK" or "REFUSED" => ConsoleColor.Yellow,
            "ERROR" => ConsoleColor.Red,
            _ => ConsoleColor.Cyan
        });

    public static void Disconnected(string endpoint, string reason) =>
        Write("DISCONNECTED", endpoint, reason, ConsoleColor.Gray);

    public static void Event(string endpoint, string message)
    {
        string category;
        string detail = "";
        ConsoleColor color;
        if (message == "Connected") { category = "CONNECTED"; color = ConsoleColor.Cyan; }
        else if (message == "Disconnected") { category = "DISCONNECTED"; color = ConsoleColor.Gray; }
        else if (message == "Menu requested") { category = "MENU"; color = ConsoleColor.Cyan; }
        else if (message.StartsWith("ACCEPTED "))
        {
            category = "ACCEPTED"; color = ConsoleColor.Green;
            var match = Regex.Match(message, @"id=(\d+) seconds=(\d+)");
            detail = $"Order #{match.Groups[1].Value} | Preparation: {match.Groups[2].Value}s";
        }
        else if (message.StartsWith("Completed order "))
        {
            category = "READY"; color = ConsoleColor.Green;
            detail = $"Order #{message[16..]} | Completed";
        }
        else if (message.StartsWith("REFUSED ") || message.StartsWith("Refused order:"))
        {
            category = "REFUSED"; color = ConsoleColor.Yellow;
            detail = message.StartsWith("REFUSED ") ? message[8..] : "Preparation in progress";
        }
        else
        {
            category = message.StartsWith("Invalid command:") ? "INVALID" : "ERROR";
            color = ConsoleColor.Red; detail = message;
        }
        Write(category, endpoint, detail, color);
    }

    private static void Write(string category, string endpoint, string detail, ConsoleColor color)
    {
        // Untrusted command text must not insert terminal escape sequences into logs.
        detail = string.Concat(detail.Select(c => char.IsControl(c) ? '?' : c));
        if (detail.Length > 240) detail = detail[..237] + "...";
        Terminal.Line($"[{DateTime.Now:HH:mm:ss}] {category,-14}{endpoint}" +
            (detail.Length == 0 ? "" : " | " + detail), color);
    }
}
