using System.Text.RegularExpressions;

namespace CoffeeShop.Common;

// Keep each output block together, including changes to console colors.
public static class Terminal
{
    public static void ServerDisconnected(string role)
    {
        lock (Sync)
        {
            Line();
            Line("! SERVER DISCONNECTED", ConsoleColor.Yellow);
            Line();
            Line("The connection to the server was lost.");
            Line($"{role} session ended.", ConsoleColor.Gray);
            Line();
        }
    }
    public static object Sync { get; } = new();
    private static bool Unicode => !Console.IsOutputRedirected &&
        Console.OutputEncoding.CodePage is 65001 or 1200;
    public static string Success => Unicode ? "✓" : "+";
    public static string Invalid => Unicode ? "×" : "x";

    public static void Line(string text = "", ConsoleColor? color = null)
    {
        lock (Sync)
        {
            bool useColor = color.HasValue && !Console.IsOutputRedirected &&
                Environment.GetEnvironmentVariable("NO_COLOR") == null &&
                Environment.GetEnvironmentVariable("TERM") != "dumb";
            var previous = Console.ForegroundColor;
            try
            {
                if (useColor) Console.ForegroundColor = color!.Value;
                Console.WriteLine(text.Length == 0 ? "" : "  " + text);
            }
            finally { if (useColor) Console.ForegroundColor = previous; }
        }
    }

    public static void Rule() => Line(new string(Unicode ? '─' : '-', 46), ConsoleColor.DarkGray);
    public static void Field(string label, string value) => Line($"  {label,-16}{value}");
    public static string Product(string value) => char.ToUpperInvariant(value[0]) + value[1..];

    public static void Menu(string message, bool initialStock = false)
    {
        Line();
        Line(initialStock ? "INITIAL STOCK" : "AVAILABLE PRODUCTS", ConsoleColor.Cyan);
        Line();
        Line($"{"Product",-16}{(initialStock ? "Quantity" : "Stock"),8}" + (initialStock ? "" : $"{"Prep",10}"), ConsoleColor.Gray);
        Rule();
        foreach (Match item in Regex.Matches(message, @"(\w+)=(\d+)\((\d+)s\)"))
            Line($"{Product(item.Groups[1].Value),-16}{item.Groups[2].Value,8}" +
                (initialStock ? "" : $"{item.Groups[3].Value + "s",10}"));
        Line();
    }

    public static void Error(string message)
    {
        lock (Sync)
        {
            Line($"{Invalid} ERROR", ConsoleColor.Red);
            Line(message);
        }
    }
}
