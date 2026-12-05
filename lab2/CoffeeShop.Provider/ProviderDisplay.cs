using System.Text.RegularExpressions;
using CoffeeShop.Common;

namespace CoffeeShop.Provider;

public sealed class ProviderDisplay
{
    public ConsoleInput Input { get; }
    public ProviderDisplay() : this(new ConsoleInput()) { }
    public ProviderDisplay(ConsoleInput input) => Input = input;

    public void Startup(string endpoint)
    {
        lock (Terminal.Sync)
        {
            Terminal.Line();
            Terminal.Line("COFFEE SHOP  /  PROVIDER", ConsoleColor.Cyan);
            Terminal.Rule();
            Terminal.Line();
            Terminal.Line($"Connected to {endpoint}", ConsoleColor.Green);
            Terminal.Field("Role", "Provider");
            Terminal.Field("Status", "Active");
            Terminal.Line();
            Terminal.Line("Commands", ConsoleColor.Cyan);
            Terminal.Line("DELIVER  Restock products");
            Terminal.Line("MENU     View available products");
            Terminal.Line("QUIT     Disconnect");
            Terminal.Line();
            Terminal.Line("Example: DELIVER coffee=20 croissant=10", ConsoleColor.Gray);
            Terminal.Line("Low-stock alerts appear automatically.", ConsoleColor.Gray);
            Terminal.Rule();
        }
    }

    public void Response(string message)
    {
        Input.Display(() =>
        {
            Terminal.Line();
            if (message.StartsWith("DELIVERED "))
            {
                Terminal.Line($"{Terminal.Success} DELIVERY ACCEPTED", ConsoleColor.Green);
                Terminal.Line();
                Terminal.Line($"{"Product",-16}{"Added",8}{"New Stock",12}");
                Terminal.Rule();
                foreach (Match item in Regex.Matches(message, @"(\w+)=(\d+):(\d+)"))
                    Terminal.Line($"{Terminal.Product(item.Groups[1].Value),-16}{item.Groups[2].Value,8}{item.Groups[3].Value,12}");
                Terminal.Line();
                Terminal.Line("Stock updated successfully.", ConsoleColor.Gray);
            }
            else if (message.StartsWith("ALERT "))
            {
                Terminal.Rule();
                Terminal.Line();
                Terminal.Line("! LOW STOCK ALERT", ConsoleColor.Yellow);
                Terminal.Line();
                Terminal.Line($"{"Product",-16}{"Remaining",10}");
                foreach (Match item in Regex.Matches(message, @"(\w+)=(\d+)"))
                    Terminal.Line($"{Terminal.Product(item.Groups[1].Value),-16}{item.Groups[2].Value,10}");
                Terminal.Line();
                Terminal.Field("Threshold", "Below 5");
                Terminal.Line("Restocking recommended.", ConsoleColor.Gray);
                Terminal.Line();
                Terminal.Rule();
            }
            else if (message.StartsWith("MENU ")) Terminal.Menu(message);
            else if (message.StartsWith("ERROR ")) Terminal.Error(message[6..]);
            else if (message == "BYE") Terminal.Line("Goodbye.", ConsoleColor.Gray);
            else Terminal.Line(message);
            Terminal.Line();
        }, notification: message.StartsWith("ALERT ") || message.StartsWith("READY "), close: message == "BYE");
    }
}
