using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using CoffeeShop.Common;
using CoffeeShop.Server;
using CoffeeShop.Client;

// A deterministic inventory only for the test child process; production startup stays random.
if (args.Length == 3 && args[0] == "--test-server")
{
    int quantity = int.Parse(args[2]);
    new ShopServer(int.Parse(args[1]), new CoffeeShop.Server.CoffeeShop(quantity, quantity, quantity)).Run();
    return;
}

if (args.Length > 0 && args[0] == "--demo")
{
    await ConcurrencyDemo.Run(args.Length > 1 ? args[1] : "127.0.0.1", args.Length > 2 ? int.Parse(args[2]) : 5000);
    return;
}
if (args.Contains("--task3"))
{
    await Task3Tests.Run();
    return;
}
if (args.Contains("--task4") || args.Contains("--task4-demo"))
{
    await Task4Tests.Run(args.Length > 1 ? args[1] : "all");
    return;
}
if (args.Length > 0 && args[0] == "--provider-demo")
{
    ProviderDemo.Run(args.Length > 1 ? args[1] : "127.0.0.1", args.Length > 2 ? int.Parse(args[2]) : 5000);
    return;
}
if (args.Contains("--race-only"))
{
    Task2Tests.StockRace();
    Task2Tests.SocketRace();
    return;
}
if (args.Contains("--task2"))
{
    await Task2Tests.Run();
    return;
}

static void Check(bool condition, string message)
{
    if (!condition) throw new Exception(message);
    Console.WriteLine($"PASS {message}");
}

var shop = new CoffeeShop.Server.CoffeeShop(10, 10, 10);
string initial = shop.Menu();
foreach (string text in new[] { "", "coffee", "coffee=0", "coffee=-1", "coffee=abc", "coffee=2147483648", "cake=1", "tea=1 coffee=11", "coffee=10 coffee=1" })
{
    Check(!shop.PlaceOrder(text.Split(' ', StringSplitOptions.RemoveEmptyEntries)).Accepted, $"Refuse '{text}'");
    Check(shop.Menu() == initial, "Refused order leaves all stock unchanged");
}
var accepted = shop.PlaceOrder(["croissant=2", "tea=1", "coffee=1"]);
Check(accepted.Accepted && accepted.Id == 1 && accepted.Seconds == 11, "Mixed order takes 11 seconds and receives ID 1");
Check(shop.Menu() == "MENU coffee=9(4s) tea=9(3s) croissant=8(2s)", "All stock deducted");
Check(shop.PlaceOrder(["tea=1", "tea=1"]).Id == 2, "Repeated products aggregate and IDs are sequential");

// Presentation checks use the same unmodified wire messages as the live server.
var originalOutput = Console.Out;
using var rendered = new StringWriter();
try
{
    Console.SetOut(rendered);
    var display = new ClientDisplay();
    display.Response("MENU coffee=24(4s) tea=45(3s) croissant=14(2s)");
    display.Response("ACCEPTED id=7 seconds=11");
    display.Response("READY id=7");
    display.Response("REFUSED Insufficient stock: coffee available=23 requested=999");
    display.Response("REFUSED Invalid quantity for tea; use a positive integer.");
    ServerDisplay.Startup(new IPEndPoint(IPAddress.Any, 5000), "MENU coffee=24(4s) tea=45(3s) croissant=14(2s)");
    ServerDisplay.Event("127.0.0.1:54321", "Completed order 7");
}
finally { Console.SetOut(originalOutput); }
string presentation = rendered.ToString();
Check(presentation.Contains($"{"Coffee",-16}{"24",8}{"4s",10}") &&
    presentation.Contains($"{"Tea",-16}{"45",8}{"3s",10}") &&
    presentation.Contains($"{"Croissant",-16}{"14",8}{"2s",10}"), "Menu columns display received stock and preparation times");
Check(presentation.Contains("#7") && presentation.Contains("11 seconds") && presentation.Contains("ORDER #7 READY"),
    "Acceptance and READY display actual ID and preparation estimate");
Check(presentation.Contains($"{"Requested",-16}999") && presentation.Contains($"{"Available",-16}23") &&
    presentation.Contains("INVALID REQUEST") && presentation.Contains("positive integer"), "Refusal fields and validation details are preserved");
Check(presentation.Contains("Multiple clients (Task 2)") && presentation.Contains("127.0.0.1:54321 | Order #7 | Completed"),
    "Server identifies Task 2 and includes endpoint on completed orders");

using var promptOutput = new StringWriter();
bool menuSubmitted, orderSubmitted;
string? menuCommand, orderCommand, resumedCommand;
try
{
    Console.SetOut(promptOutput);
    var display = new ClientDisplay(interactive: true);
    void Type(string value)
    {
        foreach (char character in value)
            display.HandleKey(new ConsoleKeyInfo(character, 0, false, false, false), out _);
    }
    var enter = new ConsoleKeyInfo('\r', ConsoleKey.Enter, false, false, false);
    display.BeginInput();
    display.BeginInput(); // Repeated requests must not duplicate an active prompt.
    Type("MENU");
    menuSubmitted = display.HandleKey(enter, out menuCommand);
    display.Response("MENU coffee=24(4s) tea=45(3s) croissant=14(2s)");
    display.BeginInput();
    Type("ORDER coffee=1 tea=1 croissant=2");
    orderSubmitted = display.HandleKey(enter, out orderCommand);
    display.Response("ACCEPTED id=7 seconds=11");
    display.BeginInput();
    Type("MENX");
    display.HandleKey(new ConsoleKeyInfo('\b', ConsoleKey.Backspace, false, false, false), out _);
    display.Response("READY id=7");
    display.Response("READY id=8");
    Type("U");
    display.HandleKey(enter, out resumedCommand);
    display.Stop();
}
finally { Console.SetOut(originalOutput); }

// Model carriage-return erasure just as a terminal would, rather than counting
// redraw bytes as if they were permanent transcript lines.
var screen = new List<string>();
var currentLine = new StringBuilder();
int column = 0;
foreach (char character in promptOutput.ToString())
{
    if (character == '\r') column = 0;
    else if (character == '\n')
    {
        screen.Add(currentLine.ToString().TrimEnd());
        currentLine.Clear(); column = 0;
    }
    else
    {
        while (currentLine.Length <= column) currentLine.Append(' ');
        currentLine[column++] = character;
    }
}
Check(menuSubmitted && menuCommand == "MENU" && orderSubmitted && orderCommand == "ORDER coffee=1 tea=1 croissant=2",
    "Prompt editor submits MENU and ORDER unchanged");
Check(!screen.Any(line => line.Trim() == ">") && screen.Count(line => line == "  > MENU") == 2 &&
    screen.Count(line => line == "  > ORDER coffee=1 tea=1 croissant=2") == 1,
    "MENU, ORDER, and READY leave no duplicate or standalone prompt lines");
Check(resumedCommand == "MENU" && screen.Any(line => line.Contains("ORDER #7 READY")) &&
    screen.Any(line => line.Contains("ORDER #8 READY")),
    "Multiple READY notifications preserve partially typed input and backspace edits");

// Reserve an available loopback port for the integration server.
int port;
using (var probe = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp))
{
    probe.Bind(new IPEndPoint(IPAddress.Loopback, 0));
    port = ((IPEndPoint)probe.LocalEndPoint!).Port;
}
string configuration = new DirectoryInfo(AppContext.BaseDirectory).Parent!.Name;
string root = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "../../../.."));
Process Start(string project, string arguments) => Process.Start(new ProcessStartInfo("dotnet",
    $"\"{Path.Combine(root, project, "bin", configuration, "net8.0", project + ".dll")}\" {arguments}")
{
    RedirectStandardOutput = true, RedirectStandardError = true, RedirectStandardInput = true,
    UseShellExecute = false, CreateNoWindow = true
})!;

using Process server = Start("CoffeeShop.Server", port.ToString());
server.OutputDataReceived += (_, _) => { };
server.ErrorDataReceived += (_, e) => { if (e.Data != null) Console.Error.WriteLine(e.Data); };
server.BeginOutputReadLine();
server.BeginErrorReadLine();
try
{
    using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
    bool connected = false;
    for (int attempt = 0; attempt < 50; attempt++)
    {
        try { socket.Connect(IPAddress.Loopback, port); connected = true; break; }
        catch (SocketException) { await Task.Delay(100); }
    }
    Check(connected, "Client connects to server");
    socket.ReceiveTimeout = 15000;
    var connection = new LineConnection(socket);
    Check(connection.Receive()!.StartsWith("WELCOME"), "Welcome received");
    // Send one byte at a time, then multiple complete commands in a single send.
    foreach (byte value in Encoding.UTF8.GetBytes("MENU\n"))
    {
        socket.Send(new[] { value });
        await Task.Delay(10);
    }
    string menu = connection.Receive()!;
    int coffee = int.Parse(menu.Split(' ')[1].Split('=')[1].Split('(')[0]);
    Check(coffee is >= 10 and <= 50, "Fragmented MENU returns initial stock in range");
    foreach (string item in menu.Split(' ')[1..])
        Check(int.Parse(item.Split('=')[1].Split('(')[0]) is >= 10 and <= 50, $"Initial stock: {item}");
    byte[] combined = Encoding.UTF8.GetBytes("ORDER tea=1 coffee=999\nMENU\nORDER coffee=0\nORDER cake=1\nWRONG\n");
    int offset = 0;
    while (offset < combined.Length) offset += socket.Send(combined, offset, combined.Length - offset, SocketFlags.None);
    Check(connection.Receive()!.Contains($"available={coffee}"), "Insufficient stock reports available quantity");
    Check(connection.Receive() == menu, "Combined messages parsed; refused order preserves stock");
    Check(connection.Receive()!.StartsWith("REFUSED"), "Invalid quantity refused over TCP");
    Check(connection.Receive()!.StartsWith("REFUSED"), "Unknown product refused over TCP");
    Check(connection.Receive()!.StartsWith("ERROR"), "Invalid command rejected");
    var timer = Stopwatch.StartNew();
    connection.Send("ORDER coffee=1 tea=1 croissant=2");
    Check(connection.Receive() == "ACCEPTED id=1 seconds=11" && timer.Elapsed.TotalSeconds < 2,
        "Order immediately acknowledged with 11-second estimate");
    connection.Send("MENU");
    Check(connection.Receive()!.Contains($"coffee={coffee - 1}(4s)"), "Menu remains responsive and stock decreases");
    connection.Send("ORDER tea=1");
    Check(connection.Receive() == "ACCEPTED id=2 seconds=3", "Another order is accepted while the first prepares (Task 2)");
    var readyMessages = new HashSet<string> { connection.Receive()!, connection.Receive()! };
    Check(readyMessages.SetEquals(["READY id=1", "READY id=2"]) && timer.Elapsed.TotalSeconds >= 10.8,
        "Separate READY notifications arrive after preparation without another command");
    connection.Send("QUIT");
    Check(connection.Receive() == "BYE", "Graceful disconnect");
    socket.Close();

    using Process client = Start("CoffeeShop.Client", $"127.0.0.1 {port}");
    Task<string> output = client.StandardOutput.ReadToEndAsync();
    Task<string> errors = client.StandardError.ReadToEndAsync();
    await client.StandardInput.WriteLineAsync("MENU");
    await client.StandardInput.WriteLineAsync("ORDER croissant=1");
    await client.StandardInput.FlushAsync();
    await Task.Delay(2600);
    await client.StandardInput.WriteLineAsync("QUIT");
    await client.StandardInput.FlushAsync();
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
    await client.WaitForExitAsync(timeout.Token);
    string transcript = await output;
    Check(client.ExitCode == 0 && transcript.Contains("AVAILABLE PRODUCTS") && transcript.Contains("Coffee") &&
        transcript.Contains("ORDER #3 READY") && transcript.Contains("Goodbye."),
        "Interactive client connects, displays menu and unsolicited READY, and quits");
    Check(string.IsNullOrEmpty(await errors), "Interactive client has no errors");
}
finally
{
    if (!server.HasExited) server.Kill(entireProcessTree: true);
    await server.WaitForExitAsync();
}

await Task2Tests.Run();
await Task3Tests.Run();
await Task4Tests.Run();
Console.WriteLine("All Task 1, Task 2, Task 3, and Task 4 tests passed.");
