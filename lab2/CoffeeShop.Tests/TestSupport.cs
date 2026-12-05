using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text.RegularExpressions;
using CoffeeShop.Common;

internal static class Verify
{
    public static void That(bool condition, string message)
    {
        if (!condition) throw new Exception(message);
        Console.WriteLine($"PASS {message}");
    }

    public static Task<T> Background<T>(Func<T> action) => Task.Factory.StartNew(action,
        CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    public static int Stock(string menu, string product) =>
        int.Parse(Regex.Match(menu, $@"\b{product}=(\d+)\(").Groups[1].Value);

    public static int Id(string accepted)
    {
        if (!accepted.StartsWith("ACCEPTED ")) throw new Exception($"Expected acceptance: {accepted}");
        return int.Parse(Regex.Match(accepted, @"id=(\d+)").Groups[1].Value);
    }
}

internal sealed class TestPeer : IDisposable
{
    public Socket Socket { get; }
    public LineConnection Connection { get; }
    public HashSet<int> Ready { get; } = [];
    public Queue<string> Alerts { get; } = new();

    public TestPeer(string host, int port)
    {
        var address = IPAddress.Parse(host);
        Socket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp)
        { ReceiveTimeout = 120000, SendTimeout = 5000 };
        Socket.Connect(address, port);
        Connection = new LineConnection(Socket);
        if (Connection.Receive()?.StartsWith("WELCOME ") != true) throw new Exception("Missing welcome.");
    }

    public string Request(string command)
    {
        Connection.Send(command);
        while (true)
        {
            string line = Connection.Receive() ?? throw new IOException("Unexpected disconnect.");
            if (line.StartsWith("READY id=")) Ready.Add(int.Parse(line[9..]));
            else if (line.StartsWith("ALERT ")) Alerts.Enqueue(line);
            else return line;
        }
    }

    public string WaitAlert()
    {
        while (Alerts.Count == 0)
        {
            string line = Connection.Receive() ?? throw new IOException("Unexpected disconnect.");
            if (line.StartsWith("ALERT ")) Alerts.Enqueue(line);
            else if (line.StartsWith("READY id=")) Ready.Add(int.Parse(line[9..]));
            else throw new Exception($"Unexpected response while awaiting alert: {line}");
        }
        return Alerts.Dequeue();
    }

    public void WaitReady(int id)
    {
        while (!Ready.Contains(id))
        {
            string line = Connection.Receive() ?? throw new IOException("Unexpected disconnect.");
            if (!line.StartsWith("READY id=")) throw new Exception($"Unexpected response: {line}");
            Ready.Add(int.Parse(line[9..]));
        }
    }

    public void Dispose() => Socket.Dispose();
}

internal sealed class TestServer : IDisposable
{
    private readonly Process process;
    private readonly AutoResetEvent logChanged = new(false);
    public int Port { get; }
    public ConcurrentQueue<string> Logs { get; } = new();

    public TestServer(bool demoInventory = false, int? initialStock = null)
    {
        using (var probe = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp))
        {
            probe.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            Port = ((IPEndPoint)probe.LocalEndPoint!).Port;
        }
        string configuration = new DirectoryInfo(AppContext.BaseDirectory).Parent!.Name;
        string root = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "../../../.."));
        string server = Path.Combine(root, "CoffeeShop.Server", "bin", configuration, "net8.0", "CoffeeShop.Server.dll");
        string command = demoInventory || initialStock.HasValue
            ? $"\"{Path.Combine(AppContext.BaseDirectory, "CoffeeShop.Tests.dll")}\" --test-server {Port} {initialStock ?? Math.Max(50, (Environment.ProcessorCount + 2) * 2)}"
            : $"\"{server}\" {Port}";
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        process = new Process { StartInfo = new ProcessStartInfo("dotnet", command)
        { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false, CreateNoWindow = true } };
        process.OutputDataReceived += (_, e) =>
        {
            if (e.Data == null) return;
            Logs.Enqueue(e.Data);
            logChanged.Set();
            if (e.Data.Contains("SERVER ACTIVITY")) started.TrySetResult();
        };
        process.ErrorDataReceived += (_, e) => { if (e.Data != null) Logs.Enqueue(e.Data); };
        process.Start();
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();
        try { started.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult(); }
        catch { Dispose(); throw; }
    }

    public void WaitForLogs(Func<string[], bool> predicate)
    {
        var timer = Stopwatch.StartNew();
        while (!predicate(Logs.ToArray()))
        {
            TimeSpan remaining = TimeSpan.FromSeconds(10) - timer.Elapsed;
            if (remaining <= TimeSpan.Zero || !logChanged.WaitOne(remaining))
                throw new TimeoutException("Expected server activity was not logged.");
        }
    }

    public void Dispose()
    {
        Stop();
        process.Dispose();
        logChanged.Dispose();
    }

    public void Stop()
    {
        if (!process.HasExited) process.Kill(entireProcessTree: true);
        process.WaitForExit();
    }
}
