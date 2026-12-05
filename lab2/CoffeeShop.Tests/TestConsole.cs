using System.Collections.Concurrent;
using System.Diagnostics;

internal sealed class TestConsole : IDisposable
{
    private readonly Process process;
    private readonly AutoResetEvent changed = new(false);
    private readonly ConcurrentQueue<string> lines = new();
    private readonly Task<string> errors;
    public string Output => string.Join(Environment.NewLine, lines);
    public int ExitCode => process.ExitCode;

    public TestConsole(string project, int port)
    {
        string configuration = new DirectoryInfo(AppContext.BaseDirectory).Parent!.Name;
        string root = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "../../../.."));
        string dll = Path.Combine(root, project, "bin", configuration, "net8.0", project + ".dll");
        process = new Process { StartInfo = new ProcessStartInfo("dotnet", $"\"{dll}\" 127.0.0.1 {port}")
        { RedirectStandardInput = true, RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false, CreateNoWindow = true } };
        process.OutputDataReceived += (_, e) =>
        {
            if (e.Data == null) return;
            lines.Enqueue(e.Data); changed.Set();
        };
        process.Start(); process.BeginOutputReadLine(); errors = process.StandardError.ReadToEndAsync();
    }

    public void WaitForText(string text)
    {
        var timer = Stopwatch.StartNew();
        while (!Output.Contains(text))
        {
            TimeSpan remaining = TimeSpan.FromSeconds(10) - timer.Elapsed;
            if (remaining <= TimeSpan.Zero || !changed.WaitOne(remaining)) throw new TimeoutException($"Missing console text: {text}\n{Output}");
        }
    }

    public void Send(string command) { process.StandardInput.WriteLine(command); process.StandardInput.Flush(); }
    public void Kill() { if (!process.HasExited) process.Kill(true); process.WaitForExit(); }
    public async Task WaitForExit()
    {
        await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5));
        process.WaitForExit();
        Verify.That(string.IsNullOrEmpty(await errors), "Console process exits without an unhandled exception");
    }
    public void Dispose() { Kill(); process.Dispose(); changed.Dispose(); }
}
