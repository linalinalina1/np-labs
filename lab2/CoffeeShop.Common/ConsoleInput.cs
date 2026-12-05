using System.Text;

namespace CoffeeShop.Common;

// Shared by client/provider: only this editor echoes keys and owns the active prompt.
public sealed class ConsoleInput(bool interactive)
{
    private readonly ManualResetEventSlim inputAllowed = new(true);
    private readonly StringBuilder input = new();
    private bool promptVisible;
    private bool closing;
    private readonly ManualResetEventSlim stopped = new();
    public bool IsStopped { get { lock (Terminal.Sync) return closing; } }

    public ConsoleInput() : this(!Console.IsInputRedirected && !Console.IsOutputRedirected) { }

    public string? ReadCommand()
    {
        inputAllowed.Wait();
        lock (Terminal.Sync)
        {
            if (closing) return null;
            BeginInput();
        }
        if (!interactive)
        {
            string? command = Console.ReadLine();
            lock (Terminal.Sync) inputAllowed.Reset();
            return command;
        }
        while (true)
        {
            if (IsStopped) return null;
            if (Console.KeyAvailable)
            {
                var key = Console.ReadKey(intercept: true);
                if (HandleKey(key, out string? command)) return command;
            }
            else stopped.Wait(25); // Bounded keyboard wait; Stop wakes it immediately.
        }
    }

    public void BeginInput()
    {
        lock (Terminal.Sync)
            if (!promptVisible) DrawPrompt();
    }

    public bool HandleKey(ConsoleKeyInfo key, out string? command)
    {
        lock (Terminal.Sync)
        {
            command = null;
            if (closing) return true;
            if (key.Key == ConsoleKey.Enter)
            {
                command = input.ToString();
                ClearPrompt();
                Console.WriteLine("  > " + command);
                input.Clear();
                inputAllowed.Reset();
                return true;
            }
            if (key.Key == ConsoleKey.Backspace)
            {
                if (input.Length > 0) input.Length--;
            }
            else if (!char.IsControl(key.KeyChar)) input.Append(key.KeyChar);
            ClearPrompt();
            DrawPrompt();
            return false;
        }
    }

    private int InputWidth => Math.Max(1, (Console.IsOutputRedirected ? 80 : Console.WindowWidth) - 5);
    private void DrawPrompt()
    {
        if (!interactive || closing) return;
        string text = input.ToString();
        Console.Write("  > " + text[Math.Max(0, text.Length - InputWidth)..]);
        promptVisible = true;
    }

    private void ClearPrompt()
    {
        if (!promptVisible) return;
        Console.Write("\r" + new string(' ', InputWidth + 4) + "\r");
        promptVisible = false;
    }

    public void Display(Action render, bool notification = false, bool close = false)
    {
        lock (Terminal.Sync)
        {
            bool redraw = promptVisible;
            ClearPrompt();
            render();
            closing |= close;
            if (closing) stopped.Set();
            if (redraw && !closing) DrawPrompt();
            if (!notification) inputAllowed.Set();
        }
    }

    public void Stop()
    {
        lock (Terminal.Sync)
        {
            ClearPrompt();
            closing = true;
            stopped.Set();
            inputAllowed.Set();
        }
    }
}
