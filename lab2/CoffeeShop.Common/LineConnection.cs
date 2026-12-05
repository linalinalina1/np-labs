using System.Net.Sockets;
using System.Text;

namespace CoffeeShop.Common;

// One receiving thread per connection; sending is synchronized with READY notifications.
public sealed class LineConnection(Socket socket)
{
    public const int MaximumMessageBytes = 8192;
    private readonly byte[] buffer = new byte[4096];
    private readonly List<byte> pending = [];
    private readonly object sendLock = new();
    private int position, count;
    private static readonly UTF8Encoding Utf8 = new(false, true);

    public void Send(string message)
    {
        byte[] bytes = Utf8.GetBytes(message + "\n");
        lock (sendLock)
        {
            int sent = 0;
            while (sent < bytes.Length)
            {
                int size = socket.Send(bytes, sent, bytes.Length - sent, SocketFlags.None);
                if (size == 0) throw new IOException("Connection closed during send.");
                sent += size;
            }
        }
    }

    public string? Receive()
    {
        while (true)
        {
            if (position == count)
            {
                count = socket.Receive(buffer);
                position = 0;
                if (count == 0)
                {
                    if (pending.Count != 0) throw new ProtocolException("Incomplete message at disconnect.");
                    return null;
                }
            }
            byte value = buffer[position++];
            if (value == (byte)'\n')
            {
                string line = Utf8.GetString(pending.ToArray()).TrimEnd('\r');
                pending.Clear();
                return line;
            }
            pending.Add(value);
            if (pending.Count > MaximumMessageBytes) throw new ProtocolException($"Message exceeds {MaximumMessageBytes} bytes.");
        }
    }
}
