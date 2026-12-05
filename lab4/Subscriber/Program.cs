using System.Net.Http;
using System.Text.Json;
using System.Text.Json.Serialization;

if (args.Length != 2 || !Uri.TryCreate(args[0], UriKind.Absolute, out var brokerAddress))
{
	Console.Error.WriteLine("Usage: Subscriber <broker-address> <topic>");
	return 2;
}

var streamUrl = $"{brokerAddress.ToString().TrimEnd('/')}/topics/{Uri.EscapeDataString(args[1])}/stream";
using var client = new HttpClient { Timeout = Timeout.InfiniteTimeSpan };
using var cancellation = new CancellationTokenSource();
Console.CancelKeyPress += (_, eventArgs) =>
{
	eventArgs.Cancel = true;
	cancellation.Cancel();
};

try
{
	using var response = await client.GetAsync(streamUrl, HttpCompletionOption.ResponseHeadersRead, cancellation.Token);
	if (!response.IsSuccessStatusCode)
	{
		Console.Error.WriteLine($"Broker returned HTTP {(int)response.StatusCode} {response.StatusCode}.");
		return 1;
	}

	await using var stream = await response.Content.ReadAsStreamAsync(cancellation.Token);
	using var reader = new StreamReader(stream);
	while (!cancellation.IsCancellationRequested)
	{
		var line = await reader.ReadLineAsync(cancellation.Token);
		if (line is null)
		{
			Console.Error.WriteLine("The broker closed the stream.");
			return 1;
		}

		try
		{
			var message = JsonSerializer.Deserialize<BrokerMessage>(line);
			if (message is not null)
			{
				Console.WriteLine($"[{message.Topic}] {message.Sender}: {message.Body}");
			}
		}
		catch (JsonException)
		{
			Console.Error.WriteLine("Received an invalid message from the broker.");
		}
	}
}
catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
{
}
catch (HttpRequestException exception)
{
	Console.Error.WriteLine($"Could not connect to the broker: {exception.Message}");
	return 1;
}
catch (IOException exception)
{
	Console.Error.WriteLine($"The broker stream disconnected: {exception.Message}");
	return 1;
}

return 0;

internal sealed record BrokerMessage(
	[property: JsonPropertyName("id")] long Id,
	[property: JsonPropertyName("topic")] string Topic,
	[property: JsonPropertyName("sender")] string Sender,
	[property: JsonPropertyName("body")] string Body,
	[property: JsonPropertyName("time")] DateTimeOffset Time);
