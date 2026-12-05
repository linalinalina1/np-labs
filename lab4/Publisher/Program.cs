using System.Net.Http;
using System.Text;
using System.Text.Json;

if (args.Length != 3 || !Uri.TryCreate(args[0], UriKind.Absolute, out var brokerAddress))
{
	Console.Error.WriteLine("Usage: Publisher <broker-address> <topic> <sender>");
	return;
}

var topicUrl = $"{brokerAddress.ToString().TrimEnd('/')}/topics/{Uri.EscapeDataString(args[1])}/messages";
using var client = new HttpClient();

while (true)
{
	Console.Write("> ");
	var line = Console.ReadLine();
	if (line is null)
	{
		break;
	}

	var json = JsonSerializer.Serialize(new { sender = args[2], body = line });
	using var content = new StringContent(json, Encoding.UTF8, "application/json");
	try
	{
		using var response = await client.PostAsync(topicUrl, content);
		var responseBody = await response.Content.ReadAsStringAsync();
		var messageId = "-";
		try
		{
			using var document = JsonDocument.Parse(responseBody);
			if (document.RootElement.TryGetProperty("id", out var id))
			{
				messageId = id.ToString();
			}
		}
		catch (JsonException)
		{
		}

		var result = response.IsSuccessStatusCode ? "published" : "publication failed";
		Console.WriteLine($"HTTP {(int)response.StatusCode} {response.StatusCode}; id={messageId}; result={result}");
		Console.WriteLine(responseBody);
	}
	catch (HttpRequestException exception)
	{
		Console.Error.WriteLine($"Could not publish: {exception.Message}");
	}
	catch (TaskCanceledException)
	{
		Console.Error.WriteLine("Publishing timed out.");
	}
}
