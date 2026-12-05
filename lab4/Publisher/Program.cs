using System.Net.Http;
using System.Text;
using System.Text.Json;

if (args.Length != 4 || !Uri.TryCreate(args[0], UriKind.Absolute, out var brokerAddress))
{
	Console.Error.WriteLine("Usage: Publisher <broker-address> <topic> <publisher-name> <bearer-token>");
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
	using var request = new HttpRequestMessage(HttpMethod.Post, topicUrl) { Content = content };
	request.Headers.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", args[3]);
	try
	{
		using var response = await client.SendAsync(request);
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

		var result = response.IsSuccessStatusCode
			? "published"
			: response.StatusCode switch
			{
				System.Net.HttpStatusCode.Unauthorized => "rejected: authentication required (401 Unauthorized)",
				System.Net.HttpStatusCode.Forbidden => "rejected: publication forbidden (403 Forbidden)",
				_ => "publication failed"
			};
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
