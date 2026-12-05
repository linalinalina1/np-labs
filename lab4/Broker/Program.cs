using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading.Channels;

internal static class Program
{
	public static async Task Main(string[] args)
	{
		var prefix = args.FirstOrDefault()
			?? Environment.GetEnvironmentVariable("BROKER_URL")
			?? "http://localhost:8080/";
		if (!prefix.EndsWith('/'))
		{
			prefix += "/";
		}

		var storageDirectory = args.ElementAtOrDefault(1)
			?? Environment.GetEnvironmentVariable("BROKER_STORAGE_DIR")
			?? "data";
		var tokenFile = args.ElementAtOrDefault(2)
			?? Environment.GetEnvironmentVariable("BROKER_TOKENS_FILE")
			?? "tokens.json";
		IReadOnlyDictionary<string, PublisherCredential> publishers;
		try
		{
			publishers = BrokerServer.LoadPublisherCredentials(Path.GetFullPath(tokenFile));
		}
		catch (Exception exception)
		{
			BrokerLog.Write("configuration", "-", "-", "-", $"token configuration failed {exception.GetType().Name}");
			Console.Error.WriteLine($"Could not load publisher token configuration: {exception.Message}");
			return;
		}

		var broker = new BrokerServer(Path.GetFullPath(storageDirectory), publishers);
		try
		{
			broker.LoadPersistentData();
		}
		catch (Exception exception)
		{
			BrokerLog.Write("storage", "-", "-", "-", $"load failed {exception.GetType().Name}");
			Console.Error.WriteLine($"Could not load broker storage: {exception.Message}");
			return;
		}

		using var listener = new HttpListener();
		listener.Prefixes.Add(prefix);
		try
		{
			listener.Start();
		}
		catch (HttpListenerException exception)
		{
			Console.Error.WriteLine($"Could not listen on {prefix}: {exception.Message}");
			return;
		}

		Console.WriteLine($"Broker listening on {prefix}");
		Console.CancelKeyPress += (_, eventArgs) =>
		{
			eventArgs.Cancel = true;
			listener.Stop();
		};

		_ = Task.Run(async () =>
		{
			while (await Console.In.ReadLineAsync() is { } command)
			{
				if (string.Equals(command, "exit", StringComparison.OrdinalIgnoreCase))
				{
					listener.Stop();
					return;
				}
			}
		});

		while (listener.IsListening)
		{
			HttpListenerContext context;
			try
			{
				context = await listener.GetContextAsync();
			}
			catch (HttpListenerException)
			{
				break;
			}
			catch (ObjectDisposedException)
			{
				break;
			}

			_ = Task.Run(() => broker.HandleRequestAsync(context));
		}
	}
}

internal sealed class BrokerServer
{
	private static readonly JsonSerializerOptions JsonOptions = new()
	{
		PropertyNameCaseInsensitive = false
	};

	private readonly object _topicsLock = new();
	private readonly Dictionary<string, TopicState> _topics = new(StringComparer.Ordinal);
	private readonly string _storageDirectory;
	private readonly string _topicsDirectory;
	private readonly IReadOnlyDictionary<string, PublisherCredential> _publishers;

	public BrokerServer(string storageDirectory, IReadOnlyDictionary<string, PublisherCredential> publishers)
	{
		_storageDirectory = storageDirectory;
		_topicsDirectory = Path.Combine(storageDirectory, "topics");
		_publishers = publishers;
	}

	public static IReadOnlyDictionary<string, PublisherCredential> LoadPublisherCredentials(string tokenFile)
	{
		if (!File.Exists(tokenFile))
		{
			throw new FileNotFoundException("The configured token file does not exist.", tokenFile);
		}

		List<PublisherCredential>? entries;
		try
		{
			entries = JsonSerializer.Deserialize<List<PublisherCredential>>(File.ReadAllBytes(tokenFile), JsonOptions);
		}
		catch (JsonException exception)
		{
			throw new InvalidDataException("The token file must contain a valid JSON array of publisher entries.", exception);
		}

		if (entries is null || entries.Count == 0)
		{
			throw new InvalidDataException("The token file must contain at least one publisher entry.");
		}

		var publishers = new Dictionary<string, PublisherCredential>(StringComparer.Ordinal);
		foreach (var entry in entries)
		{
			if (entry is null || !IsValidBearerToken(entry.Token)
				|| string.IsNullOrWhiteSpace(entry.Name)
				|| entry.Name != entry.Name.Trim()
				|| entry.Topics is null || entry.Topics.Count == 0
				|| entry.Topics.Any(topic => !IsValidTopicName(topic))
				|| entry.Topics.Distinct(StringComparer.Ordinal).Count() != entry.Topics.Count)
			{
				throw new InvalidDataException("Every publisher entry needs a valid token, name, and unique non-empty topic list.");
			}

			if (!publishers.TryAdd(entry.Token!, entry))
			{
				throw new InvalidDataException("The token file contains duplicate tokens.");
			}
		}

		return publishers;
	}

	private static bool IsValidBearerToken(string? token)
	{
		if (string.IsNullOrEmpty(token))
		{
			return false;
		}

		var paddingStarted = false;
		var hasTokenCharacter = false;
		foreach (var character in token)
		{
			if (character == '=')
			{
				if (!hasTokenCharacter)
				{
					return false;
				}

				paddingStarted = true;
				continue;
			}

			if (paddingStarted || !(char.IsAsciiLetterOrDigit(character) || "-._~+/".Contains(character)))
			{
				return false;
			}

			hasTokenCharacter = true;
		}

		return hasTokenCharacter;
	}

	private static bool IsValidTopicName(string? topic)
	{
		return !string.IsNullOrWhiteSpace(topic)
			&& topic == topic.Trim()
			&& !topic.Contains('/')
			&& topic.Length <= 128;
	}

	public void LoadPersistentData()
	{
		BrokerLog.Write("storage", "-", "-", "-", $"loading directory={_storageDirectory}");
		Directory.CreateDirectory(_topicsDirectory);

		foreach (var temporaryFile in Directory.EnumerateFiles(_topicsDirectory, "*.tmp"))
		{
			File.Delete(temporaryFile);
			BrokerLog.Write("storage", "-", "-", "-", $"recovered leftover temporary file={Path.GetFileName(temporaryFile)}");
		}

		foreach (var filePath in Directory.EnumerateFiles(_topicsDirectory, "*.json"))
		{
			using var stream = File.OpenRead(filePath);
			var messages = JsonSerializer.Deserialize<List<BrokerMessage>>(stream)
				?? throw new InvalidDataException($"Persistent file '{filePath}' contains no message collection.");
			if (messages.Count == 0)
			{
				throw new InvalidDataException($"Persistent file '{filePath}' contains an empty message collection.");
			}

			var topicName = messages[0].Topic;
			if (string.IsNullOrWhiteSpace(topicName)
				|| !string.Equals(Path.GetFullPath(filePath), GetTopicFilePath(topicName), StringComparison.OrdinalIgnoreCase))
			{
				throw new InvalidDataException($"Persistent file '{filePath}' has an invalid topic name or file name.");
			}

			long previousId = 0;
			foreach (var message in messages)
			{
				if (!string.Equals(message.Topic, topicName, StringComparison.Ordinal) || message.Id <= previousId)
				{
					throw new InvalidDataException($"Persistent file '{filePath}' contains inconsistent topics or message IDs.");
				}

				previousId = message.Id;
			}

			var state = new TopicState(topicName)
			{
				LastId = previousId
			};
			state.Messages.AddRange(messages);
			_topics.Add(topicName, state);
			BrokerLog.Write("storage", "-", topicName, previousId.ToString(), $"restored messages={messages.Count}");
		}
	}

	public async Task HandleRequestAsync(HttpListenerContext context)
	{
		var client = context.Request.RemoteEndPoint?.ToString() ?? "-";
		var topicName = "-";
		var messageId = "-";
		var result = "request failed";
		var requestLogged = false;

		void LogRequest(string requestResult)
		{
			if (!requestLogged)
			{
				BrokerLog.Write("request", client, topicName, messageId, requestResult);
				requestLogged = true;
			}
		}

		try
		{
			var path = context.Request.Url?.AbsolutePath ?? "/";
			if (context.Request.HttpMethod == "GET" && path == "/topics")
			{
				var topics = GetTopicSizes();
				await WriteJsonAsync(context.Response, HttpStatusCode.OK, topics);
				result = "200 topics listed";
				return;
			}

			var segments = path.Split('/', StringSplitOptions.RemoveEmptyEntries);
			if (segments.Length != 3 || segments[0] != "topics")
			{
				await WriteErrorAsync(context.Response, HttpStatusCode.NotFound, "Endpoint not found.");
				result = "404 invalid endpoint";
				return;
			}

			try
			{
				topicName = Uri.UnescapeDataString(segments[1]);
			}
			catch (UriFormatException)
			{
				await WriteErrorAsync(context.Response, HttpStatusCode.BadRequest, "Invalid topic name.");
				result = "400 invalid topic";
				return;
			}

			if (string.IsNullOrWhiteSpace(topicName) || topicName.Contains('/') || topicName.Length > 128)
			{
				await WriteErrorAsync(context.Response, HttpStatusCode.BadRequest, "Invalid topic name.");
				result = "400 invalid topic";
				return;
			}

			if (context.Request.HttpMethod == "POST" && segments[2] == "messages")
			{
				var authorization = context.Request.Headers["Authorization"];
				var credentialParts = authorization?.Split(' ', StringSplitOptions.RemoveEmptyEntries);
				if (credentialParts is not { Length: 2 }
					|| !string.Equals(credentialParts[0], "Bearer", StringComparison.OrdinalIgnoreCase)
					|| !_publishers.TryGetValue(credentialParts[1], out var publisher))
				{
					BrokerLog.Write("authentication", client, topicName, messageId, "rejected invalid credentials");
					await WriteUnauthorizedAsync(context.Response, "A valid Bearer token is required.");
					result = "401 unauthorized";
					return;
				}

				if (!publisher.Topics!.Contains(topicName, StringComparer.Ordinal))
				{
					BrokerLog.Write("authorization", client, topicName, messageId, "rejected forbidden topic");
					await WriteErrorAsync(context.Response, HttpStatusCode.Forbidden, "The publisher is not authorized for this topic.");
					result = "403 forbidden topic";
					return;
				}

				BrokerLog.Write("authorization", client, topicName, messageId, "authenticated and authorized");

				if (context.Request.ContentLength64 > 1_048_576)
				{
					await WriteErrorAsync(context.Response, HttpStatusCode.RequestEntityTooLarge, "Request body is too large.");
					result = "413 body too large";
					return;
				}

				PublishRequest? request;
				try
				{
					request = await JsonSerializer.DeserializeAsync<PublishRequest>(context.Request.InputStream, JsonOptions);
				}
				catch (JsonException)
				{
					await WriteErrorAsync(context.Response, HttpStatusCode.BadRequest, "Malformed JSON.");
					result = "400 malformed JSON";
					return;
				}

				if (request is null || string.IsNullOrWhiteSpace(request.Sender) || request.Body is null)
				{
					await WriteErrorAsync(context.Response, HttpStatusCode.BadRequest, "Both sender and body are required.");
					result = "400 invalid message";
					return;
				}

				if (!string.Equals(request.Sender, publisher.Name, StringComparison.Ordinal))
				{
					BrokerLog.Write("authorization", client, topicName, messageId, "rejected sender impersonation");
					await WriteErrorAsync(context.Response, HttpStatusCode.Forbidden, "The sender must match the authenticated publisher.");
					result = "403 sender impersonation";
					return;
				}

				var state = GetTopic(topicName);
				BrokerMessage message;
				Exception? persistenceFailure = null;
				lock (state.Sync)
				{
					message = new BrokerMessage(state.LastId + 1, topicName, request.Sender, request.Body, DateTimeOffset.UtcNow);
					var updatedMessages = new List<BrokerMessage>(state.Messages) { message };
					try
					{
						PersistMessages(topicName, updatedMessages);
					}
					catch (Exception exception)
					{
						persistenceFailure = exception;
						BrokerLog.Write("persistence", client, topicName, message.Id.ToString(), $"failed {exception.GetType().Name}");
					}

					if (persistenceFailure is null)
					{
						state.LastId = message.Id;
						state.Messages.Add(message);
						var recipients = state.Subscribers.ToArray();
						state.Pending.Writer.TryWrite(new DeliveryBatch(message, recipients));
						BrokerLog.Write("persistence", client, topicName, message.Id.ToString(), "committed");
					}
				}

				messageId = message.Id.ToString();
				if (persistenceFailure is not null)
				{
					await WriteErrorAsync(context.Response, HttpStatusCode.ServiceUnavailable, "The message could not be committed to storage.");
					result = "503 persistence failed";
					return;
				}

				await WriteJsonAsync(context.Response, HttpStatusCode.Accepted, message);
				result = "202 accepted";
				return;
			}

			if (context.Request.HttpMethod == "GET" && segments[2] == "stream")
			{
				var state = GetTopic(topicName);
				var subscriber = new SubscriberConnection(client);
				lock (state.Sync)
				{
					state.Subscribers.Add(subscriber);
				}

				try
				{
					context.Response.StatusCode = (int)HttpStatusCode.OK;
					context.Response.ContentType = "application/x-ndjson; charset=utf-8";
					context.Response.SendChunked = true;
					context.Response.KeepAlive = true;
					await context.Response.OutputStream.FlushAsync();
					result = "200 stream open";
					LogRequest(result);
					await DeliverToSubscriberAsync(state, subscriber, context.Response);
				}
				finally
				{
					RemoveSubscriber(state, subscriber);
				}

				return;
			}

			await WriteErrorAsync(context.Response, HttpStatusCode.NotFound, "Endpoint not found.");
			result = "404 invalid endpoint";
		}
		catch (Exception exception)
		{
			result = $"500 {exception.GetType().Name}";
			try
			{
				await WriteErrorAsync(context.Response, HttpStatusCode.InternalServerError, "The broker could not process the request.");
			}
			catch (Exception)
			{
				context.Response.Abort();
			}
		}
		finally
		{
			LogRequest(result);
			try
			{
				context.Response.Close();
			}
			catch (Exception)
			{
			}
		}
	}

	private TopicState GetTopic(string topicName)
	{
		lock (_topicsLock)
		{
			if (!_topics.TryGetValue(topicName, out var state))
			{
				state = new TopicState(topicName);
				_topics.Add(topicName, state);
			}

			return state;
		}
	}

	private string GetTopicFilePath(string topicName)
	{
		var topicHash = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(topicName))).ToLowerInvariant();
		return Path.Combine(_topicsDirectory, $"{topicHash}.json");
	}

	private void PersistMessages(string topicName, IReadOnlyCollection<BrokerMessage> messages)
	{
		Directory.CreateDirectory(_topicsDirectory);
		var destinationPath = GetTopicFilePath(topicName);
		var temporaryPath = $"{destinationPath}.{Guid.NewGuid():N}.tmp";
		try
		{
			var contents = JsonSerializer.SerializeToUtf8Bytes(messages);
			using (var stream = new FileStream(temporaryPath, FileMode.CreateNew, FileAccess.Write, FileShare.None, 4096, FileOptions.WriteThrough))
			{
				stream.Write(contents);
				stream.Flush(flushToDisk: true);
			}

			if (File.Exists(destinationPath))
			{
				File.Replace(temporaryPath, destinationPath, null);
			}
			else
			{
				File.Move(temporaryPath, destinationPath);
			}
		}
		catch
		{
			try
			{
				File.Delete(temporaryPath);
			}
			catch (IOException)
			{
			}
			catch (UnauthorizedAccessException)
			{
			}

			throw;
		}
	}

	private object[] GetTopicSizes()
	{
		TopicState[] states;
		lock (_topicsLock)
		{
			states = _topics.Values.OrderBy(state => state.Name, StringComparer.Ordinal).ToArray();
		}

		return states.Select(state =>
		{
			lock (state.Sync)
			{
				return (object)new { topic = state.Name, size = state.Messages.Count };
			}
		}).ToArray();
	}

	private static async Task DeliverToSubscriberAsync(TopicState state, SubscriberConnection subscriber, HttpListenerResponse response)
	{
		var writer = new StreamWriter(response.OutputStream, new UTF8Encoding(false), 1024, leaveOpen: true);
		BrokerMessage? currentMessage = null;
		try
		{
			await foreach (var message in subscriber.Pending.Reader.ReadAllAsync())
			{
				currentMessage = message;
				var json = JsonSerializer.Serialize(message);
				await writer.WriteLineAsync(json);
				await writer.FlushAsync();
				BrokerLog.Write("delivery", subscriber.Client, message.Topic, message.Id.ToString(), "delivered");
				currentMessage = null;
			}
		}
		catch (Exception exception)
		{
			if (currentMessage is not null)
			{
				BrokerLog.Write("delivery", subscriber.Client, currentMessage.Topic, currentMessage.Id.ToString(), $"failed {exception.GetType().Name}");
			}
		}
		finally
		{
			RemoveSubscriber(state, subscriber);
			while (subscriber.Pending.Reader.TryRead(out var undelivered))
			{
				BrokerLog.Write("delivery", subscriber.Client, undelivered.Topic, undelivered.Id.ToString(), "failed subscriber disconnected");
			}

			try
			{
				await writer.DisposeAsync();
			}
			catch (Exception)
			{
			}
		}
	}

	private static void RemoveSubscriber(TopicState state, SubscriberConnection subscriber)
	{
		lock (state.Sync)
		{
			state.Subscribers.Remove(subscriber);
			subscriber.Pending.Writer.TryComplete();
		}
	}

	private static async Task WriteErrorAsync(HttpListenerResponse response, HttpStatusCode status, string error)
	{
		await WriteJsonAsync(response, status, new { error });
	}

	private static async Task WriteUnauthorizedAsync(HttpListenerResponse response, string error)
	{
		response.Headers[HttpResponseHeader.WwwAuthenticate] = "Bearer";
		await WriteErrorAsync(response, HttpStatusCode.Unauthorized, error);
	}

	private static async Task WriteJsonAsync(HttpListenerResponse response, HttpStatusCode status, object value)
	{
		var bytes = JsonSerializer.SerializeToUtf8Bytes(value);
		response.StatusCode = (int)status;
		response.ContentType = "application/json; charset=utf-8";
		response.ContentLength64 = bytes.Length;
		await response.OutputStream.WriteAsync(bytes);
		response.Close();
	}
}

internal sealed class PublisherCredential
{
	[JsonPropertyName("token")]
	public string? Token { get; init; }

	[JsonPropertyName("name")]
	public string? Name { get; init; }

	[JsonPropertyName("topics")]
	public List<string>? Topics { get; init; }
}

internal sealed class TopicState
{
	public TopicState(string name)
	{
		Name = name;
		_ = Task.Run(DispatchAsync);
	}

	public string Name { get; }
	public object Sync { get; } = new();
	public long LastId { get; set; }
	public List<BrokerMessage> Messages { get; } = [];
	public HashSet<SubscriberConnection> Subscribers { get; } = [];
	public Channel<DeliveryBatch> Pending { get; } = Channel.CreateUnbounded<DeliveryBatch>(new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });

	private async Task DispatchAsync()
	{
		await foreach (var batch in Pending.Reader.ReadAllAsync())
		{
			foreach (var subscriber in batch.Recipients)
			{
				if (!subscriber.Pending.Writer.TryWrite(batch.Message))
				{
					BrokerLog.Write("delivery", subscriber.Client, batch.Message.Topic, batch.Message.Id.ToString(), "failed subscriber unavailable");
				}
			}
		}
	}
}

internal sealed class SubscriberConnection(string client)
{
	public string Client { get; } = client;
	public Channel<BrokerMessage> Pending { get; } = Channel.CreateUnbounded<BrokerMessage>();
}

internal sealed record DeliveryBatch(BrokerMessage Message, SubscriberConnection[] Recipients);

internal sealed record PublishRequest(
	[property: JsonPropertyName("sender")] string Sender,
	[property: JsonPropertyName("body")] string? Body);

internal sealed record BrokerMessage(
	[property: JsonPropertyName("id")] long Id,
	[property: JsonPropertyName("topic")] string Topic,
	[property: JsonPropertyName("sender")] string Sender,
	[property: JsonPropertyName("body")] string Body,
	[property: JsonPropertyName("time")] DateTimeOffset Time);

internal static class BrokerLog
{
	private static readonly object Sync = new();

	public static void Write(string kind, string client, string topic, string messageId, string result)
	{
		lock (Sync)
		{
			Console.WriteLine($"{DateTimeOffset.UtcNow:O} {kind} client={client} topic={topic} id={messageId} result={result}");
		}
	}
}
