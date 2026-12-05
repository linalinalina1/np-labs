using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using GrpcContracts;

internal sealed class GrpcBrokerState(string storageDirectory)
{
	private static readonly JsonSerializerOptions JsonOptions = new()
	{
		PropertyNameCaseInsensitive = false
	};

	private readonly string _storageDirectory = storageDirectory;
	private readonly string _topicsDirectory = Path.Combine(storageDirectory, "topics");

	public ConcurrentDictionary<string, TopicState> Topics { get; } = new(StringComparer.Ordinal);

	public TopicState GetOrAddTopic(string topicName)
	{
		return Topics.GetOrAdd(topicName, static topic => new TopicState(topic));
	}

	public void LoadPersistentData()
	{
		GrpcLog.Write("storage", "-", "-", "-", $"loading directory={_storageDirectory}");
		Directory.CreateDirectory(_topicsDirectory);

		foreach (var temporaryFile in Directory.EnumerateFiles(_topicsDirectory, "*.tmp"))
		{
			File.Delete(temporaryFile);
			GrpcLog.Write("storage", "-", "-", "-", $"recovered leftover temporary file={Path.GetFileName(temporaryFile)}");
		}

		var restoredTopics = new List<(string Name, List<Message> Messages)>();
		foreach (var filePath in Directory.EnumerateFiles(_topicsDirectory, "*.json"))
		{
			try
			{
				var storedMessages = JsonSerializer.Deserialize<List<StoredMessage>>(File.ReadAllBytes(filePath), JsonOptions)
					?? throw new InvalidDataException("The committed file contains no message history.");
				if (storedMessages.Count == 0)
				{
					throw new InvalidDataException("The committed file contains an empty message history.");
				}

				var topicName = storedMessages[0].Topic;
				if (!IsValidTopicName(topicName)
					|| !string.Equals(Path.GetFullPath(filePath), GetTopicFilePath(topicName), StringComparison.OrdinalIgnoreCase))
				{
					throw new InvalidDataException("The committed file has an invalid topic name or file name.");
				}

				var messages = new List<Message>(storedMessages.Count);
				long previousId = 0;
				foreach (var stored in storedMessages)
				{
					if (!string.Equals(stored.Topic, topicName, StringComparison.Ordinal)
						|| stored.Id != previousId + 1
						|| string.IsNullOrWhiteSpace(stored.Sender)
						|| stored.Time is null)
					{
						throw new InvalidDataException("The committed file contains invalid messages or non-sequential IDs.");
					}

					Timestamp timestamp;
					try
					{
						timestamp = JsonParser.Default.Parse<Timestamp>(JsonSerializer.Serialize(stored.Time));
					}
					catch (Exception exception) when (exception is FormatException or InvalidProtocolBufferException)
					{
						throw new InvalidDataException("The committed file contains an invalid protobuf timestamp.", exception);
					}

					messages.Add(new Message
					{
						Id = stored.Id,
						Topic = stored.Topic,
						Sender = stored.Sender,
						Body = stored.Body,
						Time = timestamp
					});
					previousId = stored.Id;
				}

				restoredTopics.Add((topicName, messages));
			}
			catch (Exception exception) when (exception is JsonException or IOException or InvalidDataException or UnauthorizedAccessException)
			{
				GrpcLog.Write("storage", "-", Path.GetFileNameWithoutExtension(filePath), "-", $"invalid committed storage {exception.GetType().Name}");
				throw new InvalidDataException($"Committed gRPC broker file '{filePath}' is invalid.", exception);
			}
		}

		foreach (var (topicName, messages) in restoredTopics)
		{
			var topic = new TopicState(topicName);
			topic.Messages.AddRange(messages);
			topic.LastId = messages[^1].Id;
			if (!Topics.TryAdd(topicName, topic))
			{
				throw new InvalidDataException($"Multiple committed histories were found for topic '{topicName}'.");
			}
			GrpcLog.Write("storage", "-", topicName, topic.LastId.ToString(), $"restored messages={messages.Count}");
		}
	}

	public void PersistMessages(string topicName, IReadOnlyCollection<Message> messages)
	{
		Directory.CreateDirectory(_topicsDirectory);
		var destinationPath = GetTopicFilePath(topicName);
		var temporaryPath = $"{destinationPath}.{Guid.NewGuid():N}.tmp";
		try
		{
			var storedMessages = messages.Select(message => new StoredMessage(
				message.Id,
				message.Topic,
				message.Sender,
				message.Body,
				FormatTimestamp(message.Time))).ToArray();
			var contents = JsonSerializer.SerializeToUtf8Bytes(storedMessages, JsonOptions);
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

	private string GetTopicFilePath(string topicName)
	{
		var topicHash = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(topicName))).ToLowerInvariant();
		return Path.Combine(_topicsDirectory, $"{topicHash}.json");
	}

	private static string FormatTimestamp(Timestamp timestamp)
	{
		using var document = JsonDocument.Parse(JsonFormatter.Default.Format(timestamp));
		return document.RootElement.GetString()!;
	}

	private static bool IsValidTopicName(string? topicName)
	{
		return !string.IsNullOrWhiteSpace(topicName)
			&& topicName == topicName.Trim()
			&& topicName.Length <= 128
			&& !topicName.Contains('/')
			&& !topicName.Contains('\\')
			&& !topicName.Any(char.IsControl);
	}

	private sealed record StoredMessage(
		[property: JsonPropertyName("id")] long Id,
		[property: JsonPropertyName("topic")] string Topic,
		[property: JsonPropertyName("sender")] string Sender,
		[property: JsonPropertyName("body")] string Body,
		[property: JsonPropertyName("time")] string Time);
}
