using System.Text.Json;
using System.Text.Json.Serialization;

internal sealed class GrpcPublisherCredentials
{
	private static readonly JsonSerializerOptions JsonOptions = new()
	{
		PropertyNameCaseInsensitive = false
	};

	private readonly Dictionary<string, PublisherCredential> _publishers;

	private GrpcPublisherCredentials(Dictionary<string, PublisherCredential> publishers)
	{
		_publishers = publishers;
	}

	public int Count => _publishers.Count;

	public bool TryGetValue(string token, out PublisherCredential publisher)
	{
		return _publishers.TryGetValue(token, out publisher!);
	}

	public static GrpcPublisherCredentials Load(string path)
	{
		if (!File.Exists(path))
		{
			throw new FileNotFoundException("The configured token file does not exist.", path);
		}

		List<PublisherEntry>? entries;
		try
		{
			entries = JsonSerializer.Deserialize<List<PublisherEntry>>(File.ReadAllBytes(path), JsonOptions);
		}
		catch (JsonException exception)
		{
			throw new InvalidDataException("The token file must contain valid publisher JSON.", exception);
		}

		if (entries is null || entries.Count == 0)
		{
			throw new InvalidDataException("The token file must contain at least one publisher entry.");
		}

		var publishers = new Dictionary<string, PublisherCredential>(StringComparer.Ordinal);
		foreach (var entry in entries)
		{
			if (entry is null || !IsValidToken(entry.Token)
				|| !IsValidName(entry.Name)
				|| entry.Topics is null || entry.Topics.Count == 0
				|| entry.Topics.Any(topic => !IsValidName(topic))
				|| entry.Topics.Distinct(StringComparer.Ordinal).Count() != entry.Topics.Count)
			{
				throw new InvalidDataException("Each publisher needs a valid token, name, and unique non-empty topic list.");
			}

			if (!publishers.TryAdd(entry.Token!, new PublisherCredential(entry.Name!, entry.Topics.ToArray())))
			{
				throw new InvalidDataException("The token file contains duplicate tokens.");
			}
		}

		return new GrpcPublisherCredentials(publishers);
	}

	public static bool IsValidToken(string? token)
	{
		if (string.IsNullOrEmpty(token))
		{
			return false;
		}

		var hasCharacter = false;
		var paddingStarted = false;
		foreach (var character in token)
		{
			if (character == '=')
			{
				if (!hasCharacter)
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
			hasCharacter = true;
		}

		return hasCharacter;
	}

	private static bool IsValidName(string? value)
	{
		return !string.IsNullOrWhiteSpace(value)
			&& value == value.Trim()
			&& value.Length <= 128
			&& !value.Any(char.IsControl)
			&& !value.Contains('/')
			&& !value.Contains('\\');
	}

	private sealed class PublisherEntry
	{
		[JsonPropertyName("token")]
		public string? Token { get; init; }

		[JsonPropertyName("name")]
		public string? Name { get; init; }

		[JsonPropertyName("topics")]
		public List<string>? Topics { get; init; }
	}
}

internal sealed record PublisherCredential(string Name, IReadOnlyList<string> Topics);
