using System.Diagnostics;
using System.Threading.Channels;
using Grpc.Core;
using Grpc.Net.Client;
using GrpcContracts;

static Metadata AuthorizationMetadata(string token)
{
	return new Metadata { { "authorization", $"Bearer {token}" } };
}

if (args.Length >= 5 && args.Length <= 6 && args[0] == "--auth-probe"
	&& Uri.TryCreate(args[1], UriKind.Absolute, out var probeAddress))
{
	using var probeChannel = GrpcChannel.ForAddress(probeAddress);
	var probeClient = new Broker.BrokerClient(probeChannel);
	var headers = new Metadata();
	switch (args[4])
	{
		case "missing":
			break;
		case "unknown":
			headers.Add("authorization", "Bearer unknown-test-token");
			break;
		case "malformed":
			headers.Add("authorization", "Bearer");
			break;
		case "duplicate":
			headers.Add("authorization", "Bearer teacher-token");
			headers.Add("authorization", "Bearer ana-token");
			break;
		case "token" when args.Length == 6:
			headers = AuthorizationMetadata(args[5]);
			break;
		default:
			Console.Error.WriteLine("Invalid auth probe mode.");
			return 2;
	}

	try
	{
		var result = await probeClient.PublishAsync(new PublishRequest
		{
			Topic = args[2],
			Sender = args[3],
			Body = "auth-probe"
		}, headers: headers);
		Console.WriteLine($"STATUS\tOK\t{result.Id}");
	}
	catch (RpcException exception)
	{
		Console.WriteLine($"STATUS\t{exception.StatusCode}");
	}
	return 0;
}

if (args.Length == 6 && args[0] == "--publish"
	&& Uri.TryCreate(args[1], UriKind.Absolute, out var publishAddress))
{
	using var publishChannel = GrpcChannel.ForAddress(publishAddress);
	var publishClient = new Broker.BrokerClient(publishChannel);
	try
	{
		var result = await publishClient.PublishAsync(new PublishRequest
		{
			Topic = args[2],
			Sender = args[3],
			Body = args[5]
		}, headers: AuthorizationMetadata(args[4]));
		Console.WriteLine($"ID\t{result.Id}");
		return 0;
	}
	catch (RpcException exception)
	{
		Console.Error.WriteLine($"RPC_ERROR\t{exception.StatusCode}\t{exception.Status.Detail}");
		return 1;
	}
}

if (args.Length == 7 && args[0] == "--publish-many"
	&& Uri.TryCreate(args[1], UriKind.Absolute, out var publishManyAddress)
	&& int.TryParse(args[6], out var publishCount) && publishCount > 0)
{
	using var publishManyChannel = GrpcChannel.ForAddress(publishManyAddress);
	var publishManyClient = new Broker.BrokerClient(publishManyChannel);
	var publishTasks = Enumerable.Range(0, publishCount).Select(async index =>
	{
		var body = $"{args[5]}-{index:D3}";
		var result = await publishManyClient.PublishAsync(new PublishRequest
		{
			Topic = args[2],
			Sender = args[3],
			Body = body
		}, headers: AuthorizationMetadata(args[4]));
		return (result.Id, Body: body);
	});
	try
	{
		foreach (var result in await Task.WhenAll(publishTasks))
		{
			Console.WriteLine($"ID\t{result.Id}\t{result.Body}");
		}
		return 0;
	}
	catch (RpcException exception)
	{
		Console.Error.WriteLine($"RPC_ERROR\t{exception.StatusCode}\t{exception.Status.Detail}");
		return 1;
	}
}

if (args.Length == 4 && args[0] == "--receive"
	&& Uri.TryCreate(args[1], UriKind.Absolute, out var receiveAddress)
	&& int.TryParse(args[3], out var receiveCount) && receiveCount > 0)
{
	using var receiveChannel = GrpcChannel.ForAddress(receiveAddress);
	var receiveClient = new Broker.BrokerClient(receiveChannel);
	using var receiveCall = receiveClient.Subscribe(new SubscribeRequest { Topic = args[2] });
	try
	{
		await receiveCall.ResponseHeadersAsync;
		Console.WriteLine("READY");
		for (var index = 0; index < receiveCount && await receiveCall.ResponseStream.MoveNext(); index++)
		{
			var message = receiveCall.ResponseStream.Current;
			Console.WriteLine($"MESSAGE\t{message.Id}\t{message.Topic}\t{message.Sender}\t{message.Body}\t{message.Time}");
		}
		return 0;
	}
	catch (RpcException exception)
	{
		Console.Error.WriteLine($"RPC_ERROR\t{exception.StatusCode}\t{exception.Status.Detail}");
		return 1;
	}
}

if (args.Length == 2 && args[0] == "--list-topics"
	&& Uri.TryCreate(args[1], UriKind.Absolute, out var listAddress))
{
	using var listChannel = GrpcChannel.ForAddress(listAddress);
	var listClient = new Broker.BrokerClient(listChannel);
	var topicReply = await listClient.ListTopicsAsync(new ListTopicsRequest());
	if (topicReply.Topics.Count == 0)
	{
		Console.WriteLine("No topics yet.");
	}
	else
	{
		foreach (var topic in topicReply.Topics)
		{
			Console.WriteLine($"{topic.Topic}: {topic.Size}");
		}
	}
	return 0;
}

if (args.Length != 2 || !Uri.TryCreate(args[0], UriKind.Absolute, out var brokerAddress))
{
	Console.Error.WriteLine("Usage: GrpcIntegrationTests <broker-address> <test-token> | --list-topics <address> | --publish <address> <topic> <sender> <token> <body> | --publish-many <address> <topic> <sender> <token> <prefix> <count> | --receive <address> <topic> <count> | --auth-probe <address> <topic> <sender> <mode> [token]");
	return 2;
}

var checks = 0;
var feeds = new List<SubscriberFeed>();
using var channel = GrpcChannel.ForAddress(brokerAddress);
using var isolatedPublisherChannel = GrpcChannel.ForAddress(brokerAddress);
var client = new Broker.BrokerClient(channel);
var secondClient = new Broker.BrokerClient(channel);
var isolatedPublisher = new Broker.BrokerClient(isolatedPublisherChannel);
var testHeaders = AuthorizationMetadata(args[1]);

async Task<PublishReply> PublishMessageAsync(Broker.BrokerClient publisher, string topic, string sender, string body)
{
	using var call = publisher.PublishAsync(new PublishRequest { Topic = topic, Sender = sender, Body = body }, headers: testHeaders);
	return await call.ResponseAsync;
}

void Assert(bool condition, string description)
{
	if (!condition)
	{
		throw new InvalidOperationException($"FAIL: {description}");
	}
	checks++;
}

async Task WaitForBrokerAsync()
{
	var timer = Stopwatch.StartNew();
	while (timer.Elapsed < TimeSpan.FromSeconds(12))
	{
		try
		{
			await client.ListTopicsAsync(new ListTopicsRequest());
			return;
		}
		catch (RpcException exception) when (exception.StatusCode is StatusCode.Unavailable or StatusCode.DeadlineExceeded)
		{
			await Task.Delay(100);
		}
	}
	throw new TimeoutException("The gRPC broker did not become ready.");
}

async Task<SubscriberFeed> StartSubscriberAsync(string topic, bool pumpStream = true)
{
	var cancellation = new CancellationTokenSource();
	var call = client.Subscribe(new SubscribeRequest { Topic = topic }, cancellationToken: cancellation.Token);
	await call.ResponseHeadersAsync;
	var received = Channel.CreateUnbounded<Message>();
	var pump = Task.CompletedTask;
	if (pumpStream)
	{
		pump = Task.Run(async () =>
		{
			try
			{
				while (await call.ResponseStream.MoveNext(cancellation.Token))
				{
					await received.Writer.WriteAsync(call.ResponseStream.Current, cancellation.Token);
				}
			}
			catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
			{
			}
			catch (RpcException exception) when (cancellation.IsCancellationRequested && exception.StatusCode == StatusCode.Cancelled)
			{
			}
			finally
			{
				received.Writer.TryComplete();
			}
		});
	}
	var feed = new SubscriberFeed(call, cancellation, received, pump);
	feeds.Add(feed);
	return feed;
}

static async Task<Message> ReadOneAsync(SubscriberFeed feed)
{
	using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(8));
	return await feed.Received.Reader.ReadAsync(timeout.Token);
}

try
{
	await WaitForBrokerAsync();
	var initialTopics = await client.ListTopicsAsync(new ListTopicsRequest());
	Assert(initialTopics.Topics.Count == 0, "gRPC connection and initially empty topic list");

	var gradeA = await StartSubscriberAsync("grades");
	var gradeB = await StartSubscriberAsync("grades");
	var first = await PublishMessageAsync(client, "grades", "admin", "seed");
	var firstA = await ReadOneAsync(gradeA);
	var firstB = await ReadOneAsync(gradeB);
	Assert(first.Id == 1 && firstA.Id == 1 && firstA.Body == "seed" && firstB.Id == 1, "publish returns ID and both subscribers receive the message");
	Assert(firstA.Time is not null && firstA.Time.ToDateTime().Kind == DateTimeKind.Utc, "message timestamp is UTC");

	var concurrentPublishes = Enumerable.Range(0, 40).Select(index => Task.Run(async () =>
	{
		var sender = "admin";
		var body = $"parallel-{index:D2}";
		var reply = await PublishMessageAsync(index % 2 == 0 ? client : secondClient, "grades", sender, body);
		return (reply.Id, body);
	}));
	var concurrentResults = await Task.WhenAll(concurrentPublishes);
	var ids = concurrentResults.Select(result => result.Id).Order().ToArray();
	Assert(ids.SequenceEqual(Enumerable.Range(2, 40).Select(value => (long)value)), "two concurrent publishers receive unique contiguous IDs");

	var messagesA = new List<Message>();
	var messagesB = new List<Message>();
	for (var index = 0; index < 40; index++)
	{
		messagesA.Add(await ReadOneAsync(gradeA));
		messagesB.Add(await ReadOneAsync(gradeB));
	}
	Assert(messagesA.Select(message => message.Id).SequenceEqual(messagesB.Select(message => message.Id))
		&& messagesA.Select(message => message.Body).SequenceEqual(messagesB.Select(message => message.Body)), "two subscribers receive identical messages in identical order");
	Assert(messagesA.Select(message => message.Id).SequenceEqual(Enumerable.Range(2, 40).Select(value => (long)value)), "per-topic delivery preserves FIFO ID order");

	var newsSubscriber = await StartSubscriberAsync("news");
	var news = await PublishMessageAsync(client, "news", "admin", "news-only");
	var newsMessage = await ReadOneAsync(newsSubscriber);
	Assert(news.Id == 1 && newsMessage.Id == 1, "a second topic starts its independent ID sequence at one");
	Assert(newsMessage.Topic == "news" && newsMessage.Body == "news-only", "messages remain isolated to the selected topic");
	await Task.Delay(200);
	Assert(!gradeA.Received.Reader.TryRead(out _) && !gradeB.Received.Reader.TryRead(out _), "news messages are not delivered to grades subscribers");

	var offline = await PublishMessageAsync(client, "offline", "admin", "nobody-listening");
	Assert(offline.Id == 1, "publishing without subscribers succeeds");
	var lateOfflineSubscriber = await StartSubscriberAsync("offline");
	await Task.Delay(200);
	Assert(!lateOfflineSubscriber.Received.Reader.TryRead(out _), "new subscribers do not receive historical messages");
	var offlineNext = await PublishMessageAsync(client, "offline", "admin", "after-subscribe");
	var offlineDelivered = await ReadOneAsync(lateOfflineSubscriber);
	Assert(offlineNext.Id == 2 && offlineDelivered.Body == "after-subscribe", "offline topic delivers new messages after subscription");

	await gradeA.StopAsync();
	var afterDisconnect = await PublishMessageAsync(client, "grades", "admin", "peer-still-connected");
	var survivingMessage = await ReadOneAsync(gradeB);
	Assert(afterDisconnect.Id == 42 && survivingMessage.Id == 42 && survivingMessage.Body == "peer-still-connected", "disconnecting one subscriber does not interrupt another");

	var slowSubscriber = await StartSubscriberAsync("slow", pumpStream: false);
	var largeBodies = Enumerable.Range(0, 32).Select(index => $"idle-{index:D2}:" + new string('x', 16 * 1024)).ToArray();
	var publishTimer = Stopwatch.StartNew();
	var promptCalls = largeBodies.Select(body => isolatedPublisher.PublishAsync(
		new PublishRequest { Topic = "slow", Sender = "admin", Body = body }, headers: testHeaders)).ToArray();
	PublishReply[] promptReplies;
	try
	{
		promptReplies = await Task.WhenAll(promptCalls.Select(call => call.ResponseAsync));
	}
	finally
	{
		foreach (var call in promptCalls)
		{
			call.Dispose();
		}
	}
	publishTimer.Stop();
	Assert(promptReplies.Select(reply => reply.Id).Order().SequenceEqual(Enumerable.Range(1, 32).Select(value => (long)value))
		&& publishTimer.Elapsed < TimeSpan.FromSeconds(5), "unary publishes complete promptly while a subscriber leaves a multi-megabyte stream unread");

	var listed = await client.ListTopicsAsync(new ListTopicsRequest());
	var sizes = listed.Topics.ToDictionary(topic => topic.Topic, topic => topic.Size, StringComparer.Ordinal);
	Assert(sizes.Count == 4 && sizes["grades"] == 42 && sizes["news"] == 1 && sizes["offline"] == 2 && sizes["slow"] == 32, "ListTopics reports correct names and accepted-message counts");

	var invalidPublish = false;
	try
	{
		await PublishMessageAsync(client, "", "admin", "invalid");
	}
	catch (RpcException exception) when (exception.StatusCode == StatusCode.InvalidArgument)
	{
		invalidPublish = true;
	}
	var invalidSubscribe = false;
	using (var invalidCall = client.Subscribe(new SubscribeRequest()))
	{
		try
		{
			await invalidCall.ResponseStream.MoveNext(CancellationToken.None);
		}
		catch (RpcException exception) when (exception.StatusCode == StatusCode.InvalidArgument)
		{
			invalidSubscribe = true;
		}
	}
	Assert(invalidPublish && invalidSubscribe, "invalid Publish and Subscribe requests return InvalidArgument");

	Console.WriteLine($"PASS: {checks} gRPC checks");
	return 0;
}
catch (Exception exception)
{
	Console.Error.WriteLine(exception);
	return 1;
}
finally
{
	foreach (var feed in feeds)
	{
		await feed.StopAsync();
	}
}

internal sealed class SubscriberFeed(
	AsyncServerStreamingCall<Message> call,
	CancellationTokenSource cancellation,
	Channel<Message> received,
	Task pump)
{
	private int _stopped;
	public AsyncServerStreamingCall<Message> Call { get; } = call;
	public CancellationTokenSource Cancellation { get; } = cancellation;
	public Channel<Message> Received { get; } = received;
	public Task Pump { get; } = pump;

	public async Task StopAsync()
	{
		if (Interlocked.Exchange(ref _stopped, 1) != 0)
		{
			return;
		}

		Cancellation.Cancel();
		Call.Dispose();
		try
		{
			await Pump.WaitAsync(TimeSpan.FromSeconds(3));
		}
		catch (TimeoutException)
		{
		}
		Cancellation.Dispose();
	}
}
