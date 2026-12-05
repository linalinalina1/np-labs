using System.Collections.Concurrent;
using System.Threading.Channels;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using GrpcContracts;
using Microsoft.AspNetCore.Server.Kestrel.Core;

var address = args.FirstOrDefault()
	?? Environment.GetEnvironmentVariable("GRPC_BROKER_URL")
	?? "http://0.0.0.0:5000";
if (!Uri.TryCreate(address, UriKind.Absolute, out var listenAddress)
	|| (listenAddress.Scheme != Uri.UriSchemeHttp && listenAddress.Scheme != Uri.UriSchemeHttps))
{
	Console.Error.WriteLine("Usage: GrpcBroker [http://host:5000] (HTTP or HTTPS URI required)");
	Environment.ExitCode = 2;
	return;
}

var builder = WebApplication.CreateBuilder();
builder.WebHost.UseUrls(address);
builder.WebHost.ConfigureKestrel(options =>
{
	options.ConfigureEndpointDefaults(endpoint => endpoint.Protocols = HttpProtocols.Http2);
});
builder.Services.AddGrpc();

var app = builder.Build();
app.MapGrpcService<GrpcBrokerService>();
Console.WriteLine($"gRPC Broker listening on {address} (HTTP/2)");
var serverTask = app.RunAsync();
var commandTask = Console.In.ReadLineAsync();
if (await Task.WhenAny(serverTask, commandTask) == commandTask
	&& string.Equals(await commandTask, "exit", StringComparison.OrdinalIgnoreCase))
{
	await app.StopAsync();
}
await serverTask;

internal sealed class GrpcBrokerService : Broker.BrokerBase
{
	private static readonly ConcurrentDictionary<string, TopicState> Topics = new(StringComparer.Ordinal);

	public override Task<PublishReply> Publish(PublishRequest request, ServerCallContext context)
	{
		var client = context.Peer;
		if (!IsValidName(request.Topic, 128) || !IsValidName(request.Sender, 128))
		{
			GrpcLog.Write("Publish", client, request.Topic, "-", "invalid request");
			throw new RpcException(new Status(StatusCode.InvalidArgument, "A valid topic and sender are required."));
		}

		var state = Topics.GetOrAdd(request.Topic, static topic => new TopicState(topic));
		Message message;
		lock (state.Sync)
		{
			message = new Message
			{
				Id = state.LastId + 1,
				Topic = request.Topic,
				Sender = request.Sender,
				Body = request.Body,
				Time = Timestamp.FromDateTime(DateTime.UtcNow)
			};

			state.Messages.Add(message);
			state.LastId = message.Id;
			var recipients = state.Subscribers.ToArray();
			if (!state.Pending.Writer.TryWrite(new DeliveryBatch(message, recipients)))
			{
				state.Messages.RemoveAt(state.Messages.Count - 1);
				state.LastId--;
				GrpcLog.Write("Publish", client, request.Topic, message.Id.ToString(), "queue unavailable");
				throw new RpcException(new Status(StatusCode.Unavailable, "The topic delivery queue is unavailable."));
			}
		}

		GrpcLog.Write("Publish", client, request.Topic, message.Id.ToString(), "accepted");
		return Task.FromResult(new PublishReply { Id = message.Id });
	}

	public override async Task Subscribe(SubscribeRequest request, IServerStreamWriter<Message> responseStream, ServerCallContext context)
	{
		var client = context.Peer;
		if (!IsValidName(request.Topic, 128))
		{
			GrpcLog.Write("Subscribe", client, request.Topic, "-", "invalid request");
			throw new RpcException(new Status(StatusCode.InvalidArgument, "A valid topic is required."));
		}

		var state = Topics.GetOrAdd(request.Topic, static topic => new TopicState(topic));
		var subscriber = new SubscriberConnection(client);
		lock (state.Sync)
		{
			state.Subscribers.Add(subscriber);
		}
		GrpcLog.Write("Subscribe", client, request.Topic, "-", "subscribed");

		try
		{
			await context.WriteResponseHeadersAsync(new Metadata());
			await foreach (var message in subscriber.Pending.Reader.ReadAllAsync(context.CancellationToken))
			{
				await responseStream.WriteAsync(message);
				GrpcLog.Write("delivery", client, message.Topic, message.Id.ToString(), "delivered");
			}
		}
		catch (OperationCanceledException) when (context.CancellationToken.IsCancellationRequested)
		{
		}
		catch (RpcException) when (context.CancellationToken.IsCancellationRequested)
		{
		}
		finally
		{
			lock (state.Sync)
			{
				state.Subscribers.Remove(subscriber);
				subscriber.Pending.Writer.TryComplete();
			}
			GrpcLog.Write("Subscribe", client, request.Topic, "-", "subscriber disconnected");
		}
	}

	public override Task<ListTopicsReply> ListTopics(ListTopicsRequest request, ServerCallContext context)
	{
		var reply = new ListTopicsReply();
		foreach (var entry in Topics.OrderBy(pair => pair.Key, StringComparer.Ordinal))
		{
			lock (entry.Value.Sync)
			{
				reply.Topics.Add(new TopicInfo { Topic = entry.Key, Size = entry.Value.Messages.Count });
			}
		}

		GrpcLog.Write("ListTopics", context.Peer, "-", "-", $"listed topics={reply.Topics.Count}");
		return Task.FromResult(reply);
	}

	private static bool IsValidName(string value, int maxLength)
	{
		return !string.IsNullOrWhiteSpace(value)
			&& value == value.Trim()
			&& value.Length <= maxLength
			&& !value.Any(char.IsControl);
	}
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
	public List<Message> Messages { get; } = [];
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
					GrpcLog.Write("delivery", subscriber.Client, batch.Message.Topic, batch.Message.Id.ToString(), "subscriber unavailable");
				}
			}
		}
	}
}

internal sealed class SubscriberConnection(string client)
{
	public string Client { get; } = client;
	public Channel<Message> Pending { get; } = Channel.CreateUnbounded<Message>();
}

internal sealed record DeliveryBatch(Message Message, SubscriberConnection[] Recipients);

internal static class GrpcLog
{
	private static readonly object Sync = new();

	public static void Write(string rpc, string client, string topic, string id, string result)
	{
		lock (Sync)
		{
			Console.WriteLine($"{DateTimeOffset.UtcNow:O} rpc={rpc} client={client} topic={topic} id={id} result={result}");
			Console.Out.Flush();
		}
	}
}
