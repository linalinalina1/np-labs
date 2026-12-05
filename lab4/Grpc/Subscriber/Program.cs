using Grpc.Core;
using Grpc.Net.Client;
using GrpcContracts;

if (args.Length != 2 || !Uri.TryCreate(args[0], UriKind.Absolute, out var brokerAddress)
	|| (brokerAddress.Scheme != Uri.UriSchemeHttp && brokerAddress.Scheme != Uri.UriSchemeHttps)
	|| string.IsNullOrWhiteSpace(args[1]))
{
	Console.Error.WriteLine("Usage: GrpcSubscriber <broker-address> <topic>");
	return;
}

using var channel = GrpcChannel.ForAddress(brokerAddress);
using var cancellation = new CancellationTokenSource();
Console.CancelKeyPress += (_, eventArgs) =>
{
	eventArgs.Cancel = true;
	cancellation.Cancel();
};

try
{
	var client = new Broker.BrokerClient(channel);
	using var call = client.Subscribe(new SubscribeRequest { Topic = args[1] }, cancellationToken: cancellation.Token);
	while (await call.ResponseStream.MoveNext(cancellation.Token))
	{
		var message = call.ResponseStream.Current;
		Console.WriteLine($"[{message.Topic}] {message.Sender}: {message.Body}");
	}
}
catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
{
}
catch (RpcException exception) when (cancellation.IsCancellationRequested && exception.StatusCode == StatusCode.Cancelled)
{
}
catch (RpcException exception)
{
	Console.Error.WriteLine($"Subscription ended; gRPC {exception.StatusCode}: {exception.Status.Detail}");
}
catch (HttpRequestException exception)
{
	Console.Error.WriteLine($"Could not connect to the broker: {exception.Message}");
}
