using Grpc.Core;
using Grpc.Net.Client;
using GrpcContracts;

if (args.Length != 3 || !Uri.TryCreate(args[0], UriKind.Absolute, out var brokerAddress)
	|| (brokerAddress.Scheme != Uri.UriSchemeHttp && brokerAddress.Scheme != Uri.UriSchemeHttps)
	|| string.IsNullOrWhiteSpace(args[1]) || string.IsNullOrWhiteSpace(args[2]))
{
	Console.Error.WriteLine("Usage: GrpcPublisher <broker-address> <topic> <sender>");
	return;
}

using var channel = GrpcChannel.ForAddress(brokerAddress);
var client = new Broker.BrokerClient(channel);

while (true)
{
	Console.Write("> ");
	var body = Console.ReadLine();
	if (body is null)
	{
		break;
	}

	try
	{
		var reply = await client.PublishAsync(new PublishRequest
		{
			Topic = args[1],
			Sender = args[2],
			Body = body
		});
		Console.WriteLine($"Published; id={reply.Id}; result=accepted");
	}
	catch (RpcException exception)
	{
		Console.Error.WriteLine($"Publication rejected; gRPC {exception.StatusCode}: {exception.Status.Detail}");
	}
}
