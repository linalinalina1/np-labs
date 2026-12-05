namespace CoffeeShop.Common;

public sealed class ProtocolException(string message) : IOException(message);
