namespace FastTrade.MarketDataFeed;

/// <summary>Abstraction over a TCP connection. Enables testing without real sockets.</summary>
internal interface ITcpConnection : IDisposable
{
    bool IsConnected { get; }
    ValueTask ConnectAsync(string host, int port, CancellationToken ct);
    ValueTask<int> ReceiveAsync(Memory<byte> buffer, CancellationToken ct);
    ValueTask<int> SendAsync(ReadOnlyMemory<byte> data, CancellationToken ct);
    void Close();
}
