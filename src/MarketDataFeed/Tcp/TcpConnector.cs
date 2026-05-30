using System.Net;
using System.Net.Sockets;

namespace MarketDataFeed.Tcp;

/// <summary>
/// Result of a connection attempt.
/// </summary>
public readonly struct ConnectResult
{
    public ConnectResult(Socket socket, DnsEndPoint endpoint)
    {
        Socket = socket;
        Endpoint = endpoint;
    }

    public Socket? Socket { get; }
    public DnsEndPoint Endpoint { get; }
    public bool Connected => Socket != null;
}

/// <summary>
/// Manages TCP socket connections with endpoint failover.
/// </summary>
public interface ITcpConnector
{
    /// <summary>
    /// Attempts to connect to each endpoint in order.
    /// Returns the first successful connection, or null if all fail.
    /// </summary>
    Task<ConnectResult> ConnectAsync(IEnumerable<DnsEndPoint> endpoints, int bufferSize, CancellationToken ct);

    /// <summary>
    /// Sends all bytes from the buffer.
    /// </summary>
    Task SendAsync(Socket socket, ReadOnlyMemory<byte> data, CancellationToken ct);

    /// <summary>
    /// Receives data into the buffer. Returns actual bytes received.
    /// </summary>
    Task<int> ReceiveAsync(Socket socket, Memory<byte> buffer, CancellationToken ct);

    /// <summary>
    /// Gracefully closes the socket.
    /// </summary>
    void Close(Socket socket);
}

/// <summary>
/// Default implementation using Socket with async operations.
/// </summary>
public sealed class TcpConnector : ITcpConnector, IDisposable
{
    private const int ConnectTimeoutMs = 10_000;

    public async Task<ConnectResult> ConnectAsync(
        IEnumerable<DnsEndPoint> endpoints, int bufferSize, CancellationToken ct)
    {
        foreach (var endpoint in endpoints)
        {
            try
            {
                var socket = new Socket(SocketType.Stream, ProtocolType.Tcp)
                {
                    ReceiveBufferSize = bufferSize,
                    SendBufferSize = bufferSize,
                    NoDelay = true
                };

                using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                cts.CancelAfter(ConnectTimeoutMs);

                try
                {
                    await socket.ConnectAsync(endpoint, cts.Token).ConfigureAwait(false);
                    return new ConnectResult(socket, endpoint);
                }
                catch when (!ct.IsCancellationRequested)
                {
                    socket.Dispose();
                    continue;
                }
            }
            catch
            {
                continue;
            }
        }

        return new ConnectResult(null!, null!);
    }

    public Task SendAsync(Socket socket, ReadOnlyMemory<byte> data, CancellationToken ct)
    {
        return socket.SendAsync(data, SocketFlags.None, ct).AsTask()!;
    }

    public Task<int> ReceiveAsync(Socket socket, Memory<byte> buffer, CancellationToken ct)
    {
        return socket.ReceiveAsync(buffer, SocketFlags.None, ct).AsTask()!;
    }

    public void Close(Socket socket)
    {
        try
        {
            socket.Shutdown(SocketShutdown.Both);
        }
        catch { }
        socket.Dispose();
    }

    public void Dispose() { }
}
