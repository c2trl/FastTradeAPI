using System.Net.Sockets;

namespace FastTrade.MarketDataFeed;

/// <summary>
/// Wraps a TCP socket for async Send/Receive with <see cref="Memory{T}"/>.
/// </summary>
internal sealed class TcpConnection : ITcpConnection
{
    private Socket? _socket;
    private bool _connected;

    public bool IsConnected => _connected && _socket?.Connected == true;

    /// <summary>
    /// Connects to the specified endpoint. Throws on failure.
    /// </summary>
    public async ValueTask ConnectAsync(string host, int port, CancellationToken ct)
    {
        Close();

        var socket = new Socket(SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = true,
            ReceiveBufferSize = 65536,
            SendBufferSize = 65536,
        };

        try
        {
            await socket.ConnectAsync(host, port, ct).ConfigureAwait(false);
            _socket = socket;
            _connected = true;
        }
        catch
        {
            socket.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Receives data into the buffer. Returns the number of bytes received.
    /// Returns 0 on graceful disconnect.
    /// </summary>
    public async ValueTask<int> ReceiveAsync(Memory<byte> buffer, CancellationToken ct)
    {
        ThrowIfNotConnected();
        try
        {
            return await _socket!.ReceiveAsync(buffer, SocketFlags.None, ct).ConfigureAwait(false);
        }
        catch (SocketException) when (!_connected)
        {
            return 0;
        }
        catch (ObjectDisposedException) when (!_connected)
        {
            return 0;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return 0;
        }
    }

    /// <summary>
    /// Sends data. Returns the number of bytes sent.
    /// </summary>
    public async ValueTask<int> SendAsync(ReadOnlyMemory<byte> data, CancellationToken ct)
    {
        ThrowIfNotConnected();
        try
        {
            return await _socket!.SendAsync(data, SocketFlags.None, ct).ConfigureAwait(false);
        }
        catch (SocketException) when (!_connected)
        {
            return 0;
        }
        catch (ObjectDisposedException) when (!_connected)
        {
            return 0;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return 0;
        }
    }

    /// <summary>
    /// Closes the connection. Safe to call multiple times.
    /// </summary>
    public void Close()
    {
        _connected = false;
        var socket = Interlocked.Exchange(ref _socket, null);
        if (socket != null)
        {
            try
            {
                socket.Shutdown(SocketShutdown.Both);
            }
            catch
            {
                // Ignore shutdown errors
            }
            socket.Dispose();
        }
    }

    public void Dispose()
    {
        Close();
    }

    private void ThrowIfNotConnected()
    {
        if (!_connected || _socket == null)
            throw new InvalidOperationException("Not connected.");
    }
}
