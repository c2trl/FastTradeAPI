using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using MarketDataFeed.SoupBinTCP;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace MarketDataFeed.FanOut;

/// <summary>
/// TCP fan-out server. Each client sends a one-line ASCII handshake
/// ("&lt;startSeq&gt; &lt;types&gt;\n", types omitted or "*" = all), then receives
/// framed ITCH messages from <see cref="MessageStore"/>: replay from startSeq,
/// then live stream. The store is a bounded ring — replay reaches back at most
/// the ring capacity, and a client too slow to keep up is lapped and disconnected
/// (it can reconnect and resync from its last received seq).
/// </summary>
internal sealed class FanOutServer
{
    private const int MaxHandshakeBytes = 300;
    private const int SendBufferSize = 128 * 1024; // >= max frame (65537 bytes)

    private readonly MessageStore _store;
    private readonly Options _options;
    private readonly ILogger<FanOutServer> _logger;
    private readonly TimeSpan _handshakeTimeout;
    private readonly Socket _listener;

    /// <summary>Bound listen port. Set synchronously by RunAsync before it returns — safe to read once RunAsync has been called.</summary>
    internal int BoundPort { get; private set; }

    public FanOutServer(MessageStore store, Options options, ILogger<FanOutServer>? logger = null)
        : this(store, options, logger, TimeSpan.FromSeconds(5))
    {
    }

    internal FanOutServer(MessageStore store, Options options, ILogger<FanOutServer>? logger, TimeSpan handshakeTimeout)
    {
        _store = store;
        _options = options;
        _logger = logger ?? NullLogger<FanOutServer>.Instance;
        _handshakeTimeout = handshakeTimeout;
        _listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
    }

    /// <summary>Binds and starts listening synchronously, then returns the running accept loop.</summary>
    public Task RunAsync(CancellationToken ct)
    {
        _listener.Bind(new IPEndPoint(IPAddress.Parse(_options.FanOutBind), _options.FanOutPort));
        _listener.Listen(512);
        BoundPort = ((IPEndPoint)_listener.LocalEndPoint!).Port;
        return AcceptLoopAsync(ct);
    }

    private async Task AcceptLoopAsync(CancellationToken ct)
    {
        var clients = new ConcurrentDictionary<Task, byte>();
        try
        {
            while (!ct.IsCancellationRequested)
            {
                Socket client;
                try
                {
                    client = await _listener.AcceptAsync(ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (SocketException) when (ct.IsCancellationRequested)
                {
                    break;
                }

                var task = HandleClientAsync(client, ct);
                clients[task] = 0;
                _ = task.ContinueWith(static (t, state) =>
                    ((ConcurrentDictionary<Task, byte>)state!).TryRemove(t, out _),
                    clients, TaskScheduler.Default);
            }
        }
        finally
        {
            _listener.Dispose();
            await Task.WhenAll(clients.Keys.ToArray()).ConfigureAwait(false);
        }
    }

    private async Task HandleClientAsync(Socket socket, CancellationToken shutdownCt)
    {
        using var clientCts = CancellationTokenSource.CreateLinkedTokenSource(shutdownCt);
        Task? disconnectTask = null;
        try
        {
            socket.NoDelay = true;

            var (startSeq, filter) = await ReadHandshakeAsync(socket, clientCts.Token).ConfigureAwait(false);
            if (startSeq is null)
                return;

            var cursor = _store.CreateCursor(startSeq.Value, filter);

            // Protocol: the client must send nothing after the handshake line. Any
            // activity on the socket — FIN, error, or stray bytes (a protocol
            // violation) — tears the send loop down.
            disconnectTask = DetectDisconnectAsync(socket, clientCts);

            var sendBuffer = new byte[SendBufferSize];
            while (true)
            {
                var n = await cursor.ReadAsync(sendBuffer, clientCts.Token).ConfigureAwait(false);
                if (n == 0) break; // store was Reset, or the client was lapped
                await SendExactAsync(socket, sendBuffer.AsMemory(0, n), clientCts.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) { }
        catch (SocketException) { }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Fan-out client error");
        }
        finally
        {
            clientCts.Cancel();
            if (disconnectTask is not null)
                await disconnectTask.ConfigureAwait(false); // never faults; must finish before the socket is disposed
            socket.Dispose();
        }
    }

    private async Task DetectDisconnectAsync(Socket socket, CancellationTokenSource clientCts)
    {
        try
        {
            var probe = new byte[1];
            var n = await socket.ReceiveAsync(probe, SocketFlags.None, clientCts.Token).ConfigureAwait(false);
            if (n > 0)
                _logger.LogDebug("Fan-out client sent data after the handshake; disconnecting");
        }
        catch { /* socket closing/closed — the send loop's own cancellation reports the error */ }
        finally
        {
            clientCts.Cancel();
        }
    }

    private async Task<(uint? StartSeq, bool[]? Filter)> ReadHandshakeAsync(Socket socket, CancellationToken ct)
    {
        using var timeoutCts = new CancellationTokenSource(_handshakeTimeout);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, timeoutCts.Token);

        var buffer = new byte[MaxHandshakeBytes];
        var length = 0;

        try
        {
            while (length < buffer.Length)
            {
                var n = await socket.ReceiveAsync(buffer.AsMemory(length, buffer.Length - length), SocketFlags.None, linked.Token)
                    .ConfigureAwait(false);
                if (n == 0)
                {
                    _logger.LogDebug("Fan-out client closed before completing handshake");
                    return (null, null);
                }

                var newlineIdx = buffer.AsSpan(length, n).IndexOf((byte)'\n');
                var before = length;
                length += n;
                if (newlineIdx >= 0)
                    return ParseHandshake(buffer.AsSpan(0, before + newlineIdx));
            }

            _logger.LogDebug("Fan-out handshake exceeded {Max} bytes without a newline", MaxHandshakeBytes);
            return (null, null);
        }
        catch (OperationCanceledException)
        {
            _logger.LogDebug("Fan-out handshake timed out or was cancelled");
            return (null, null);
        }
    }

    private (uint? StartSeq, bool[]? Filter) ParseHandshake(ReadOnlySpan<byte> line)
    {
        if (line.Length > 0 && line[^1] == (byte)'\r')
            line = line[..^1];

        var text = Encoding.ASCII.GetString(line);
        var parts = text.Split(' ', 2, StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length == 0 || !ulong.TryParse(parts[0], out var rawSeq))
        {
            _logger.LogDebug("Malformed fan-out handshake: {Line}", text);
            return (null, null);
        }

        // A client-requested seq this large will never be reached in a session anyway —
        // clamping (cursor parks forever) is simpler than rejecting the connection.
        var startSeq = rawSeq > uint.MaxValue ? uint.MaxValue : (uint)rawSeq;

        bool[]? filter = null;
        if (parts.Length > 1 && parts[1] != "*")
        {
            filter = new bool[256];
            foreach (var ch in parts[1])
                filter[ch] = true;
        }

        return (startSeq, filter);
    }

    private static async Task SendExactAsync(Socket socket, ReadOnlyMemory<byte> data, CancellationToken ct)
    {
        var offset = 0;
        while (offset < data.Length)
        {
            var sent = await socket.SendAsync(data.Slice(offset), SocketFlags.None, ct).ConfigureAwait(false);
            offset += sent;
        }
    }
}
