using System.Buffers.Binary;
using System.Globalization;
using System.Net.Sockets;
using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace MarketDataFeed.SoupBinTCP;

internal sealed class Client : IDisposable
{
    private readonly Socket _socket;
    private readonly IMessageSink _sink;
    private readonly ILogger _logger;
    private bool _disposed;

    private long _currentSeq;
    private readonly int _bufferSize;

    public long CurrentSeq => _currentSeq;

    public Client(Socket socket, IMessageSink sink, ILogger? logger = null, int socketBufferSize = 65536)
    {
        _socket = socket;
        _sink = sink;
        _logger = logger ?? NullLogger.Instance;
        _bufferSize = socketBufferSize;
    }

    // SoupBinTCP client heartbeat: len=1 (big-endian 00 01) + 'R' = heartbeat type
    private static readonly ReadOnlyMemory<byte> HeartbeatPacket = new byte[] { 0, 1, (byte)'R' };

    private async Task RunHeartbeatAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));

        try
        {
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
            {
                await _socket.SendAsync(HeartbeatPacket, SocketFlags.None, ct).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("Heartbeat loop cancelled");
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error in heartbeat loop");
        }
    }

    /// <summary>
    /// Parse all complete SoupBinTCP frames from buffer, appending views for data messages.
    /// Returns end-of-snapshot flag and the unconsumed tail (incomplete frame).
    /// No channel writes — views are flushed by caller after Seal().
    /// </summary>
    private (bool endOfSnapShot, ReadOnlyMemory<byte> remaining) ProcessBuffer(BufferRental buffer)
    {
        var data = buffer.ReadOnlyMemory;
        var span = data.Span;
        var dataLength = data.Length;
        int pos = 0;
        bool endOfSnapShot = false;
        var hasViews = buffer.ViewCount > 0;
        var currentSeq = _currentSeq;

        while (pos <= dataLength - 2)
        {
            var packetLen = (span[pos] << 8) | span[pos + 1];
            var packetEnd = pos + 2 + packetLen;
            if (packetEnd > dataLength) break;

            // Empty payload (packetLen == 1, only type byte) — skip processing
            // Matches original continue on payload.Length == 0
            if (packetLen > 1)
            {
                var type = span[pos + 2];

                if (type == (byte)'S')
                {
                    // Hot path: sequenced data. 'G' (end-of-snapshot) fires once per session.
                    if (span[pos + 3] != (byte)'G')
                    {
                        if (!hasViews)
                        {
                            buffer.FirstSeq = checked((uint)currentSeq);
                            hasViews = true;
                        }
                        buffer.AppendView(pos + 3, packetLen - 1);
                        currentSeq++;
                    }
                    else
                    {
                        endOfSnapShot = true;
                        // Seq space changes below — views already in this batch are the
                        // only ones contiguous with FirstSeq.
                        if (hasViews && buffer.SequencedViews < 0)
                            buffer.SequencedViews = buffer.ViewCount;
                        if (packetLen >= 22)
                        {
                            var seqBytes = span.Slice(pos + 4, 20).TrimEnd((byte)' ');
                            _currentSeq = currentSeq;
                            currentSeq = long.Parse(seqBytes, CultureInfo.InvariantCulture);
                        }
                    }
                }
                else if (type == (byte)'J')
                {
                    _currentSeq = currentSeq;
                    throw new InvalidOperationException("Login rejected by server");
                }
                else if (type == (byte)'A' && packetLen >= 11)
                {
                    var session = Encoding.ASCII.GetString(span.Slice(pos + 3, 10)).TrimEnd();
                    _logger.LogInformation("Login accepted, session: {Session}", session);
                }
            }

            pos = packetEnd;
        }

        _currentSeq = currentSeq;
        return (endOfSnapShot, data.Slice(pos));
    }

    private async ValueTask RunReadLoopAsync(CancellationToken ct)
    {
        using var linkCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var hbTask = RunHeartbeatAsync(linkCts.Token);
        BufferRental? buffer = BufferRental.Rent(_bufferSize);
        try
        {
            while (!ct.IsCancellationRequested)
            {
                var read = await _socket.ReceiveAsync(buffer.RemainMemory, SocketFlags.None, ct).ConfigureAwait(false);
                if (read == 0) break;
                buffer.Length += read;

                var (endOfSnapShot, remaining) = ProcessBuffer(buffer);
                BufferRental? next = null;

                if (buffer.ViewCount > 0)
                {
                    // Views hand buffer ownership to sink; leftover needs separate storage.
                    next = BufferRental.Rent(_bufferSize);
                    if (remaining.Length > 0)
                        next.CopyLeftover(remaining.Span);

                    buffer.Seal();
                    if (!_sink.TryWrite(buffer))
                    {
                        buffer.Return();
                        buffer = next;
                        break;
                    }

                    buffer = next;
                }
                else
                {
                    // No views escaped. Reuse rental and compact incomplete frame in place.
                    remaining.Span.CopyTo(buffer._buffer!);
                    buffer.Length = remaining.Length;
                }

                if (endOfSnapShot)
                {
                    buffer?.Return();
                    buffer = null;
                    break;
                }
            }
        }
        finally
        {
            linkCts.Cancel();
            try { await hbTask; } catch (OperationCanceledException) { }
            buffer?.Return();
        }
    }

    public async ValueTask RunSession(string host, int port, string user, string pass,
        long startSeq, CancellationToken ct)
    {
        var isGlimpse = startSeq == 1;
        _currentSeq = startSeq;
        try
        {
            await _socket.ConnectAsync(host, port, ct).ConfigureAwait(false);

            // Reset the sink chain on each successful (re)connect: glimpse and MDF seq
            // spaces differ, so retained data (fan-out ring, NATS stream) is no longer valid.
            // Reset before login: after login-accept the server streams immediately,
            // and nothing reads the socket (or heartbeats) until RunReadLoopAsync starts.
            await _sink.ResetAsync().ConfigureAwait(false);

            await SendLoginAsync(user, pass, startSeq, ct).ConfigureAwait(false);
            await RunReadLoopAsync(ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error in {Mode} session", isGlimpse ? "Glimpse" : "MDF");
            throw;
        }
        finally
        {
            Dispose();
        }
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        _socket.Dispose();
    }


    private async ValueTask SendLoginAsync(string user, string pass, long seq, CancellationToken ct)
    {
        var payload = new byte[46];
        payload.AsSpan(16, 10).Fill((byte)' ');

        if (user.Length > 6) _logger.LogWarning("Username truncated to 6 chars (was {Len})", user.Length);
        if (pass.Length > 10) _logger.LogWarning("Password truncated to 10 chars (was {Len})", pass.Length);

        Encoding.ASCII.GetBytes(user.PadRight(6)[..6]).CopyTo(payload.AsSpan(0, 6));
        Encoding.ASCII.GetBytes(pass.PadRight(10)[..10]).CopyTo(payload.AsSpan(6, 10));
        Encoding.ASCII.GetBytes(seq.ToString(CultureInfo.InvariantCulture).PadLeft(20)).CopyTo(payload.AsSpan(26, 20));

        await _socket.SendAsync(BuildPacket((byte)'L', payload), SocketFlags.None, ct);
    }

    private static ReadOnlyMemory<byte> BuildPacket(byte type, ReadOnlySpan<byte> payload = default)
    {
        var packet = new byte[3 + payload.Length].AsMemory();
        var span = packet.Span;
        BinaryPrimitives.WriteUInt16BigEndian(span, checked((ushort)(1 + payload.Length)));
        span[2] = type;

        if (payload.Length > 0)
        {
            payload.CopyTo(span.Slice(3));
        }

        return packet;
    }
}
