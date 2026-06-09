using System.Buffers;
using System.Buffers.Binary;
using System.Globalization;
using System.Net.Sockets;
using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;

// ReSharper disable once RedundantNameQualifier — naming to match SoupBinTCP spec

namespace MarketDataFeed.SoupBinTCP;

internal sealed class Client : IDisposable
{
    private readonly Socket _socket;
    private readonly ChannelWriter<PacketSlice> _msgWriter;
    private readonly ILogger? _logger;
    private bool _disposed;

    private long _currentSeq;
    private readonly int _bufferSize;

    public long CurrentSeq => _currentSeq;

    private BufferRental _buffer;


    public Client(Socket socket, ChannelWriter<PacketSlice> msgWriter, ILogger? logger = null, int socketbufferSize = 65536)
    {
        _socket = socket;
        _msgWriter = msgWriter;
        _logger = logger;
        _bufferSize = socketbufferSize;
        _buffer = new BufferRental(_bufferSize);
    }

    private async ValueTask<BufferRental> ReadAsync(CancellationToken ct)
    {
        var read = await _socket.ReceiveAsync(_buffer.RemainMemory, SocketFlags.None, ct);
        if (read == 0)
        {
            _buffer.Length = 0;
            return _buffer;
        }
        _buffer.Length += read;
        return _buffer;
    }

    internal static bool TryReadPacket(ref ReadOnlyMemory<byte> remaining,
        out byte type, out ReadOnlyMemory<byte> payload)
    {
        type = 0;
        payload = default;
        if (remaining.Length < 3) return false;
        var span = remaining.Span;
        type = span[2];

        var packetLen = BinaryPrimitives.ReadUInt16BigEndian(span);

        if (remaining.Length < 2 + packetLen) return false;
        payload = remaining.Slice(3, packetLen - 1);
        remaining = remaining.Slice(2 + packetLen);
        return true;
    }

    private static readonly ReadOnlyMemory<byte> HeartbeatPacket = new byte[] { 0x00, 0x01, (byte)'R' };

    private async Task RunHeartbeatAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
        var heartbeat = HeartbeatPacket;
        try
        {
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
            {
                await _socket.SendAsync(heartbeat, SocketFlags.None, ct).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            _logger?.LogInformation("Heartbeat loop cancelled");
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Error in heartbeat loop");
        }
    }

    private bool ProcessBuffer(BufferRental buffer)
    {
        var remaining = buffer.ReadOnlyMemory;
        var sawG = false;

        while (TryReadPacket(ref remaining, out var type, out var payload))
        {
            if (payload.Length == 0) continue;

            var span = payload.Span;

            switch (type)
            {
                case (byte)'S' when span[0] != (byte)'G':
                    _msgWriter.TryWrite(new PacketSlice(buffer, payload));
                    _currentSeq++;
                    break;

                case (byte)'S' when span[0] == (byte)'G':
                    sawG = true;
                    if (payload.Length >= 21)
                    {
                        var seqText = span.Slice(1, 20).TrimEnd((byte)' ');
                        _currentSeq = long.Parse(seqText, CultureInfo.InvariantCulture);
                    }
                    break;

                case (byte)'J':
                    throw new InvalidOperationException("Login rejected by server");

                case (byte)'A':
                    if (payload.Length >= 10)
                    {
                        _logger?.LogInformation("Login accepted, session: {Session}",
                            Encoding.ASCII.GetString(payload.Span[..10]).TrimEnd());
                    }
                    break;
            }
        }

        var next = new BufferRental(_bufferSize);
        if (remaining.Length > 0)
            next.CopyLeftover(remaining.Span);

        buffer.Dispose();
        _buffer = next;
        return sawG;
    }

    private async ValueTask RunReadLoopAsync(CancellationToken ct)
    {
        using var linkCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var hbTask = RunHeartbeatAsync(linkCts.Token);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                var buffer = await ReadAsync(ct);
                if (buffer.Length == 0) break;
                var sawG = ProcessBuffer(buffer);
                if (sawG)
                    break;
            }
        }
        finally
        {
            linkCts.Cancel();
            try { await hbTask; } catch (OperationCanceledException) { }
        }
    }

    public async ValueTask RunSession(string host, int port, string user, string pass,
        long startSeq, CancellationToken ct, NatsPublisher? natsPublisher = null)
    {
        var isGlimpse = startSeq == 1;
        _currentSeq = startSeq;
        try
        {
            await _socket.ConnectAsync(host, port, ct);
            if (natsPublisher is not null)
                await natsPublisher.PurgeStreamAsync().ConfigureAwait(false);
            await SendLoginAsync(user, pass, startSeq, ct);
            await RunReadLoopAsync(ct);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Error in {Mode} session", isGlimpse ? "Glimpse" : "MDF");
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
        _buffer?.Dispose();
        _socket.Dispose();
    }


    private async ValueTask SendLoginAsync(string user, string pass, long seq, CancellationToken ct)
    {
        var payload = new byte[46];
        payload.AsSpan().Fill((byte)' ');
        if (user.Length > 6) _logger?.LogWarning("Username truncated to 6 chars (was {Len})", user.Length);
        if (pass.Length > 10) _logger?.LogWarning("Password truncated to 10 chars (was {Len})", pass.Length);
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
