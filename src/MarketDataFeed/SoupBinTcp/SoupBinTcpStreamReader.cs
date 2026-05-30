using System.Net.Sockets;
using MarketDataFeed.Tcp;

namespace MarketDataFeed.SoupBinTcp;

/// <summary>
/// Zero-alloc stream reader that reads SoupBinTCP packets from a socket
/// and invokes a callback for each complete packet.
/// Callback is async — the read loop awaits it so packets are processed in order.
/// </summary>
public sealed class SoupBinTcpStreamReader
{
    private readonly ITcpConnector _connector;
    private readonly Socket _socket;
    private readonly int _bufferSize;
    private readonly Func<SoupBinTcpPacket, CancellationToken, Task> _onPacket;
    private readonly ILogger<SoupBinTcpStreamReader>? _logger;

    // Reusable buffer for socket reads. We manage this manually to avoid per-read allocations.
    private byte[] _readBuffer;
    private int _buffered;

    public SoupBinTcpStreamReader(
        ITcpConnector connector,
        Socket socket,
        int bufferSize,
        Func<SoupBinTcpPacket, CancellationToken, Task> onPacket,
        ILogger<SoupBinTcpStreamReader>? logger = null)
    {
        _connector = connector;
        _socket = socket;
        _bufferSize = bufferSize;
        _onPacket = onPacket;
        _logger = logger;
        _readBuffer = GC.AllocateUninitializedArray<byte>(bufferSize, pinned: true);
        _buffered = 0;
    }

    /// <summary>
    /// Reads packets from the socket until the connection drops or cancellation.
    /// Returns the number of complete packets processed.
    /// Throws InvalidOperationException on LoginRejected.
    /// </summary>
    public async Task<int> ReadPacketsAsync(CancellationToken ct)
    {
        var packetCount = 0;
        var reader = new SoupBinTcpPacketReader();

        while (!ct.IsCancellationRequested)
        {
            // Try to consume any buffered data first
            var processed = await TryConsumeBufferAsync(reader, ct).ConfigureAwait(false);
            packetCount += processed;

            // Read more data from socket
            var freeSpan = _readBuffer.AsSpan(_buffered);
            if (freeSpan.IsEmpty)
            {
                // Buffer is full with unconsumable data — expand
                var newBuffer = GC.AllocateUninitializedArray<byte>(_bufferSize * 2, pinned: true);
                _readBuffer.AsSpan(0, _buffered).CopyTo(newBuffer);
                _readBuffer = newBuffer;
                freeSpan = _readBuffer.AsSpan(_buffered);
            }

            int received;
            try
            {
                received = await _connector.ReceiveAsync(
                    _socket, _readBuffer.AsMemory(_buffered), ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (SocketException)
            {
                break;
            }

            if (received == 0)
                break; // Connection closed

            _buffered += received;
        }

        return packetCount;
    }

    /// <summary>Send a SoupBinTCP packet (length-prefixed) to the server.</summary>
    public Task SendRawAsync(byte[] packet, CancellationToken ct)
    {
        return _connector.SendAsync(_socket, packet, ct);
    }

    private async Task<int> TryConsumeBufferAsync(SoupBinTcpPacketReader reader, CancellationToken ct)
    {
        var consumedCount = 0;
        var originalBuffer = _readBuffer.AsMemory(0, _buffered);
        var remaining = originalBuffer;
        int consumed;

        do
        {
            consumed = 0;
            if (reader.TryReadPacket(remaining, out var packet))
            {
                consumed = packet.Length;
                remaining = remaining[consumed..];
                _buffered -= consumed;

                if (packet.PacketType == SoupBinTcpPacketType.LoginRejected)
                {
                    var rejectCode = packet.Payload.Span.Length > 0
                        ? (char)packet.Payload.Span[0]
                        : '?';
                    _logger?.LogWarning("Login rejected: code={Code}", rejectCode);
                    throw new InvalidOperationException($"Login rejected: code='{rejectCode}'");
                }

                consumedCount++;
                await _onPacket(packet, ct).ConfigureAwait(false);
            }
        } while (consumed > 0);

        // Shift remaining unparsed data to start of buffer
        if (_buffered > 0)
        {
            remaining.CopyTo(_readBuffer);
        }

        return consumedCount;
    }

    /// <summary>Closes the underlying socket.</summary>
    public void Close()
    {
        _connector.Close(_socket);
    }
}
