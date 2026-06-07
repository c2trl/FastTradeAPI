using System.Threading.Channels;
using FastTrade.MarketDataFeed.Configuration;
using FastTrade.MarketDataFeed.Publishing;
using FastTrade.MarketDataFeed.SoupBinTcp;

namespace FastTrade.MarketDataFeed.Mdf;

/// <summary>
/// Connects to a SET MDF (real-time Market Data Feed) server and streams ITCH
/// messages into a Channel for NATS publishing.
///
/// Hot path — zero per-message heap allocations and zero payload copies
/// during TCP read processing. Uses a reference-counted <see cref="SharedBuffer"/>
/// that may hold multiple SoupBinTCP frames. Each ITCH message is a lightweight
/// <see cref="BufferSlice"/> view into the shared buffer, passed through the channel
/// via <see cref="PayloadMessage.Wrap"/>.
/// </summary>
internal sealed class MdfClient
{
    private readonly MarketDataFeedOptions _options;
    private readonly ILogger<MdfClient> _logger;

    public MdfClient(MarketDataFeedOptions options, ILogger<MdfClient> logger)
    {
        _options = options;
        _logger = logger;
    }

    public async Task<long> RunAsync(long sequenceNumber, ChannelWriter<PayloadMessage> writer,
        CancellationToken ct)
    {
        var endpoints = _options.MdfEndpoints;
        foreach (var endpoint in endpoints)
        {
            ct.ThrowIfCancellationRequested();

            var parts = endpoint.Split(':');
            if (parts.Length != 2 || !int.TryParse(parts[1], out int port))
            {
                _logger.LogWarning("Invalid MDF endpoint: {Endpoint}", endpoint);
                continue;
            }

            try
            {
                return await RunSingleEndpointAsync(parts[0], port, sequenceNumber, writer, ct)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "MDF endpoint {Endpoint} failed", endpoint);
            }
        }

        throw new InvalidOperationException("All MDF endpoints failed.");
    }

    // Internal overload for testing — accepts a mockable ITcpConnection.
    internal async Task<long> RunSingleEndpointAsync(ITcpConnection connection, long sequenceNumber,
        ChannelWriter<PayloadMessage> writer, CancellationToken ct)
    {
        _logger.LogInformation("MDF test connection starting with seq={Seq}", sequenceNumber);

        // --- Login ---
        var (_, nextSeq) = await SoupBinTcp.SoupBinTcpLogin.LoginAsync(
            connection, _options.MdfUser, _options.MdfPass,
            new string(' ', 10), sequenceNumber.ToString(),
            _options.SocketBufferSize, "MDF", ct).ConfigureAwait(false);
        _logger.LogInformation("MDF login accepted, next seq={Seq}", nextSeq);

        return await ReadStreamAsync(connection, nextSeq, writer, ct).ConfigureAwait(false);
    }

    private async Task<long> RunSingleEndpointAsync(string host, int port, long sequenceNumber,
        ChannelWriter<PayloadMessage> writer, CancellationToken ct)
    {
        using var connection = new TcpConnection();

        _logger.LogInformation("Connecting to MDF {Host}:{Port} with seq={Seq}", host, port, sequenceNumber);
        await connection.ConnectAsync(host, port, ct).ConfigureAwait(false);
        // --- Login ---
        var (_, nextSeq) = await SoupBinTcp.SoupBinTcpLogin.LoginAsync(
            connection, _options.MdfUser, _options.MdfPass,
            new string(' ', 10), sequenceNumber.ToString(),
            _options.SocketBufferSize, "MDF", ct).ConfigureAwait(false);
        _logger.LogInformation("MDF login accepted, next seq={Seq}", nextSeq);

        return await ReadStreamAsync(connection, nextSeq, writer, ct).ConfigureAwait(false);
    }

    private async Task<long> ReadStreamAsync(ITcpConnection connection, long nextSeq,
        ChannelWriter<PayloadMessage> writer, CancellationToken ct)
    {
        SharedBuffer? sharedBuf = null;
        int bufDataOffset = 0;

        try
        {
            while (!ct.IsCancellationRequested)
            {
                if (sharedBuf == null)
                    sharedBuf = new SharedBuffer(_options.SocketBufferSize);

                var bufMemory = sharedBuf.Memory;

                int received = await connection.ReceiveAsync(
                    bufMemory.Slice(bufDataOffset, _options.SocketBufferSize - bufDataOffset), ct)
                    .ConfigureAwait(false);

                if (received == 0)
                {
                    _logger.LogInformation("MDF server disconnected, last seq={Seq}", nextSeq);
                    writer.TryComplete();
                    return nextSeq;
                }

                int totalData = bufDataOffset + received;
                ReadOnlySpan<byte> dataSpan = bufMemory.Span.Slice(0, totalData);
                int bufOffset = 0;

                while (SoupBinTcpFrameReader.TryReadFrame(ref dataSpan, ref bufOffset,
                    out byte pktType, out int payloadOff, out int payloadLen))
                {
                    if (pktType == SoupBinTcp.PacketType.SequencedData)
                    {
                        var slice = sharedBuf.Slice(payloadOff, payloadLen);
                        byte itchType = bufMemory.Span[payloadOff];
                        var msg = PayloadMessage.Wrap(itchType, slice);
                        writer.TryWrite(msg);
                        nextSeq++;
                    }
                }

                int remaining = dataSpan.Length;
                if (remaining > 0)
                {
                    // Compact remaining tail data to buffer start — in-place, no alloc.
                    // Span.CopyTo handles overlapping source/dest (memmove semantics).
                    int tailStart = totalData - remaining;
                    bufMemory.Span.Slice(tailStart, remaining).CopyTo(bufMemory.Span);
                    bufDataOffset = remaining;
                }
                else
                {
                    sharedBuf.Release();
                    sharedBuf = null;
                    bufDataOffset = 0;
                }
            }
        }
        finally
        {
            sharedBuf?.Release();
        }

        _logger.LogInformation("MDF stream cancelled, last seq={Seq}", nextSeq);
        writer.TryComplete();
        return nextSeq;
    }
}