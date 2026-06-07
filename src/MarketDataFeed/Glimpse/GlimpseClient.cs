using System.Buffers;
using FastTrade.MarketDataFeed.Configuration;
using FastTrade.MarketDataFeed.Publishing;
using FastTrade.MarketDataFeed.SoupBinTcp;

namespace FastTrade.MarketDataFeed.Glimpse;

/// <summary>
/// Connects to a SET Glimpse snapshot server, fetches the full order-book snapshot,
/// and returns the ending sequence number for MDF handoff.
/// Cold path — allocations and copies are acceptable.
/// </summary>
internal sealed class GlimpseClient
{
    private readonly MarketDataFeedOptions _options;
    private readonly ILogger<GlimpseClient> _logger;

    public GlimpseClient(MarketDataFeedOptions options, ILogger<GlimpseClient> logger)
    {
        _options = options;
        _logger = logger;
    }

    public async Task<long> GetSnapshotAsync(CancellationToken ct)
    {
        var endpoints = _options.GlimpseEndpoints;
        foreach (var endpoint in endpoints)
        {
            ct.ThrowIfCancellationRequested();

            var parts = endpoint.Split(':');
            if (parts.Length != 2 || !int.TryParse(parts[1], out int port))
            {
                _logger.LogWarning("Invalid Glimpse endpoint: {Endpoint}", endpoint);
                continue;
            }

            try
            {
                return await RunSingleEndpointAsync(parts[0], port, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Glimpse endpoint {Endpoint} failed", endpoint);
            }
        }

        throw new InvalidOperationException("All Glimpse endpoints failed.");
    }

    // Internal overload for testing — accepts an ITcpConnection directly.
    internal async Task<long> RunSingleEndpointAsync(ITcpConnection connection, CancellationToken ct)
    {
        _logger.LogInformation("Glimpse test connection starting");

        var (session, startSeq) = await SoupBinTcp.SoupBinTcpLogin.LoginAsync(
            connection, _options.GlimpseUser, _options.GlimpsePass,
            new string(' ', 10), "1",
            _options.SocketBufferSize, "Glimpse", ct).ConfigureAwait(false);
        _logger.LogInformation("Glimpse login accepted, session={Session}, startSeq={Seq}",
            session, startSeq);

        long endSequence = await ReadSnapshotAsync(connection, ct).ConfigureAwait(false);

        await SoupBinTcp.SoupBinTcpLogin.LogoutAsync(connection, ct).ConfigureAwait(false);
        _logger.LogInformation("Glimpse snapshot complete, end seq={Seq}", endSequence);
        return endSequence;
    }

    private async Task<long> RunSingleEndpointAsync(string host, int port, CancellationToken ct)
    {
        using var connection = new TcpConnection();

        _logger.LogInformation("Connecting to Glimpse {Host}:{Port}", host, port);
        await connection.ConnectAsync(host, port, ct).ConfigureAwait(false);

        return await RunSingleEndpointAsync(connection, ct).ConfigureAwait(false);
    }

    private async Task<long> ReadSnapshotAsync(ITcpConnection connection, CancellationToken ct)
    {
        var buf = new SharedBuffer(_options.SocketBufferSize);
        try
        {
            int tailLen = 0;

            while (!ct.IsCancellationRequested)
            {
                int read = await connection.ReceiveAsync(
                    buf.Memory.Slice(tailLen, _options.SocketBufferSize - tailLen), ct)
                    .ConfigureAwait(false);
                if (read == 0)
                    throw new InvalidOperationException("Glimpse: disconnected during snapshot.");

                int received = tailLen + read;
                ReadOnlySpan<byte> data = buf.Memory.Span.Slice(0, received);
                int bufOffset = 0;
                while (SoupBinTcpFrameReader.TryReadFrame(ref data, ref bufOffset,
                    out byte pktType, out int payloadOff, out int payloadLen))
                {
                    if (pktType == SoupBinTcp.PacketType.SequencedData && payloadLen > 0
                        && buf.Memory.Span[payloadOff] == (byte)'G' /* EndOfSnapshot */)
                    {
                        var eos = EndOfSnapshot.TryParse(
                            buf.Memory.Span.Slice(payloadOff, payloadLen));
                        if (eos.HasValue)
                            return eos.Value.SequenceNumber;
                    }
                }
                tailLen = data.Length;
                if (tailLen > 0)
                    data.CopyTo(buf.Memory.Span);
            }
        }
        finally
        {
            buf.Release();
        }

        throw new OperationCanceledException();
    }
}
