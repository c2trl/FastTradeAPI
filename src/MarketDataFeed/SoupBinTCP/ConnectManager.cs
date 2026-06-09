using System.Net.Sockets;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace MarketDataFeed.SoupBinTCP;

internal class ConnectManager
{
    private readonly ChannelWriter<PacketSlice> _msgWriter;
    private readonly ILogger<ConnectManager>? _connectionManagerlogger;
    private readonly ILogger<Client>? _clientlogger;
    protected readonly Options _options;
    private readonly NatsPublisher? _natsPublisher;

    public ConnectManager(Options options, ChannelWriter<PacketSlice> msgWriter,
        ILogger<ConnectManager>? connectionManagerlogger = null, ILogger<Client>? clientlogger = null,
        NatsPublisher? natsPublisher = null)
    {
        if (options.GlimpseEndpoints.Count == 0)
            throw new InvalidOperationException("No Glimpse endpoints configured");
        if (options.MdfEndpoints.Count == 0)
            throw new InvalidOperationException("No MDF endpoints configured");

        _options = options;
        _msgWriter = msgWriter;
        _connectionManagerlogger = connectionManagerlogger;
        _clientlogger = clientlogger;
        _natsPublisher = natsPublisher;
    }

    public async Task RunAsync(CancellationToken ct)
    {
        var seq = 0L;

        while (!ct.IsCancellationRequested)
        {
            // Walk glimpse endpoints until one succeeds
            var idx = 0;
            while (idx < _options.GlimpseEndpoints.Count)
            {
                var (ok, newSeq) = await TryConnect(_options.GlimpseEndpoints[idx], _options.GlimpseUser!,
                    _options.GlimpsePass!, startSeq: 1, ct);
                if (ok) { seq = newSeq; break; }
                idx++;
            }

            if (idx >= _options.GlimpseEndpoints.Count)
            {
                _connectionManagerlogger?.LogWarning("All Glimpse endpoints failed, retrying in {Delay}ms",
                    _options.ReconnectDelayMs);
                await Delay(_options.ReconnectDelayMs, ct);
                continue;
            }

            // MDF can't start from seq=1 — means no new data, re-glimpse
            if (seq == 1)
            {
                _connectionManagerlogger?.LogInformation("Glimpse returned seq=1 (no data), retrying glimpse");
                continue;
            }

            // Walk MDF endpoints until one succeeds
            idx = 0;
            while (idx < _options.MdfEndpoints.Count)
            {
                var (ok, lastSeq) = await TryConnect(_options.MdfEndpoints[idx], _options.MdfUser!,
                    _options.MdfPass!, startSeq: seq, ct);
                seq = lastSeq;
                if (ok)
                {
                    _connectionManagerlogger?.LogInformation("MDF connected, streaming");
                    return;
                }
                idx++;
            }

            seq = 0;
        }
    }

    private Client CreateClient()
    {
        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        socket.NoDelay = true;
        socket.ReceiveBufferSize = _options.SocketBufferSize;
        return new Client(socket, _msgWriter, _clientlogger, _options.PacketBufferSize); // 64KB packet processing buffer
    }

    private async Task Delay(int ms, CancellationToken ct)
    {
        try { await Task.Delay(ms, ct); }
        catch (OperationCanceledException) { }
    }

    /// <summary>
    /// Try connecting to an endpoint. startSeq=1 means glimpse, >1 means MDF.
    /// Returns (ok, lastSeq). On failure returns Client._currentSeq
    /// (may have advanced past startSeq before the failure).
    /// </summary>
    protected virtual async Task<(bool ok, long seq)> TryConnect(
        SoupBinTcpEndpoint ep, string user, string pass,
        long startSeq, CancellationToken ct)
    {
        var mode = startSeq == 1 ? "Glimpse" : "MDF";
        var client = CreateClient();
        try
        {
            _connectionManagerlogger?.LogInformation("{Mode} {Host}:{Port}", mode, ep.Host, ep.Port);
            await client.RunSession(ep.Host, ep.Port, user, pass, startSeq, ct, _natsPublisher);
            _connectionManagerlogger?.LogInformation("{Mode} {Host}:{Port} connected, seq: {Seq}", mode, ep.Host, ep.Port, client.CurrentSeq);
            return (true, client.CurrentSeq);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return (false, startSeq);
        }
        catch (Exception) when (!ct.IsCancellationRequested)
        {
            _connectionManagerlogger?.LogWarning("{Mode} {Host}:{Port} failed", mode, ep.Host, ep.Port);
            return (false, client.CurrentSeq);
        }
    }
}
