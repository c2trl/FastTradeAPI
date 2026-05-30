using System.Net;
using MarketDataFeed.Nats;
using MarketDataFeed.SoupBinTcp;
using MarketDataFeed.Tcp;

namespace MarketDataFeed.Mdf;

/// <summary>
/// Real-time Market Data Feed reader.
/// Connects with a given sequence number, reads Sequenced Data packets,
/// publishes ITCH messages, and returns the last known sequence on disconnect.
/// </summary>
public class MdfService
{
    private readonly ITcpConnector _connector;
    private readonly IItchPublisher _publisher;
    private readonly ILogger<MdfService>? _logger;

    public MdfService(
        ITcpConnector connector,
        IItchPublisher publisher,
        ILogger<MdfService>? logger = null)
    {
        _connector = connector;
        _publisher = publisher;
        _logger = logger;
    }

    /// <summary>
    /// Runs the MDF read loop. Returns the last sequence number (may not change).
    /// </summary>
    public virtual async Task<long> RunMdfAsync(
        IEnumerable<DnsEndPoint> endpoints,
        int bufferSize,
        string username,
        string password,
        long sequenceNumber,
        CancellationToken ct)
    {
        var connected = await _connector.ConnectAsync(endpoints, bufferSize, ct).ConfigureAwait(false);
        if (!connected.Connected || connected.Socket == null)
            throw new InvalidOperationException("Failed to connect to any MDF endpoint.");

        var socket = connected.Socket!;

        try
        {
            var loginPacket = LoginHandler.BuildLoginRequestPacket(username, password, "", sequenceNumber);
            await _connector.SendAsync(socket, loginPacket, ct).ConfigureAwait(false);

            var streamReader = new SoupBinTcpStreamReader(
                _connector, socket, bufferSize,
                async (packet, innerCt) =>
                {
                    if (packet.PacketType == SoupBinTcpPacketType.LoginAccepted)
                    {
                        _logger?.LogInformation("MDF login accepted");
                        return;
                    }

                    if (packet.PacketType == SoupBinTcpPacketType.ServerHeartbeat)
                        return;

                    if (packet.PacketType == SoupBinTcpPacketType.SequencedData &&
                        packet.Payload.Length > 0)
                    {
                        var typeByte = packet.Payload.Span[0];
                        await _publisher.PublishAsync(typeByte, packet.Payload, innerCt).ConfigureAwait(false);
                    }
                },
                null);

            await streamReader.ReadPacketsAsync(ct).ConfigureAwait(false);
            streamReader.Close();

            return sequenceNumber;
        }
        finally
        {
            _connector.Close(socket);
        }
    }
}
