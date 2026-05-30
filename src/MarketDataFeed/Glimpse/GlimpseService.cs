using System.Net;
using MarketDataFeed.Nats;
using MarketDataFeed.SoupBinTcp;
using MarketDataFeed.Tcp;

namespace MarketDataFeed.Glimpse;

/// <summary>
/// Performs a Glimpse snapshot: connects, logs in, reads all ITCH messages
/// until End-of-Snapshot, then disconnects.
/// </summary>
public class GlimpseService
{
    private readonly ITcpConnector _connector;
    private readonly IItchPublisher _publisher;
    private readonly ILogger<GlimpseService>? _logger;

    public GlimpseService(
        ITcpConnector connector,
        IItchPublisher publisher,
        ILogger<GlimpseService>? logger = null)
    {
        _connector = connector;
        _publisher = publisher;
        _logger = logger;
    }

    /// <summary>
    /// Runs the Glimpse snapshot flow. Returns the last sequence number from the End-of-Snapshot marker.
    /// Throws on connection failure or login rejection.
    /// </summary>
    public virtual async Task<long> RunGlimpseAsync(
        IEnumerable<DnsEndPoint> endpoints,
        int bufferSize,
        string username,
        string password,
        CancellationToken ct)
    {
        var connected = await _connector.ConnectAsync(endpoints, bufferSize, ct).ConfigureAwait(false);
        if (!connected.Connected || connected.Socket == null)
            throw new InvalidOperationException("Failed to connect to any Glimpse endpoint.");

        var socket = connected.Socket!;

        try
        {
            var loginPacket = LoginHandler.BuildLoginRequestPacket(username, password, "", 1);
            await _connector.SendAsync(socket, loginPacket, ct).ConfigureAwait(false);

            long? endSequence = null;

            var streamReader = new SoupBinTcpStreamReader(
                _connector, socket, bufferSize,
                async (packet, innerCt) =>
                {
                    if (packet.PacketType == SoupBinTcpPacketType.LoginAccepted)
                    {
                        _logger?.LogInformation("Glimpse login accepted");
                        return;
                    }

                    if (packet.PacketType == SoupBinTcpPacketType.ServerHeartbeat)
                        return;

                    if (packet.PacketType == SoupBinTcpPacketType.SequencedData)
                    {
                        if (LoginHandler.TryParseEndOfSnapshot(packet.Payload, out var seqNum))
                        {
                            endSequence = seqNum;
                            return;
                        }

                        if (packet.Payload.Length > 0)
                        {
                            var typeByte = packet.Payload.Span[0];
                            await _publisher.PublishAsync(typeByte, packet.Payload, innerCt).ConfigureAwait(false);
                        }
                    }
                },
                null);

            await streamReader.ReadPacketsAsync(ct).ConfigureAwait(false);

            // Send Logout Request
            // This is a one-time allocation per connection, not per-message
            var logoutPacket = new byte[3];
            var logoutLen = (ushort)1;
            logoutPacket[0] = (byte)(logoutLen >> 8);
            logoutPacket[1] = (byte)logoutLen;
            logoutPacket[2] = SoupBinTcpPacketType.LogoutRequest;
            await _connector.SendAsync(socket, logoutPacket, ct).ConfigureAwait(false);

            streamReader.Close();

            if (endSequence == null)
                throw new InvalidOperationException("Glimpse snapshot ended without End-of-Snapshot marker.");

            _logger?.LogInformation("Glimpse snapshot complete, last sequence: {Seq}", endSequence.Value);
            return endSequence.Value;
        }
        finally
        {
            _connector.Close(socket);
        }
    }
}
