namespace FastTrade.MarketDataFeed.SoupBinTcp;

/// <summary>
/// Shared SoupBinTCP login handshake. Used by both Glimpse and MDF clients.
/// Handles connection → LoginRequest → response (skipping heartbeats).
/// </summary>
internal static class SoupBinTcpLogin
{
    /// <summary>
    /// Sends a LoginRequest and returns the session + sequence from LoginAccepted.
    /// Throws on LoginRejected, unexpected packets, or disconnect.
    /// <paramref name="label"/> is used in exception messages ("Glimpse" / "MDF").
    /// </summary>
    public static async Task<(string Session, long SequenceNumber)> LoginAsync(
        ITcpConnection connection,
        string user, string pass, string session, string sequenceNumber,
        int bufferSize, string label,
        CancellationToken ct)
    {
        byte[] loginFrame = LoginRequest.BuildFrame(user, pass, session, sequenceNumber);
        await connection.SendAsync(loginFrame.AsMemory(), ct).ConfigureAwait(false);

        return await ReadLoginResponseAsync(connection, bufferSize, label, ct)
            .ConfigureAwait(false);
    }

    private static async Task<(string Session, long SequenceNumber)> ReadLoginResponseAsync(
        ITcpConnection connection, int bufferSize, string label, CancellationToken ct)
    {
        var buf = new SharedBuffer(bufferSize);
        try
        {
            int tailLen = 0;

            while (true)
            {
                int read = await connection.ReceiveAsync(
                    buf.Memory.Slice(tailLen, bufferSize - tailLen), ct)
                    .ConfigureAwait(false);
                if (read == 0)
                    throw new InvalidOperationException($"{label}: disconnected during login.");

                int received = tailLen + read;
                ReadOnlySpan<byte> data = buf.Memory.Span.Slice(0, received);
                int bufOffset = 0;

                while (SoupBinTcpFrameReader.TryReadFrame(ref data, ref bufOffset,
                    out byte pktType, out int payloadOff, out int payloadLen))
                {
                    if (pktType == PacketType.ServerHeartbeat)
                        continue;

                    if (pktType == PacketType.LoginRejected)
                    {
                        var rejected = LoginRejected.TryParse(
                            buf.Memory.Span.Slice(payloadOff, payloadLen));
                        string code = rejected.HasValue ? rejected.Value.RejectCode.ToString() : "unknown";
                        throw new InvalidOperationException($"{label} login rejected (code={code}).");
                    }

                    if (pktType == PacketType.LoginAccepted)
                    {
                        var accepted = LoginAccepted.TryParse(
                            buf.Memory.Span.Slice(payloadOff, payloadLen));
                        if (accepted == null)
                            throw new InvalidOperationException($"{label}: failed to parse LoginAccepted.");
                        return (accepted.Value.Session, accepted.Value.SequenceNumber);
                    }

                    throw new InvalidOperationException(
                        $"{label}: expected LoginAccepted or LoginRejected, got 0x{pktType:X2}");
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
    }

    /// <summary>Writes a Logout frame.</summary>
    public static async Task LogoutAsync(ITcpConnection connection, CancellationToken ct)
    {
        byte[] buf = new byte[3];
        PacketWriter.WriteLogout(buf);
        await connection.SendAsync(buf.AsMemory(), ct).ConfigureAwait(false);
    }
}
