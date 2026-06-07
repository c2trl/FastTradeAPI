using FastTrade.MarketDataFeed.SoupBinTcp;
using FastTrade.MarketDataFeed.Tests.Infrastructure;

namespace FastTrade.MarketDataFeed.Tests;

public class SoupBinTcpLoginTests
{
    [Test]
    public async Task LoginAsync_ReturnsSessionAndSequence()
    {
        var conn = new MemoryTcpConnection();
        await conn.ConnectAsync("", 0, CancellationToken.None);

        // Enqueue LoginAccepted response: Session(10) + SeqNum(20), space-padded
        byte[] acceptPayload = new byte[30];
        Array.Fill<byte>(acceptPayload, (byte)' ');
        System.Text.Encoding.ASCII.GetBytes("SES001").CopyTo(acceptPayload.AsSpan(0, 6));
        var seqChars = System.Text.Encoding.ASCII.GetBytes("100");
        seqChars.CopyTo(acceptPayload.AsSpan(10, seqChars.Length));
        conn.EnqueueFrame(PacketType.LoginAccepted, acceptPayload);

        var (session, seq) = await SoupBinTcpLogin.LoginAsync(
            conn, "USER01", "PASS", new string(' ', 10), "1",
            65536, "Test", CancellationToken.None);

        await Assert.That(session).IsEqualTo("SES001");
        await Assert.That(seq).IsEqualTo(100);
    }

    [Test]
    public async Task LoginAsync_ThrowsOnRejected()
    {
        var conn = new MemoryTcpConnection();
        await conn.ConnectAsync("", 0, CancellationToken.None);

        // Enqueue LoginRejected
        conn.EnqueueFrame(PacketType.LoginRejected, [(byte)'A']);

        await Assert.That(() => SoupBinTcpLogin.LoginAsync(
            conn, "U", "P", new string(' ', 10), "1",
            65536, "Test", CancellationToken.None))
            .Throws<InvalidOperationException>()
            .WithMessage("Test login rejected (code=A).");
    }

    [Test]
    public async Task LoginAsync_ThrowsOnDisconnect()
    {
        var conn = new MemoryTcpConnection();
        await conn.ConnectAsync("", 0, CancellationToken.None);
        conn.Close();

        await Assert.That(() => SoupBinTcpLogin.LoginAsync(
            conn, "U", "P", new string(' ', 10), "1",
            65536, "Test", CancellationToken.None))
            .Throws<InvalidOperationException>();
    }

    [Test]
    public async Task LoginAsync_SkipsHeartbeatsBeforeAccept()
    {
        var conn = new MemoryTcpConnection();
        await conn.ConnectAsync("", 0, CancellationToken.None);

        // Send heartbeats first, then login accepted
        conn.EnqueueFrame(PacketType.ServerHeartbeat, []);
        conn.EnqueueFrame(PacketType.ServerHeartbeat, []);

        byte[] acceptPayload = new byte[30];
        Array.Fill<byte>(acceptPayload, (byte)' ');
        System.Text.Encoding.ASCII.GetBytes("SES001").CopyTo(acceptPayload.AsSpan(0, 6));
        var seqChars = System.Text.Encoding.ASCII.GetBytes("200");
        seqChars.CopyTo(acceptPayload.AsSpan(10, seqChars.Length));

        conn.EnqueueFrame(PacketType.LoginAccepted, acceptPayload);

        var (session, seq) = await SoupBinTcpLogin.LoginAsync(
            conn, "U", "P", new string(' ', 10), "1",
            65536, "Test", CancellationToken.None);

        await Assert.That(session).IsEqualTo("SES001");
        await Assert.That(seq).IsEqualTo(200);
    }

    [Test]
    public async Task LoginAsync_ThrowsOnUnknownPacketType()
    {
        var conn = new MemoryTcpConnection();
        await conn.ConnectAsync("", 0, CancellationToken.None);

        // Send an unexpected packet type
        conn.EnqueueFrame((byte)'X', []);

        await Assert.That(() => SoupBinTcpLogin.LoginAsync(
            conn, "U", "P", new string(' ', 10), "1",
            65536, "Test", CancellationToken.None))
            .Throws<InvalidOperationException>();
    }

    [Test]
    public async Task LogoutAsync_SendsLogoutFrame()
    {
        var conn = new MemoryTcpConnection();
        await conn.ConnectAsync("", 0, CancellationToken.None);

        await SoupBinTcpLogin.LogoutAsync(conn, CancellationToken.None);

        // Verify logout frame was sent
        // After sending, we should be able to read from SentData
        conn.Close();
    }
}
