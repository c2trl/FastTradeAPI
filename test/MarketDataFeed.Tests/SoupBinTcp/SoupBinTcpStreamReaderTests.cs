using System.Net.Sockets;
using MarketDataFeed.SoupBinTcp;
using MarketDataFeed.Tcp;

namespace MarketDataFeed.Tests.SoupBinTcp;

public class SoupBinTcpStreamReaderTests
{
    private static byte[] BuildPacket(byte type, byte[] payload)
    {
        var len = (ushort)(1 + payload.Length);
        var packet = new byte[2 + 1 + payload.Length];
        packet[0] = (byte)(len >> 8);
        packet[1] = (byte)len;
        packet[2] = type;
        payload.CopyTo(packet, 3);
        return packet;
    }

    [Fact]
    public async Task ReadPacketsAsync_SinglePacket_InvokesCallback()
    {
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        var packet = BuildPacket((byte)'S', new byte[] { 0x54, 0x01, 0x02 });
        var connector = new FakeConnector(packet);

        var packetTypes = new List<byte>();
        var reader = new SoupBinTcpStreamReader(
            connector, socket, 65536,
            (p, _) => { packetTypes.Add(p.PacketType); return Task.CompletedTask; });

        await reader.ReadPacketsAsync(CancellationToken.None);

        Assert.Equal((byte)'S', Assert.Single(packetTypes));
    }

    [Fact]
    public async Task ReadPacketsAsync_MultiplePackets_InvokesForEach()
    {
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        var p1 = BuildPacket((byte)'S', new byte[] { 0x54 });
        var p2 = BuildPacket((byte)'H', Array.Empty<byte>());
        var allData = p1.Concat(p2).ToArray();
        var connector = new FakeConnector(allData);

        var types = new List<byte>();
        var reader = new SoupBinTcpStreamReader(
            connector, socket, 65536,
            (p, _) => { types.Add(p.PacketType); return Task.CompletedTask; });

        await reader.ReadPacketsAsync(CancellationToken.None);

        Assert.Equal(2, types.Count);
        Assert.Equal(new byte[] { (byte)'S', (byte)'H' }, types);
    }

    [Fact]
    public async Task ReadPacketsAsync_LoginRejected_Throws()
    {
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        var packet = BuildPacket((byte)'J', new byte[] { (byte)'A' });
        var connector = new FakeConnector(packet);

        var reader = new SoupBinTcpStreamReader(
            connector, socket, 65536, (_, _) => Task.CompletedTask);

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => reader.ReadPacketsAsync(CancellationToken.None));
    }

    [Fact]
    public async Task ReadPacketsAsync_ChunkedPacket_AssemblesCorrectly()
    {
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        var fullPacket = BuildPacket((byte)'S', new byte[] { 0x54, 0xAA });
        var chunk1 = fullPacket[..2];
        var chunk2 = fullPacket[2..];
        var connector = new FakeConnector(chunk1, chunk2);

        var payloads = new List<byte[]>();
        var reader = new SoupBinTcpStreamReader(
            connector, socket, 65536,
            (p, _) => { payloads.Add(p.Payload.ToArray()); return Task.CompletedTask; });

        await reader.ReadPacketsAsync(CancellationToken.None);

        Assert.Equal(new byte[] { 0x54, 0xAA }, Assert.Single(payloads));
    }

    [Fact]
    public async Task ReadPacketsAsync_Cancellation_StopsGracefully()
    {
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        var connector = new FakeConnector { ThrowOnReceive = new OperationCanceledException() };

        var reader = new SoupBinTcpStreamReader(
            connector, socket, 65536, (_, _) => Task.CompletedTask);

        var count = await reader.ReadPacketsAsync(CancellationToken.None);

        Assert.Equal(0, count);
    }

    [Fact]
    public async Task ReadPacketsAsync_SocketError_Stops()
    {
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        var connector = new FakeConnector { ThrowOnReceive = new SocketException() };

        var reader = new SoupBinTcpStreamReader(
            connector, socket, 65536, (_, _) => Task.CompletedTask);

        var count = await reader.ReadPacketsAsync(CancellationToken.None);

        Assert.Equal(0, count);
    }

    [Fact]
    public async Task SendRawAsync_SendsBytes()
    {
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        var data = new byte[] { 0x00, 0x05, (byte)'S', 0x54, 0x01 };
        var connector = new FakeConnector();

        var reader = new SoupBinTcpStreamReader(
            connector, socket, 65536, (_, _) => Task.CompletedTask);

        await reader.SendRawAsync(data, CancellationToken.None);

        Assert.Equal(data.Length, connector.LastSent.Length);
    }

    private sealed class FakeConnector : ITcpConnector
    {
        private readonly byte[][]? _chunks;
        private int _readIndex;

        public byte[] LastSent { get; private set; } = Array.Empty<byte>();
        public Exception? ThrowOnReceive { get; set; }

        public FakeConnector(params byte[][]? chunks) => _chunks = chunks;

        public Task<ConnectResult> ConnectAsync(
            IEnumerable<System.Net.DnsEndPoint> endpoints, int bufferSize, CancellationToken ct)
            => Task.FromResult(new ConnectResult(null!, null!));

        public Task SendAsync(Socket socket, ReadOnlyMemory<byte> data, CancellationToken ct)
        {
            LastSent = data.ToArray();
            return Task.CompletedTask;
        }

        public Task<int> ReceiveAsync(Socket socket, Memory<byte> buffer, CancellationToken ct)
        {
            if (ThrowOnReceive != null)
                return Task.FromException<int>(ThrowOnReceive);

            if (_chunks == null || _readIndex >= _chunks.Length)
                return Task.FromResult(0);

            var chunk = _chunks[_readIndex++];
            chunk.CopyTo(buffer);
            return Task.FromResult(chunk.Length);
        }

        public void Close(Socket socket) { }
        public void Dispose() { }
    }
}
