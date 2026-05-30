using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Running;
using MarketDataFeed.SoupBinTcp;

namespace MarketDataFeed.Benchmarks;

public class SoupBinTcpPacketReaderBenchmarks
{
    private byte[] _singlePacket = null!;
    private byte[] _multiPacket = null!;
    private readonly SoupBinTcpPacketReader _reader = new();

    [GlobalSetup]
    public void Setup()
    {
        // Build a single 'S' packet with 100-byte ITCH payload
        var payload = new byte[100];
        payload[0] = 0x54;
        var len = (ushort)(1 + payload.Length);
        _singlePacket = new byte[2 + 1 + payload.Length];
        _singlePacket[0] = (byte)(len >> 8);
        _singlePacket[1] = (byte)len;
        _singlePacket[2] = (byte)'S';
        payload.CopyTo(_singlePacket, 3);

        // Build 10 packets concatenated
        var packets = new List<byte>();
        for (int i = 0; i < 10; i++)
            packets.AddRange(_singlePacket);
        _multiPacket = packets.ToArray();
    }

    [Benchmark]
    public int ParseSinglePacket()
    {
        _reader.TryReadPacket(_singlePacket.AsMemory(), out var packet);
        return packet.Length;
    }

    [Benchmark]
    public int ParseTenPackets()
    {
        var buffer = _multiPacket.AsMemory();
        int total = 0;
        var reader = new SoupBinTcpPacketReader();
        while (reader.TryReadPacket(buffer, out var packet))
        {
            total += packet.Length;
            buffer = buffer[packet.Length..];
        }
        return total;
    }
}

public static class Program
{
    public static void Main()
    {
        BenchmarkRunner.Run<SoupBinTcpPacketReaderBenchmarks>();
    }
}
