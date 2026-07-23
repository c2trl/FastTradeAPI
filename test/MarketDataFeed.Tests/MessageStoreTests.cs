using System.Buffers.Binary;
using FluentAssertions;
using MarketDataFeed.FanOut;

namespace MarketDataFeed.Tests;

public sealed class MessageStoreTests
{
    private static List<(uint Seq, byte[] Payload)> ParseFrames(ReadOnlySpan<byte> data)
    {
        var result = new List<(uint, byte[])>();
        var pos = 0;
        while (pos < data.Length)
        {
            var len = BinaryPrimitives.ReadUInt16BigEndian(data.Slice(pos));
            var seq = BinaryPrimitives.ReadUInt32BigEndian(data.Slice(pos + 2));
            var payloadLen = len - 4;
            result.Add((seq, data.Slice(pos + 6, payloadLen).ToArray()));
            pos += 2 + len;
        }
        return result;
    }

    [Fact]
    public async Task Append_SingleMessage_CursorReadsWireFrame()
    {
        var store = new MessageStore();
        var payload = new byte[] { (byte)'T', 1, 2, 3 };
        store.Append(5, payload);
        store.Commit();

        var cursor = store.CreateCursor(0, null);
        var buffer = new byte[64];
        var n = await cursor.ReadAsync(buffer, CancellationToken.None);

        n.Should().Be(10); // 2 (len) + 4 (seq) + 4 (payload)
        BinaryPrimitives.ReadUInt16BigEndian(buffer).Should().Be(8); // 4 + payload.Length
        BinaryPrimitives.ReadUInt32BigEndian(buffer.AsSpan(2)).Should().Be(5u);
        buffer.AsSpan(6, 4).ToArray().Should().BeEquivalentTo(payload);
    }

    [Fact]
    public async Task Append_MaxPayload_CursorReadsWireFrame()
    {
        var store = new MessageStore();
        store.Append(1, new byte[MessageStore.MaxPayloadLength]);
        store.Commit();

        var cursor = store.CreateCursor(0, null);
        var buffer = new byte[2 + ushort.MaxValue];
        var n = await cursor.ReadAsync(buffer, CancellationToken.None);

        n.Should().Be(2 + ushort.MaxValue);
        BinaryPrimitives.ReadUInt16BigEndian(buffer).Should().Be(ushort.MaxValue);
        BinaryPrimitives.ReadUInt32BigEndian(buffer.AsSpan(2)).Should().Be(1u);
    }

    [Fact]
    public void Append_PayloadExceedsFrameLimit_Throws()
    {
        var store = new MessageStore();
        var act = () => store.Append(1, new byte[MessageStore.MaxPayloadLength + 1]);
        act.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task CreateCursor_StartSeqInMiddle_SkipsEarlierFrames()
    {
        var store = new MessageStore();
        store.Append(1, new byte[] { 1 });
        store.Append(2, new byte[] { 2 });
        store.Append(3, new byte[] { 3 });
        store.Commit();

        var cursor = store.CreateCursor(2, null);
        var buffer = new byte[64];
        var n = await cursor.ReadAsync(buffer, CancellationToken.None);

        ParseFrames(buffer.AsSpan(0, n)).Select(f => f.Seq).Should().Equal(2u, 3u);
    }

    [Fact]
    public async Task CreateCursor_StartSeqBeyondTail_ReceivesFutureAppends()
    {
        var store = new MessageStore();
        store.Append(1, new byte[] { 1 });
        store.Commit();

        var cursor = store.CreateCursor(100, null);
        var buffer = new byte[64];
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var readTask = cursor.ReadAsync(buffer, cts.Token).AsTask();

        await Task.Delay(50);
        readTask.IsCompleted.Should().BeFalse("cursor should park until seq 100 arrives");

        store.Append(100, new byte[] { 42 });
        store.Commit();
        store.Signal();

        var n = await readTask;
        var frames = ParseFrames(buffer.AsSpan(0, n));
        frames.Should().ContainSingle();
        frames[0].Seq.Should().Be(100u);
    }

    [Fact]
    public async Task CreateCursor_StartSeqBelowBase_ClampsToBase()
    {
        var store = new MessageStore();
        store.Append(10, new byte[] { 1 });
        store.Commit();

        var cursor = store.CreateCursor(0, null);
        var buffer = new byte[64];
        var n = await cursor.ReadAsync(buffer, CancellationToken.None);

        var frames = ParseFrames(buffer.AsSpan(0, n));
        frames.Should().ContainSingle();
        frames[0].Seq.Should().Be(10u);
    }

    [Fact]
    public async Task ReadAsync_TypeFilter_ReturnsOnlyMatchingFrames()
    {
        var store = new MessageStore();
        store.Append(1, new byte[] { (byte)'T', 0xAA });
        store.Append(2, new byte[] { (byte)'R', 0xBB });
        store.Append(3, new byte[] { (byte)'T', 0xCC });
        store.Commit();

        var filter = new bool[256];
        filter[(byte)'T'] = true;

        var cursor = store.CreateCursor(0, filter);
        var buffer = new byte[64];
        var n = await cursor.ReadAsync(buffer, CancellationToken.None);

        ParseFrames(buffer.AsSpan(0, n)).Select(f => f.Seq).Should().Equal(1u, 3u);
    }

    [Fact]
    public async Task Reset_WakesParkedCursor_ReadReturnsZero()
    {
        var store = new MessageStore();
        var cursor = store.CreateCursor(0, null);
        var buffer = new byte[64];
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var readTask = cursor.ReadAsync(buffer, cts.Token).AsTask();

        await Task.Delay(50);
        readTask.IsCompleted.Should().BeFalse("cursor should park on an empty store");

        store.Reset();

        var n = await readTask;
        n.Should().Be(0);
    }

    [Fact]
    public async Task Append_ExceedsSegment_RollsAndCursorSpansSegments()
    {
        // segmentSize == one frame's length forces every Append to roll a new segment.
        var store = new MessageStore(segmentSize: 7); // FrameHeaderLength(6) + 1-byte payload
        store.Append(1, new byte[] { 1 });
        store.Append(2, new byte[] { 2 });
        store.Append(3, new byte[] { 3 });
        store.Commit();

        var cursor = store.CreateCursor(0, null);
        var buffer = new byte[64];
        var n = await cursor.ReadAsync(buffer, CancellationToken.None);

        n.Should().Be(21); // 3 frames * 7 bytes, spanning 3 segments
        ParseFrames(buffer.AsSpan(0, n)).Select(f => f.Seq).Should().Equal(1u, 2u, 3u);
    }

    [Fact]
    public async Task ReadAsync_ConcurrentWriterAndReaders_AllFramesDeliveredInOrder()
    {
        const int count = 2000;
        var store = new MessageStore(segmentSize: 4096);
        var cursors = new[]
        {
            store.CreateCursor(0, null),
            store.CreateCursor(0, null),
            store.CreateCursor(0, null),
        };

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

        var writer = Task.Run(() =>
        {
            for (uint i = 1; i <= count; i++)
            {
                store.Append(i, BitConverter.GetBytes(i));
                if (i % 50 == 0)
                {
                    store.Commit();
                    store.Signal();
                }
            }
            store.Commit();
            store.Signal();
        });

        var readers = cursors.Select(cursor => Task.Run(async () =>
        {
            var received = new List<uint>();
            var buffer = new byte[8192];
            while (received.Count < count)
            {
                var n = await cursor.ReadAsync(buffer, cts.Token);
                if (n == 0) break;
                received.AddRange(ParseFrames(buffer.AsSpan(0, n)).Select(f => f.Seq));
            }
            return received;
        })).ToArray();

        await writer;
        var results = await Task.WhenAll(readers);

        foreach (var received in results)
        {
            received.Should().HaveCount(count);
            received.Should().Equal(Enumerable.Range(1, count).Select(i => (uint)i));
        }
    }

    [Fact]
    public async Task CreateCursor_StartSeqOnIndexStrideBoundary_PositionsExactly()
    {
        var store = new MessageStore();
        for (uint i = 1; i <= 200; i++)
            store.Append(i, new byte[] { 1 });
        store.Commit();

        const uint targetSeq = Segment.IndexStride + 1; // frame index 64 (0-based) — exactly sampled

        var cursor = store.CreateCursor(targetSeq, null);
        var buffer = new byte[7]; // exactly one frame: 6-byte header + 1-byte payload
        var n = await cursor.ReadAsync(buffer, CancellationToken.None);

        n.Should().Be(7);
        BinaryPrimitives.ReadUInt32BigEndian(buffer.AsSpan(2)).Should().Be(targetSeq);
    }

    [Fact]
    public async Task CreateCursor_StartSeqJustPastStrideEntry_WalksWithinStride()
    {
        var store = new MessageStore();
        for (uint i = 1; i <= 200; i++)
            store.Append(i, new byte[] { 1 });
        store.Commit();

        const uint targetSeq = Segment.IndexStride * 2; // one before the next sampled entry — worst-case 63-frame walk

        var cursor = store.CreateCursor(targetSeq, null);
        var buffer = new byte[7];
        var n = await cursor.ReadAsync(buffer, CancellationToken.None);

        n.Should().Be(7);
        BinaryPrimitives.ReadUInt32BigEndian(buffer.AsSpan(2)).Should().Be(targetSeq);
    }

    [Fact]
    public async Task CreateCursor_ManySegments_BinarySearchFindsCorrectSegment()
    {
        var store = new MessageStore(segmentSize: 7); // forces exactly one frame per segment
        for (uint i = 1; i <= 10; i++)
            store.Append(i, new byte[] { (byte)i });
        store.Commit();

        async Task<uint> FirstSeqAt(uint startSeq)
        {
            var cursor = store.CreateCursor(startSeq, null);
            var buffer = new byte[7];
            var n = await cursor.ReadAsync(buffer, CancellationToken.None);
            n.Should().Be(7);
            return BinaryPrimitives.ReadUInt32BigEndian(buffer.AsSpan(2));
        }

        (await FirstSeqAt(1)).Should().Be(1u);   // first segment
        (await FirstSeqAt(5)).Should().Be(5u);   // middle segment
        (await FirstSeqAt(10)).Should().Be(10u); // last (tail) segment

        var beyondCursor = store.CreateCursor(11, null);
        var beyondBuffer = new byte[7];
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var readTask = beyondCursor.ReadAsync(beyondBuffer, cts.Token).AsTask();

        await Task.Delay(50);
        readTask.IsCompleted.Should().BeFalse("cursor should park one past the tail");

        store.Append(11, new byte[] { 11 });
        store.Commit();
        store.Signal();

        var n2 = await readTask;
        n2.Should().Be(7);
        BinaryPrimitives.ReadUInt32BigEndian(beyondBuffer.AsSpan(2)).Should().Be(11u);
    }

    [Fact]
    public async Task Append_WithoutCommit_NotVisibleToCursor()
    {
        var store = new MessageStore();
        store.Append(1, new byte[] { 1 });

        var cursor = store.CreateCursor(0, null);
        var buffer = new byte[64];
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var readTask = cursor.ReadAsync(buffer, cts.Token).AsTask();

        await Task.Delay(50);
        readTask.IsCompleted.Should().BeFalse("uncommitted appends must stay invisible");

        store.Commit();
        store.Signal();

        var n = await readTask;
        ParseFrames(buffer.AsSpan(0, n)).Single().Seq.Should().Be(1u);
    }

    [Fact]
    public async Task DrainedCursor_SegmentRecycled_ResumesBySequence()
    {
        // 2-segment ring, one frame per segment.
        var store = new MessageStore(segmentSize: 7, segmentCount: 2);
        store.Append(1, new byte[] { 1 });
        store.Commit();

        var cursor = store.CreateCursor(1, null);
        var buffer = new byte[64];
        var n = await cursor.ReadAsync(buffer, CancellationToken.None);
        ParseFrames(buffer.AsSpan(0, n)).Single().Seq.Should().Be(1u); // cursor drained, still on segment A

        store.Append(2, new byte[] { 2 }); // fills segment B
        store.Append(3, new byte[] { 3 }); // recycles segment A — the cursor's segment
        store.Commit();
        store.Signal();

        n = await cursor.ReadAsync(buffer, CancellationToken.None);
        ParseFrames(buffer.AsSpan(0, n)).Select(f => f.Seq).First()
            .Should().Be(2u, "recycling a fully drained segment must not kill the cursor");
    }

    [Fact]
    public async Task SlowCursor_NextSeqLeftRing_ReadReturnsZero()
    {
        var store = new MessageStore(segmentSize: 7, segmentCount: 2);
        store.Append(1, new byte[] { 1 });
        store.Commit();

        var cursor = store.CreateCursor(1, null);
        var buffer = new byte[64];
        var n = await cursor.ReadAsync(buffer, CancellationToken.None);
        ParseFrames(buffer.AsSpan(0, n)).Single().Seq.Should().Be(1u);

        for (uint i = 2; i <= 5; i++)
            store.Append(i, new byte[] { (byte)i });
        store.Commit();
        store.Signal();
        // ring now holds only 4,5 — the cursor's next frame (2) is gone

        n = await cursor.ReadAsync(buffer, CancellationToken.None);
        n.Should().Be(0, "a cursor lapped past its next frame must disconnect");
    }

    [Fact]
    public async Task CreateCursor_WhileWriterAppending_NeverMissesOrDuplicates()
    {
        const int count = 3000;
        const int probeCount = 200;
        var store = new MessageStore(segmentSize: 512); // small segments → frequent rollovers during the probes

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(20));

        var writer = Task.Run(async () =>
        {
            for (uint i = 1; i <= count; i++)
            {
                store.Append(i, BitConverter.GetBytes(i));
                if (i % 10 == 0)
                {
                    store.Commit();
                    store.Signal();
                    await Task.Yield();
                }
            }
            store.Commit();
            store.Signal();
        });

        var probes = Enumerable.Range(0, probeCount).Select(_ => Task.Run(async () =>
        {
            await Task.Delay(Random.Shared.Next(0, 50));
            var startSeq = (uint)Random.Shared.Next(1, count + 1);

            var cursor = store.CreateCursor(startSeq, null);
            var buffer = new byte[4096];
            var n = await cursor.ReadAsync(buffer, cts.Token);

            n.Should().BeGreaterThan(0);
            var firstSeq = BinaryPrimitives.ReadUInt32BigEndian(buffer.AsSpan(2));
            firstSeq.Should().Be(startSeq, $"cursor created with startSeq={startSeq} must deliver that seq first, not skip or duplicate");
        })).ToArray();

        await writer;
        await Task.WhenAll(probes);
    }
}
