using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Channels;
using BenchmarkDotNet.Attributes;
using MarketDataFeed.FanOut;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Benchmarks;

/// <summary>
/// End-to-end pipeline over loopback TCP using the real production components:
/// server streams SoupBinTCP frames → Client read loop (parse + BufferRental views +
/// MessageStore append) → unbounded channel consumer (NATS stand-in, sums view lengths)
/// + MessageCursor fan-out reader (copies every frame).
///
/// Counterpart of the Go pipeline bench in scratchpad gostore/pipeline.go:
/// 8M messages, 128-byte payloads, 64 KB socket reads, NoDelay both sides.
/// Note: 48-byte payloads → ~1285 frames per full 64 KB read, which exercises
/// BufferRental's view-array grow path (512 → 2048) on every full read.
/// </summary>
[MemoryDiagnoser]
public class PipelineBench
{
    private const int PayloadSize = 128;
    private const int TotalMsgs = 8_000_000;
    private const int MsgsPerChunk = 20_000;
    private const int ChunkSends = TotalMsgs / MsgsPerChunk;

    private byte[] _wireChunk = null!;
    private byte[] _endFrame = null!;
    private RingStore _ring = null!;
    private MessageStore _msgStore = null!;
    private ChannelSink _chanSink = null!;

    [Params(0, 1)]
    public int RentalMode { get; set; }

    private BufferRental RentBuffer() => RentalMode == 0
        ? new BufferRental(65536)
        : BufferRental.Rent(65536);

    /// <summary>NATS stand-in at the end of the sink chain: forwards batches to the
    /// per-invoke consumer channel (consumer owns the batch and Return()s it).</summary>
    private sealed class ChannelSink : IMessageSink
    {
        public ChannelWriter<BufferRental>? Writer;
        public bool TryWrite(BufferRental batch) => Writer!.TryWrite(batch);
        public ValueTask ResetAsync() => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    [GlobalSetup]
    public void Setup()
    {
        // Ring sized so 8M x 134-byte frames (~1.07 GB) never lap during the run.
        _ring = new RingStore(chunkSize: 1 << 20, numChunks: 2048, pageSize: 4096, numPages: 512);
        // Production pattern: one store per process, RunSession Reset()s it per session.
        // Chain: Client → store → channel (NATS stand-in).
        _chanSink = new ChannelSink();
        _msgStore = new MessageStore(segmentCount: 2048, next: _chanSink);
        var frameLen = 2 + 1 + PayloadSize; // len + 'S' + payload
        _wireChunk = new byte[MsgsPerChunk * frameLen];
        var off = 0;
        for (int i = 0; i < MsgsPerChunk; i++)
        {
            BinaryPrimitives.WriteUInt16BigEndian(_wireChunk.AsSpan(off), (ushort)(1 + PayloadSize));
            _wireChunk[off + 2] = (byte)'S';
            _wireChunk[off + 3] = (byte)'A'; // ITCH type byte; must not be 'G'
            off += frameLen;
        }

        // end-of-snapshot: 'S' + 'G' + 20-char sequence number (packetLen 22)
        _endFrame = new byte[2 + 22];
        BinaryPrimitives.WriteUInt16BigEndian(_endFrame, 22);
        _endFrame[2] = (byte)'S';
        _endFrame[3] = (byte)'G';
        Encoding.ASCII.GetBytes((TotalMsgs + 1).ToString().PadLeft(20)).CopyTo(_endFrame.AsSpan(4));
    }

    [Benchmark(OperationsPerInvoke = TotalMsgs)]
    public async Task FullPipeline()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint!).Port;

        var serverTask = Task.Run(async () =>
        {
            using var s = await listener.AcceptSocketAsync();
            s.NoDelay = true;
            var drainTask = Task.Run(async () =>
            {
                // drain login + heartbeats; ends when client closes its side
                var drain = new byte[512];
                try { while (await s.ReceiveAsync(drain, SocketFlags.None) > 0) { } }
                catch (SocketException) { }
                catch (ObjectDisposedException) { }
            });
            for (int i = 0; i < ChunkSends; i++)
                await SendAllAsync(s, _wireChunk);
            await SendAllAsync(s, _endFrame);
            // Graceful FIN + wait for client close — disposing immediately sends RST
            // and discards data still in flight.
            s.Shutdown(SocketShutdown.Send);
            await drainTask;
        });

        var store = _msgStore;
        store.Reset(); // clear stale Head from a previous invoke before the cursor task polls it
        var channel = Channel.CreateUnbounded<BufferRental>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = true,
        });

        var consumerTask = Task.Run(async () =>
        {
            long views = 0, payloadBytes = 0;
            await foreach (var rental in channel.Reader.ReadAllAsync())
            {
                var count = rental.ViewCount;
                for (int i = 0; i < count; i++)
                    payloadBytes += rental.GetViewPayload(i).Length;
                views += count;
                rental.Return();
            }
            return views + (payloadBytes - payloadBytes); // keep payloadBytes live
        });

        var cursorTask = Task.Run(async () =>
        {
            // Cursor must be created after RunSession's store.Reset() — first Append
            // (Head != null) proves the reset already happened.
            while (store.Head is null)
                await Task.Delay(1);
            var cursor = store.CreateCursor(1, null);
            var dest = new byte[65536];
            long frames = 0;
            while (frames < TotalMsgs)
            {
                var n = await cursor.ReadAsync(dest, CancellationToken.None);
                if (n == 0)
                    throw new InvalidOperationException("cursor invalidated (epoch change)");
                var off = 0;
                while (off < n)
                {
                    var len = BinaryPrimitives.ReadUInt16BigEndian(dest.AsSpan(off));
                    off += 2 + len;
                    frames++;
                }
            }
            return frames;
        });

        _chanSink.Writer = channel.Writer;
        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        var client = new Client(socket, store);
        await client.RunSession("127.0.0.1", port, "bench", "bench", 1, CancellationToken.None);
        channel.Writer.Complete();

        await serverTask;
        var consumed = await consumerTask;
        var cursorFrames = await cursorTask;
        listener.Stop();

        if (consumed != TotalMsgs || cursorFrames != TotalMsgs)
            throw new InvalidOperationException($"count mismatch: consumer={consumed} cursor={cursorFrames}");
    }

    /// <summary>
    /// Same pipeline with the Go-style store: preallocated ring + dense index,
    /// one commit per TCP receive. Read loop replicates Client.ProcessBuffer
    /// (no login/heartbeat — negligible: one packet + 1/s). Consumer leg identical;
    /// fan-out reader is a ring cursor (committed-seq poll + park on WaitTask).
    /// </summary>
    [Benchmark(OperationsPerInvoke = TotalMsgs)]
    public async Task FullPipeline_PreallocRing_BatchCommit()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint!).Port;

        var serverTask = Task.Run(async () =>
        {
            using var s = await listener.AcceptSocketAsync();
            s.NoDelay = true;
            var drainTask = Task.Run(async () =>
            {
                var drain = new byte[512];
                try { while (await s.ReceiveAsync(drain, SocketFlags.None) > 0) { } }
                catch (SocketException) { }
                catch (ObjectDisposedException) { }
            });
            for (int i = 0; i < ChunkSends; i++)
                await SendAllAsync(s, _wireChunk);
            await SendAllAsync(s, _endFrame);
            s.Shutdown(SocketShutdown.Send);
            await drainTask;
        });

        var ring = _ring;
        ring.Reset();
        var channel = Channel.CreateUnbounded<BufferRental>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = true,
        });

        var consumerTask = Task.Run(async () =>
        {
            long views = 0;
            await foreach (var rental in channel.Reader.ReadAllAsync())
            {
                var count = rental.ViewCount;
                for (int i = 0; i < count; i++)
                    _ = rental.GetViewPayload(i).Length;
                views += count;
                rental.Return();
            }
            return views;
        });

        var cursorTask = Task.Run(async () =>
        {
            var dest = new byte[65536];
            var destOff = 0;
            uint readSeq = 1;
            long frames = 0;
            while (frames < TotalMsgs)
            {
                var committed = ring.Committed;
                if (readSeq > committed)
                {
                    var wait = ring.WaitTask;
                    // Re-check after capturing the wait task (missed-wakeup guard).
                    if (ring.Committed >= readSeq)
                        continue;
                    await wait;
                    continue;
                }
                while (readSeq <= committed)
                {
                    if (destOff + 64 > dest.Length)
                        destOff = 0; // "flush" downstream write buffer
                    destOff += ring.ReadFrame(readSeq, dest.AsSpan(destOff));
                    readSeq++;
                    frames++;
                }
            }
            return frames;
        });

        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        try
        {
            await socket.ConnectAsync("127.0.0.1", port);

            var buffer = RentBuffer();
            uint seq = 1;
            var end = false;
            while (!end)
            {
                var read = await socket.ReceiveAsync(buffer.RemainMemory, SocketFlags.None);
                if (read == 0) break;
                buffer.Length += read;

                var data = buffer.ReadOnlyMemory;
                var span = data.Span;
                int pos = 0;
                while (pos + 2 <= data.Length)
                {
                    var plen = BinaryPrimitives.ReadUInt16BigEndian(span.Slice(pos));
                    if (pos + 2 + plen > data.Length) break;
                    if (plen > 1 && span[pos + 2] == (byte)'S')
                    {
                        if (span[pos + 3] != (byte)'G')
                        {
                            buffer.AppendView(pos + 3, plen - 1);
                            ring.AppendNoCommit(seq, span.Slice(pos + 3, plen - 1));
                            seq++;
                        }
                        else
                        {
                            end = true;
                        }
                    }
                    pos += 2 + plen;
                }

                ring.Commit();  // once per TCP receive
                ring.Signal();

                var next = RentBuffer();
                var remaining = data.Slice(pos);
                if (remaining.Length > 0)
                    next.CopyLeftover(remaining.Span);

                if (buffer.ViewCount > 0)
                {
                    buffer.Seal();
                    channel.Writer.TryWrite(buffer);
                }
                else
                {
                    buffer.Return();
                }
                buffer = next;
            }
            buffer.Return();
        }
        finally
        {
            socket.Dispose();
        }
        channel.Writer.Complete();

        await serverTask;
        var consumed = await consumerTask;
        var cursorFrames = await cursorTask;
        listener.Stop();

        if (consumed != TotalMsgs || cursorFrames != TotalMsgs)
            throw new InvalidOperationException($"count mismatch: consumer={consumed} cursor={cursorFrames}");
    }

    private static async Task SendAllAsync(Socket s, ReadOnlyMemory<byte> data)
    {
        while (data.Length > 0)
        {
            var sent = await s.SendAsync(data, SocketFlags.None);
            data = data.Slice(sent);
        }
    }
}
