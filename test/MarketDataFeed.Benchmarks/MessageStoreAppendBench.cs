using System.Buffers.Binary;
using BenchmarkDotNet.Attributes;
using MarketDataFeed.FanOut;

namespace MarketDataFeed.Benchmarks;

/// <summary>
/// Writer-side append throughput of the fan-out store.
///
/// A) Production MessageStore: recycled-segment ring, batch commit (one
///    Volatile.Write per receive batch) + Signal per batch.
/// B) RingStore: Go-mirror chunk ring + dense per-seq index, per-message commit.
///
/// Counterpart of the Go store bench (test/gostore/store_test.go): 48-byte
/// payloads, 64 messages per simulated TCP read.
/// </summary>
[MemoryDiagnoser]
public class MessageStoreAppendBench
{
    private const int PayloadSize = 48;
    private const int MsgsPerBatch = 64;
    private const int Batches = 1024;
    private const int TotalMsgs = MsgsPerBatch * Batches; // 65,536 per invoke

    private byte[] _payload = null!;
    private MessageStore _store = null!;
    private RingStore _ringStore = null!;

    [GlobalSetup]
    public void Setup()
    {
        _payload = new byte[PayloadSize];
        _payload[0] = (byte)'A';
        _store = new MessageStore();
        _ringStore = new RingStore(); // 8 x 1 MiB ring, mirrors Go bench config
    }

    [Benchmark(Baseline = true, OperationsPerInvoke = TotalMsgs)]
    public void ProductionStore_RingBatchCommit()
    {
        uint seq = 1;
        for (int b = 0; b < Batches; b++)
        {
            for (int i = 0; i < MsgsPerBatch; i++)
                _store.Append(seq++, _payload);
            _store.Commit();
            _store.Signal();
        }
        _store.Reset();
    }

    [Benchmark(OperationsPerInvoke = TotalMsgs)]
    public void GoMirrorRing_PerMessageCommit()
    {
        uint seq = 1;
        for (int b = 0; b < Batches; b++)
        {
            for (int i = 0; i < MsgsPerBatch; i++)
                _ringStore.Append(seq++, _payload);
            _ringStore.Signal();
        }
        _ringStore.Reset();
    }
}

/// <summary>
/// C# mirror of the Go ring store (test/gostore/store.go): preallocated chunks,
/// dense entry pages, generation counter. Zero steady-state allocation.
/// Per-message commit kept in Append — Volatile.Write is a plain store on x86,
/// unlike Go's atomic.Store (XCHG), so batching the commit buys nothing here;
/// AppendNoCommit + Commit() provide the batched variant for the pipeline bench.
/// </summary>
internal sealed class RingStore
{
    private readonly struct Entry
    {
        public readonly uint Off;
        public readonly ushort Length;
        public readonly ushort Chunk;
        public Entry(uint off, ushort length, ushort chunk) { Off = off; Length = length; Chunk = chunk; }
    }

    private readonly int _chunkSize;
    private readonly int _pageSize;
    private readonly byte[][] _chunks;
    private readonly Entry[][] _pages;
    private long _gen = 1;      // 0 reserved as client "unknown generation" sentinel
    private long _committed;    // highest committed seq
    private long _pendingSeq;
    private TaskCompletionSource _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

    // writer-local state
    private int _curChunk;
    private int _curOff;

    public RingStore(int chunkSize = 1 << 20, int numChunks = 8, int pageSize = 4096, int numPages = 64)
    {
        _chunkSize = chunkSize;
        _pageSize = pageSize;
        _chunks = new byte[numChunks][];
        _pages = new Entry[numPages][];
        for (int i = 0; i < numChunks; i++) _chunks[i] = new byte[chunkSize];
        for (int i = 0; i < numPages; i++) _pages[i] = new Entry[pageSize];
    }

    public void Append(uint seq, ReadOnlySpan<byte> payload)
    {
        AppendNoCommit(seq, payload);
        Volatile.Write(ref _committed, seq);
    }

    /// <summary>Write frame + index entry without publishing; Commit() publishes the batch.</summary>
    public void AppendNoCommit(uint seq, ReadOnlySpan<byte> payload)
    {
        var frameLength = MessageStore.FrameHeaderLength + payload.Length;

        if (_curOff + frameLength > _chunkSize)
        {
            _curChunk = (_curChunk + 1) % _chunks.Length;
            _curOff = 0;
            Interlocked.Increment(ref _gen); // lapping: invalidate readers in overwritten chunk
        }

        var span = _chunks[_curChunk].AsSpan(_curOff, frameLength);
        BinaryPrimitives.WriteUInt16BigEndian(span, checked((ushort)(MessageStore.FrameHeaderLength - 2 + payload.Length)));
        BinaryPrimitives.WriteUInt32BigEndian(span.Slice(2), seq);
        payload.CopyTo(span.Slice(MessageStore.FrameHeaderLength));

        _pages[(int)(seq / (uint)_pageSize) % _pages.Length][seq % (uint)_pageSize] =
            new Entry((uint)_curOff, (ushort)frameLength, (ushort)_curChunk);

        _curOff += frameLength;
        _pendingSeq = seq;
    }

    public void Commit() => Volatile.Write(ref _committed, _pendingSeq);

    public long Committed => Volatile.Read(ref _committed);

    public Task WaitTask => Volatile.Read(ref _tcs).Task;

    /// <summary>Copy the frame for <paramref name="seq"/> into dest; returns frame length.</summary>
    public int ReadFrame(uint seq, Span<byte> dest)
    {
        var e = _pages[(int)(seq / (uint)_pageSize) % _pages.Length][seq % (uint)_pageSize];
        _chunks[e.Chunk].AsSpan((int)e.Off, e.Length).CopyTo(dest);
        return e.Length;
    }

    /// <summary>Rewind writer state for a fresh run; chunks/pages stay allocated.</summary>
    public void Reset()
    {
        _curChunk = 0;
        _curOff = 0;
        _pendingSeq = 0;
        Volatile.Write(ref _committed, 0);
    }

    public void Signal()
    {
        var old = Interlocked.Exchange(ref _tcs, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
        old.TrySetResult();
    }
}
