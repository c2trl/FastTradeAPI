namespace MarketDataFeed.FanOut;

internal sealed class Segment
{
    public const int IndexStride = 64; // one FrameOffsets entry per 64 frames

    public byte[] Data = null!;         // allocated on first acquire, then reused for process lifetime
    public int[] FrameOffsets = null!;  // offset of frame (i * IndexStride) within Data
    public uint FirstSeq;
    public int IndexCount;              // entries valid; published before Committed
    public int Committed;
    public Segment? Next;
    public long Gen;                    // bumped on recycle; readers validate after every borrowed read

    /// <summary>
    /// Writer-only: take this segment for a new incarnation starting at <paramref name="firstSeq"/>.
    /// The Gen bump is a full fence (Interlocked), so none of the plain stores below can become
    /// visible before it — a reader that validates Gen after reading the other fields either saw
    /// a consistent old incarnation or observes the bump and discards.
    /// </summary>
    public void Reacquire(int size, uint firstSeq)
    {
        Interlocked.Increment(ref Gen);
        if (Data is null || Data.Length < size)
        {
            Data = new byte[size];
            FrameOffsets = new int[size / (MessageStore.FrameHeaderLength + 1) / IndexStride + 1];
        }
        FirstSeq = firstSeq;
        IndexCount = 0;
        Committed = 0;
        Next = null;
    }
}
