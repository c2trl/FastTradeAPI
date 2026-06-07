using System.Collections.Concurrent;

namespace FastTrade.MarketDataFeed.Tests.Infrastructure;

/// <summary>
/// In-memory ITcpConnection for deterministic testing without real sockets.
/// Uses BlockingCollection queues — no Pipe, no deadlocks.
/// </summary>
internal sealed class MemoryTcpConnection : ITcpConnection
{
    private readonly BlockingCollection<byte[]> _serverData = new(new ConcurrentQueue<byte[]>());
    private readonly BlockingCollection<byte[]> _clientData = new(new ConcurrentQueue<byte[]>());
    private bool _connected;
    private bool _serverDone;

    public bool IsConnected => _connected;

    /// <summary>All data sent by the client, concatenated.</summary>
    public byte[] GetSentData()
    {
        if (_clientData.IsCompleted)
            return [];
        
        var list = new List<byte[]>();
        while (_clientData.TryTake(out var item))
            list.Add(item);
        _clientData.CompleteAdding();
        
        int totalLen = list.Sum(a => a.Length);
        byte[] result = new byte[totalLen];
        int offset = 0;
        foreach (var a in list)
        {
            a.CopyTo(result, offset);
            offset += a.Length;
        }
        return result;
    }

    public ValueTask ConnectAsync(string host, int port, CancellationToken ct)
    {
        _connected = true;
        return ValueTask.CompletedTask;
    }

    /// <summary>Enqueues data for the next ReceiveAsync call.</summary>
    public void EnqueueReceive(params byte[] data)
    {
        _serverData.Add(data);
    }

    /// <summary>Enqueues a SoupBinTCP frame for the next ReceiveAsync call.</summary>
    public void EnqueueFrame(byte packetType, ReadOnlySpan<byte> payload)
    {
        int totalLen = 2 + 1 + payload.Length;
        byte[] frame = new byte[totalLen];
        ushort length = (ushort)(1 + payload.Length);
        frame[0] = (byte)(length >> 8);
        frame[1] = (byte)length;
        frame[2] = packetType;
        payload.CopyTo(frame.AsSpan(3));
        EnqueueReceive(frame);
    }

    public ValueTask<int> ReceiveAsync(Memory<byte> buffer, CancellationToken ct)
    {
        // Don't check IsConnected — enqueued data must be readable even after Close.
        // Only return 0 when the queue is empty AND completed (no more data coming).
        try
        {
            if (_serverData.IsAddingCompleted && _serverData.Count == 0)
                return new ValueTask<int>(0);

            if (_serverData.TryTake(out var data, 1000, ct))
            {
                int count = Math.Min(data.Length, buffer.Length);
                data.AsSpan(0, count).CopyTo(buffer.Span);
                return new ValueTask<int>(count);
            }

            // Timeout with queue empty and completed
            return new ValueTask<int>(0);
        }
        catch (OperationCanceledException)
        {
            return new ValueTask<int>(0);
        }
    }

    public ValueTask<int> SendAsync(ReadOnlyMemory<byte> data, CancellationToken ct)
    {
        _clientData.Add(data.ToArray());
        return new ValueTask<int>(data.Length);
    }

    /// <summary>Signals that the server has no more data to send.</summary>
    public void Close()
    {
        _connected = false;
        _serverDone = true;
        _serverData.CompleteAdding();
    }

    /// <summary>Complete the client data collection.</summary>
    public void CompleteClientWrites()
    {
        _clientData.CompleteAdding();
    }

    public void Dispose()
    {
        Close();
        _clientData.CompleteAdding();
    }
}
