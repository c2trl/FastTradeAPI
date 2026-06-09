using FluentAssertions;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Tests;

/// <summary>
/// Concurrent tests for pure Interlocked BufferRental pattern via public API only.
/// Producer calls Dispose() to drop lease, consumers dispose PacketSlice.
/// Whoever hits 0 returns buffer. No RefCount inspection.
/// </summary>
public sealed class BufferRentalConcurrentTests
{
    [Fact]
    public async Task ConcurrentProducerConsumer_ReturnsBufferExactlyOnce()
    {
        for (int iter = 0; iter < 100; iter++)
        {
            var rental = new BufferRental();
            var startConsumer = new ManualResetEventSlim(false);
            const int sliceCount = 100;
            var slices = new PacketSlice[sliceCount];

            var producer = Task.Run(() =>
            {
                for (int i = 0; i < sliceCount; i++)
                    slices[i] = new PacketSlice(rental, rental.Buffer.AsMemory(i * 10, 10));
                rental.Dispose(); // drop producer lease
                startConsumer.Set();
            });

            var consumer = Task.Run(() =>
            {
                startConsumer.Wait();
                for (int i = 0; i < sliceCount; i++)
                    slices[i].Dispose();
            });

            await Task.WhenAll(producer, consumer);
            rental.Buffer.Should().BeNull();
        }
    }

    [Fact]
    public async Task HighContention_NoDoubleReturn()
    {
        var rental = new BufferRental();
        var slices = new PacketSlice[100];

        for (int i = 0; i < 100; i++)
            slices[i] = new PacketSlice(rental, rental.Buffer.AsMemory(0, 10));

        rental.Dispose(); // producer drops ref

        var tasks = new Task[100];
        for (int i = 0; i < 100; i++)
        {
            var idx = i;
            tasks[idx] = Task.Run(() =>
            {
                Thread.SpinWait(Random.Shared.Next(0, 10));
                slices[idx].Dispose();
            });
        }

        await Task.WhenAll(tasks);
        rental.Buffer.Should().BeNull();
    }

    [Fact]
    public async Task ConsumersFinishBeforeProducerDropsRef()
    {
        var rental = new BufferRental();
        const int sliceCount = 50;
        var slices = new PacketSlice[sliceCount];

        for (int i = 0; i < sliceCount; i++)
            slices[i] = new PacketSlice(rental, rental.Buffer.AsMemory(i * 10, 10));

        // All consumers dispose before producer drops ref
        var consumerTasks = new Task[sliceCount];
        for (int i = 0; i < sliceCount; i++)
        {
            var idx = i;
            consumerTasks[idx] = Task.Run(() => slices[idx].Dispose());
        }
        await Task.WhenAll(consumerTasks);

        // Only producer ref remains — buffer still held
        rental.Buffer.Should().NotBeNull();

        // Producer drops ref → hits 0 → buffer returned
        rental.Dispose();
        rental.Buffer.Should().BeNull();
    }
    [Fact]
    public async Task AddRefAndDisposeInterleaved_NoBufferLeak()
    {
        for (int iter = 0; iter < 200; iter++)
        {
            var rental = new BufferRental();
            const int sliceCount = 50;
            var slices = new PacketSlice[sliceCount];

            // Producer: create slices and drop ref, concurrent with consumers
            var producer = Task.Run(() =>
            {
                for (int i = 0; i < sliceCount; i++)
                {
                    slices[i] = new PacketSlice(rental, rental.Buffer.AsMemory(i * 10, 10));
                    Thread.SpinWait(Random.Shared.Next(0, 5));
                }
                rental.Dispose();
            });

            // Consumer A: dispose even-indexed slices
            var consumerA = Task.Run(() =>
            {
                for (int i = 0; i < sliceCount; i += 2)
                {
                    SpinWait.SpinUntil(() => slices[i].Payload.Length > 0);
                    slices[i].Dispose();
                }
            });

            // Consumer B: dispose odd-indexed slices
            var consumerB = Task.Run(() =>
            {
                for (int i = 1; i < sliceCount; i += 2)
                {
                    SpinWait.SpinUntil(() => slices[i].Payload.Length > 0);
                    slices[i].Dispose();
                }
            });

            await Task.WhenAll(producer, consumerA, consumerB);
            rental.Buffer.Should().BeNull();
        }
    }

    [Fact]
    public void PhantomSlice_RaceToZero_InterlockedExchangeGuards()
    {
        // Simulate: AddRef already called (phantom slice being constructed),
        // but the slice reference is not yet stored. Meanwhile producer
        // and another consumer both dispose, hitting refCount=0.
        // The phantom is later disposed (refCount goes negative).
        // Interlocked.Exchange in Return() prevents double-free.

        // Start with refCount=2: 1 producer lease + 1 phantom slice
        var rental = new BufferRental(new byte[65536], 2);
        rental.Length = 100;

        // Producer drops ref: 2→1 (no return)
        rental.Dispose();
        rental.Buffer.Should().NotBeNull();

        // "Other consumer" disposes phantom: 1→0 → Return
        rental.Dispose();
        rental.Buffer.Should().BeNull();

        // "Later" the phantom slice is actually stored and disposed:
        // refCount 0→-1 → Return sees null → no-op
        rental.Dispose();
        rental.Buffer.Should().BeNull();
    }

    [Fact]
    public async Task Stress_AddRefAndDisposeTightRace_NoDoubleReturn()
    {
        var rental = new BufferRental();
        const int sliceCount = 200;
        var slices = new PacketSlice[sliceCount];

        // All threads race: no ordering, no signals
        var creator = Task.Run(() =>
        {
            for (int i = 0; i < sliceCount; i++)
            {
                slices[i] = new PacketSlice(rental, rental.Buffer.AsMemory(i * 10, 10));
            }
            rental.Dispose();
        });

        var disposerA = Task.Run(() =>
        {
            for (int i = 0; i < sliceCount; i += 2)
            {
                while (slices[i].Payload.Length == 0) Thread.SpinWait(1);
                slices[i].Dispose();
            }
        });

        var disposerB = Task.Run(() =>
        {
            for (int i = 1; i < sliceCount; i += 2)
            {
                while (slices[i].Payload.Length == 0) Thread.SpinWait(1);
                slices[i].Dispose();
            }
        });

        await Task.WhenAll(creator, disposerA, disposerB);
        rental.Buffer.Should().BeNull();
    }
}
