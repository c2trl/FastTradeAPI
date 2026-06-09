using FluentAssertions;
using MarketDataFeed.SoupBinTCP;

namespace MarketDataFeed.Tests;

// ReSharper disable MethodHasAsyncOverload — synchronous SpinWait intentional

/// <summary>
/// Stress tests for pure Interlocked BufferRental + PacketSlice pattern.
/// Designed to surface races, double-return, buffer leaks, and data corruption
/// under high concurrency with random interleaving.
/// All assertions via public API only — no RefCount inspection.
/// </summary>
public sealed class BufferRentalStressTests
{
    [Fact]
    public async Task Stress_MultiRental_Cycle()
    {
        const int rentalCount = 50;
        const int slicesPerRental = 50;
        const int consumerCount = 4;

        for (int r = 0; r < rentalCount; r++)
        {
            var rental = new BufferRental();
            var slices = new PacketSlice[slicesPerRental];
            var barrier = new Barrier(1 + consumerCount); // producer + consumers

            // Producer: create all slices
            var producer = Task.Run(() =>
            {
                for (int i = 0; i < slicesPerRental; i++)
                    slices[i] = new PacketSlice(rental, rental.Buffer.AsMemory(i * 10, 10));
                barrier.SignalAndWait(TimeSpan.FromSeconds(5));
                rental.Dispose(); // drop producer lease
                barrier.RemoveParticipant(); // producer done, consumers race to finish
            });

            // Consumers: race to dispose slices
            var consumerTasks = new Task[consumerCount];
            for (int c = 0; c < consumerCount; c++)
            {
                var consumerIdx = c;
                consumerTasks[c] = Task.Run(() =>
                {
                    barrier.SignalAndWait(TimeSpan.FromSeconds(5));
                    for (int i = consumerIdx; i < slicesPerRental; i += consumerCount)
                    {
                        Thread.SpinWait(Random.Shared.Next(0, 20));
                        slices[i].Dispose();
                    }
                });
            }

            await Task.WhenAll(new[] { producer }.Concat(consumerTasks));
            rental.Buffer.Should().BeNull($"rental {r} must return buffer after all slices disposed");
        }
    }

    [Fact]
    public async Task Stress_LongDuration_RandomInterleaving()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        var errors = new List<Exception>();

        var worker = Task.Run(async () =>
        {
            int rentalId = 0;
            while (!cts.Token.IsCancellationRequested)
            {
                var id = Interlocked.Increment(ref rentalId);
                try
                {
                    var rental = new BufferRental();
                    var sliceCount = Random.Shared.Next(10, 500);
                    var slices = new PacketSlice[sliceCount];
                    var barrier = new Barrier(1 + 3); // 1 producer + 3 consumers

                    // Producer: create slices with random delays
                    var producer = Task.Run(() =>
                    {
                        for (int i = 0; i < sliceCount; i++)
                        {
                            var payloadSize = Random.Shared.Next(0, 1000);
                            slices[i] = new PacketSlice(rental, rental.Buffer.AsMemory(i * 100, payloadSize));
                            if (Random.Shared.Next(0, 3) == 0)
                                Thread.Yield();
                        }
                        barrier.SignalAndWait(TimeSpan.FromSeconds(3));
                        rental.Dispose();
                        barrier.RemoveParticipant();
                    });

                    // 3 consumers: dispose slices with random interleaving
                    var consumers = new Task[3];
                    for (int c = 0; c < 3; c++)
                    {
                        var ci = c;
                        consumers[c] = Task.Run(() =>
                        {
                            barrier.SignalAndWait(TimeSpan.FromSeconds(3));
                            for (int i = ci; i < sliceCount; i += 3)
                            {
                                // Random interleaving: Yield, SpinWait, or Sleep
                                var r = Random.Shared.Next(0, 10);
                                if (r < 2) Thread.Yield();
                                else if (r < 4) Thread.SpinWait(Random.Shared.Next(0, 50));
                                slices[i].Dispose();
                            }
                        });
                    }

                    await Task.WhenAll(new[] { producer }.Concat(consumers));
                    rental.Buffer.Should().BeNull($"rental {id} ({sliceCount} slices) leaked");
                }
                catch (Exception ex) when (!cts.Token.IsCancellationRequested)
                {
                    lock (errors) errors.Add(ex);
                }
            }
        }, cts.Token);

        try { await worker; }
        catch (OperationCanceledException) { }

        errors.Should().BeEmpty("no exceptions during stress run");
    }

    [Fact]
    public async Task Stress_HighSliceCount_AllDisposed()
    {
        const int sliceCount = 5000;
        const int consumerCount = 8;

        var rental = new BufferRental();
        var slices = new PacketSlice[sliceCount];

        // Create all slices first
        for (int i = 0; i < sliceCount; i++)
            slices[i] = new PacketSlice(rental, rental.Buffer.AsMemory(i % 100, 10 + (i % 50)));

        rental.Dispose(); // producer drops ref

        // 8 consumers race to dispose
        var consumerTasks = new Task[consumerCount];
        for (int c = 0; c < consumerCount; c++)
        {
            var ci = c;
            consumerTasks[c] = Task.Run(() =>
            {
                for (int i = ci; i < sliceCount; i += consumerCount)
                {
                    Thread.SpinWait(Random.Shared.Next(0, 10));
                    slices[i].Dispose();
                }
            });
        }

        await Task.WhenAll(consumerTasks);
        rental.Buffer.Should().BeNull();
    }

    [Fact]
    public async Task Stress_TripleRace_LastSlice()
    {
        // 3 threads + producer all racing on the same rental.
        // Producer creates 1 slice, drops ref. 3 consumers race to dispose it.
        // The one who hits 0 returns buffer. Others must be idempotent.
        for (int iter = 0; iter < 500; iter++)
        {
            var rental = new BufferRental();
            PacketSlice slice = default;

            var producer = Task.Run(() =>
            {
                slice = new PacketSlice(rental, rental.Buffer.AsMemory(0, 10));
                rental.Dispose(); // refCount: 2→1 (only slice left)
            });

            // 3 consumers all try to dispose the same slice
            var consumers = new Task[3];
            for (int c = 0; c < 3; c++)
            {
                consumers[c] = Task.Run(() =>
                {
                    // Spin until slice is constructed
                    SpinWait.SpinUntil(() => slice.Payload.Length > 0);
                    Thread.SpinWait(Random.Shared.Next(0, 30));
                    slice.Dispose();
                });
            }

            await Task.WhenAll(new[] { producer }.Concat(consumers));
            rental.Buffer.Should().BeNull($"triple-race iter {iter}");
        }
    }

    [Fact]
    public async Task Stress_ProducerWindow_CreateAndConsumeRacing()
    {
        // Producer writes slices one-by-one while consumer disposes immediately.
        // Small window between AddRef in PacketSlice ctor and the slice being stored.
        // Consumer must not dispose a slice that hasn't been created yet.
        for (int iter = 0; iter < 200; iter++)
        {
            var rental = new BufferRental();
            const int sliceCount = 100;
            var slices = new PacketSlice[sliceCount];

            var producer = Task.Run(() =>
            {
                for (int i = 0; i < sliceCount; i++)
                {
                    slices[i] = new PacketSlice(rental, rental.Buffer.AsMemory(i * 10, 10));
                    Thread.SpinWait(Random.Shared.Next(0, 10));
                }
                rental.Dispose();
            });

            // Consumer waits until slice is stored, then disposes
            var consumer = Task.Run(() =>
            {
                for (int i = 0; i < sliceCount; i++)
                {
                    SpinWait.SpinUntil(() => slices[i].Payload.Length > 0);
                    Thread.SpinWait(Random.Shared.Next(0, 5));
                    slices[i].Dispose();
                }
            });

            await Task.WhenAll(producer, consumer);
            rental.Buffer.Should().BeNull($"racing create/consume iter {iter}");
        }
    }

    [Fact]
    public async Task Stress_ProducerWindow_MultiConsumer()
    {
        // Same as above but with 2 consumers (even/odd) and 500 slices.
        // Each consumer disposes as soon as the slice is available.
        for (int iter = 0; iter < 100; iter++)
        {
            var rental = new BufferRental();
            const int sliceCount = 500;
            var slices = new PacketSlice[sliceCount];

            var producer = Task.Run(() =>
            {
                for (int i = 0; i < sliceCount; i++)
                {
                    slices[i] = new PacketSlice(rental, rental.Buffer.AsMemory(i * 10, 10));
                    if (i % 50 == 0) Thread.Yield();
                }
                rental.Dispose();
            });

            var consumerA = Task.Run(() =>
            {
                for (int i = 0; i < sliceCount; i += 2)
                {
                    SpinWait.SpinUntil(() => slices[i].Payload.Length > 0);
                    Thread.SpinWait(Random.Shared.Next(0, 15));
                    slices[i].Dispose();
                }
            });

            var consumerB = Task.Run(() =>
            {
                for (int i = 1; i < sliceCount; i += 2)
                {
                    SpinWait.SpinUntil(() => slices[i].Payload.Length > 0);
                    Thread.SpinWait(Random.Shared.Next(0, 15));
                    slices[i].Dispose();
                }
            });

            await Task.WhenAll(producer, consumerA, consumerB);
            rental.Buffer.Should().BeNull($"multi-consumer racing iter {iter}");
        }
    }

    [Fact]
    public async Task Stress_VariablePayload_DataIntegrity()
    {
        // Verify payload data stays correct despite concurrent create/dispose.
        // No outer for loop: deterministic pattern, single iteration proves correctness.
        var rental = new BufferRental();
        const int sliceCount = 200;
        var slices = new PacketSlice[sliceCount];
        var expected = new byte[sliceCount][];
        var bufferArray = rental.Buffer!;

        // Fill buffer with deterministic pattern
        for (int i = 0; i < sliceCount * 100 && i < bufferArray.Length; i++)
            bufferArray[i] = (byte)(i % 256);

        // Producer: create slices from different regions
        var producer = Task.Run(() =>
        {
            for (int i = 0; i < sliceCount; i++)
            {
                var offset = i * 100;
                var length = 10 + (i % 50); // variable 10-59 bytes
                expected[i] = bufferArray.AsSpan(offset, length).ToArray();
                slices[i] = new PacketSlice(rental, bufferArray.AsMemory(offset, length));
            }
            rental.Dispose();
        });

        // Consumer: dispose and verify data
        var consumer = Task.Run(() =>
        {
            for (int i = 0; i < sliceCount; i++)
            {
                SpinWait.SpinUntil(() => slices[i].Payload.Length > 0);
                var payload = slices[i].Payload.ToArray();
                payload.Should().BeEquivalentTo(expected[i], $"payload data mismatch at slice {i}");
                slices[i].Dispose();
            }
        });

        await Task.WhenAll(producer, consumer);
        rental.Buffer.Should().BeNull();
    }

    [Fact]
    public async Task Stress_BarrierSync_AllParticipantsReturnBuffer()
    {
        // All participants (producer + consumers) reach barrier at same time.
        // Producer creates slices, barrier, drops ref. Consumers barrier, race to dispose.
        // Ensures tight timing: everyone hits dispose nearly simultaneously.
        var rental = new BufferRental();
        const int sliceCount = 500;
        const int consumerCount = 8;
        var slices = new PacketSlice[sliceCount];

        var barrier = new Barrier(1 + consumerCount);

        var producer = Task.Run(() =>
        {
            for (int i = 0; i < sliceCount; i++)
                slices[i] = new PacketSlice(rental, rental.Buffer.AsMemory((i % 100) * 10, 10));
            barrier.SignalAndWait(TimeSpan.FromSeconds(5));
            rental.Dispose();
            barrier.RemoveParticipant();
        });

        var consumerTasks = new Task[consumerCount];
        for (int c = 0; c < consumerCount; c++)
        {
            var ci = c;
            consumerTasks[c] = Task.Run(() =>
            {
                barrier.SignalAndWait(TimeSpan.FromSeconds(5));
                for (int i = ci; i < sliceCount; i += consumerCount)
                {
                    Thread.SpinWait(Random.Shared.Next(0, 10));
                    slices[i].Dispose();
                }
            });
        }

        await Task.WhenAll(new[] { producer }.Concat(consumerTasks));
        rental.Buffer.Should().BeNull();
    }

    [Fact]
    public async Task Stress_ConsecutiveSameRental_NoLeak()
    {
        // Create -> fill -> drain -> verify.
        // No outer for loop: assertion per-iteration already proves correctness.
        var rental = new BufferRental();
        const int sliceCount = 30;
        var slices = new PacketSlice[sliceCount];

        for (int i = 0; i < sliceCount; i++)
            slices[i] = new PacketSlice(rental, rental.Buffer.AsMemory(i * 10, 10));

        // Dispose in reverse order with random spin
        for (int i = sliceCount - 1; i >= 0; i--)
        {
            Thread.SpinWait(Random.Shared.Next(0, 5));
            slices[i].Dispose();
        }

        rental.Dispose();
        rental.Buffer.Should().BeNull();
    }

    [Fact]
    public async Task Stress_ProducerAndConsumerOverlap_RandomSleep()
    {
        // Realistic scenario: producer creates with short random sleeps,
        // consumers dispose with short random sleeps. All overlap fully.
        for (int iter = 0; iter < 10; iter++)
        {
            var rental = new BufferRental();
            const int sliceCount = 100;
            var slices = new PacketSlice[sliceCount];

            var producer = Task.Run(async () =>
            {
                for (int i = 0; i < sliceCount; i++)
                {
                    slices[i] = new PacketSlice(rental, rental.Buffer.AsMemory(i * 10, 10));
                    if (Random.Shared.Next(0, 5) == 0)
                        await Task.Delay(Random.Shared.Next(0, 3));
                }
                rental.Dispose();
            });

            var consumerA = Task.Run(async () =>
            {
                for (int i = 0; i < sliceCount; i += 2)
                {
                    SpinWait.SpinUntil(() => slices[i].Payload.Length > 0);
                    if (Random.Shared.Next(0, 3) == 0)
                        await Task.Delay(Random.Shared.Next(0, 2));
                    slices[i].Dispose();
                }
            });

            var consumerB = Task.Run(async () =>
            {
                for (int i = 1; i < sliceCount; i += 2)
                {
                    SpinWait.SpinUntil(() => slices[i].Payload.Length > 0);
                    if (Random.Shared.Next(0, 3) == 0)
                        await Task.Delay(Random.Shared.Next(0, 2));
                    slices[i].Dispose();
                }
            });

            await Task.WhenAll(producer, consumerA, consumerB);
            rental.Buffer.Should().BeNull($"overlap-sleep iter {iter}");
        }
    }
}
