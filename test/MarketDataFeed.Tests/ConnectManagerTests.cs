using System.Threading;
using System.Threading.Channels;
using FluentAssertions;
using MarketDataFeed.SoupBinTCP;
namespace MarketDataFeed.Tests;

public sealed class ConnectManagerTests
{
    public record ConnectionAttempt(string Type, long Seq);

    private sealed class TestConnectManager : ConnectManager
    {
        public List<ConnectionAttempt> Attempts { get; } = new();
        public long GlimpseSeq { get; set; } = 100;
        public int GlimpseFailCount { get; set; }
        public int MdfFailCount { get; set; }
        public Func<int, bool>? GlimpseFailFilter { get; set; }
        public Func<int, bool>? MdfFailFilter { get; set; }
        /// <summary>If true, MdfDr fails with login rejected ('J') instead of socket error.</summary>
        public bool MdfDrRejectsLogin { get; set; }

        public TestConnectManager(Options options, ChannelWriter<PacketSlice> writer)
            : base(options, writer) { }

        protected override Task<(bool ok, long seq)> TryConnect(
            SoupBinTcpEndpoint ep, string user, string pass,
            long startSeq, CancellationToken ct)
        {
            var type = startSeq == 1 ? "Glimpse" : "MDF";
            Attempts.Add(new ConnectionAttempt(type, startSeq));

            if (startSeq == 1)
            {
                if (GlimpseFailFilter is not null && GlimpseFailFilter(GlimpseFailCount))
                {
                    GlimpseFailCount++;
                    return Task.FromResult((false, 0L));
                }
                return Task.FromResult((true, GlimpseSeq));
            }

            // MDF: derive index from port to check DR rejects
            var idx = ep.Port - 16000;
            if (MdfFailFilter is not null && MdfFailFilter(MdfFailCount))
            {
                MdfFailCount++;
                return Task.FromResult((false, startSeq));
            }
            if (idx == 1 && MdfDrRejectsLogin)
                return Task.FromResult((false, startSeq));

            return Task.FromResult((true, startSeq));
        }
    }

    private static Options MakeOptions(int glimpseCount = 2, int mdfCount = 2, int delayMs = 1)
    {
        var opts = new Options
        {
            NatsUrl = "nats://localhost:4222",
            NatsStream = "itch-marketdata",
            SocketBufferSize = 4 * 1024 * 1024,
            PacketBufferSize = 65536,
            ReconnectDelayMs = delayMs,
            NatsStorageType = "File",
            NatsReplicas = 1,
            GlimpseUser = "u",
            GlimpsePass = "p",
            MdfUser = "u",
            MdfPass = "p",
        };
        for (int i = 0; i < glimpseCount; i++)
            opts.GlimpseEndpoints.Add(new SoupBinTcpEndpoint($"glimpse-{i}.test", 15000 + i));
        for (int i = 0; i < mdfCount; i++)
            opts.MdfEndpoints.Add(new SoupBinTcpEndpoint($"mdf-{i}.test", 16000 + i));
        return opts;
    }

    private static (ChannelWriter<PacketSlice> Writer, CancellationTokenSource Cts) CreateChannelAndCts()
    {
        var channel = Channel.CreateBounded<PacketSlice>(new BoundedChannelOptions(1000)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = true
        });
        return (channel.Writer, new CancellationTokenSource(TimeSpan.FromSeconds(5)));
    }

    // --- Happy path ---

    [Fact]
    public async Task GlimpseMainOk_MdfMainOk_Returns()
    {
        var opts = MakeOptions();
        var (writer, cts) = CreateChannelAndCts();
        var cm = new TestConnectManager(opts, writer);

        await cm.RunAsync(cts.Token);

        cm.Attempts.Should().HaveCount(2);
        cm.Attempts[0].Should().Be(new ConnectionAttempt("Glimpse", 1));
        cm.Attempts[1].Should().Be(new ConnectionAttempt("MDF", 100));
    }

    // --- Glimpse DR fallback ---

    [Fact]
    public async Task GlimpseMainFails_GlimpseDrOk_MdfMainOk()
    {
        var opts = MakeOptions();
        var (writer, cts) = CreateChannelAndCts();
        var cm = new TestConnectManager(opts, writer)
        {
            GlimpseFailFilter = i => i == 0 // only first attempt fails
        };

        await cm.RunAsync(cts.Token);

        cm.Attempts.Should().HaveCount(3);
        cm.Attempts[0].Should().Be(new ConnectionAttempt("Glimpse", 1));
        cm.Attempts[1].Should().Be(new ConnectionAttempt("Glimpse", 1));
        cm.Attempts[2].Should().Be(new ConnectionAttempt("MDF", 100));
    }

    [Fact]
    public async Task BothGlimpseFail_DelayThenGlimpseOk_MdfOk()
    {
        var opts = MakeOptions(delayMs: 1);
        var (writer, cts) = CreateChannelAndCts();
        var cm = new TestConnectManager(opts, writer)
        {
            GlimpseFailFilter = i => i < 2, // first 2 glimpses fail (main+dr)
            GlimpseSeq = 200
        };

        await cm.RunAsync(cts.Token);

        // Glimpse[0] fail, Glimpse[1] fail, delay, Glimpse[0] ok, MDF[0] ok
        cm.Attempts.Should().HaveCount(4);
        cm.Attempts[0].Should().Be(new ConnectionAttempt("Glimpse", 1));
        cm.Attempts[1].Should().Be(new ConnectionAttempt("Glimpse", 1));
        cm.Attempts[2].Should().Be(new ConnectionAttempt("Glimpse", 1)); // retry after delay
        cm.Attempts[3].Should().Be(new ConnectionAttempt("MDF", 200));
    }

    // --- MDF DR fallback ---

    [Fact]
    public async Task MdfMainFails_MdfDrOk_Returns()
    {
        var opts = MakeOptions();
        var (writer, cts) = CreateChannelAndCts();
        var cm = new TestConnectManager(opts, writer)
        {
            MdfFailFilter = i => i == 0 // only first MDF attempt fails (main)
        };

        await cm.RunAsync(cts.Token);

        cm.Attempts.Should().HaveCount(3);
        cm.Attempts[0].Should().Be(new ConnectionAttempt("Glimpse", 1));
        cm.Attempts[1].Should().Be(new ConnectionAttempt("MDF", 100));
        cm.Attempts[2].Should().Be(new ConnectionAttempt("MDF", 100));
    }

    [Fact]
    public async Task MdfMainFails_MdfDrFailsSocket_GlimpseRetry()
    {
        var opts = MakeOptions();
        var (writer, cts) = CreateChannelAndCts();
        var cm = new TestConnectManager(opts, writer)
        {
            // Fail first 2 MDF calls (main+dr on first cycle), succeed on 3rd
            MdfFailFilter = i => i < 2,
            GlimpseSeq = 300
        };

        await cm.RunAsync(cts.Token);

        // Glimpse[0] ok(seq=300) → MDF[0](seq=300) fail → MDF[1](seq=300) fail
        //   → seq=0 → Glimpse[0] ok(seq=300) → MDF[0](seq=300) succeed
        cm.Attempts.Should().HaveCount(5);
        cm.Attempts[0].Should().Be(new ConnectionAttempt("Glimpse", 1));
        cm.Attempts[1].Should().Be(new ConnectionAttempt("MDF", 300));
        cm.Attempts[2].Should().Be(new ConnectionAttempt("MDF", 300));
        cm.Attempts[3].Should().Be(new ConnectionAttempt("Glimpse", 1));
        cm.Attempts[4].Should().Be(new ConnectionAttempt("MDF", 300));
    }

    [Fact]
    public async Task MdfMainFails_MdfDrRejectsLogin_SeqResetToZero_GlimpseRetry()
    {
        var opts = MakeOptions();
        var (writer, cts) = CreateChannelAndCts();
        var cm = new TestConnectManager(opts, writer)
        {
            MdfFailFilter = i => i == 0, // MDF[0] fails (socket), MDF[1] fails via MdfDrRejectsLogin
            MdfDrRejectsLogin = true,
            GlimpseSeq = 500
        };

        await cm.RunAsync(cts.Token);

        // Glimpse[0] ok(seq=500) → MDF[0](seq=500) fail → MDF[1](seq=500) rejects 'J'
        //   → seq=0 → Glimpse[0] ok(seq=500) → MDF[0](seq=500) succeed
        cm.Attempts.Should().HaveCount(5);
        cm.Attempts[0].Should().Be(new ConnectionAttempt("Glimpse", 1));
        cm.Attempts[1].Should().Be(new ConnectionAttempt("MDF", 500));
        cm.Attempts[2].Should().Be(new ConnectionAttempt("MDF", 500));
        cm.Attempts[3].Should().Be(new ConnectionAttempt("Glimpse", 1));
        cm.Attempts[4].Should().Be(new ConnectionAttempt("MDF", 500));
    }

    // --- Single endpoint (no DR) ---

    [Fact]
    public async Task SingleGlimpseEndpoint_NoDr_RetriesOnFail()
    {
        var opts = MakeOptions(glimpseCount: 1, mdfCount: 1, delayMs: 1);
        var (writer, cts) = CreateChannelAndCts();
        var cm = new TestConnectManager(opts, writer)
        {
            GlimpseFailFilter = i => i == 0, // first fail, second succeed
        };

        await cm.RunAsync(cts.Token);

        // Glimpse[0] fail → glimpseIdx=1 >= count→ delay → Glimpse[0] ok → MDF[0] ok
        cm.Attempts.Should().HaveCount(3);
        cm.Attempts[0].Should().Be(new ConnectionAttempt("Glimpse", 1));
        cm.Attempts[1].Should().Be(new ConnectionAttempt("Glimpse", 1)); // retry after delay
        cm.Attempts[2].Should().Be(new ConnectionAttempt("MDF", 100));
    }

    [Fact]
    public async Task SingleMdfEndpoint_NoDr_FallbackToGlimpse()
    {
        var opts = MakeOptions(glimpseCount: 1, mdfCount: 1);
        var (writer, cts) = CreateChannelAndCts();
        var cm = new TestConnectManager(opts, writer)
        {
            // Fail first MDF call, succeed on 2nd (after re-glimpse)
            MdfFailFilter = i => i == 0,
        };

        await cm.RunAsync(cts.Token);

        // Glimpse[0] ok → MDF[0] fail → mdfIdx=1 >= count → seq=0, glimpse[0] ok → MDF[0] ok
        cm.Attempts.Should().HaveCount(4);
        cm.Attempts[0].Should().Be(new ConnectionAttempt("Glimpse", 1));
        cm.Attempts[1].Should().Be(new ConnectionAttempt("MDF", 100));
        cm.Attempts[2].Should().Be(new ConnectionAttempt("Glimpse", 1));
        cm.Attempts[3].Should().Be(new ConnectionAttempt("MDF", 100));
    }

    [Fact]
    public void EmptyGlimpseEndpoints_Throws()
    {
        var opts = MakeOptions(glimpseCount: 0, mdfCount: 1);
        var (writer, _) = CreateChannelAndCts();

        var act = () => new TestConnectManager(opts, writer);
        act.Should().Throw<InvalidOperationException>()
            .WithMessage("No Glimpse endpoints configured");
    }

    [Fact]
    public void EmptyMdfEndpoints_Throws()
    {
        var opts = MakeOptions(glimpseCount: 1, mdfCount: 0);
        var (writer, _) = CreateChannelAndCts();

        var act = () => new TestConnectManager(opts, writer);
        act.Should().Throw<InvalidOperationException>()
            .WithMessage("No MDF endpoints configured");
    }
}
