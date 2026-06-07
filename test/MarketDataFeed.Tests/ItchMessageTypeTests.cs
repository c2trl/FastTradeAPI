namespace FastTrade.MarketDataFeed.Tests;

public class ItchMessageTypeTests
{
    [Test]
    public async Task TryGet_KnownTypes_ReturnsTrue()
    {
        // Spot-check a few known types
        await Assert.That(ItchMessageType.TryGet((byte)'T', out var t)).IsTrue();
        await Assert.That(t.Type).IsEqualTo((byte)'T');
        await Assert.That(t.SubjectSuffix).IsEqualTo(".T");

        await Assert.That(ItchMessageType.TryGet((byte)'R', out var r)).IsTrue();
        await Assert.That(r.SubjectSuffix).IsEqualTo(".R");

        await Assert.That(ItchMessageType.TryGet((byte)'G', out var g)).IsTrue();
        await Assert.That(g.SubjectSuffix).IsEqualTo(".G");
    }

    [Test]
    public async Task TryGet_AllKnownTypes()
    {
        byte[] known = [(byte)'T', (byte)'R', (byte)'e', (byte)'m', (byte)'M',
                        (byte)'L', (byte)'k', (byte)'S', (byte)'O', (byte)'l',
                        (byte)'b', (byte)'Z', (byte)'i', (byte)'I', (byte)'f',
                        (byte)'J', (byte)'g', (byte)'Q', (byte)'h', (byte)'G'];

        foreach (byte type in known)
        {
            bool found = ItchMessageType.TryGet(type, out var msg);
            await Assert.That(found).IsTrue();
            await Assert.That(msg.Type).IsEqualTo(type);
        }
    }

    [Test]
    public async Task TryGet_UnknownType_ReturnsFalse()
    {
        await Assert.That(ItchMessageType.TryGet(0x00, out _)).IsFalse();
        await Assert.That(ItchMessageType.TryGet(0xFF, out _)).IsFalse();
        await Assert.That(ItchMessageType.TryGet((byte)'X', out _)).IsFalse();
    }

    [Test]
    public async Task StaticFields_HaveCorrectType()
    {
        await Assert.That(ItchMessageType.T.Type).IsEqualTo((byte)'T');
        await Assert.That(ItchMessageType.EndOfSnapshot.Type).IsEqualTo((byte)'G');
        await Assert.That(ItchMessageType.S.Type).IsEqualTo((byte)'S');
    }
}
