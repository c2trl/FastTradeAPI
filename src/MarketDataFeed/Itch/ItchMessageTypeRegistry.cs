using System.Collections.Frozen;

namespace MarketDataFeed.Itch;

/// <summary>
/// Maps ITCH message type bytes to full NATS subject strings.
/// All subjects pre-computed at construction; lookup is zero-alloc (frozen dictionary).
/// </summary>
public sealed class ItchMessageTypeRegistry
{
    private static readonly FrozenDictionary<byte, string> TypeToSuffix = new Dictionary<byte, string>
    {
        { (byte)'T', ".T" },
        { (byte)'R', ".R" },
        { (byte)'e', ".e" },
        { (byte)'m', ".m" },
        { (byte)'M', ".M" },
        { (byte)'L', ".L" },
        { (byte)'k', ".k" },
        { (byte)'S', ".S" },
        { (byte)'O', ".O" },
        { (byte)'l', ".l" },
        { (byte)'b', ".b" },
        { (byte)'Z', ".Z" },
        { (byte)'i', ".i" },
        { (byte)'I', ".I" },
        { (byte)'f', ".f" },
        { (byte)'J', ".J" },
        { (byte)'g', ".g" },
        { (byte)'Q', ".Q" },
        { (byte)'h', ".h" },
        { (byte)'G', ".G" },
    }.ToFrozenDictionary();

    private readonly FrozenDictionary<byte, string> _subjectByType;

    public ItchMessageTypeRegistry(string? stream)
    {
        var prefix = string.IsNullOrEmpty(stream) ? "itch-marketdata" : stream;

        // Pre-compute every subject once at construction
        var map = new Dictionary<byte, string>(TypeToSuffix.Count);
        foreach (var (typeByte, suffix) in TypeToSuffix)
            map[typeByte] = string.Concat(prefix, suffix);
        _subjectByType = map.ToFrozenDictionary();
    }

    /// <summary>Gets the full NATS subject for a type byte, or null if unknown. Zero-alloc.</summary>
    public string? GetSubject(byte typeByte)
    {
        _subjectByType.TryGetValue(typeByte, out var subject);
        return subject;
    }

    /// <summary>Returns true if the type byte is a known ITCH message type.</summary>
    public bool IsKnownType(byte typeByte) => _subjectByType.ContainsKey(typeByte);
}
