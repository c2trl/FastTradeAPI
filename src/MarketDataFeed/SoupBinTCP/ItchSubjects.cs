namespace MarketDataFeed.SoupBinTCP;

/// <summary>
/// Pre-computed NATS subjects per ITCH message type. Zero alloc in hot path.
/// Lookup is a dense string?[256] indexed by the type byte: single load, JIT elides the
/// bounds check (byte index, length 256). ~3x faster than a switch jump table for these
/// sparse, wide-ranging type bytes (benchmarked: ItchSubjectResolveBench).
/// All types from SET CONNECT ITCH Spec v1.10.
/// </summary>
internal sealed class ItchSubjects
{
    private readonly string?[] _table = new string?[256];

    public ItchSubjects(string stream)
    {
        // Time Messages
        _table['T'] = $"{stream}.T";   // Seconds

        // Reference Data Messages
        _table['R'] = $"{stream}.R";   // OrderBookDirectory
        _table['e'] = $"{stream}.e";   // ExchangeDirectory
        _table['m'] = $"{stream}.m";   // MarketDirectory
        _table['M'] = $"{stream}.M";   // ComboLegDirectory
        _table['L'] = $"{stream}.L";   // TickSizeTable
        _table['k'] = $"{stream}.k";   // PriceLimit

        // Event and State Change Messages
        _table['S'] = $"{stream}.S";   // SystemEvent
        _table['O'] = $"{stream}.O";   // OrderBookState
        _table['l'] = $"{stream}.l";   // HaltInfo

        // Price Messages
        _table['b'] = $"{stream}.b";   // MarketByPrice
        _table['Z'] = $"{stream}.Z";   // EquilibriumPrice
        _table['i'] = $"{stream}.i";   // TradeTicker
        _table['I'] = $"{stream}.I";   // TradeStatistics
        _table['f'] = $"{stream}.f";   // Inav
        _table['J'] = $"{stream}.J";   // IndexPrice
        _table['g'] = $"{stream}.g";   // MarketStatistic
        _table['Q'] = $"{stream}.Q";   // ReferencePrice
        _table['h'] = $"{stream}.h";   // OpenInterest

        // Glimpse
        _table['G'] = $"{stream}.G";   // EndOfSnapshot
    }

    /// <summary>
    /// Resolve subject for an ITCH message type byte. Returns null for unknown types.
    /// Single array load; bounds check elided (byte index into length-256 table).
    /// </summary>
    public string? Resolve(byte msgType) => _table[msgType];
}
