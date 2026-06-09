namespace MarketDataFeed.SoupBinTCP;

/// <summary>
/// Pre-computed NATS subjects per ITCH message type. Zero alloc in hot path.
/// Lookup via switch compiles to jump table — faster than Dictionary for 19 entries.
/// All types from SET CONNECT ITCH Spec v1.10.
/// </summary>
internal sealed class ItchSubjects
{
    // Time Messages
    public readonly string Seconds;             // 'T'

    // Reference Data Messages
    public readonly string OrderBookDirectory;  // 'R'
    public readonly string ExchangeDirectory;   // 'e'
    public readonly string MarketDirectory;     // 'm'
    public readonly string ComboLegDirectory;   // 'M'
    public readonly string TickSizeTable;       // 'L'
    public readonly string PriceLimit;          // 'k'

    // Event and State Change Messages
    public readonly string SystemEvent;         // 'S'
    public readonly string OrderBookState;      // 'O'
    public readonly string HaltInfo;            // 'l'

    // Price Messages
    public readonly string MarketByPrice;       // 'b'
    public readonly string EquilibriumPrice;    // 'Z'
    public readonly string TradeTicker;         // 'i'
    public readonly string TradeStatistics;     // 'I'
    public readonly string Inav;                // 'f'
    public readonly string IndexPrice;          // 'J'
    public readonly string MarketStatistic;     // 'g'
    public readonly string ReferencePrice;      // 'Q'
    public readonly string OpenInterest;        // 'h'

    // Glimpse
    public readonly string EndOfSnapshot;       // 'G'

    public readonly string Unknown;

    public ItchSubjects(string stream)
    {
        Seconds           = $"{stream}.T";
        OrderBookDirectory = $"{stream}.R";
        ExchangeDirectory   = $"{stream}.e";
        MarketDirectory     = $"{stream}.m";
        ComboLegDirectory   = $"{stream}.M";
        TickSizeTable       = $"{stream}.L";
        PriceLimit          = $"{stream}.k";
        SystemEvent         = $"{stream}.S";
        OrderBookState      = $"{stream}.O";
        HaltInfo            = $"{stream}.l";
        MarketByPrice       = $"{stream}.b";
        EquilibriumPrice    = $"{stream}.Z";
        TradeTicker         = $"{stream}.i";
        TradeStatistics     = $"{stream}.I";
        Inav                = $"{stream}.f";
        IndexPrice          = $"{stream}.J";
        MarketStatistic     = $"{stream}.g";
        ReferencePrice      = $"{stream}.Q";
        OpenInterest        = $"{stream}.h";
        EndOfSnapshot       = $"{stream}.G";
        Unknown             = $"{stream}.UNKNOWN";
    }

    /// <summary>
    /// Resolve subject for an ITCH message type byte. Returns null for unknown types.
    /// Switch on byte — JIT compiles to jump table, zero alloc, no bounds check.
    /// </summary>
    public string? Resolve(byte msgType) => msgType switch
    {
        // Time
        (byte)'T' => Seconds,
        // Reference Data
        (byte)'R' => OrderBookDirectory,
        (byte)'e' => ExchangeDirectory,
        (byte)'m' => MarketDirectory,
        (byte)'M' => ComboLegDirectory,
        (byte)'L' => TickSizeTable,
        (byte)'k' => PriceLimit,
        // Event and State
        (byte)'S' => SystemEvent,
        (byte)'O' => OrderBookState,
        (byte)'l' => HaltInfo,
        // Price
        (byte)'b' => MarketByPrice,
        (byte)'Z' => EquilibriumPrice,
        (byte)'i' => TradeTicker,
        (byte)'I' => TradeStatistics,
        (byte)'f' => Inav,
        (byte)'J' => IndexPrice,
        (byte)'g' => MarketStatistic,
        (byte)'Q' => ReferencePrice,
        (byte)'h' => OpenInterest,
        // Glimpse
        (byte)'G' => EndOfSnapshot,
        // Unknown
        _         => null,
    };
}
