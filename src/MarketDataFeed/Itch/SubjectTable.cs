namespace FastTrade.MarketDataFeed.Itch;

/// <summary>
/// NATS subject resolver for ITCH message types.
/// Each subject is pre-computed once at construction; lookup is a JIT jump table.
/// Names per SET ITCH spec v1.10 "Message Type per Gateway" table.
/// </summary>
internal sealed class SubjectTable
{
    private readonly string _seconds;
    private readonly string _orderBookDir;
    private readonly string _exchangeDir;
    private readonly string _marketDir;
    private readonly string _comboOBLegDir;
    private readonly string _tickSizeTable;
    private readonly string _priceLimit;
    private readonly string _systemEvent;
    private readonly string _orderBookState;
    private readonly string _haltInfo;
    private readonly string _marketByPrice;
    private readonly string _equilibriumPrice;
    private readonly string _tradeTicker;
    private readonly string _tradeStatistics;
    private readonly string _iNAV;
    private readonly string _indexPrice;
    private readonly string _marketStatistics;
    private readonly string _referencePrice;
    private readonly string _openInterest;
    private readonly string _endOfSnapshot;

    public SubjectTable(string stream)
    {
        _seconds = stream + ".T";
        _orderBookDir = stream + ".R";
        _exchangeDir = stream + ".e";
        _marketDir = stream + ".m";
        _comboOBLegDir = stream + ".M";
        _tickSizeTable = stream + ".L";
        _priceLimit = stream + ".k";
        _systemEvent = stream + ".S";
        _orderBookState = stream + ".O";
        _haltInfo = stream + ".l";
        _marketByPrice = stream + ".b";
        _equilibriumPrice = stream + ".Z";
        _tradeTicker = stream + ".i";
        _tradeStatistics = stream + ".I";
        _iNAV = stream + ".f";
        _indexPrice = stream + ".J";
        _marketStatistics = stream + ".g";
        _referencePrice = stream + ".Q";
        _openInterest = stream + ".h";
        _endOfSnapshot = stream + ".G";
    }

    public string? GetSubject(byte type) => type switch
    {
        (byte)'T' => _seconds,
        (byte)'R' => _orderBookDir,
        (byte)'e' => _exchangeDir,
        (byte)'m' => _marketDir,
        (byte)'M' => _comboOBLegDir,
        (byte)'L' => _tickSizeTable,
        (byte)'k' => _priceLimit,
        (byte)'S' => _systemEvent,
        (byte)'O' => _orderBookState,
        (byte)'l' => _haltInfo,
        (byte)'b' => _marketByPrice,
        (byte)'Z' => _equilibriumPrice,
        (byte)'i' => _tradeTicker,
        (byte)'I' => _tradeStatistics,
        (byte)'f' => _iNAV,
        (byte)'J' => _indexPrice,
        (byte)'g' => _marketStatistics,
        (byte)'Q' => _referencePrice,
        (byte)'h' => _openInterest,
        (byte)'G' => _endOfSnapshot,
        _ => null,
    };
}
