namespace FastTrade.MarketDataFeed;

/// <summary>ITCH message type byte with its NATS subject suffix.</summary>
internal readonly record struct ItchMessageType(byte Type, string SubjectSuffix)
{
    public static readonly ItchMessageType T = new((byte)'T', ".T");
    public static readonly ItchMessageType R = new((byte)'R', ".R");
    public static readonly ItchMessageType E = new((byte)'e', ".e");
    public static readonly ItchMessageType M = new((byte)'m', ".m");
    public static readonly ItchMessageType BigM = new((byte)'M', ".M");
    public static readonly ItchMessageType L = new((byte)'L', ".L");
    public static readonly ItchMessageType K = new((byte)'k', ".k");
    public static readonly ItchMessageType S = new((byte)'S', ".S");
    public static readonly ItchMessageType O = new((byte)'O', ".O");
    public static readonly ItchMessageType LSmall = new((byte)'l', ".l");
    public static readonly ItchMessageType B = new((byte)'b', ".b");
    public static readonly ItchMessageType Z = new((byte)'Z', ".Z");
    public static readonly ItchMessageType I = new((byte)'i', ".i");
    public static readonly ItchMessageType BigI = new((byte)'I', ".I");
    public static readonly ItchMessageType F = new((byte)'f', ".f");
    public static readonly ItchMessageType J = new((byte)'J', ".J");
    public static readonly ItchMessageType G = new((byte)'g', ".g");
    public static readonly ItchMessageType Q = new((byte)'Q', ".Q");
    public static readonly ItchMessageType H = new((byte)'h', ".h");
    public static readonly ItchMessageType EndOfSnapshot = new((byte)'G', ".G");

    private static readonly Dictionary<byte, ItchMessageType> Known = new()
    {
        [T.Type] = T,
        [R.Type] = R,
        [E.Type] = E,
        [M.Type] = M,
        [BigM.Type] = BigM,
        [L.Type] = L,
        [K.Type] = K,
        [S.Type] = S,
        [O.Type] = O,
        [LSmall.Type] = LSmall,
        [B.Type] = B,
        [Z.Type] = Z,
        [I.Type] = I,
        [BigI.Type] = BigI,
        [F.Type] = F,
        [J.Type] = J,
        [G.Type] = G,
        [Q.Type] = Q,
        [H.Type] = H,
        [EndOfSnapshot.Type] = EndOfSnapshot,
    };

    public static bool TryGet(byte typeByte, out ItchMessageType messageType)
        => Known.TryGetValue(typeByte, out messageType);
}
