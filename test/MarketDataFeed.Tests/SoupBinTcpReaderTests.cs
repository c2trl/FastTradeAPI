using System.Buffers.Binary;
using FastTrade.MarketDataFeed.SoupBinTcp;

namespace FastTrade.MarketDataFeed.Tests;

public class SoupBinTcpFrameReaderTests
{
    [Test]
    public async Task ReadSingleFrame_ParsesCorrectly()
    {
        byte[] frame = new byte[49];
        frame[0] = 0x00; frame[1] = 47; frame[2] = (byte)'L';
        for (int i = 3; i < 49; i++) frame[i] = (byte)' ';

        var (ok, typeByte, payLen, _, totalOffset) = TryRead(frame);
        await Assert.That(ok).IsTrue();
        await Assert.That(typeByte).IsEqualTo((byte)'L');
        await Assert.That(payLen).IsEqualTo(46);
        await Assert.That(totalOffset).IsEqualTo(49);
    }

    [Test]
    public async Task ReadMultipleFrames_ReturnsAll()
    {
        byte[] data = new byte[6];
        data[0] = 0x00; data[1] = 0x01; data[2] = (byte)'H';
        data[3] = 0x00; data[4] = 0x01; data[5] = (byte)'O';

        var (ok1, t1, _, _, offset1) = TryRead(data);
        await Assert.That(ok1).IsTrue();
        await Assert.That(t1).IsEqualTo((byte)'H');

        var (ok2, t2, _, _, offset2) = TryRead(data, offset1);
        await Assert.That(ok2).IsTrue();
        await Assert.That(t2).IsEqualTo((byte)'O');
        await Assert.That(offset2).IsEqualTo(6);
    }

    [Test]
    public async Task ReadPartialData_ReturnsFalseForIncomplete()
    {
        byte[] partial = [0x00, 0x05];
        var (ok, _, _, _, _) = TryRead(partial);
        await Assert.That(ok).IsFalse();

        byte[] full = [0x00, 0x05, (byte)'S', 0x54, 0x01, 0x02, 0x03];
        var (ok2, typeByte, payLen, _, _) = TryRead(full);
        await Assert.That(ok2).IsTrue();
        await Assert.That(typeByte).IsEqualTo((byte)'S');
        await Assert.That(payLen).IsEqualTo(4);
    }

    [Test]
    public async Task EndOfSnapshot_ParsesSequenceNumber()
    {
        byte[] payload = new byte[21];
        payload[0] = (byte)'G';
        payload[1] = (byte)'1'; payload[2] = (byte)'0';
        payload[3] = (byte)'0'; payload[4] = (byte)'0';
        for (int i = 5; i < 21; i++) payload[i] = (byte)' ';
        var eos = EndOfSnapshot.TryParse(payload);
        await Assert.That(eos.HasValue).IsTrue();
        await Assert.That(eos!.Value.SequenceNumber).IsEqualTo(1000);
    }

    [Test]
    public async Task EndOfSnapshot_NonGMessage_ReturnsNull()
    {
        byte[] payload = new byte[21];
        payload[0] = (byte)'T';
        var eos = EndOfSnapshot.TryParse(payload);
        await Assert.That(eos.HasValue).IsFalse();
    }

    [Test]
    public async Task LoginRequest_BuildFrame_ValidStructure()
    {
        byte[] frame = LoginRequest.BuildFrame("USER01", "PASS123456", "SESSION01", "1");
        await Assert.That(frame.Length).IsEqualTo(49);
        ushort length = BinaryPrimitives.ReadUInt16BigEndian(frame);
        await Assert.That((int)length).IsEqualTo(47);
        await Assert.That(frame[2]).IsEqualTo((byte)'L');
        string username = System.Text.Encoding.ASCII.GetString(frame.AsSpan(3, 6));
        await Assert.That(username.TrimEnd()).IsEqualTo("USER01");
        string password = System.Text.Encoding.ASCII.GetString(frame.AsSpan(9, 10));
        await Assert.That(password.TrimEnd()).IsEqualTo("PASS123456");
        string session = System.Text.Encoding.ASCII.GetString(frame.AsSpan(19, 10));
        await Assert.That(session.TrimEnd()).IsEqualTo("SESSION01");
        string seq = System.Text.Encoding.ASCII.GetString(frame.AsSpan(29, 20));
        await Assert.That(seq.TrimStart()).IsEqualTo("1");
    }

    [Test]
    public async Task LoginAccepted_ParsesCorrectly()
    {
        byte[] payload = new byte[30];
        Array.Fill<byte>(payload, (byte)' ');
        "SES01"u8.CopyTo(payload.AsSpan(0, 5));
        "42"u8.CopyTo(payload.AsSpan(10, 2));
        var accepted = LoginAccepted.TryParse(payload);
        await Assert.That(accepted).IsNotNull();
        await Assert.That(accepted!.Value.Session).IsEqualTo("SES01");
        await Assert.That(accepted.Value.SequenceNumber).IsEqualTo(42);
    }

    [Test]
    public async Task LoginRejected_ParsesCode()
    {
        var rejected = LoginRejected.TryParse([(byte)'A']);
        await Assert.That(rejected!.Value.RejectCode).IsEqualTo('A');
        rejected = LoginRejected.TryParse([(byte)'S']);
        await Assert.That(rejected!.Value.RejectCode).IsEqualTo('S');
    }

    [Test]
    public async Task SubjectTable_Lookup()
    {
        var table = new Itch.SubjectTable("test-stream");
        await Assert.That(table.GetSubject((byte)'T')).IsEqualTo("test-stream.T");
        await Assert.That(table.GetSubject((byte)'G')).IsEqualTo("test-stream.G");
        await Assert.That(table.GetSubject(0xFF)).IsNull();
    }

    [Test]
    public async Task ReadSingleHeartbeat_ParsesCorrectly()
    {
        // Heartbeat frame: length=1, type='H'
        byte[] frame = [0x00, 0x01, (byte)'H'];
        var (ok, typeByte, payLen, payOff, total) = TryRead(frame);
        await Assert.That(ok).IsTrue();
        await Assert.That(typeByte).IsEqualTo((byte)'H');
        await Assert.That(payLen).IsEqualTo(0);
        await Assert.That(total).IsEqualTo(3);
        // payloadOffset == bufferOffset + 3
        await Assert.That(payOff).IsEqualTo(3);
    }

    [Test]
    public async Task ReadFrame_ZeroLength_ReturnsFalse()
    {
        // frameLen=0 is invalid per SoupBinTCP spec (min 1 for type byte)
        byte[] frame = [0x00, 0x00];
        var (ok, _, _, _, _) = TryRead(frame);
        await Assert.That(ok).IsFalse();
    }

    [Test]
    public async Task ReadFrame_LessThan3Bytes_ReturnsFalse()
    {
        var (ok1, _, _, _, _) = TryRead([]);
        await Assert.That(ok1).IsFalse();

        var (ok2, _, _, _, _) = TryRead([0x00]);
        await Assert.That(ok2).IsFalse();

        var (ok3, _, _, _, _) = TryRead([0x00, 0x01]);
        await Assert.That(ok3).IsFalse();
    }

    [Test]
    public async Task ReadFrame_FrameLenIncomplete_ReturnsFalse()
    {
        // Claims length=10 but only 5 bytes available
        byte[] data = [0x00, 0x0A, (byte)'S', 0x01, 0x02];
        var (ok, _, _, _, _) = TryRead(data);
        await Assert.That(ok).IsFalse();
    }

    [Test]
    public async Task ReadMultipleFrames_WithPayload_OffsetTracking()
    {
        // Frame 1: length=2 (1 type + 1 payload), payload=0x42
        // Frame 2: length=1 (heartbeat)
        byte[] data = [0x00, 0x02, (byte)'S', 0x42, 0x00, 0x01, (byte)'H'];

        var (ok1, t1, len1, off1, total1) = TryRead(data);
        await Assert.That(ok1).IsTrue();
        await Assert.That(t1).IsEqualTo((byte)'S');
        await Assert.That(len1).IsEqualTo(1);

        var (ok2, t2, len2, off2, total2) = TryRead(data, total1);
        await Assert.That(ok2).IsTrue();
        await Assert.That(t2).IsEqualTo((byte)'H');
        await Assert.That(len2).IsEqualTo(0);
        await Assert.That(total2).IsEqualTo(7);
    }

    [Test]
    public async Task BufferOffset_TracksAcrossFrames()
    {
        // Verify TryRead helper handles offset tracking
        byte[] data = new byte[6];
        data[0] = 0x00; data[1] = 0x01; data[2] = (byte)'R';
        data[3] = 0x00; data[4] = 0x01; data[5] = (byte)'H';

        var (ok1, t1, _, off1, total1) = TryRead(data);
        await Assert.That(ok1).IsTrue();
        await Assert.That(t1).IsEqualTo((byte)'R');
        await Assert.That(off1).IsEqualTo(3);
        await Assert.That(total1).IsEqualTo(3);

        var (ok2, t2, _, off2, total2) = TryRead(data, total1);
        await Assert.That(ok2).IsTrue();
        await Assert.That(t2).IsEqualTo((byte)'H');
        await Assert.That(off2).IsEqualTo(6);
        await Assert.That(total2).IsEqualTo(6);
    }

    [Test]
    public async Task SubjectTable_AllKnownMappings()
    {
        var table = new Itch.SubjectTable("stream");

        await Assert.That(table.GetSubject((byte)'T')).IsEqualTo("stream.T");
        await Assert.That(table.GetSubject((byte)'R')).IsEqualTo("stream.R");
        await Assert.That(table.GetSubject((byte)'e')).IsEqualTo("stream.e");
        await Assert.That(table.GetSubject((byte)'m')).IsEqualTo("stream.m");
        await Assert.That(table.GetSubject((byte)'M')).IsEqualTo("stream.M");
        await Assert.That(table.GetSubject((byte)'L')).IsEqualTo("stream.L");
        await Assert.That(table.GetSubject((byte)'k')).IsEqualTo("stream.k");
        await Assert.That(table.GetSubject((byte)'S')).IsEqualTo("stream.S");
        await Assert.That(table.GetSubject((byte)'O')).IsEqualTo("stream.O");
        await Assert.That(table.GetSubject((byte)'l')).IsEqualTo("stream.l");
        await Assert.That(table.GetSubject((byte)'b')).IsEqualTo("stream.b");
        await Assert.That(table.GetSubject((byte)'Z')).IsEqualTo("stream.Z");
        await Assert.That(table.GetSubject((byte)'i')).IsEqualTo("stream.i");
        await Assert.That(table.GetSubject((byte)'I')).IsEqualTo("stream.I");
        await Assert.That(table.GetSubject((byte)'f')).IsEqualTo("stream.f");
        await Assert.That(table.GetSubject((byte)'J')).IsEqualTo("stream.J");
        await Assert.That(table.GetSubject((byte)'g')).IsEqualTo("stream.g");
        await Assert.That(table.GetSubject((byte)'Q')).IsEqualTo("stream.Q");
        await Assert.That(table.GetSubject((byte)'h')).IsEqualTo("stream.h");
        await Assert.That(table.GetSubject((byte)'G')).IsEqualTo("stream.G");
    }

    [Test]
    public async Task SubjectTable_MultipleUnknownBytes_ReturnsNull()
    {
        var table = new Itch.SubjectTable("s");
        await Assert.That(table.GetSubject(0x00)).IsNull();
        await Assert.That(table.GetSubject(0x01)).IsNull();
        await Assert.That(table.GetSubject(0xFE)).IsNull();
        await Assert.That(table.GetSubject(0xFF)).IsNull();
        await Assert.That(table.GetSubject((byte)'X')).IsNull();
        await Assert.That(table.GetSubject((byte)'z')).IsNull();
    }

    [Test]
    public async Task EndOfSnapshot_WithLeadingZeros_ParsesCorrectly()
    {
        byte[] payload = new byte[21];
        payload[0] = (byte)'G';
        // Sequence "0000012345" left-justified, space-padded
        Array.Fill<byte>(payload, (byte)' ', 1, 20);
        System.Text.Encoding.ASCII.GetBytes("0000012345").CopyTo(payload.AsSpan(1, 10));
        var eos = EndOfSnapshot.TryParse(payload);
        await Assert.That(eos.HasValue).IsTrue();
        await Assert.That(eos!.Value.SequenceNumber).IsEqualTo(12345);
    }

    [Test]
    public async Task EndOfSnapshot_TooShort_ReturnsNull()
    {
        // Payload must be >= 21 bytes
        var eos = EndOfSnapshot.TryParse([(byte)'G', (byte)'1']);
        await Assert.That(eos.HasValue).IsFalse();
    }

    [Test]
    public async Task EndOfSnapshot_EmptySeq_ReturnsNull()
    {
        // All spaces after 'G' — empty sequence
        byte[] payload = new byte[21];
        payload[0] = (byte)'G';
        Array.Fill<byte>(payload, (byte)' ', 1, 20);
        var eos = EndOfSnapshot.TryParse(payload);
        await Assert.That(eos.HasValue).IsFalse();
    }

    [Test]
    public async Task EndOfSnapshot_NonDigitSeq_ReturnsNull()
    {
        byte[] payload = new byte[21];
        payload[0] = (byte)'G';
        Array.Fill<byte>(payload, (byte)' ', 1, 20);
        System.Text.Encoding.ASCII.GetBytes("ABC").CopyTo(payload.AsSpan(1, 3));
        var eos = EndOfSnapshot.TryParse(payload);
        await Assert.That(eos.HasValue).IsFalse();
    }

    [Test]
    public async Task LoginAccepted_TooShort_ReturnsNull()
    {
        var accepted = LoginAccepted.TryParse([]);
        await Assert.That(accepted).IsNull();

        accepted = LoginAccepted.TryParse(new byte[29]); // needs 30
        await Assert.That(accepted).IsNull();
    }

    [Test]
    public async Task LoginAccepted_NonNumericSeq_ReturnsNull()
    {
        byte[] payload = new byte[30];
        Array.Fill<byte>(payload, (byte)' ');
        "SES01"u8.CopyTo(payload.AsSpan(0, 5));
        "NOTANUM"u8.CopyTo(payload.AsSpan(10, 7));
        var accepted = LoginAccepted.TryParse(payload);
        await Assert.That(accepted).IsNull();
    }

    [Test]
    public async Task LoginRejected_EmptyPayload_ReturnsNull()
    {
        var rejected = LoginRejected.TryParse([]);
        await Assert.That(rejected.HasValue).IsFalse();
    }

    [Test]
    public async Task LoginRequest_BuildFrame_AllowsEmptySession()
    {
        byte[] frame = LoginRequest.BuildFrame("U", "P", "", "");
        await Assert.That(frame.Length).IsEqualTo(49);
        // Session field should be space-padded
        string session = System.Text.Encoding.ASCII.GetString(frame.AsSpan(19, 10));
        await Assert.That(session).IsEqualTo("          "); // 10 spaces
    }

    [Test]
    public async Task LoginRequest_BuildFrame_TruncatesLongValues()
    {
        byte[] frame = LoginRequest.BuildFrame("TOOLONGUSER", "TOOLONGPASSWORD", "LONGSESSION", "12345678901234567890");
        await Assert.That(frame.Length).IsEqualTo(49);
        // Should truncate to field widths: 6, 10, 10, 20
        string username = System.Text.Encoding.ASCII.GetString(frame.AsSpan(3, 6));
        await Assert.That(username).IsEqualTo("TOOLON");
    }

    [Test]
    public async Task LoginRequest_Write_WritesDirectlyToBuffer()
    {
        byte[] buf = new byte[46];
        int written = LoginRequest.Write(buf, "USER", "PASS", "SES", "42");
        await Assert.That(written).IsEqualTo(46);
        string username = System.Text.Encoding.ASCII.GetString(buf.AsSpan(0, 6));
        await Assert.That(username.TrimEnd()).IsEqualTo("USER");
    }

    [Test]
    public async Task LoginRequest_WriteFrame_WritesWithLengthPrefix()
    {
        byte[] buf = new byte[49]; // 2 + 1 + 46
        int written = LoginRequest.WriteFrame(buf, "U", "P", "S", "1");
        await Assert.That(written).IsEqualTo(49);
        ushort length = BinaryPrimitives.ReadUInt16BigEndian(buf);
        await Assert.That((int)length).IsEqualTo(47); // 1 (type) + 46 (payload)
    }

    // Sync helper — keeps ReadOnlySpan<byte> (ref struct) out of async methods.
    private static (bool ok, byte typeByte, int payLen, int payOffset, int totalOffset)
        TryRead(byte[] buffer, int startOffset = 0)
    {
        ReadOnlySpan<byte> data = buffer.AsSpan(startOffset);
        int bufOffset = startOffset;
        bool ok = SoupBinTcpFrameReader.TryReadFrame(ref data, ref bufOffset,
            out byte packetType, out int payloadOffset, out int payloadLength);
        return (ok, packetType, payloadLength, payloadOffset, bufOffset);
    }
}
