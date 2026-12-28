using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;

namespace StrataDb.Client;

/// <summary>One typed element of a hierarchical StrataDB key tuple.</summary>
public readonly record struct KeyElement(
    string Type,
    string? StrValue = null,
    byte[]? BytesValue = null,
    long Int64Value = 0,
    ulong Uint64Value = 0,
    double Float64Value = 0.0,
    bool BoolValue = false,
    Guid UuidValue = default)
{
    public static KeyElement Null() => new("null");
    public static KeyElement Bool(bool v) => new("bool", BoolValue: v);
    public static KeyElement String(string v) => new("string", StrValue: v);
    public static KeyElement Bytes(byte[] v) => new("bytes", BytesValue: v);
    public static KeyElement Int64(long v) => new("int64", Int64Value: v);
    public static KeyElement Timestamp(long micros) => new("timestamp", Int64Value: micros);
    public static KeyElement Uint64(ulong v) => new("uint64", Uint64Value: v);
    public static KeyElement Float64(double v) => new("float64", Float64Value: v);
    public static KeyElement Uuid(Guid v) => new("uuid", UuidValue: v);
}

/// <summary>
/// Canonical FoundationDB order-preserving binary key tuple codec (<c>specs/formats.md</c> §2.2).
/// Uses RFC 9562 big-endian byte layout via <see cref="Guid.TryWriteBytes(Span{byte}, bool, out int)"/>.
/// </summary>
public static class StrataKeyCodec
{
    public const byte TagNull = 0x00;
    public const byte TagBytes = 0x01;
    public const byte TagString = 0x02;
    public const byte TagIntZero = 0x14;
    public const byte TagUint64 = 0x1D;
    public const byte TagFloat64 = 0x21;
    public const byte TagFalse = 0x26;
    public const byte TagTrue = 0x27;
    public const byte TagUuid = 0x30;
    public const int MaxEncodedKeyBytes = 1024;

    public static byte[] EncodeTuple(IReadOnlyList<KeyElement> elements)
    {
        var output = new List<byte>(elements.Count * 16);
        foreach (var elem in elements)
        {
            EncodeElement(output, elem);
            if (output.Count > MaxEncodedKeyBytes)
            {
                throw new StrataException(
                    "LimitExceeded",
                    $"encoded key length {output.Count} exceeds {MaxEncodedKeyBytes}",
                    "KEY_TOO_LARGE");
            }
        }
        return output.ToArray();
    }

    public static byte[] ExclusivePrefixEnd(IReadOnlyList<KeyElement> prefix)
    {
        var encoded = EncodeTuple(prefix);
        var result = new byte[encoded.Length + 1];
        Buffer.BlockCopy(encoded, 0, result, 0, encoded.Length);
        result[encoded.Length] = 0xFF;
        return result;
    }

    private static void EncodeElement(List<byte> output, KeyElement elem)
    {
        switch (elem.Type)
        {
            case "null":
                output.Add(TagNull);
                break;
            case "bool":
                output.Add(elem.BoolValue ? TagTrue : TagFalse);
                break;
            case "bytes":
                EncodeEscaped(output, TagBytes, elem.BytesValue ?? []);
                break;
            case "string":
                EncodeEscaped(output, TagString, Encoding.UTF8.GetBytes(elem.StrValue ?? ""));
                break;
            case "int64":
            case "timestamp":
                EncodeFdbInt64(output, elem.Int64Value);
                break;
            case "uint64":
                if (elem.Uint64Value <= long.MaxValue)
                {
                    EncodeFdbInt64(output, (long)elem.Uint64Value);
                }
                else
                {
                    Span<byte> be = stackalloc byte[8];
                    BinaryPrimitives.WriteUInt64BigEndian(be, elem.Uint64Value);
                    output.Add(TagUint64);
                    output.AddRange(be);
                }
                break;
            case "float64":
                EncodeOrderedFloat64(output, elem.Float64Value);
                break;
            case "uuid":
                Span<byte> uuidBytes = stackalloc byte[16];
                elem.UuidValue.TryWriteBytes(uuidBytes, bigEndian: true, out _);
                output.Add(TagUuid);
                output.AddRange(uuidBytes);
                break;
            default:
                throw new StrataException("InvalidArgument", $"unknown key element type '{elem.Type}'");
        }
    }

    private static void EncodeEscaped(List<byte> output, byte tag, ReadOnlySpan<byte> raw)
    {
        output.Add(tag);
        foreach (var b in raw)
        {
            if (b == 0x00)
            {
                output.Add(0x00);
                output.Add(0xFF);
            }
            else
            {
                output.Add(b);
            }
        }
        output.Add(0x00);
    }

    private static void EncodeFdbInt64(List<byte> output, long v)
    {
        if (v == 0)
        {
            output.Add(TagIntZero);
            return;
        }
        ulong mag = v > 0 ? (ulong)v : unchecked((ulong)(-(v + 1)) + 1UL);
        Span<byte> be = stackalloc byte[8];
        BinaryPrimitives.WriteUInt64BigEndian(be, mag);
        var start = 0;
        while (start < 7 && be[start] == 0)
        {
            start++;
        }
        var byteLen = (byte)(8 - start);
        if (v > 0)
        {
            output.Add((byte)(TagIntZero + byteLen));
            for (var i = start; i < 8; i++)
            {
                output.Add(be[i]);
            }
        }
        else
        {
            output.Add((byte)(TagIntZero - byteLen));
            for (var i = start; i < 8; i++)
            {
                output.Add((byte)~be[i]);
            }
        }
    }

    private static void EncodeOrderedFloat64(List<byte> output, double v)
    {
        if (double.IsNaN(v))
        {
            throw new StrataException("InvalidArgument", "NaN is not allowed in key tuples", "NAN_FLOAT");
        }
        var normalized = v == 0.0 ? 0.0 : v;
        var bits = BitConverter.DoubleToUInt64Bits(normalized);
        var ordered = (bits & (1UL << 63)) != 0 ? ~bits : bits ^ (1UL << 63);
        Span<byte> be = stackalloc byte[8];
        BinaryPrimitives.WriteUInt64BigEndian(be, ordered);
        output.Add(TagFloat64);
        output.AddRange(be);
    }

    /// <summary>Generates a chronological RFC 9562 UUIDv7 string for automatic write idempotency.</summary>
    public static string GenerateUuidV7(long? unixMs = null)
    {
        var ts = (ulong)Math.Max(0L, unixMs ?? DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        Span<byte> buf = stackalloc byte[16];
        RandomNumberGenerator.Fill(buf);
        buf[0] = (byte)(ts >> 40);
        buf[1] = (byte)(ts >> 32);
        buf[2] = (byte)(ts >> 24);
        buf[3] = (byte)(ts >> 16);
        buf[4] = (byte)(ts >> 8);
        buf[5] = (byte)ts;
        buf[6] = (byte)(0x70 | (buf[6] & 0x0F));
        buf[8] = (byte)(0x80 | (buf[8] & 0x3F));
        return new Guid(buf, bigEndian: true).ToString("D");
    }
}
