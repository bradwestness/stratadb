package io.stratadb.client;

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

/**
 * Canonical FoundationDB order-preserving binary key tuple codec ({@code specs/formats.md} §2.2).
 * Compatible with Java 21+ and Kotlin.
 */
public final class StrataKeyCodec {
    public static final int TAG_NULL = 0x00;
    public static final int TAG_BYTES = 0x01;
    public static final int TAG_STRING = 0x02;
    public static final int TAG_INT_ZERO = 0x14;
    public static final int TAG_UINT64 = 0x1D;
    public static final int TAG_FLOAT64 = 0x21;
    public static final int TAG_FALSE = 0x26;
    public static final int TAG_TRUE = 0x27;
    public static final int TAG_UUID = 0x30;
    public static final int MAX_ENCODED_KEY_BYTES = 1024;

    private static final BigInteger MAX_I64 = BigInteger.valueOf(Long.MAX_VALUE);
    private static final BigInteger MAX_U64 = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);
    private static final SecureRandom RNG = new SecureRandom();
    private static final HexFormat HEX = HexFormat.of();

    public record KeyElement(
            String type,
            String strValue,
            byte[] bytesValue,
            long int64Value,
            BigInteger uint64Value,
            double float64Value,
            boolean boolValue,
            UUID uuidValue) {
        public static KeyElement ofNull() {
            return new KeyElement("null", null, null, 0, null, 0.0, false, null);
        }

        public static KeyElement ofBool(boolean v) {
            return new KeyElement("bool", null, null, 0, null, 0.0, v, null);
        }

        public static KeyElement ofString(String v) {
            return new KeyElement("string", v, null, 0, null, 0.0, false, null);
        }

        public static KeyElement ofBytes(byte[] v) {
            return new KeyElement("bytes", null, v, 0, null, 0.0, false, null);
        }

        public static KeyElement ofInt64(long v) {
            return new KeyElement("int64", null, null, v, null, 0.0, false, null);
        }

        public static KeyElement ofTimestamp(long micros) {
            return new KeyElement("timestamp", null, null, micros, null, 0.0, false, null);
        }

        public static KeyElement ofUint64(BigInteger v) {
            return new KeyElement("uint64", null, null, 0, v, 0.0, false, null);
        }

        public static KeyElement ofFloat64(double v) {
            return new KeyElement("float64", null, null, 0, null, v, false, null);
        }

        public static KeyElement ofUuid(UUID v) {
            return new KeyElement("uuid", null, null, 0, null, 0.0, false, v);
        }
    }

    private StrataKeyCodec() {}

    public static byte[] encodeTuple(List<KeyElement> elements) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(elements.size() * 16);
        for (KeyElement elem : elements) {
            encodeElement(out, elem);
            if (out.size() > MAX_ENCODED_KEY_BYTES) {
                throw new StrataException(
                        "LimitExceeded",
                        "encoded key length " + out.size() + " exceeds " + MAX_ENCODED_KEY_BYTES);
            }
        }
        return out.toByteArray();
    }

    public static byte[] exclusivePrefixEnd(List<KeyElement> prefix) {
        byte[] enc = encodeTuple(prefix);
        byte[] out = new byte[enc.length + 1];
        System.arraycopy(enc, 0, out, 0, enc.length);
        out[enc.length] = (byte) 0xFF;
        return out;
    }

    private static void encodeElement(ByteArrayOutputStream out, KeyElement elem) {
        switch (elem.type()) {
            case "null" -> out.write(TAG_NULL);
            case "bool" -> out.write(elem.boolValue() ? TAG_TRUE : TAG_FALSE);
            case "bytes" -> encodeEscaped(out, TAG_BYTES, elem.bytesValue());
            case "string" ->
                    encodeEscaped(out, TAG_STRING, elem.strValue().getBytes(StandardCharsets.UTF_8));
            case "int64", "timestamp" -> encodeFdbInt64(out, elem.int64Value());
            case "uint64" -> encodeUint64(out, elem.uint64Value());
            case "float64" -> encodeOrderedFloat64(out, elem.float64Value());
            case "uuid" -> {
                ByteBuffer bb = ByteBuffer.allocate(16);
                bb.putLong(elem.uuidValue().getMostSignificantBits());
                bb.putLong(elem.uuidValue().getLeastSignificantBits());
                out.write(TAG_UUID);
                out.writeBytes(bb.array());
            }
            default -> throw new StrataException("InvalidArgument", "unknown type: " + elem.type());
        }
    }

    private static void encodeEscaped(ByteArrayOutputStream out, int tag, byte[] raw) {
        out.write(tag);
        for (byte b : raw) {
            if (b == 0x00) {
                out.write(0x00);
                out.write(0xFF);
            } else {
                out.write(b & 0xFF);
            }
        }
        out.write(0x00);
    }

    private static void encodeFdbInt64(ByteArrayOutputStream out, long v) {
        if (v == 0L) {
            out.write(TAG_INT_ZERO);
            return;
        }
        long mag = v > 0L ? v : -v;
        byte[] be = ByteBuffer.allocate(8).putLong(mag).array();
        int start = 0;
        while (start < 7 && be[start] == 0) {
            start++;
        }
        int byteLen = 8 - start;
        if (v > 0L) {
            out.write(TAG_INT_ZERO + byteLen);
            out.write(be, start, byteLen);
        } else {
            out.write(TAG_INT_ZERO - byteLen);
            for (int i = start; i < 8; i++) {
                out.write((~be[i]) & 0xFF);
            }
        }
    }

    private static void encodeUint64(ByteArrayOutputStream out, BigInteger v) {
        if (v == null || v.signum() < 0 || v.compareTo(MAX_U64) > 0) {
            throw new StrataException("InvalidArgument", "uint64 out of range: " + v);
        }
        if (v.compareTo(MAX_I64) <= 0) {
            encodeFdbInt64(out, v.longValue());
            return;
        }
        byte[] raw = v.toByteArray();
        byte[] be = new byte[8];
        int srcPos = Math.max(0, raw.length - 8);
        int len = Math.min(8, raw.length);
        System.arraycopy(raw, srcPos, be, 8 - len, len);
        out.write(TAG_UINT64);
        out.writeBytes(be);
    }

    private static void encodeOrderedFloat64(ByteArrayOutputStream out, double v) {
        if (Double.isNaN(v)) {
            throw new StrataException("InvalidArgument", "NaN is not allowed in key tuples");
        }
        double normalized = v == 0.0 ? 0.0 : v;
        long bits = Double.doubleToRawLongBits(normalized);
        long ordered = (bits & (1L << 63)) != 0L ? ~bits : (bits ^ (1L << 63));
        byte[] be = ByteBuffer.allocate(8).putLong(ordered).array();
        out.write(TAG_FLOAT64);
        out.writeBytes(be);
    }

    public static String toHex(byte[] bytes) {
        return HEX.formatHex(bytes);
    }

    public static byte[] fromHex(String hex) {
        try {
            return HEX.parseHex(hex);
        } catch (IllegalArgumentException ex) {
            throw new StrataException("InvalidArgument", ex.getMessage());
        }
    }

    /** Generates a chronological RFC 9562 UUIDv7 string for automatic write idempotency. */
    public static String generateUuidV7(long unixMs) {
        long ts = Math.max(0L, unixMs);
        byte[] buf = new byte[16];
        RNG.nextBytes(buf);
        buf[0] = (byte) (ts >>> 40);
        buf[1] = (byte) (ts >>> 32);
        buf[2] = (byte) (ts >>> 24);
        buf[3] = (byte) (ts >>> 16);
        buf[4] = (byte) (ts >>> 8);
        buf[5] = (byte) ts;
        buf[6] = (byte) (0x70 | (buf[6] & 0x0F));
        buf[8] = (byte) (0x80 | (buf[8] & 0x3F));
        ByteBuffer bb = ByteBuffer.wrap(buf);
        return new UUID(bb.getLong(), bb.getLong()).toString();
    }
}
