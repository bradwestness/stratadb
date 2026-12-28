package io.stratadb.client;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Standalone unit tests for the Java/Kotlin StrataDB SDK. */
public final class StrataSdkTest {
    private static void assertEq(Object actual, Object expected, String label) {
        if (actual == null ? expected != null : !actual.equals(expected)) {
            throw new AssertionError("FAIL [" + label + "]: expected=" + expected + ", got=" + actual);
        }
    }

    @SuppressWarnings("unchecked")
    public static void main(String[] args) {
        // 1. Canonical FoundationDB binary key tuple vectors.
        assertEq(
                StrataKeyCodec.toHex(
                        StrataKeyCodec.encodeTuple(
                                List.of(
                                        StrataKeyCodec.KeyElement.ofString("audio"),
                                        StrataKeyCodec.KeyElement.ofInt64(42)))),
                "02617564696f00152a",
                "string+int64");
        assertEq(
                StrataKeyCodec.toHex(
                        StrataKeyCodec.encodeTuple(
                                List.of(
                                        StrataKeyCodec.KeyElement.ofNull(),
                                        StrataKeyCodec.KeyElement.ofBool(false),
                                        StrataKeyCodec.KeyElement.ofBool(true)))),
                "002627",
                "null+bools");
        assertEq(
                StrataKeyCodec.toHex(
                        StrataKeyCodec.encodeTuple(
                                List.of(StrataKeyCodec.KeyElement.ofBytes(new byte[] {1, 0, 2})))),
                "010100ff0200",
                "escaped bytes");
        assertEq(
                StrataKeyCodec.toHex(
                        StrataKeyCodec.encodeTuple(
                                List.of(
                                        StrataKeyCodec.KeyElement.ofInt64(-1),
                                        StrataKeyCodec.KeyElement.ofInt64(0),
                                        StrataKeyCodec.KeyElement.ofUint64(
                                                new BigInteger("18446744073709551615"))))),
                "13fe141dffffffffffffffff",
                "int+uint64");
        assertEq(
                StrataKeyCodec.toHex(
                        StrataKeyCodec.encodeTuple(
                                List.of(StrataKeyCodec.KeyElement.ofFloat64(-0.0)))),
                "218000000000000000",
                "-0.0 normalized");
        assertEq(
                StrataKeyCodec.toHex(
                        StrataKeyCodec.encodeTuple(
                                List.of(
                                        StrataKeyCodec.KeyElement.ofUuid(
                                                UUID.fromString(
                                                        "01947c2a-3f5b-7a10-8000-010203040506"))))),
                "3001947c2a3f5b7a108000010203040506",
                "RFC 9562 UUID");

        boolean rejectedNan = false;
        try {
            StrataKeyCodec.encodeTuple(List.of(StrataKeyCodec.KeyElement.ofFloat64(Double.NaN)));
        } catch (StrataException ex) {
            rejectedNan = "InvalidArgument".equals(ex.kind());
        }
        assertEq(rejectedNan, true, "NaN rejected");

        // 2. Field naming, pattern parsing, and UUIDv7 ordering.
        assertEq(KeyPatternParser.translateFieldName("display_name", "camel_case"), "displayName", "camel");
        assertEq(KeyPatternParser.translateFieldName("displayName", "snake_case"), "display_name", "snake");
        assertEq(KeyPatternParser.translateFieldName("unit_price_cents", "pascal_case"), "UnitPriceCents", "pascal");
        assertEq(KeyPatternParser.translateFieldName("Raw_Key-1", "exact"), "Raw_Key-1", "exact");

        var pat = KeyPatternParser.parseKeyPattern("*:audio:my\\:brand:0x0102");
        assertEq(pat.size(), 4, "pattern length");
        assertEq(pat.get(0).any(), true, "wildcard");

        String u1 = StrataKeyCodec.generateUuidV7(1735387200000L);
        String u2 = StrataKeyCodec.generateUuidV7(1735387200500L);
        assertEq(u1.compareTo(u2) < 0, true, "UUIDv7 chronological order");

        // 3. AES-256-GCM FieldEncryptor + ChangeFeedProcessor DLQ replay.
        byte[] rawKey = new byte[32];
        Arrays.fill(rawKey, (byte) 7);
        FieldEncryptor enc = new FieldEncryptor("kms-jvm-1", rawKey);
        Map<String, Object> env = enc.encryptValue(Map.of("ssn", "555-00-1234"), "tenant-a");
        Map<String, Object> plain = (Map<String, Object>) enc.decryptValue(env, "tenant-a");
        assertEq(plain.get("ssn"), "555-00-1234", "AES-GCM decrypt");

        ChangeFeedProcessor proc = new ChangeFeedProcessor("orders", "DeadLetter", 2, null);
        boolean[] failSecond = {true};
        var outcome =
                proc.processBatch(
                        List.of(
                                new ChangeFeedProcessor.FeedRecord("p0", 1, List.of("a"), null),
                                new ChangeFeedProcessor.FeedRecord("p0", 2, List.of("b"), null)),
                        rec -> {
                            if (rec.position() == 2 && failSecond[0]) {
                                throw new RuntimeException("transient");
                            }
                        });
        assertEq(outcome.processed(), 1, "single record isolation");
        assertEq(outcome.deadLettered().size(), 1, "one dead letter");

        failSecond[0] = false;
        assertEq(proc.replayDeadLetters(rec -> {}), 1, "replayed dead letter");
        assertEq(proc.pendingDeadLetters().size(), 0, "empty DLQ");

        System.out.println("StrataSdkTest (JVM): ALL PASSED");
    }
}
