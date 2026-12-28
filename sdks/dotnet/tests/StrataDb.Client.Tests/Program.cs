using StrataDb.Client;

static void AssertEq<T>(T actual, T expected, string label)
{
    if (!EqualityComparer<T>.Default.Equals(actual, expected))
    {
        throw new Exception($"FAIL [{label}]: expected '{expected}', got '{actual}'");
    }
}

// 1. Canonical FoundationDB binary key tuple vectors + RFC 9562 big-endian UUID.
AssertEq(
    Convert.ToHexStringLower(StrataKeyCodec.EncodeTuple([KeyElement.String("audio"), KeyElement.Int64(42)])),
    "02617564696f00152a",
    "string+int64");
AssertEq(
    Convert.ToHexStringLower(StrataKeyCodec.EncodeTuple([KeyElement.Null(), KeyElement.Bool(false), KeyElement.Bool(true)])),
    "002627",
    "null+bools");
AssertEq(
    Convert.ToHexStringLower(StrataKeyCodec.EncodeTuple([KeyElement.Bytes([0x01, 0x00, 0x02])])),
    "010100ff0200",
    "escaped bytes");
AssertEq(
    Convert.ToHexStringLower(StrataKeyCodec.EncodeTuple([KeyElement.Int64(-1), KeyElement.Int64(0), KeyElement.Uint64(ulong.MaxValue)])),
    "13fe141dffffffffffffffff",
    "neg int + zero + uint64 max");
AssertEq(
    Convert.ToHexStringLower(StrataKeyCodec.EncodeTuple([KeyElement.Float64(-0.0)])),
    "218000000000000000",
    "-0.0 normalized");
AssertEq(
    Convert.ToHexStringLower(StrataKeyCodec.EncodeTuple([KeyElement.Uuid(Guid.Parse("01947c2a-3f5b-7a10-8000-010203040506"))])),
    "3001947c2a3f5b7a108000010203040506",
    "RFC 9562 big-endian UUID");

var rejectedNan = false;
try
{
    StrataKeyCodec.EncodeTuple([KeyElement.Float64(double.NaN)]);
}
catch (StrataException ex) when (ex.Kind == "InvalidArgument")
{
    rejectedNan = true;
}
AssertEq(rejectedNan, true, "NaN rejected");

// 2. Field naming, KeyPattern, and UUIDv7 chronological order.
AssertEq(KeyPatternParser.TranslateFieldName("display_name", "camel_case"), "displayName", "camelCase");
AssertEq(KeyPatternParser.TranslateFieldName("displayName", "snake_case"), "display_name", "snake_case");
AssertEq(KeyPatternParser.TranslateFieldName("unit_price_cents", "pascal_case"), "UnitPriceCents", "PascalCase");
AssertEq(KeyPatternParser.TranslateFieldName("Raw_Key-1", "exact"), "Raw_Key-1", "exact");

var pat = KeyPatternParser.ParseKeyPattern("*:audio:my\\:brand:0x0102");
AssertEq(pat.Count, 4, "pattern length");
AssertEq(pat[0].IsAny, true, "wildcard");

var u1 = StrataKeyCodec.GenerateUuidV7(1735387200000);
var u2 = StrataKeyCodec.GenerateUuidV7(1735387200500);
AssertEq(string.CompareOrdinal(u1, u2) < 0, true, "UUIDv7 lexical order");

// 3. AES-256-GCM FieldEncryptor + ChangeFeedProcessor DLQ replay.
var rawKey = Enumerable.Repeat((byte)7, 32).ToArray();
var enc = new FieldEncryptor("kms-dotnet-1", rawKey);
var env = enc.EncryptValue(new Dictionary<string, string> { ["ssn"] = "999-00-1111" }, "tenant-a");
var plain = enc.DecryptValue<Dictionary<string, string>>(env, "tenant-a");
AssertEq(plain["ssn"], "999-00-1111", "AES-GCM decrypt");

var proc = new ChangeFeedProcessor("orders", "DeadLetter", maxAttempts: 2);
var failSecond = true;
void Handler(FeedRecord rec)
{
    if (rec.Position == 2 && failSecond)
    {
        throw new InvalidOperationException("transient");
    }
}
var outcome = proc.ProcessBatch(
    [new FeedRecord("p0", 1, ["a"], null), new FeedRecord("p0", 2, ["b"], null)],
    Handler);
AssertEq(outcome.Processed, 1, "single record isolation");
AssertEq(outcome.DeadLettered.Count, 1, "one dead letter");

failSecond = false;
AssertEq(proc.ReplayDeadLetters(Handler), 1, "replayed dead letter");
AssertEq(proc.PendingDeadLetters().Count, 0, "empty DLQ after replay");

Console.WriteLine("StrataDb.Client.Tests: ALL PASSED");
