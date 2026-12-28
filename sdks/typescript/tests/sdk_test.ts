import {
  bytesToHex,
  ChangeFeedProcessor,
  encodeKeyTuple,
  FieldEncryptor,
  generateUuidV7,
  parseKeyPattern,
  PatchOp,
  StrataClient,
  StrataError,
  translateFieldName,
} from "../src/mod.ts";

function assertEq<T>(actual: T, expected: T, label: string): void {
  if (actual !== expected) {
    throw new Error(
      `${label}: expected ${String(expected)}, got ${String(actual)}`,
    );
  }
}

Deno.test("key tuple encoding matches canonical FoundationDB vectors", () => {
  assertEq(
    bytesToHex(encodeKeyTuple([
      { type: "string", value: "audio" },
      { type: "int64", value: 42 },
    ])),
    "02617564696f00152a",
    "string + pos int",
  );
  assertEq(
    bytesToHex(encodeKeyTuple([
      { type: "null" },
      { type: "bool", value: false },
      { type: "bool", value: true },
    ])),
    "002627",
    "null + bools",
  );
  assertEq(
    bytesToHex(encodeKeyTuple([
      { type: "bytes", value: new Uint8Array([0x01, 0x00, 0x02]) },
    ])),
    "010100ff0200",
    "escaped bytes",
  );
  assertEq(
    bytesToHex(encodeKeyTuple([
      { type: "int64", value: -1 },
      { type: "int64", value: 0 },
      { type: "uint64", value: 18446744073709551615n },
    ])),
    "13fe141dffffffffffffffff",
    "neg int + zero + uint64 max",
  );
  assertEq(
    bytesToHex(encodeKeyTuple([{ type: "float64", value: -0.0 }])),
    "218000000000000000",
    "-0.0 normalized",
  );

  let rejectedNan = false;
  try {
    encodeKeyTuple([{ type: "float64", value: Number.NaN }]);
  } catch (err) {
    rejectedNan = err instanceof StrataError && err.kind === "InvalidArgument";
  }
  assertEq(rejectedNan, true, "NaN rejected");
});

Deno.test("field naming, key pattern, and UUIDv7 chronological order", () => {
  assertEq(
    translateFieldName("display_name", "camel_case"),
    "displayName",
    "camel",
  );
  assertEq(
    translateFieldName("displayName", "snake_case"),
    "display_name",
    "snake",
  );
  assertEq(
    translateFieldName("unit_price_cents", "pascal_case"),
    "UnitPriceCents",
    "pascal",
  );
  assertEq(translateFieldName("Raw_Key-1", "exact"), "Raw_Key-1", "exact");

  const pattern = parseKeyPattern("*:audio:my\\:brand:0x0102");
  assertEq(pattern.length, 4, "pattern length");
  assertEq(pattern[0].kind, "any", "wildcard");

  const u1 = generateUuidV7(1735387200000);
  const u2 = generateUuidV7(1735387200500);
  assertEq(u1 < u2, true, "UUIDv7 lexical time order");
});

Deno.test("AES-256-GCM FieldEncryptor roundtrip and ChangeFeedProcessor DLQ replay", async () => {
  const key = new Uint8Array(32).fill(7);
  const enc = new FieldEncryptor("kms-key-1", key);
  const wrapped = await enc.encryptValue({ ssn: "123-45-6789" }, "tenant-a");
  const plain = await enc.decryptValue<{ ssn: string }>(wrapped, "tenant-a");
  assertEq(plain.ssn, "123-45-6789", "decrypted field");

  const proc = new ChangeFeedProcessor({
    consumerGroup: "orders-cg",
    policy: "DeadLetter",
    maxAttempts: 2,
  });
  let failPoison = true;
  const outcome = await proc.processBatch(
    [
      { partitionId: "p0", position: 1, key: ["a"], payload: { ok: true } },
      { partitionId: "p0", position: 2, key: ["b"], payload: { bad: true } },
    ],
    (rec) => {
      if (rec.position === 2 && failPoison) {
        throw new Error("boom");
      }
    },
  );
  assertEq(outcome.processed, 1, "single record isolation");
  assertEq(outcome.deadLettered.length, 1, "one dead letter");

  failPoison = false;
  const replayed = await proc.replayDeadLetters(() => {});
  assertEq(replayed, 1, "replayed dead letter");
  assertEq(proc.pendingDeadLetters().length, 0, "empty DLQ after replay");
});

Deno.test("typed Keyspace<T>, custom codec, and TokenProvider 401 refresh retry", async () => {
  interface Product {
    title: string;
    price: number;
  }

  let stored: Record<string, unknown> = {};
  const server = Deno.serve(
    { hostname: "127.0.0.1", port: 0, onListen() {} },
    async (req) => {
      const auth = req.headers.get("authorization");
      if (auth !== "Bearer fresh-jwt") {
        return new Response(
          JSON.stringify({
            code: "Unauthenticated",
            reason: "TOKEN_EXPIRED",
            message: "expired",
          }),
          { status: 401, headers: { "Content-Type": "application/json" } },
        );
      }
      const url = new URL(req.url);
      const body = await req.json() as Record<string, unknown>;
      if (url.pathname === "/strata.v1.StrataData/Put") {
        stored = body.json as Record<string, unknown>;
        return Response.json({
          version: { epoch: 1, position: 3 },
          deduplicated: false,
        });
      }
      if (url.pathname === "/strata.v1.StrataData/Get") {
        return Response.json({
          document: {
            key: ["audio", "sku-1"],
            json: stored,
            version: { epoch: 1, position: 3 },
            updated_at_micros: 1234,
          },
        });
      }
      if (url.pathname === "/strata.v1.StrataData/Patch") {
        stored = { ...stored, price: 349 };
        return Response.json({
          version: { epoch: 1, position: 4 },
          document: {
            key: ["audio", "sku-1"],
            json: stored,
            version: { epoch: 1, position: 4 },
          },
          deduplicated: false,
        });
      }
      if (url.pathname === "/strata.v1.StrataData/Scan") {
        return Response.json({
          documents: [{
            key: ["audio", "sku-1"],
            json: stored,
            version: { epoch: 1, position: 4 },
          }],
          filter_errors: 0,
        });
      }
      return Response.json({});
    },
  );

  try {
    let providerCalls = 0;
    const addr = server.addr as Deno.NetAddr;
    const client = new StrataClient({
      baseUrl: `http://127.0.0.1:${addr.port}`,
      tokenProvider: ({ forceRefresh }) => {
        providerCalls++;
        return {
          token: forceRefresh ? "fresh-jwt" : "stale-jwt",
          expiresAtMs: Date.now() + 3600_000,
        };
      },
    });
    const products = client.keyspace<Product>("products");
    const putRes = await products.put(["audio", "sku-1"], {
      title: "Synth",
      price: 299,
    }, {
      ifNotExists: true,
    });
    assertEq(putRes.attempts, 2, "401 triggered 1 refresh retry");
    assertEq(providerCalls, 2, "initial + forced refresh");

    const fetched = await products.get(["audio", "sku-1"]);
    assertEq(fetched?.value.title, "Synth", "typed get");
    assertEq(providerCalls, 2, "cached token reused");

    const patched = await products.patch(["audio", "sku-1"], [
      PatchOp.increment("/price", 50),
    ]);
    assertEq(patched.document?.value.price, 349, "typed patch");

    const scanned: Product[] = [];
    for await (const doc of products.scanIter("audio:*")) {
      scanned.push(doc.value);
    }
    assertEq(scanned.length, 1, "scanIter count");
    assertEq(scanned[0].price, 349, "scanIter item");
  } finally {
    await server.shutdown();
  }
});
