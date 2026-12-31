import {
  analyzeQuery,
  deadLetterIdempotencyKey,
  LiveChangeFeedProcessor,
  normalizeKeyComponents,
  StrataClient,
  StrataError,
  validateBearerToken,
  validateTtlSeconds,
} from "../src/mod.ts";

function assert(cond: boolean, msg: string): void {
  if (!cond) {
    throw new Error(`ASSERTION FAILED: ${msg}`);
  }
}

Deno.test("spec defaults, TTL validation, Date key normalization, DLQ key, and query advisor", () => {
  const client = new StrataClient({ baseUrl: "http://127.0.0.1:8080" });
  assert(client.operationTimeoutMs === 30_000, "30s op timeout");
  assert(client.attemptTimeoutMs === 5_000, "5s attempt timeout");
  assert(client.writeRetryWindowMs === 240_000, "4m write retry window");
  assert(client.maxRetries === 49, "49 default retries (50 attempts)");

  // TT-05: reject 0 and fractional TTL
  for (const bad of [0, -1, 0.5, Number.NaN]) {
    let threw = false;
    try {
      validateTtlSeconds(bad);
    } catch (err) {
      threw = err instanceof StrataError && err.kind === "InvalidArgument";
    }
    assert(threw, `expected TTL ${bad} to be rejected`);
  }
  validateTtlSeconds(1);

  // Date key normalization & NaN rejection
  const ts = normalizeKeyComponents([new Date(42_000)]);
  assert(
    (ts[0] as { $ts: number }).$ts === 42_000_000,
    "UTC Date -> $ts micros",
  );
  let badDate = false;
  try {
    normalizeKeyComponents([new Date(Number.NaN)]);
  } catch (err) {
    badDate = err instanceof StrataError && err.kind === "InvalidArgument";
  }
  assert(badDate, "invalid Date rejected");

  // Visible ASCII bearer validation
  let badTok = false;
  try {
    validateBearerToken("bad\ntoken");
  } catch (err) {
    badTok = err instanceof StrataError && err.kind === "Unauthenticated";
  }
  assert(badTok, "newline in bearer token rejected");

  // Canonical DLQ idempotency key
  assert(
    deadLetterIdempotencyKey("p0", 42) === "dl:p0:42:0",
    "canonical DLQ key",
  );

  // Local query advisor
  const recs = analyzeQuery(
    { keysExamined: 500, docsReturned: 2, seeks: 20 },
    true,
  );
  assert(recs.length === 2, "two recommendations emitted");
});

Deno.test("concurrent 401 coalescing, non-JSON 401, short-TTL reuse, Batch, ScanIter, IndexScan, LiveChangeFeedProcessor", async () => {
  let tokenCalls = 0;
  let checkpoints = 0;
  const deadLetters: unknown[] = [];

  const ac = new AbortController();
  let port = 0;
  const server = Deno.serve(
    {
      hostname: "127.0.0.1",
      port: 0,
      signal: ac.signal,
      onListen: (addr) => {
        port = addr.port;
      },
    },
    async (req: Request): Promise<Response> => {
      const path = new URL(req.url).pathname;
      const auth = req.headers.get("authorization") ?? "";
      if (auth !== "Bearer jwt-v2") {
        return new Response("expired non-json", {
          status: 401,
          headers: { "content-type": "text/plain" },
        });
      }
      const body = await req.json().catch(() => ({})) as Record<
        string,
        unknown
      >;
      if (path.endsWith("/Health")) {
        return Response.json({ node_id: "n1", ready: true });
      }
      if (path.endsWith("/DescribeKeyspace")) {
        return Response.json({
          spec: {
            indexes: [
              { name: "by_cat", state: 2 },
              { name: "building_idx", state: 1 },
            ],
          },
        });
      }
      if (path.endsWith("/Batch")) {
        return Response.json({
          results: [{ version: { epoch: 1, position: 10 } }],
        });
      }
      if (path.endsWith("/Scan")) {
        const ks = (body.keyspace as Record<string, unknown> | undefined)
          ?.keyspace;
        if (ks === "products.by_cat") {
          return Response.json({
            documents: [
              {
                key: ["cat", "a"],
                json: { sourceKey: ["a"], sourceVersion: 10 },
                version: { epoch: 1, position: 1 },
              },
              {
                key: ["cat", "stale"],
                json: { sourceKey: ["stale"], sourceVersion: 9 },
                version: { epoch: 1, position: 2 },
              },
            ],
          });
        }
        if (body.page_token === "p2") {
          return Response.json({
            documents: [{
              key: ["b"],
              json: { name: "B" },
              version: { epoch: 1, position: 11 },
            }],
          });
        }
        return Response.json({
          documents: [{
            key: ["a"],
            json: { name: "A" },
            version: { epoch: 1, position: 10 },
          }],
          next_page_token: "p2",
          metrics: { keys_examined: 200, docs_returned: 1, seeks: 2 },
        });
      }
      if (path.endsWith("/GetMany")) {
        return Response.json({
          items: [
            {
              request_index: 0,
              document: {
                key: ["a"],
                json: { name: "A" },
                version: { epoch: 1, position: 10 },
              },
            },
            {
              request_index: 1,
              document: {
                key: ["stale"],
                json: { name: "Stale" },
                version: { epoch: 1, position: 12 },
              },
            },
          ],
        });
      }
      if (path.endsWith("/EnsureConsumer")) {
        return Response.json({
          leases_keyspace: "products.leases.cg_ts",
          deadletter_keyspace: "products.deadletter.cg_ts",
        });
      }
      if (path.endsWith("/Subscribe")) {
        return Response.json({
          items: [
            {
              type: "change",
              cursor: { partition_id: "p0", epoch: 1, position: 1 },
              key: ["ok"],
              payload: {},
            },
            {
              type: "change",
              cursor: { partition_id: "p0", epoch: 1, position: 2 },
              key: ["poison"],
              payload: {},
            },
          ],
        });
      }
      if (path.endsWith("/Put")) {
        deadLetters.push(body);
        return Response.json({ version: { epoch: 1, position: 99 } });
      }
      if (path.endsWith("/Checkpoint")) {
        checkpoints++;
        return Response.json({ ok: true });
      }
      return Response.json({ code: "NotFound", message: "unknown" }, {
        status: 404,
      });
    },
  );

  try {
    const baseUrl = `http://127.0.0.1:${port}`;
    const client = new StrataClient({
      baseUrl,
      validateOnStart: true,
      preRegisteredKeyspaces: ["products"],
      tokenProvider: ({ forceRefresh }) => {
        tokenCalls++;
        const tok = (tokenCalls === 1 && !forceRefresh)
          ? "jwt-v1-stale"
          : "jwt-v2";
        return { token: tok, expiresAtMs: Date.now() + 3_600_000 };
      },
    });

    // Concurrent 401 storm coalesces to 1 refresh even with non-JSON 401 body!
    await Promise.all([
      client.health(),
      client.describeKeyspace({ namespace: "default", keyspace: "products" }),
    ]);
    assert(tokenCalls === 2, `expected 2 token calls, got ${tokenCalls}`);

    // Direct refreshed-token reuse on short-TTL token (< 5 min refreshAhead)
    let shortCalls = 0;
    const shortClient = new StrataClient({
      baseUrl,
      tokenRefreshAheadMs: 300_000,
      tokenProvider: ({ forceRefresh }) => {
        shortCalls++;
        return {
          token: forceRefresh ? "jwt-v2" : "jwt-v1-stale",
          expiresAtMs: Date.now() + 30_000,
        };
      },
    });
    await shortClient.health();
    assert(
      shortCalls === 2,
      `expected 2 calls for short-TTL 401 retry, got ${shortCalls}`,
    );

    await client.start();
    const ks = client.keyspace<{ name: string }>("products");
    await ks.batch([{ op: "put", key: ["a"], json: { name: "A" } }]);

    const allDocs: string[] = [];
    for await (
      const doc of ks.scanIter("*", { filterCel: "true", includeMetrics: true })
    ) {
      allDocs.push(doc.value.name);
    }
    assert(
      allDocs.length === 2,
      `expected 2 paginated docs, got ${allDocs.length}`,
    );

    const idxDocs = await ks.indexScan("by_cat", "cat:*");
    assert(
      idxDocs.length === 1 && idxDocs[0].value.name === "A",
      "indexScan verified",
    );

    let blockedBuilding = false;
    try {
      await ks.indexScan("building_idx", "*");
    } catch (err) {
      blockedBuilding = err instanceof StrataError &&
        err.kind === "IndexNotQueryable";
    }
    assert(blockedBuilding, "BUILDING index blocked without allowPartial");

    const proc = new LiveChangeFeedProcessor({
      client,
      consumerGroup: "cg_ts",
      keyspace: { namespace: "default", keyspace: "products" },
      maxAttempts: 2,
    });
    await proc.start();
    const out = await proc.pollAndProcess((rec) => {
      if (rec.position === 2) throw new Error("boom");
    });
    assert(
      out.processed === 1 && out.deadLettered.length === 1,
      "poison isolated",
    );
    assert(
      deadLetters.length === 1 && checkpoints === 1,
      "DLQ persisted before checkpoint",
    );

    client.close();
    let closedErr = false;
    try {
      await client.health();
    } catch (err) {
      closedErr = err instanceof StrataError && err.reason === "CLIENT_CLOSED";
    }
    assert(closedErr, "closed client rejects calls");
  } finally {
    ac.abort();
    await server.finished;
  }
});

Deno.test("zone-preferred EVENTUAL routing and owner fallback", async () => {
  const { RoutingState } = await import("../src/routing.ts");
  const routing = new RoutingState("http://127.0.0.1:9000", [], "az-b");
  routing.updateRoutes("default/catalog", {
    partitions: [{
      partition_id: "p1",
      owner_addr: "http://127.0.0.1:9001",
      owner_zone: "az-a",
      replica_addrs: ["http://127.0.0.1:9001", "http://127.0.0.1:9002"],
      replica_zones: ["az-a", "az-b"],
    }],
  });
  assert(
    routing.selectEndpoint("default/catalog", undefined, true) ===
      "http://127.0.0.1:9002",
    "EVENTUAL prefers same-zone az-b warm follower",
  );
  assert(
    routing.selectEndpoint("default/catalog", undefined, false) ===
      "http://127.0.0.1:9001",
    "linearizable/writes route to owner",
  );
  assert(
    routing.selectFallbackEndpoint(
      "default/catalog",
      undefined,
      "http://127.0.0.1:9002",
    ) === "http://127.0.0.1:9001",
    "fallback from bounced warm follower returns owner",
  );
});
