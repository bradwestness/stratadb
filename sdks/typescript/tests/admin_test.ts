import { StrataClient, StrataError } from "../src/mod.ts";

function assertEq<T>(actual: T, expected: T, label: string): void {
  if (JSON.stringify(actual) !== JSON.stringify(expected)) {
    throw new Error(
      `ASSERTION FAILED [${label}]: expected ${JSON.stringify(expected)}, got ${
        JSON.stringify(actual)
      }`,
    );
  }
}

Deno.test("admin client dispatches all 8 schema, consumer, and advice RPCs", async () => {
  const seen: Array<{ path: string; body: Record<string, unknown> }> = [];
  const server = Deno.serve({ port: 0, onListen: () => {} }, async (req) => {
    const url = new URL(req.url);
    const body = await req.json() as Record<string, unknown>;
    seen.push({ path: url.pathname, body });
    return Response.json({ ok: true });
  });

  try {
    const client = new StrataClient({
      baseUrl: `http://127.0.0.1:${server.addr.port}`,
      namespace: "retail",
      keyspace: "products",
      maxRetries: 0,
    });

    await client.admin.createKeyspace({
      spec: {
        keyspace: "products",
        key_levels: [{ name: "sku", level_type: "string" }],
      },
    });
    await client.admin.applySchema({ keyspaces: [] });
    await client.admin.listKeyspaces();
    await client.admin.dropKeyspace({ grace_period_seconds: 60 });
    await client.admin.undropKeyspace();
    await client.admin.listConsumers();
    await client.admin.dropConsumer({ consumer_group: "cg-1", force: true });
    await client.admin.getIndexAdvice();

    assertEq(
      seen.map((s) => s.path),
      [
        "/strata.v1.StrataAdmin/CreateKeyspace",
        "/strata.v1.StrataAdmin/ApplySchema",
        "/strata.v1.StrataAdmin/ListKeyspaces",
        "/strata.v1.StrataAdmin/DropKeyspace",
        "/strata.v1.StrataAdmin/UndropKeyspace",
        "/strata.v1.StrataAdmin/ListConsumers",
        "/strata.v1.StrataAdmin/DropConsumer",
        "/strata.v1.StrataAdmin/GetIndexAdvice",
      ],
      "admin paths",
    );
    assertEq(seen[0].body.if_not_exists, true, "if_not_exists default");
    assertEq(seen[1].body.namespace, "retail", "applySchema namespace");
    assertEq(seen[2].body.namespace, "retail", "listKeyspaces namespace");
    assertEq(seen[3].body.grace_period_seconds, 60, "dropKeyspace grace");
    assertEq(seen[6].body.consumer_group, "cg-1", "dropConsumer group");
    assertEq(seen[6].body.force, true, "dropConsumer force");

    await client.admin.setUpgradeGate({
      paused: true,
      target_version: "1.0.0-rc.1",
      reason: "rollout",
    });
    await client.admin.getUpgradeGate();
    await client.keyspace("products").deleteRange({
      startKey: ["a"],
      endKey: ["z"],
      maxDeletes: 50,
    });
    assertEq(
      seen.slice(-3).map((s) => s.path),
      [
        "/strata.v1.StrataAdmin/SetUpgradeGate",
        "/strata.v1.StrataAdmin/GetUpgradeGate",
        "/strata.v1.StrataData/DeleteRange",
      ],
      "upgrade gate & deleteRange paths",
    );
  } finally {
    await server.shutdown();
  }
});

Deno.test("PR C: archived durability check and Global/Local indexScan parity", async () => {
  const seenScans: Record<string, unknown>[] = [];
  const server = Deno.serve({ port: 0, onListen: () => {} }, async (req) => {
    const url = new URL(req.url);
    const body = await req.json() as Record<string, unknown>;
    if (url.pathname.endsWith("/Put")) {
      const ok = body.idempotency_key === "confirmed";
      return Response.json({
        version: { epoch: 1, position: 1 },
        achieved_durability: ok ? 2 : 1,
      });
    }
    if (url.pathname.endsWith("/DescribeKeyspace")) {
      return Response.json({
        routing_version: 1,
        schema_version: 3,
        spec: {
          indexes: [
            { name: "g_idx", scope: 2, state: 2 },
            { name: "l_idx", scope: 1, state: 2 },
          ],
        },
      });
    }
    if (url.pathname.endsWith("/Scan")) {
      seenScans.push(body);
      const ks = (body.keyspace as Record<string, string>)?.keyspace;
      if (ks === "products.index.g_idx") {
        return Response.json({
          documents: [
            {
              key: ["cp"],
              encoded_key: "00000001fe1000",
              json: { sourceKey: ["skip"] },
              version: { epoch: 1, position: 1 },
            },
            {
              key: ["x", "1"],
              encoded_key: "010201",
              json: {
                sourceKey: ["dead"],
                dead: true,
                sourceEpoch: 1,
                sourcePosition: 5,
              },
              version: { epoch: 1, position: 2 },
            },
            {
              key: ["x", "2"],
              encoded_key: "010202",
              json: {
                source_key_hex: "0277726f6e6700",
                sourceEpoch: 9,
                sourcePosition: 5,
              },
              version: { epoch: 1, position: 3 },
            },
            {
              key: ["x", "3"],
              encoded_key: "010203",
              json: {
                source_key_hex: "02676f6f6400",
                sourceEpoch: 2,
                sourcePosition: 7,
              },
              version: { epoch: 1, position: 4 },
            },
          ],
        });
      }
      return Response.json({
        documents: [{
          key: ["loc"],
          json: { name: "Local" },
          version: { epoch: 1, position: 1 },
        }],
      });
    }
    if (url.pathname.endsWith("/GetMany")) {
      return Response.json({
        items: [
          {
            request_index: 0,
            document: {
              key: ["wrong_epoch"],
              json: { name: "StaleEpoch" },
              version: { epoch: 2, position: 5 },
            },
          },
          {
            request_index: 1,
            document: {
              key: ["good"],
              json: { name: "Good" },
              version: { epoch: 2, position: 7 },
            },
          },
        ],
      });
    }
    return Response.json({ ok: true });
  });

  try {
    const client = new StrataClient({
      baseUrl: `http://127.0.0.1:${server.addr.port}`,
      namespace: "retail",
      keyspace: "products",
      maxRetries: 0,
    });
    const ks = client.keyspace<{ name: string }>("products");

    let unconfirmed = false;
    try {
      await ks.put(["k"], { name: "x" }, {
        durability: "archived",
        idempotencyKey: "legacy",
      });
    } catch (err) {
      unconfirmed = err instanceof StrataError &&
        err.reason === "ARCHIVE_DURABILITY_UNCONFIRMED" &&
        err.outcomeUnknown;
    }
    assertEq(unconfirmed, true, "reject unconfirmed archived durability");

    await ks.put(["k"], { name: "x" }, {
      durability: "archived",
      idempotencyKey: "confirmed",
    });

    const gDocs = await ks.indexScan("g_idx", "*");
    assertEq(gDocs.length, 1, "global index filters internal/dead/epoch");
    assertEq(gDocs[0].value.name, "Good", "global index doc");

    const lDocs = await ks.indexScan("l_idx", "*");
    assertEq(lDocs.length, 1, "local index doc");
    assertEq(seenScans[1].index_hint, "l_idx", "local index_hint forwarded");
    assertEq(
      (seenScans[1].keyspace as Record<string, string>).keyspace,
      "products",
      "local scans base keyspace",
    );
  } finally {
    await server.shutdown();
  }
});
