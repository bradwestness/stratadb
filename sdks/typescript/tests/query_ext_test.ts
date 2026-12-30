import { StrataClient } from "../src/mod.ts";

function assertEq<T>(actual: T, expected: T, label: string): void {
  if (JSON.stringify(actual) !== JSON.stringify(expected)) {
    throw new Error(
      `ASSERTION FAILED [${label}]: expected ${JSON.stringify(expected)}, got ${
        JSON.stringify(actual)
      }`,
    );
  }
}

Deno.test("query client dispatches getAsOf, history, aggregate, and watchBatch", async () => {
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

    await client.query.getAsOf({
      key: ["electronics", "sku-1"],
      as_of_micros: 123456,
    });
    await client.query.history({
      key: ["electronics", "sku-1"],
      since_micros: 10,
      as_of_micros: 200,
      limit: 25,
      reverse: true,
    });
    await client.query.aggregate({
      pattern: ["electronics", "*"],
      group_by: ["doc.brand"],
      filter_cel: "doc.stock > 0",
      metrics: [{ alias: "n", op: "COUNT" }],
      include_metrics: true,
    });
    await client.query.watchBatch({
      pattern: ["electronics", "*"],
      filter_cel: "doc.stock <= 5",
      include_initial: true,
      partition_id: "p0",
      max_items: 20,
      wait_ms: 50,
    });

    assertEq(
      seen.map((s) => s.path),
      [
        "/strata.v1.StrataData/Get",
        "/strata.v1.StrataData/History",
        "/strata.v1.StrataData/Aggregate",
        "/strata.v1.StrataFeed/Watch",
      ],
      "query ext paths",
    );
    assertEq(seen[0].body.as_of_micros, 123456, "as_of_micros");
    assertEq(seen[1].body.reverse, true, "history reverse");
    assertEq(seen[2].body.filter_cel, "doc.stock > 0", "aggregate cel");
    assertEq(seen[3].body.include_initial, true, "watch include_initial");
  } finally {
    await server.shutdown();
  }
});
