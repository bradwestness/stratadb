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
  } finally {
    await server.shutdown();
  }
});
