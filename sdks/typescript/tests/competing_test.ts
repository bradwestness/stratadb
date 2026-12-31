import { CompetingFeedConsumer, StrataClient } from "../src/mod.ts";

function assertEq<T>(actual: T, expected: T, label: string): void {
  if (JSON.stringify(actual) !== JSON.stringify(expected)) {
    throw new Error(
      `ASSERTION FAILED [${label}]: expected ${JSON.stringify(expected)}, got ${
        JSON.stringify(actual)
      }`,
    );
  }
}

Deno.test("CompetingFeedConsumer discovers partitions, follows splits, acks/nacks, extends lease, and drains", async () => {
  const seen: string[] = [];
  let pullCount = 0;

  const server = Deno.serve(
    { port: 0, hostname: "127.0.0.1", onListen: () => {} },
    async (req) => {
      const path = new URL(req.url).pathname;
      const body = await req.json();
      seen.push(`${path}:${body.partition_id ?? ""}`);

      if (path === "/strata.v1.StrataAdmin/GetRouting") {
        return Response.json({
          routing_version: 1,
          partitions: [{ partition_id: "p0" }],
        });
      }
      if (path === "/strata.v1.StrataFeed/ConsumePull") {
        pullCount++;
        if (body.partition_id === "p0" && pullCount === 1) {
          return Response.json({
            records: [
              {
                delivery_id: 10,
                op_index: 0,
                attempt: 1,
                lease_expires_at_ms: 9999,
                change: { key: ["ok"] },
              },
              {
                delivery_id: 11,
                op_index: 0,
                attempt: 1,
                lease_expires_at_ms: 9999,
                change: { key: ["bad"] },
              },
            ],
            sealed: {
              partition_id: "p0",
              split_at_position: 5,
              child_partition_ids: ["p1"],
            },
            acked_floor: 0,
            lag_entries: 2,
            in_flight: 2,
          });
        }
        return Response.json({
          records: [
            {
              delivery_id: 20,
              op_index: 0,
              attempt: 1,
              lease_expires_at_ms: 9999,
              change: { key: ["child"] },
            },
          ],
          sealed: null,
          acked_floor: 0,
          lag_entries: 1,
          in_flight: 1,
        });
      }
      if (path === "/strata.v1.StrataFeed/ConsumeAck") {
        return Response.json({
          acked_count: body.delivery_ids.length,
          acked_floor: 1,
          lag_entries: 0,
        });
      }
      if (path === "/strata.v1.StrataFeed/ConsumeNack") {
        return Response.json({ outcome: "requeued", attempts: 1 });
      }
      if (path === "/strata.v1.StrataFeed/ConsumeExtendLease") {
        return Response.json({ extended_count: body.delivery_ids.length });
      }
      if (path === "/strata.v1.StrataFeed/ConsumeRelease") {
        return Response.json({
          released_count: body.partition_id === "p1" ? 1 : 0,
        });
      }
      return new Response("not found", { status: 404 });
    },
  );

  try {
    const addr = server.addr as Deno.NetAddr;
    const client = new StrataClient({
      baseUrl: `http://127.0.0.1:${addr.port}`,
    });
    const consumer = new CompetingFeedConsumer(client, {
      consumerGroup: "orders",
      workerId: "pod-1",
      mode: "KEY_STICKY",
    });

    const out1 = await consumer.pollAndProcess((rec) => {
      if (rec.deliveryId === 11) {
        throw new Error("boom");
      }
    });
    assertEq(out1, { processed: 1, nacked: 1 }, "pollAndProcess outcome");

    const recs = await consumer.pull(4);
    assertEq(recs.length, 1, "child record count");
    assertEq(recs[0].partitionId, "p1", "followed split child p1");
    assertEq(await consumer.extendLease("p1", [20]), 1, "extendLease");
    assertEq(await consumer.drain(true), 1, "drain");
    assertEq(
      seen.includes("/strata.v1.StrataFeed/ConsumePull:p1"),
      true,
      "pulled p1",
    );
    assertEq(
      seen.includes("/strata.v1.StrataFeed/ConsumeRelease:p1"),
      true,
      "released p1",
    );
  } finally {
    await server.shutdown();
  }
});
