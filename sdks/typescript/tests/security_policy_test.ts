import { RoutingState, StrataClient } from "../src/mod.ts";

function assertEq(actual: unknown, expected: unknown, label: string): void {
  if (actual !== expected) {
    throw new Error(`FAIL [${label}]: expected ${expected}, got ${actual}`);
  }
}

function assertThrows(fn: () => unknown, label: string): void {
  try {
    fn();
  } catch {
    return;
  }
  throw new Error(`FAIL [${label}]: expected error`);
}

Deno.test("RoutingState rejects cross-host, TLS downgrade, userinfo, and non-HTTP endpoints", () => {
  assertThrows(
    () => new StrataClient({ baseUrl: "file:///etc/passwd" }),
    "file scheme",
  );
  assertThrows(
    () => new StrataClient({ baseUrl: "http://user:pass@127.0.0.1:8080" }),
    "userinfo",
  );

  const rs = new RoutingState("https://db.internal:8080");
  assertEq(
    rs.validateRouteEndpoint("https://db.internal:8081"),
    "https://db.internal:8081",
    "same host different port",
  );
  assertEq(
    rs.validateRouteEndpoint("http://db.internal:8081"),
    undefined,
    "TLS downgrade blocked",
  );
  assertEq(
    rs.validateRouteEndpoint("https://evil.example:8080"),
    undefined,
    "cross-host blocked",
  );
  assertEq(
    rs.validateRouteEndpoint("https://169.254.169.254"),
    undefined,
    "metadata IP blocked",
  );
  assertEq(
    rs.validateRouteEndpoint("https://user@db.internal:8080"),
    undefined,
    "userinfo blocked",
  );
});
