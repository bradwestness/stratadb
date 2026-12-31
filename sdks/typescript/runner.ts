/** Thin Deno stdio JSON-lines conformance runner (`specs/conformance.md` §1.3). */

import {
  bytesToHex,
  encodeKeyTuple,
  type EncryptedFieldEnvelope,
  FieldEncryptor,
  type FieldNamingPolicy,
  hexToBytes,
  type KeyElement,
  parseKeyPattern,
  StrataClient,
  StrataError,
  type TokenProvider,
  translateFieldName,
} from "./src/mod.ts";

interface RunnerReq {
  op: string;
  args?: Record<string, unknown>;
}

let client: StrataClient | null = null;

function okResp(value: unknown, attempts = 1): string {
  return JSON.stringify({ ok: true, value, error: null, attempts });
}

function errResp(err: unknown): string {
  if (err instanceof StrataError) {
    return JSON.stringify({
      ok: false,
      value: null,
      error: {
        kind: err.kind,
        reason: err.reason,
        message: err.message,
        outcome_unknown: err.outcomeUnknown,
      },
      attempts: err.attempts,
    });
  }
  return JSON.stringify({
    ok: false,
    value: null,
    error: {
      kind: "Internal",
      reason: "INTERNAL",
      message: err instanceof Error ? err.message : String(err),
      outcome_unknown: false,
    },
    attempts: 1,
  });
}

function parseTypedElements(raw: unknown): KeyElement[] {
  if (!Array.isArray(raw)) {
    throw new StrataError("InvalidArgument", "missing elements array");
  }
  return raw.map((item): KeyElement => {
    const obj = item as Record<string, unknown>;
    const ty = String(obj.type ?? "");
    switch (ty) {
      case "null":
        return { type: "null" };
      case "bool":
        return { type: "bool", value: Boolean(obj.value) };
      case "string":
        return { type: "string", value: String(obj.value) };
      case "bytes":
        return { type: "bytes", value: hexToBytes(String(obj.value)) };
      case "int64":
        return { type: "int64", value: BigInt(String(obj.value)) };
      case "timestamp":
        return { type: "timestamp", value: BigInt(String(obj.value)) };
      case "uint64":
        return { type: "uint64", value: BigInt(String(obj.value)) };
      case "float64":
        return {
          type: "float64",
          value: obj.value === "NaN" ? Number.NaN : Number(obj.value),
        };
      case "uuid":
        return { type: "uuid", value: String(obj.value) };
      default:
        throw new StrataError(
          "InvalidArgument",
          `unknown element type '${ty}'`,
        );
    }
  });
}

function requireClient(): StrataClient {
  if (!client) {
    throw new StrataError("InvalidArgument", "runner not configured");
  }
  return client;
}

function buildTokenProvider(raw: unknown): TokenProvider | undefined {
  if (!Array.isArray(raw) || raw.length === 0) {
    return undefined;
  }
  const tokens = raw.map((t) => String(t));
  let idx = 0;
  return ({ forceRefresh }) => {
    if (forceRefresh && idx + 1 < tokens.length) {
      idx++;
    }
    return { token: tokens[idx], expiresAtMs: Date.now() + 3_600_000 };
  };
}

async function handle(req: RunnerReq): Promise<string> {
  const args = req.args ?? {};
  try {
    switch (req.op) {
      case "configure": {
        client?.close();
        const provider = buildTokenProvider(args.refresh_tokens);
        const bearerToken = !provider && typeof args.bearer_token === "string"
          ? args.bearer_token
          : undefined;
        client = new StrataClient({
          baseUrl: String(args.base_url ?? ""),
          namespace: typeof args.namespace === "string"
            ? args.namespace
            : "default",
          keyspace: typeof args.keyspace === "string"
            ? args.keyspace
            : "default",
          maxRetries: typeof args.max_retries === "number"
            ? args.max_retries
            : 3,
          bearerToken,
          tokenProvider: provider,
        });
        return okResp({ configured: true });
      }
      case "encode_key": {
        const bytes = encodeKeyTuple(parseTypedElements(args.elements));
        return okResp({ hex: bytesToHex(bytes) });
      }
      case "field_name": {
        const policy = String(args.policy ?? "exact") as FieldNamingPolicy;
        return okResp({
          translated: translateFieldName(String(args.name ?? ""), policy),
        });
      }
      case "parse_pattern": {
        const parsed = parseKeyPattern(String(args.pattern ?? ""));
        return okResp({
          elements: parsed.map((
            p,
          ) => (p.kind === "any" ? "*" : p.element.type)),
        });
      }
      case "encrypt_field": {
        const enc = new FieldEncryptor(
          String(args.key_id ?? ""),
          hexToBytes(String(args.key_hex ?? "")),
        );
        const envelope = await enc.encryptValue(
          args.value,
          String(args.aad ?? ""),
        );
        return okResp({ envelope });
      }
      case "decrypt_field": {
        const enc = new FieldEncryptor(
          String(args.key_id ?? ""),
          hexToBytes(String(args.key_hex ?? "")),
        );
        const value = await enc.decryptValue(
          args.envelope as EncryptedFieldEnvelope,
          String(args.aad ?? ""),
        );
        return okResp({ value });
      }
      case "health": {
        const res = await requireClient().health();
        return okResp(res.value, res.attempts);
      }
      case "get_routing": {
        const res = await requireClient().getRouting();
        return okResp(res.value, res.attempts);
      }
      case "describe_keyspace": {
        const ks = args.keyspace && typeof args.keyspace === "object"
          ? (args.keyspace as { namespace: string; keyspace: string })
          : undefined;
        const res = await requireClient().describeKeyspace(ks);
        return okResp(res.value, res.attempts);
      }
      case "create_keyspace": {
        const res = await requireClient().admin.createKeyspace(
          args as Parameters<StrataClient["admin"]["createKeyspace"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "list_keyspaces": {
        const res = await requireClient().admin.listKeyspaces(
          args as Parameters<StrataClient["admin"]["listKeyspaces"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "drop_keyspace": {
        const res = await requireClient().admin.dropKeyspace(
          args as Parameters<StrataClient["admin"]["dropKeyspace"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "undrop_keyspace": {
        const res = await requireClient().admin.undropKeyspace(
          args as Parameters<StrataClient["admin"]["undropKeyspace"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "list_consumers": {
        const res = await requireClient().admin.listConsumers(
          args as Parameters<StrataClient["admin"]["listConsumers"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "drop_consumer": {
        const res = await requireClient().admin.dropConsumer(
          args as Parameters<StrataClient["admin"]["dropConsumer"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "get_index_advice": {
        const res = await requireClient().admin.getIndexAdvice(
          args as Parameters<StrataClient["admin"]["getIndexAdvice"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "get_as_of": {
        const res = await requireClient().query.getAsOf(
          args as Parameters<StrataClient["query"]["getAsOf"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "history": {
        const res = await requireClient().query.history(
          args as Parameters<StrataClient["query"]["history"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "aggregate": {
        const res = await requireClient().query.aggregate(
          args as Parameters<StrataClient["query"]["aggregate"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "watch": {
        const res = await requireClient().query.watchBatch(
          args as Parameters<StrataClient["query"]["watchBatch"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "put": {
        const res = await requireClient().put(
          args as Parameters<StrataClient["put"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "get": {
        const res = await requireClient().get(
          args as Parameters<StrataClient["get"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "get_many": {
        const res = await requireClient().getMany(
          args as Parameters<StrataClient["getMany"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "patch": {
        const res = await requireClient().patch(
          args as Parameters<StrataClient["patch"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "delete": {
        const res = await requireClient().delete(
          args as Parameters<StrataClient["delete"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "batch": {
        const res = await requireClient().batch(
          args as Parameters<StrataClient["batch"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "scan": {
        const res = await requireClient().scan(
          args as Parameters<StrataClient["scan"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "explain": {
        const res = await requireClient().explain(
          args as Parameters<StrataClient["explain"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "snapshot": {
        const res = await requireClient().snapshot(
          args as Parameters<StrataClient["snapshot"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "ensure_consumer": {
        const res = await requireClient().ensureConsumer(
          args as Parameters<StrataClient["ensureConsumer"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "subscribe": {
        const res = await requireClient().subscribeBatch(
          args as Parameters<StrataClient["subscribeBatch"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "checkpoint": {
        const res = await requireClient().checkpoint(
          args as Parameters<StrataClient["checkpoint"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "get_checkpoints": {
        const res = await requireClient().getCheckpoints(
          args as Parameters<StrataClient["getCheckpoints"]>[0],
        );
        return okResp(res.value, res.attempts);
      }
      case "close":
        client?.close();
        return okResp({ closed: true });
      default:
        throw new StrataError("InvalidArgument", `unsupported op '${req.op}'`);
    }
  } catch (err) {
    return errResp(err);
  }
}

async function main(): Promise<void> {
  const decoder = new TextDecoder();
  const encoder = new TextEncoder();
  let buffer = "";
  const chunk = new Uint8Array(16384);

  while (true) {
    const n = await Deno.stdin.read(chunk);
    if (n === null) break;
    buffer += decoder.decode(chunk.subarray(0, n), { stream: true });
    let nl = buffer.indexOf("\n");
    while (nl !== -1) {
      const line = buffer.slice(0, nl).trim();
      buffer = buffer.slice(nl + 1);
      if (line.length > 0) {
        const req = JSON.parse(line) as RunnerReq;
        const out = await handle(req);
        await Deno.stdout.write(encoder.encode(`${out}\n`));
        if (req.op === "close") return;
      }
      nl = buffer.indexOf("\n");
    }
  }
}

if (import.meta.main) {
  await main();
}
