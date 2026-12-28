/** Single-flight OIDC/JWT token provider cache with proactive expiry refresh and 401 retry (`AC-01`..`AC-06`). */

import { StrataError } from "./errors.ts";

export interface AccessToken {
  readonly token: string;
  readonly expiresAtMs?: number;
}

export type TokenResult = string | AccessToken;

export type TokenProvider = (opts: {
  readonly forceRefresh: boolean;
  readonly signal?: AbortSignal;
}) => Promise<TokenResult> | TokenResult;

export class TokenCache {
  private readonly staticToken?: string;
  private readonly provider?: TokenProvider;
  private readonly refreshAheadMs: number;
  private cached: AccessToken | null = null;
  private inflight: Promise<string> | null = null;

  constructor(opts: {
    bearerToken?: string;
    tokenProvider?: TokenProvider;
    refreshAheadMs?: number;
  }) {
    this.staticToken = opts.bearerToken;
    this.provider = opts.tokenProvider;
    this.refreshAheadMs = Math.max(0, opts.refreshAheadMs ?? 60_000);
  }

  get canRefresh(): boolean {
    return this.provider !== undefined;
  }

  async getToken(
    forceRefresh: boolean,
    signal?: AbortSignal,
  ): Promise<string | undefined> {
    if (!this.provider) {
      return this.staticToken;
    }
    if (!forceRefresh && this.cached && !this.isExpiring(this.cached)) {
      return this.cached.token;
    }
    if (!forceRefresh && this.inflight) {
      return await this.inflight;
    }
    const provider = this.provider;
    const promise = (async (): Promise<string> => {
      const raw = await provider({ forceRefresh, signal });
      const normalized: AccessToken = typeof raw === "string"
        ? { token: raw }
        : raw;
      if (!normalized.token || normalized.token.trim().length === 0) {
        throw new StrataError(
          "Unauthenticated",
          "token provider returned an empty token",
          { reason: "EMPTY_TOKEN" },
        );
      }
      this.cached = normalized;
      return normalized.token;
    })();
    this.inflight = promise;
    try {
      return await promise;
    } finally {
      if (this.inflight === promise) {
        this.inflight = null;
      }
    }
  }

  private isExpiring(tok: AccessToken): boolean {
    return tok.expiresAtMs !== undefined &&
      tok.expiresAtMs <= Date.now() + this.refreshAheadMs;
  }
}
