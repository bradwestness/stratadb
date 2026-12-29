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

/** Validates a bearer token is non-empty visible ASCII (`0x21..=0x7E`, no whitespace or CTLs). */
export function validateBearerToken(token: string): void {
  if (token.length === 0) {
    throw new StrataError(
      "Unauthenticated",
      "bearer token must not be empty",
      { reason: "EMPTY_TOKEN" },
    );
  }
  for (let i = 0; i < token.length; i++) {
    const code = token.charCodeAt(i);
    if (code < 0x21 || code > 0x7e) {
      throw new StrataError(
        "Unauthenticated",
        "bearer token contains invalid non-ASCII or whitespace characters",
        { reason: "INVALID_TOKEN" },
      );
    }
  }
}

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
    if (opts.bearerToken !== undefined) {
      validateBearerToken(opts.bearerToken);
    }
    this.staticToken = opts.bearerToken;
    this.provider = opts.tokenProvider;
    this.refreshAheadMs = Math.max(0, opts.refreshAheadMs ?? 300_000);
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
    if (forceRefresh) {
      this.cached = null;
    }
    return await this.startFetch(forceRefresh, signal);
  }

  /**
   * Single-flight coalesced forced refresh after HTTP 401: if another caller already rotated
   * away from `rejectedToken`, reuses the fresh token without invoking the provider again.
   * Evicts the rejected token before awaiting the provider so concurrent readers never reuse it.
   */
  async refreshIfMatches(
    rejectedToken: string | undefined,
    signal?: AbortSignal,
  ): Promise<string | undefined> {
    if (!this.provider) {
      return this.staticToken;
    }
    if (this.inflight) {
      const fresh = await this.inflight;
      if (fresh !== rejectedToken) {
        return fresh;
      }
    }
    if (
      this.cached &&
      this.cached.token !== rejectedToken &&
      (this.cached.expiresAtMs === undefined ||
        this.cached.expiresAtMs > Date.now())
    ) {
      return this.cached.token;
    }
    this.cached = null;
    return await this.startFetch(true, signal);
  }

  private async startFetch(
    forceRefresh: boolean,
    signal?: AbortSignal,
  ): Promise<string> {
    const provider = this.provider!;
    const promise = (async (): Promise<string> => {
      const raw = await provider({ forceRefresh, signal });
      const normalized: AccessToken = typeof raw === "string"
        ? { token: raw }
        : raw;
      validateBearerToken(normalized.token);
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
