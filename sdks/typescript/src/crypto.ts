/** Opt-in client-side AES-256-GCM field encryption (`specs/client-behavior.md`). */

import { StrataError } from "./errors.ts";
import { bytesToHex, hexToBytes } from "./keys.ts";

export interface EncryptedFieldEnvelope {
  readonly $strata_enc: {
    readonly alg: "AES-256-GCM";
    readonly key_id: string;
    readonly nonce_hex: string;
    readonly ciphertext_hex: string;
  };
}

const UTF8_ENC = new TextEncoder();
const UTF8_DEC = new TextDecoder();

export class FieldEncryptor {
  private readonly keyId: string;
  private readonly keyPromise: Promise<CryptoKey>;

  constructor(keyId: string, rawKey32: Uint8Array) {
    if (rawKey32.length !== 32) {
      throw new StrataError(
        "InvalidArgument",
        "AES-256-GCM key must be 32 bytes",
      );
    }
    this.keyId = keyId;
    const keyCopy = new Uint8Array(rawKey32);
    this.keyPromise = crypto.subtle.importKey(
      "raw",
      keyCopy,
      { name: "AES-GCM" },
      false,
      ["encrypt", "decrypt"],
    );
  }

  async encryptValue(
    value: unknown,
    aad = "",
  ): Promise<EncryptedFieldEnvelope> {
    const key = await this.keyPromise;
    const nonce = new Uint8Array(12);
    crypto.getRandomValues(nonce);
    const plaintext = UTF8_ENC.encode(JSON.stringify(value));
    const additionalData = UTF8_ENC.encode(aad);
    const cipherBuf = await crypto.subtle.encrypt(
      { name: "AES-GCM", iv: nonce, additionalData },
      key,
      plaintext,
    );
    return {
      $strata_enc: {
        alg: "AES-256-GCM",
        key_id: this.keyId,
        nonce_hex: bytesToHex(nonce),
        ciphertext_hex: bytesToHex(new Uint8Array(cipherBuf)),
      },
    };
  }

  async decryptValue<T = unknown>(
    envelope: EncryptedFieldEnvelope,
    aad = "",
  ): Promise<T> {
    const enc = envelope.$strata_enc;
    if (!enc || enc.key_id !== this.keyId) {
      throw new StrataError(
        "InvalidArgument",
        `unexpected encryption key_id '${enc?.key_id ?? ""}'`,
      );
    }
    const key = await this.keyPromise;
    const nonce = new Uint8Array(hexToBytes(enc.nonce_hex));
    const ciphertext = new Uint8Array(hexToBytes(enc.ciphertext_hex));
    const additionalData = UTF8_ENC.encode(aad);
    const plainBuf = await crypto.subtle.decrypt(
      { name: "AES-GCM", iv: nonce, additionalData },
      key,
      ciphertext,
    );
    return JSON.parse(UTF8_DEC.decode(plainBuf)) as T;
  }
}
