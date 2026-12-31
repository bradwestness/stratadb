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
    if (!keyId) {
      throw new StrataError(
        "InvalidArgument",
        "encryption key_id must not be empty",
      );
    }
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
    const enc = envelope?.$strata_enc;
    if (!enc || enc.alg !== "AES-256-GCM") {
      throw new StrataError(
        "InvalidArgument",
        `unsupported encryption algorithm '${enc?.alg ?? ""}'`,
      );
    }
    if (enc.key_id !== this.keyId) {
      throw new StrataError(
        "InvalidArgument",
        `unexpected encryption key_id '${enc.key_id ?? ""}'`,
      );
    }
    if (
      typeof enc.nonce_hex !== "string" ||
      typeof enc.ciphertext_hex !== "string"
    ) {
      throw new StrataError(
        "InvalidArgument",
        "missing nonce_hex or ciphertext_hex",
      );
    }
    const key = await this.keyPromise;
    const nonce = new Uint8Array(hexToBytes(enc.nonce_hex));
    const ciphertext = new Uint8Array(hexToBytes(enc.ciphertext_hex));
    if (nonce.length !== 12 || ciphertext.length < 16) {
      throw new StrataError(
        "InvalidArgument",
        "invalid AES-256-GCM nonce or ciphertext length",
      );
    }
    const additionalData = UTF8_ENC.encode(aad);
    let plainBuf: ArrayBuffer;
    try {
      plainBuf = await crypto.subtle.decrypt(
        { name: "AES-GCM", iv: nonce, additionalData },
        key,
        ciphertext,
      );
    } catch (err) {
      throw new StrataError(
        "InvalidArgument",
        `AES-256-GCM authentication failed: ${
          err instanceof Error ? err.message : String(err)
        }`,
      );
    }
    try {
      return JSON.parse(UTF8_DEC.decode(plainBuf)) as T;
    } catch (err) {
      throw new StrataError(
        "Deserialization",
        `invalid decrypted JSON: ${
          err instanceof Error ? err.message : String(err)
        }`,
      );
    }
  }
}
