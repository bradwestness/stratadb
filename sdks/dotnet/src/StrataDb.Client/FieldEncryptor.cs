using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace StrataDb.Client;

public sealed record EncryptedFieldPayload(
    [property: JsonPropertyName("alg")] string Alg,
    [property: JsonPropertyName("key_id")] string KeyId,
    [property: JsonPropertyName("nonce_hex")] string NonceHex,
    [property: JsonPropertyName("ciphertext_hex")] string CiphertextHex);

public sealed record EncryptedFieldEnvelope(
    [property: JsonPropertyName("$strata_enc")] EncryptedFieldPayload StrataEnc);

/// <summary>
/// Opt-in client-side AES-256-GCM field encryption producing the canonical cross-SDK
/// <c>$strata_enc</c> envelope where <c>ciphertext_hex</c> contains <c>ciphertext || 16-byte tag</c>.
/// </summary>
public sealed class FieldEncryptor
{
    private const string CanonicalAlg = "AES-256-GCM";
    private const int NonceLen = 12;
    private const int TagLen = 16;

    private readonly string _keyId;
    private readonly byte[] _key;

    public FieldEncryptor(string keyId, byte[] rawKey32)
    {
        if (rawKey32 is null || rawKey32.Length != 32)
        {
            throw new StrataException("InvalidArgument", "AES-256-GCM key must be 32 bytes");
        }
        if (string.IsNullOrEmpty(keyId))
        {
            throw new StrataException("InvalidArgument", "encryption key_id must not be empty");
        }
        _keyId = keyId;
        _key = (byte[])rawKey32.Clone();
    }

    public EncryptedFieldEnvelope EncryptValue<T>(T value, string? aad = "")
    {
        var plaintext = JsonSerializer.SerializeToUtf8Bytes(value);
        var nonce = RandomNumberGenerator.GetBytes(NonceLen);
        var combined = new byte[plaintext.Length + TagLen];
        var ciphertext = combined.AsSpan(0, plaintext.Length);
        var tag = combined.AsSpan(plaintext.Length, TagLen);
        using var aes = new AesGcm(_key, TagLen);
        aes.Encrypt(nonce, plaintext, ciphertext, tag, Encoding.UTF8.GetBytes(aad ?? ""));
        return new EncryptedFieldEnvelope(new EncryptedFieldPayload(
            CanonicalAlg,
            _keyId,
            Convert.ToHexStringLower(nonce),
            Convert.ToHexStringLower(combined)));
    }

    public T DecryptValue<T>(EncryptedFieldEnvelope envelope, string? aad = "")
    {
        var plaintext = DecryptPlaintext(envelope, aad);
        try
        {
            var result = JsonSerializer.Deserialize<T>(plaintext);
            if (result is null && !IsJsonNull(plaintext))
            {
                throw new StrataException("Deserialization", "decrypted JSON was null");
            }
            return result!;
        }
        catch (JsonException ex)
        {
            throw new StrataException("Deserialization", $"invalid decrypted JSON: {ex.Message}");
        }
    }

    private byte[] DecryptPlaintext(EncryptedFieldEnvelope? envelope, string? aad)
    {
        var enc = envelope?.StrataEnc
            ?? throw new StrataException("InvalidArgument", "missing $strata_enc envelope");
        if (enc.Alg != CanonicalAlg)
        {
            throw new StrataException("InvalidArgument", $"unsupported encryption algorithm '{enc.Alg}'");
        }
        if (enc.KeyId != _keyId)
        {
            throw new StrataException("InvalidArgument", $"unexpected key_id '{enc.KeyId}'");
        }
        if (enc.NonceHex is null || enc.CiphertextHex is null)
        {
            throw new StrataException("InvalidArgument", "missing nonce_hex or ciphertext_hex");
        }
        byte[] nonce;
        byte[] combined;
        try
        {
            nonce = Convert.FromHexString(enc.NonceHex);
            combined = Convert.FromHexString(enc.CiphertextHex);
        }
        catch (FormatException ex)
        {
            throw new StrataException("InvalidArgument", $"invalid hex in encrypted field: {ex.Message}");
        }
        if (nonce.Length != NonceLen || combined.Length < TagLen)
        {
            throw new StrataException("InvalidArgument", "invalid AES-256-GCM nonce or ciphertext length");
        }
        var ctLen = combined.Length - TagLen;
        var plaintext = new byte[ctLen];
        try
        {
            using var aes = new AesGcm(_key, TagLen);
            aes.Decrypt(
                nonce,
                combined.AsSpan(0, ctLen),
                combined.AsSpan(ctLen, TagLen),
                plaintext,
                Encoding.UTF8.GetBytes(aad ?? ""));
        }
        catch (CryptographicException ex)
        {
            throw new StrataException("InvalidArgument", $"AES-256-GCM authentication failed: {ex.Message}");
        }
        return plaintext;
    }

    private static bool IsJsonNull(byte[] utf8) =>
        Encoding.UTF8.GetString(utf8).Trim() == "null";
}
