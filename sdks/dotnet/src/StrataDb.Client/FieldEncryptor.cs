using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace StrataDb.Client;

public sealed record EncryptedFieldPayload(
    [property: JsonPropertyName("alg")] string Alg,
    [property: JsonPropertyName("key_id")] string KeyId,
    [property: JsonPropertyName("nonce_hex")] string NonceHex,
    [property: JsonPropertyName("ciphertext_hex")] string CiphertextHex,
    [property: JsonPropertyName("tag_hex")] string TagHex);

public sealed record EncryptedFieldEnvelope(
    [property: JsonPropertyName("$strata_enc")] EncryptedFieldPayload StrataEnc);

/// <summary>Opt-in client-side AES-256-GCM field encryption.</summary>
public sealed class FieldEncryptor
{
    private readonly string _keyId;
    private readonly byte[] _key;

    public FieldEncryptor(string keyId, byte[] rawKey32)
    {
        if (rawKey32.Length != 32)
        {
            throw new StrataException("InvalidArgument", "AES-256-GCM key must be 32 bytes");
        }
        _keyId = keyId;
        _key = (byte[])rawKey32.Clone();
    }

    public EncryptedFieldEnvelope EncryptValue<T>(T value, string aad = "")
    {
        var plaintext = JsonSerializer.SerializeToUtf8Bytes(value);
        var nonce = RandomNumberGenerator.GetBytes(12);
        var ciphertext = new byte[plaintext.Length];
        var tag = new byte[16];
        using var aes = new AesGcm(_key, 16);
        aes.Encrypt(nonce, plaintext, ciphertext, tag, Encoding.UTF8.GetBytes(aad));
        return new EncryptedFieldEnvelope(new EncryptedFieldPayload(
            "AES-256-GCM",
            _keyId,
            Convert.ToHexStringLower(nonce),
            Convert.ToHexStringLower(ciphertext),
            Convert.ToHexStringLower(tag)));
    }

    public T DecryptValue<T>(EncryptedFieldEnvelope envelope, string aad = "")
    {
        var enc = envelope.StrataEnc;
        if (enc.KeyId != _keyId)
        {
            throw new StrataException("InvalidArgument", $"unexpected key_id '{enc.KeyId}'");
        }
        var nonce = Convert.FromHexString(enc.NonceHex);
        var ciphertext = Convert.FromHexString(enc.CiphertextHex);
        var tag = Convert.FromHexString(enc.TagHex);
        var plaintext = new byte[ciphertext.Length];
        using var aes = new AesGcm(_key, 16);
        aes.Decrypt(nonce, ciphertext, tag, plaintext, Encoding.UTF8.GetBytes(aad));
        return JsonSerializer.Deserialize<T>(plaintext)
            ?? throw new StrataException("Deserialization", "decrypted JSON was null");
    }
}
