package io.stratadb.client;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/** Opt-in client-side AES-256-GCM field encryption using standard JCA primitives. */
public final class FieldEncryptor {
    private static final SecureRandom RNG = new SecureRandom();
    private final String keyId;
    private final SecretKeySpec secretKey;

    public FieldEncryptor(String keyId, byte[] rawKey32) {
        if (keyId == null || keyId.isEmpty()) {
            throw new StrataException("InvalidArgument", "encryption key_id must not be empty");
        }
        if (rawKey32 == null || rawKey32.length != 32) {
            throw new StrataException("InvalidArgument", "AES-256-GCM key must be 32 bytes");
        }
        this.keyId = keyId;
        this.secretKey = new SecretKeySpec(rawKey32.clone(), "AES");
    }

    public Map<String, Object> encryptValue(Object value, String aad) {
        try {
            byte[] nonce = new byte[12];
            RNG.nextBytes(nonce);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, secretKey, new GCMParameterSpec(128, nonce));
            if (aad != null && !aad.isEmpty()) {
                cipher.updateAAD(aad.getBytes(StandardCharsets.UTF_8));
            }
            byte[] plaintext = MiniJson.stringify(value).getBytes(StandardCharsets.UTF_8);
            byte[] ciphertext = cipher.doFinal(plaintext);

            Map<String, Object> inner = new LinkedHashMap<>();
            inner.put("alg", "AES-256-GCM");
            inner.put("key_id", keyId);
            inner.put("nonce_hex", StrataKeyCodec.toHex(nonce));
            inner.put("ciphertext_hex", StrataKeyCodec.toHex(ciphertext));
            Map<String, Object> envelope = new LinkedHashMap<>();
            envelope.put("$strata_enc", inner);
            return envelope;
        } catch (GeneralSecurityException ex) {
            throw new StrataException("Internal", "encryption failed: " + ex.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    public Object decryptValue(Map<String, Object> envelope, String aad) {
        if (envelope == null) {
            throw new StrataException("InvalidArgument", "missing $strata_enc envelope");
        }
        Object rawInner = envelope.get("$strata_enc");
        if (!(rawInner instanceof Map<?, ?> inner)) {
            throw new StrataException("InvalidArgument", "missing $strata_enc envelope");
        }
        if (!"AES-256-GCM".equals(inner.get("alg"))) {
            throw new StrataException("InvalidArgument", "unsupported encryption algorithm");
        }
        if (!keyId.equals(inner.get("key_id"))) {
            throw new StrataException("InvalidArgument", "unexpected encryption key_id");
        }
        try {
            byte[] nonce = StrataKeyCodec.fromHex(String.valueOf(inner.get("nonce_hex")));
            byte[] ciphertext = StrataKeyCodec.fromHex(String.valueOf(inner.get("ciphertext_hex")));
            if (nonce.length != 12 || ciphertext.length < 16) {
                throw new StrataException("InvalidArgument", "invalid AES-256-GCM nonce or ciphertext length");
            }
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, secretKey, new GCMParameterSpec(128, nonce));
            if (aad != null && !aad.isEmpty()) {
                cipher.updateAAD(aad.getBytes(StandardCharsets.UTF_8));
            }
            byte[] plain = cipher.doFinal(ciphertext);
            return MiniJson.parse(new String(plain, StandardCharsets.UTF_8));
        } catch (GeneralSecurityException ex) {
            throw new StrataException("InvalidArgument", "decryption failed: " + ex.getMessage());
        }
    }
}
