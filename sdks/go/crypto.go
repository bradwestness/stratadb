package stratadb

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// EncryptedFieldEnvelope wraps an AES-256-GCM encrypted document field.
type EncryptedFieldEnvelope struct {
	StrataEnc struct {
		Alg           string `json:"alg"`
		KeyID         string `json:"key_id"`
		NonceHex      string `json:"nonce_hex"`
		CiphertextHex string `json:"ciphertext_hex"`
	} `json:"$strata_enc"`
}

// FieldEncryptor provides opt-in client-side AES-256-GCM field encryption.
type FieldEncryptor struct {
	keyID string
	aead  cipher.AEAD
}

// NewFieldEncryptor initializes an AES-256-GCM FieldEncryptor from a 32-byte key.
func NewFieldEncryptor(keyID string, rawKey []byte) (*FieldEncryptor, error) {
	if keyID == "" {
		return nil, &StrataError{
			Kind:    "InvalidArgument",
			Reason:  "BAD_KEY_ID",
			Message: "encryption key_id must not be empty",
		}
	}
	if len(rawKey) != 32 {
		return nil, &StrataError{
			Kind:    "InvalidArgument",
			Reason:  "BAD_KEY_LENGTH",
			Message: "AES-256-GCM key must be 32 bytes",
		}
	}
	block, err := aes.NewCipher(rawKey)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &FieldEncryptor{keyID: keyID, aead: aead}, nil
}

// EncryptValue marshals and encrypts a JSON value with associated data `aad`.
func (f *FieldEncryptor) EncryptValue(val any, aad string) (EncryptedFieldEnvelope, error) {
	var env EncryptedFieldEnvelope
	plain, err := json.Marshal(val)
	if err != nil {
		return env, err
	}
	nonce := make([]byte, f.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return env, err
	}
	ct := f.aead.Seal(nil, nonce, plain, []byte(aad))
	env.StrataEnc.Alg = "AES-256-GCM"
	env.StrataEnc.KeyID = f.keyID
	env.StrataEnc.NonceHex = hex.EncodeToString(nonce)
	env.StrataEnc.CiphertextHex = hex.EncodeToString(ct)
	return env, nil
}

// DecryptValue verifies and decrypts an EncryptedFieldEnvelope into `dest`.
func (f *FieldEncryptor) DecryptValue(env EncryptedFieldEnvelope, aad string, dest any) error {
	if env.StrataEnc.Alg != "AES-256-GCM" {
		return &StrataError{
			Kind:    "InvalidArgument",
			Reason:  "UNSUPPORTED_ALG",
			Message: fmt.Sprintf("unsupported encryption algorithm %q", env.StrataEnc.Alg),
		}
	}
	if env.StrataEnc.KeyID != f.keyID {
		return &StrataError{
			Kind:    "InvalidArgument",
			Reason:  "KEY_MISMATCH",
			Message: fmt.Sprintf("unexpected key_id %q", env.StrataEnc.KeyID),
		}
	}
	nonce, err := hex.DecodeString(env.StrataEnc.NonceHex)
	if err != nil || len(nonce) != f.aead.NonceSize() {
		return &StrataError{Kind: "InvalidArgument", Reason: "BAD_NONCE", Message: "invalid 12-byte GCM nonce"}
	}
	ct, err := hex.DecodeString(env.StrataEnc.CiphertextHex)
	if err != nil || len(ct) < f.aead.Overhead() {
		return &StrataError{Kind: "InvalidArgument", Reason: "BAD_CIPHERTEXT", Message: "invalid GCM ciphertext"}
	}
	plain, err := f.aead.Open(nil, nonce, ct, []byte(aad))
	if err != nil {
		return &StrataError{Kind: "InvalidArgument", Reason: "DECRYPT_FAILED", Message: err.Error()}
	}
	if err := json.Unmarshal(plain, dest); err != nil {
		return &StrataError{Kind: "Deserialization", Reason: "BAD_JSON", Message: err.Error()}
	}
	return nil
}
