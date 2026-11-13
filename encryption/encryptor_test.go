// Copyright (c) 2025 Couchbase, Inc.
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
//   http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software distributed under the
// License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
// either express or implied. See the License for the specific language governing permissions
// and limitations under the License.

package encryption

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/assert"
)

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	_, err := rand.Read(b)
	if err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return b
}

func TestNewAES256GCMEncryptor_InvalidKeyLength(t *testing.T) {
	tests := []struct {
		name    string
		keyLen  int
		wantErr bool
	}{
		{"too short", 16, true},
		{"too long", 64, true},
		{"exact 32 bytes", 32, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key := make([]byte, tt.keyLen)
			enc, err := NewAES256GCMEncryptor(key)
			if tt.wantErr {
				assert.Error(t, err)
				assert.Nil(t, enc)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, enc)
			}
		})
	}
}

func TestAES256GCMEncryptor_EncryptDecrypt_RoundTrip(t *testing.T) {
	key := randomBytes(t, 32)
	enc, err := NewAES256GCMEncryptor(key)
	assert.NoError(t, err)

	plaintext := []byte("secret data payload")
	data, err := enc.Encrypt(nil, plaintext)
	assert.NoError(t, err)

	// Layout is nonce || ciphertext || tag
	assert.Equal(t, GCMNonceSize+len(plaintext)+GCMTagSize, len(data))
	assert.False(t, bytes.Contains(data, plaintext))

	decrypted, err := enc.Decrypt(data, nil)
	assert.NoError(t, err)
	assert.True(t, bytes.Equal(plaintext, decrypted))
}

func TestAES256GCMEncryptor_Encrypt_UniqueNonces(t *testing.T) {
	key := randomBytes(t, 32)
	enc, err := NewAES256GCMEncryptor(key)
	assert.NoError(t, err)

	plaintext := []byte("same plaintext")
	nonces := make(map[string]bool)

	// Encrypt same plaintext multiple times
	for i := 0; i < 100; i++ {
		data, err := enc.Encrypt(nil, plaintext)
		assert.NoError(t, err)
		nonceHex := hex.EncodeToString(data[:GCMNonceSize])
		assert.False(t, nonces[nonceHex], "duplicate nonce detected")
		nonces[nonceHex] = true
	}
}

func TestAES256GCMEncryptor_Decrypt_TamperedCiphertext(t *testing.T) {
	key := randomBytes(t, 32)
	enc, err := NewAES256GCMEncryptor(key)
	assert.NoError(t, err)

	data, err := enc.Encrypt(nil, []byte("secret payload"))
	assert.NoError(t, err)

	// Tamper with ciphertext (just after the nonce)
	tampered := append([]byte{}, data...)
	tampered[GCMNonceSize] ^= 0xFF

	_, err = enc.Decrypt(tampered, nil)
	assert.Error(t, err)
}

func TestAES256GCMEncryptor_Decrypt_WrongNonce(t *testing.T) {
	key := randomBytes(t, 32)
	enc, err := NewAES256GCMEncryptor(key)
	assert.NoError(t, err)

	data, err := enc.Encrypt(nil, []byte("another secret"))
	assert.NoError(t, err)

	// Tamper with the nonce
	tampered := append([]byte{}, data...)
	tampered[0] ^= 0xFF

	_, err = enc.Decrypt(tampered, nil)
	assert.Error(t, err)
}

func TestAES256GCMEncryptor_Decrypt_TooShort(t *testing.T) {
	key := randomBytes(t, 32)
	enc, err := NewAES256GCMEncryptor(key)
	assert.NoError(t, err)

	_, err = enc.Decrypt(make([]byte, GCMNonceSize+GCMTagSize-1), nil)
	assert.Error(t, err)
}

func TestAES256GCMEncryptor_Decrypt_WithPreallocatedBuffer(t *testing.T) {
	key := randomBytes(t, 32)
	enc, err := NewAES256GCMEncryptor(key)
	assert.NoError(t, err)

	plaintext := []byte("roundtrip plaintext using buffer")
	data, err := enc.Encrypt(nil, plaintext)
	assert.NoError(t, err)

	// Preallocate buffer
	buffer := make([]byte, 0, len(plaintext))
	decrypted, err := enc.Decrypt(data, buffer)
	assert.NoError(t, err)
	assert.True(t, bytes.Equal(plaintext, decrypted))
}

func TestAES256GCMEncryptor_Decrypt_WithPrefixedBuffer(t *testing.T) {
	key := randomBytes(t, 32)
	enc, err := NewAES256GCMEncryptor(key)
	assert.NoError(t, err)

	plaintext := []byte("buffer dst append test")
	data, err := enc.Encrypt(nil, plaintext)
	assert.NoError(t, err)

	// Prefilled buffer - Open appends to dst
	prefix := []byte("PREFIX-")
	buffer := make([]byte, len(prefix), len(prefix)+len(plaintext))
	copy(buffer, prefix)

	decrypted, err := enc.Decrypt(data, buffer)
	assert.NoError(t, err)

	// Prefix should remain at start
	assert.True(t, bytes.HasPrefix(decrypted, prefix))
	// Plaintext should follow prefix
	suffix := decrypted[len(prefix):]
	assert.True(t, bytes.Equal(plaintext, suffix))
}

// TestAES256GCMEncryptor_EncryptAppendsToDst verifies the append contract that
// EncryptedFile.Write relies on: Encrypt keeps whatever is already in dst (the length
// prefix), appends nonce || ciphertext || tag after it, and reuses dst's backing array
// when it has room.
func TestAES256GCMEncryptor_EncryptAppendsToDst(t *testing.T) {
	key := randomBytes(t, 32)
	enc, err := NewAES256GCMEncryptor(key)
	assert.NoError(t, err)
	assert.Equal(t, GCMNonceSize+GCMTagSize, enc.Overhead())

	plaintext := []byte("appended plaintext")
	prefix := []byte{0xAA, 0xBB, 0xCC, 0xDD}
	dst := make([]byte, len(prefix), len(prefix)+len(plaintext)+enc.Overhead())
	copy(dst, prefix)

	out, err := enc.Encrypt(dst, plaintext)
	assert.NoError(t, err)

	// Prefix preserved, chunk appended, no reallocation.
	assert.Equal(t, prefix, out[:len(prefix)])
	assert.Equal(t, len(prefix)+len(plaintext)+enc.Overhead(), len(out))
	assert.Equal(t, &dst[:1][0], &out[:1][0], "Encrypt should reuse dst's backing array when it has capacity")

	// The appended part decrypts on its own.
	decrypted, err := enc.Decrypt(out[len(prefix):], nil)
	assert.NoError(t, err)
	assert.Equal(t, plaintext, decrypted)

	// A dst without enough capacity is grown, still keeping the prefix.
	out2, err := enc.Encrypt(append([]byte{}, prefix...), plaintext)
	assert.NoError(t, err)
	assert.Equal(t, prefix, out2[:len(prefix)])
	decrypted, err = enc.Decrypt(out2[len(prefix):], nil)
	assert.NoError(t, err)
	assert.Equal(t, plaintext, decrypted)
}

func TestAES256GCMEncryptor_Uninitialized(t *testing.T) {
	enc := &AES256GCMEncryptor{}

	_, err := enc.Encrypt(nil, []byte("test"))
	assert.Error(t, err)

	_, err = enc.Decrypt(make([]byte, 64), nil)
	assert.Error(t, err)
}

// TestAES256GCMEncryptor_DecryptLegacyChunk verifies that chunks written before the
// switch to module-generated nonces (8-byte counter + 4 random bytes, encrypted with
// cipher.NewGCM) are still readable. Both layouts are nonce || ciphertext || tag.
func TestAES256GCMEncryptor_DecryptLegacyChunk(t *testing.T) {
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i)
	}
	legacy, err := hex.DecodeString("0000000000000001deadbeef6318c2217043c30bdae710446e65ef4d218e0590b71ae2f9dab160141129bc2495abc5ba63af6f")
	assert.NoError(t, err)

	enc, err := NewAES256GCMEncryptor(key)
	assert.NoError(t, err)

	decrypted, err := enc.Decrypt(legacy, nil)
	assert.NoError(t, err)
	assert.Equal(t, "legacy xdcrDiffer chunk", string(decrypted))
}

func TestAES256GCMEncryptor_EncryptionLimit(t *testing.T) {
	key := randomBytes(t, 32)
	enc, err := NewAES256GCMEncryptor(key)
	assert.NoError(t, err)

	// Last allowed encryption succeeds
	enc.encryptCount.Store(MaxEncryptionsPerKey - 1)
	_, err = enc.Encrypt(nil, []byte("last"))
	assert.NoError(t, err)

	// Any further encryption with this key is refused
	_, err = enc.Encrypt(nil, []byte("one too many"))
	assert.Error(t, err)
}

func TestDeriveKeyPBKDF2(t *testing.T) {
	passphrase := []byte("correct horse battery staple")
	salt := []byte("1234567890abcdef") // 16 bytes

	key, err := DeriveKeyPBKDF2(passphrase, []byte(SaltPrefix+string(salt)), 5000, 32)
	assert.NoError(t, err)
	assert.Equal(t, 32, len(key))

	// Same inputs should produce same key
	key2, err := DeriveKeyPBKDF2(passphrase, []byte(SaltPrefix+string(salt)), 5000, 32)
	assert.NoError(t, err)
	assert.True(t, bytes.Equal(key, key2))

	// Different salt should produce different key
	key3, err := DeriveKeyPBKDF2(passphrase, []byte(SaltPrefix+"different_salt16"), 5000, 32)
	assert.NoError(t, err)
	assert.False(t, bytes.Equal(key, key3))

	// Different iterations should produce different key
	key4, err := DeriveKeyPBKDF2(passphrase, []byte(SaltPrefix+string(salt)), 6000, 32)
	assert.NoError(t, err)
	assert.False(t, bytes.Equal(key, key4))
}

// TestDeriveKeyPBKDF2_KnownAnswer pins the output against an independently computed
// PBKDF2-HMAC-SHA256 value (Python hashlib.pbkdf2_hmac), ensuring the switch from
// golang.org/x/crypto/pbkdf2 to crypto/pbkdf2 does not change derived keys, so existing
// files stay readable.
func TestDeriveKeyPBKDF2_KnownAnswer(t *testing.T) {
	key, err := DeriveKeyPBKDF2([]byte("correct horse battery staple"), []byte(SaltPrefix+"1234567890abcdef"), 1024, KeyLen)
	assert.NoError(t, err)
	assert.Equal(t, "5945005d39560e11ac763034706c8600e598f2bf87bdbc98147a990f9aaac9ce", hex.EncodeToString(key))
}

func TestGenerateSalt(t *testing.T) {
	// Test correct length generation
	salt, err := GenerateSalt(SaltLen)
	assert.NoError(t, err)
	assert.Equal(t, SaltLen, len(salt))

	// Test different lengths
	shortSalt, err := GenerateSalt(8)
	assert.NoError(t, err)
	assert.Equal(t, 8, len(shortSalt))

	longSalt, err := GenerateSalt(32)
	assert.NoError(t, err)
	assert.Equal(t, 32, len(longSalt))

	_, err = GenerateSalt(0)
	assert.Error(t, err)

	// Salts must be random: back-to-back salts must differ. The old implementation
	// (MB-75327) returned the same "YYYY-MM-DD HH:MM" timestamp for every call within a
	// minute, so it fails this check.
	seen := make(map[string]bool)
	for i := 0; i < 100; i++ {
		s, err := GenerateSalt(SaltLen)
		assert.NoError(t, err)
		assert.False(t, seen[string(s)], "duplicate salt generated")
		seen[string(s)] = true
	}
}

func TestCalibrateIterations(t *testing.T) {
	passphrase := []byte("test passphrase")
	salt, _ := GenerateSalt(SaltLen)

	iter, err := CalibrateIterations(passphrase, []byte(SaltPrefix+string(salt)), 32, CalibrationBudget, TargetDerivationTime)
	assert.NoError(t, err)
	assert.Greater(t, iter, 0)

	// Should be at least 1000 (minimum)
	assert.GreaterOrEqual(t, iter, 1000)
}

// TestCalibrateIterations_DerivationFailure checks that a PBKDF2 error during calibration
// is returned with its cause, along with 0 iterations instead of a made-up count.
func TestCalibrateIterations_DerivationFailure(t *testing.T) {
	salt, err := GenerateSalt(SaltLen)
	assert.NoError(t, err)

	// keyLen 0 is rejected by crypto/pbkdf2 in every mode.
	iter, err := CalibrateIterations([]byte("test passphrase"), []byte(SaltPrefix+string(salt)), 0, CalibrationBudget, TargetDerivationTime)
	assert.Equal(t, 0, iter)
	// The cause differs by mode ("keyLength must be larger than 0" normally, "keys shorter
	// than 112 bits" under fips140=only), so only check that it is wrapped and reported.
	assert.ErrorContains(t, err, "PBKDF2 calibration failed: PBKDF2 key derivation failed:")
}
