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
	"crypto/aes"
	"crypto/cipher"
	"fmt"
	"sync/atomic"
)

const (
	// GCMNonceSize is the size of the random nonce prepended to every GCM chunk.
	GCMNonceSize = 12
	// GCMTagSize is the size of the GCM authentication tag appended to every chunk.
	GCMTagSize = 16
	// MaxEncryptionsPerKey is the maximum number of encryptions allowed with a single key
	// when using module-generated 96-bit random nonces (FIPS 140-3 IG C.H, Scenario 2).
	//
	// With random nonces, the chance of two chunks colliding on the same nonce grows with
	// the number of chunks encrypted under one key. The Go Cryptographic Module's Security
	// Policy caps this at 2^32 so the collision probability stays negligible.
	//
	// The cap is enforced per AES256GCMEncryptor instance, i.e. per key per process. It is
	// not persisted: if a later run reopened an existing file to append to it (e.g. resuming
	// from a checkpoint), the factory would derive that file's key again with a fresh count,
	// so a key reused across runs would not be strictly bounded. That reopen path does not
	// work for encrypted files yet (MB-76156); revisit this when it does. Persisting a
	// counter in the file header would close the gap, but real runs write orders of
	// magnitude fewer chunks (each chunk is a buffered write or a log line), so this is a
	// safety net rather than an expected limit.
	MaxEncryptionsPerKey uint64 = 1 << 32
)

// AES256GCMEncryptor implements EncryptorDecryptor using AES-256-GCM.
//
// FIPS 140-3 note for reviewers: AES-GCM requires a nonce that is never reused with the
// same key. The Go Cryptographic Module (CMVP cert #5247) lists "AES GCM using arbitrary
// nonces for encryption" (i.e. cipher.NewGCM + Seal with a caller-built nonce) as
// non-approved, and Go rejects it under GODEBUG=fips140=only. The approved options are:
//
//   - IG C.H Scenario 1 (NewGCMForTLS12/TLS13/SSH): only valid inside those protocols.
//   - IG C.H Scenario 3 (counter nonce): internal to the module, not exported by
//     crypto/cipher.
//   - IG C.H Scenario 2 (cipher.NewGCMWithRandomNonce): the module draws a 96-bit nonce
//     from its own DRBG on every Seal. This is the only one available to application code,
//     and the one used here.
//
// Do not replace this with cipher.NewGCM or build nonces in this package.
type AES256GCMEncryptor struct {
	// aead is created once per key and is safe for concurrent use; Seal and Open do not
	// mutate it.
	aead cipher.AEAD
	// encryptCount is the number of encryptions performed with this key, enforced
	// against MaxEncryptionsPerKey.
	encryptCount atomic.Uint64
}

// Compile-time check that AES256GCMEncryptor implements EncryptorDecryptor
var _ EncryptorDecryptor = (*AES256GCMEncryptor)(nil)

// NewAES256GCMEncryptor creates a new AES-256-GCM encryptor with the given key.
// The key must be 32 bytes (256 bits). The key is copied into the cipher's key
// schedule, so the caller may zero it once this returns.
func NewAES256GCMEncryptor(key []byte) (*AES256GCMEncryptor, error) {
	if len(key) != KeyLen {
		return nil, fmt.Errorf("key must be %d bytes, got %d", KeyLen, len(key))
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return &AES256GCMEncryptor{aead: aead}, nil
}

// Overhead returns the number of bytes Encrypt adds to the plaintext: the module-generated
// nonce plus the authentication tag (GCMNonceSize + GCMTagSize = 28). It is also the
// minimum length of a valid encrypted chunk.
func (e *AES256GCMEncryptor) Overhead() int {
	if e.aead == nil {
		return GCMNonceSize + GCMTagSize
	}
	return e.aead.Overhead()
}

// Encrypt encrypts plaintext using AES-256-GCM with a module-generated random nonce and
// appends nonce || ciphertext || tag to dst, returning the extended slice (same contract as
// cipher.AEAD.Seal). Pass nil to allocate a new slice. Passing a reusable buffer with
// capacity for len(dst)+len(plaintext)+Overhead() avoids an allocation per call; dst must
// not overlap plaintext.
func (e *AES256GCMEncryptor) Encrypt(dst, plaintext []byte) ([]byte, error) {
	if e.aead == nil {
		return nil, fmt.Errorf("encryptor not initialized")
	}
	// Enforce the per-key encryption cap (see MaxEncryptionsPerKey).
	//
	// Why a cap: one operation is one Encrypt call, i.e. one chunk. Each chunk gets a
	// 96-bit random nonce from the module, and random nonces can collide (birthday bound).
	// A nonce reused under the same key breaks GCM: it leaks plaintext relationships and
	// allows forged chunks. At 2^32 encryptions the collision chance is ~2^-33 and grows
	// roughly with the square of the count beyond that, so NIST SP 800-38D §8.3 and the Go
	// module's Security Policy cap random-nonce GCM at 2^32 encryptions per key. The cap
	// is per key because a repeated nonce only matters under the same key; this encryptor
	// holds exactly one key, so the counter lives here.
	//
	// Why Add before the check: check-then-increment (Load >= max, then Add) would let two
	// goroutines both read max-1 and both encrypt, exceeding the cap. Add(1) increments
	// and returns the new value atomically, so each caller reserves a unique slot and
	// exactly the first 2^32 proceed regardless of concurrency. Refused calls still bump
	// the counter past the cap; that is harmless, since every later call is refused too
	// and a uint64 will not realistically overflow.
	if e.encryptCount.Add(1) > MaxEncryptionsPerKey {
		return nil, fmt.Errorf("encryption limit of %d operations per key reached", MaxEncryptionsPerKey)
	}
	// The nonce argument must be empty: with NewGCMWithRandomNonce the module generates
	// the nonce itself and prepends it to the output, so the result is already
	// nonce || ciphertext || tag, the same on-disk layout as before.
	return e.aead.Seal(dst, nil, plaintext, nil), nil
}

// Decrypt decrypts data laid out as nonce || ciphertext || tag.
// preAllocatedBuf can be provided for efficiency; if nil, a new buffer will be allocated.
//
// Decrypting with a nonce read back from storage is not restricted by FIPS 140-3 IG C.H
// (Additional Comment 7); only encryption must use a module-generated nonce. Because the
// layout is unchanged, chunks written before MB-75327 (which used an application-built
// nonce) decrypt here without any special handling.
func (e *AES256GCMEncryptor) Decrypt(data, preAllocatedBuf []byte) ([]byte, error) {
	if e.aead == nil {
		return nil, fmt.Errorf("encryptor not initialized")
	}
	// aead.Open would also reject short input; checking here gives a clearer error.
	if len(data) < e.aead.Overhead() {
		return nil, fmt.Errorf("encrypted data too short: %d < %d", len(data), e.aead.Overhead())
	}
	// The nonce argument is empty because Open reads it from the first GCMNonceSize bytes
	// of data. Open also verifies the tag, so tampered or truncated chunks fail here.
	return e.aead.Open(preAllocatedBuf, nil, data, nil)
}
