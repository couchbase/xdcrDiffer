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
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"time"
	"unsafe"
)

// DeriveKeyPBKDF2 derives an encryption key from a passphrase using PBKDF2-HMAC-SHA256.
//
// This uses the standard library's crypto/pbkdf2, which is part of the FIPS 140-3
// validated Go Cryptographic Module, rather than golang.org/x/crypto/pbkdf2, which is
// outside the validated boundary. Both implement the same algorithm and produce identical
// keys (see TestDeriveKeyPBKDF2_KnownAnswer), so files written with the old package remain
// readable. Under GODEBUG=fips140=only, the stdlib version also enforces the FIPS minimums
// (salt >= 16 bytes, key >= 14 bytes, approved hash) and returns an error otherwise.
func DeriveKeyPBKDF2(passphrase, salt []byte, iterations, keyLen int) ([]byte, error) {
	// crypto/pbkdf2 takes the password as a string. unsafe.String makes a string header that
	// points at the caller's bytes, so this function does not add its own copy of the
	// passphrase (a plain string(passphrase) conversion would). This is safe because:
	//   - pbkdf2.Key does not keep a reference to the string after it returns, and
	//   - callers do not modify the passphrase while this call is running; they zero it
	//     only afterwards.
	//
	// This does not keep the passphrase out of memory entirely. Inside the Go Cryptographic
	// Module, pbkdf2.Key converts the string back with []byte(password), which copies it to
	// the heap, and HMAC copies it into its ipad/opad. Neither copy is zeroed, and neither
	// can be reached from here. golang.org/x/crypto/pbkdf2 took a []byte and so avoided the
	// first of those copies; that extra copy is the cost of using the validated module.
	// Callers should still zero their passphrase (MB-69066), which clears the original.
	var password string
	if len(passphrase) > 0 {
		password = unsafe.String(&passphrase[0], len(passphrase))
	}
	key, err := pbkdf2.Key(sha256.New, password, salt, iterations, keyLen)
	if err != nil {
		return nil, fmt.Errorf("PBKDF2 key derivation failed: %w", err)
	}
	return key, nil
}

// GenerateSalt generates a salt of the specified length from a cryptographically secure
// random source.
//
// The salt must be unpredictable and unique per session: NIST SP 800-132 requires at least
// 128 random bits (SaltLen = 16 bytes). If two sessions used the same salt and passphrase,
// they would derive the same AES key, so their encrypted files would share a key and their
// random GCM nonces could collide across sessions. Do not mix in timestamps or other
// guessable data; a previous version did, and truncation left only "YYYY-MM-DD HH:MM"
// (MB-75327).
func GenerateSalt(length int) ([]byte, error) {
	if length <= 0 {
		return nil, fmt.Errorf("invalid salt length %d", length)
	}
	salt := make([]byte, length)
	if _, err := io.ReadFull(rand.Reader, salt); err != nil {
		return nil, fmt.Errorf("failed to generate salt: %w", err)
	}
	return salt, nil
}

// CalibrateIterations benchmarks PBKDF2 within a time budget to find an iteration
// count whose single derivation time is close to targetDerivationDur.
//
// It returns an error if PBKDF2 rejects the inputs (for example a salt or key length below
// the FIPS minimums under GODEBUG=fips140=only).
func CalibrateIterations(passphrase, salt []byte, keyLen int, budgetDur, targetDerivationDur time.Duration) (iterations int, err error) {
	// deriveErr records a PBKDF2 failure inside measure. The search below uses the same
	// !ok exit for "time budget exhausted" and "derivation failed", so the failure is
	// reported here, on every return path, instead of a made-up iteration count.
	var deriveErr error
	defer func() {
		if deriveErr != nil {
			iterations, err = 0, fmt.Errorf("PBKDF2 calibration failed: %w", deriveErr)
		}
	}()

	// Minimum sane starting point.
	iter := 1000
	start := time.Now()

	// Measure helper.
	measure := func(it int) (time.Duration, bool) {
		if time.Since(start) >= budgetDur {
			return 0, false
		}
		t0 := time.Now()
		if _, err := DeriveKeyPBKDF2(passphrase, salt, it, keyLen); err != nil {
			deriveErr = err
			return 0, false
		}
		return time.Since(t0), true
	}

	// Handle extremely fast systems (avoid zero duration).
	dur, ok := measure(iter)
	if !ok {
		return iter, nil
	}

	maxIter := 1_000_000
	for dur < time.Millisecond && iter < maxIter {
		iter *= 2
		dur, ok = measure(iter)
		if !ok {
			return iter, nil
		}
	}

	// Exponential search to overshoot targetDerivationDur.
	lowIter := iter
	highIter, highDur := iter, dur
	for highDur < targetDerivationDur && time.Since(start) < budgetDur && highIter < maxIter {
		highIter *= 2
		dur, ok = measure(highIter)
		if !ok {
			break
		}
		highDur = dur
		lowIter = highIter / 2 // update lower bound
	}

	// If even doubled upper bound is still below target, return highest tested.
	if highDur < targetDerivationDur || time.Since(start) >= budgetDur || highIter >= maxIter {
		return highIter, nil
	}

	// Binary search between lowIter and highIter.
	best := lowIter
	for lowIter <= highIter && time.Since(start) < budgetDur {
		mid := (lowIter + highIter) / 2
		dur, ok = measure(mid)
		if !ok {
			break
		}
		if dur <= targetDerivationDur {
			best = mid
			lowIter = mid + 1
		} else {
			highIter = mid - 1
		}
	}

	return best, nil
}
