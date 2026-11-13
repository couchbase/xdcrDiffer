// Copyright (c) 2025 Couchbase, Inc.
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
//   http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software distributed under the
// License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
// either express or implied. See the License for the specific language governing permissions
// and limitations under the License.

package file

// Tests for the single-buffer, single-syscall EncryptedFile.Write path (MB-75327).
// They check that the on-disk format is unchanged, that every chunk gets a fresh nonce,
// that no buffer is retained between writes, that concurrent writers produce intact
// chunks, and that chunks written the old way (separate prefix and ciphertext writes) still
// interleave correctly with chunks written the new way.

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"testing"

	"github.com/couchbase/xdcrDiffer/encryption"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sessionEncryptor returns the factory's session encryptor, used to decrypt raw chunks
// independently of EncryptedFile's read path.
func sessionEncryptor(t *testing.T, f *Factory) *encryption.AES256GCMEncryptor {
	t.Helper()
	enc, ok := f.encryptorCache[hex.EncodeToString(f.sessionConfig.Salt)]
	require.True(t, ok, "session encryptor not found")
	return enc
}

// openEncryptedForWrite opens a fresh encrypted file in a temp dir.
func openEncryptedForWrite(t *testing.T, f *Factory) (*EncryptedFile, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "write_test.enc")
	file, err := f.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0600, WriteMode)
	require.NoError(t, err)
	ef, ok := file.(*EncryptedFile)
	require.True(t, ok)
	return ef, path
}

// parseRawChunks reads the file at path byte by byte, independently of EncryptedFile:
// it skips the fixed-size header, then splits [4-byte BE length][nonce||ct||tag] chunks
// and decrypts each one with enc. It fails the test on any framing problem.
func parseRawChunks(t *testing.T, path string, enc *encryption.AES256GCMEncryptor) (plaintexts [][]byte, chunkLens []int) {
	t.Helper()
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(raw), encryption.HeaderLength)

	rest := raw[encryption.HeaderLength:]
	for len(rest) > 0 {
		require.GreaterOrEqual(t, len(rest), chunkLenPrefixSize, "truncated length prefix")
		n := int(binary.BigEndian.Uint32(rest[:chunkLenPrefixSize]))
		rest = rest[chunkLenPrefixSize:]
		require.GreaterOrEqual(t, len(rest), n, "chunk length prefix points past end of file")

		pt, err := enc.Decrypt(rest[:n], nil)
		require.NoError(t, err, "chunk failed to decrypt; framing is broken")
		plaintexts = append(plaintexts, pt)
		chunkLens = append(chunkLens, n)
		rest = rest[n:]
	}
	return plaintexts, chunkLens
}

func readAllDecrypted(t *testing.T, f *Factory, path string) []byte {
	t.Helper()
	r, err := f.OpenFile(path, os.O_RDONLY, 0, ReadMode)
	require.NoError(t, err)
	defer r.Close()
	data, err := r.ReadAll()
	require.NoError(t, err)
	return data
}

// TestEncryptedFile_Write_OnDiskFormat checks the exact framing of every chunk: a 4-byte
// big-endian length equal to len(plaintext)+28, followed by a chunk that decrypts to the
// plaintext, with no stray bytes in between or after. Sizes cover empty, tiny, and large
// chunks, in mixed order.
func TestEncryptedFile_Write_OnDiskFormat(t *testing.T) {
	factory := newTestFactory(t)
	enc := sessionEncryptor(t, factory)
	ef, path := openEncryptedForWrite(t, factory)

	inputs := [][]byte{
		{},
		[]byte("x"),
		randomBytes(t, 17),
		randomBytes(t, 4096),
		randomBytes(t, 70000),
		randomBytes(t, 3), // small after large: no bytes from the previous chunk may leak
		{},
	}
	for _, in := range inputs {
		n, err := ef.Write(in)
		require.NoError(t, err)
		assert.Equal(t, len(in), n)
	}
	require.NoError(t, ef.Close())

	plaintexts, chunkLens := parseRawChunks(t, path, enc)
	require.Len(t, plaintexts, len(inputs))
	for i, in := range inputs {
		assert.Equal(t, len(in)+enc.Overhead(), chunkLens[i], "chunk %d length prefix", i)
		assert.True(t, bytes.Equal(in, plaintexts[i]), "chunk %d plaintext mismatch", i)
	}

	// And through the normal read path.
	assert.Equal(t, bytes.Join(inputs, nil), readAllDecrypted(t, factory, path))
}

// TestEncryptedFile_Write_InputAndNonces checks that Write does not modify the caller's
// data and that identical plaintexts still get a fresh nonce per chunk.
func TestEncryptedFile_Write_InputAndNonces(t *testing.T) {
	factory := newTestFactory(t)
	enc := sessionEncryptor(t, factory)
	ef, path := openEncryptedForWrite(t, factory)

	first := randomBytes(t, 1024)
	firstCopy := append([]byte{}, first...)
	_, err := ef.Write(first)
	require.NoError(t, err)
	assert.Equal(t, firstCopy, first, "Write must not modify the caller's data")

	_, err = ef.Write(randomBytes(t, 1024))
	require.NoError(t, err)
	_, err = ef.Write([]byte("short"))
	require.NoError(t, err)
	require.NoError(t, ef.Close())

	// Identical plaintexts must still get distinct nonces.
	ef2, path2 := openEncryptedForWrite(t, factory)
	for i := 0; i < 50; i++ {
		_, err := ef2.Write([]byte("same plaintext"))
		require.NoError(t, err)
	}
	require.NoError(t, ef2.Close())
	raw, err := os.ReadFile(path2)
	require.NoError(t, err)
	nonces := make(map[string]bool)
	rest := raw[encryption.HeaderLength:]
	for len(rest) > 0 {
		n := int(binary.BigEndian.Uint32(rest[:chunkLenPrefixSize]))
		chunk := rest[chunkLenPrefixSize : chunkLenPrefixSize+n]
		nonce := string(chunk[:encryption.GCMNonceSize])
		assert.False(t, nonces[nonce], "nonce reused across chunks")
		nonces[nonce] = true
		rest = rest[chunkLenPrefixSize+n:]
	}
	assert.Len(t, nonces, 50)

	plaintexts, _ := parseRawChunks(t, path, enc)
	require.Len(t, plaintexts, 3)
	assert.Equal(t, firstCopy, plaintexts[0])
	assert.Equal(t, []byte("short"), plaintexts[2])
}

// TestEncryptedFile_Write_LargeChunk checks that a multi-megabyte chunk between small
// ones is framed and read back correctly.
func TestEncryptedFile_Write_LargeChunk(t *testing.T) {
	factory := newTestFactory(t)
	ef, path := openEncryptedForWrite(t, factory)

	small := randomBytes(t, 100)
	large := randomBytes(t, 4<<20+1)

	for _, in := range [][]byte{small, large, small} {
		_, err := ef.Write(in)
		require.NoError(t, err)
	}
	require.NoError(t, ef.Close())

	assert.Equal(t, bytes.Join([][]byte{small, large, small}, nil), readAllDecrypted(t, factory, path))
}

// TestEncryptedFile_Write_Concurrent has several goroutines write distinct records at the
// same time. Every chunk must parse and decrypt (no interleaved prefix/data) and the set of
// records read back must equal the set written. Run with -race to also check that
// concurrent encryption outside the lock is safe.
func TestEncryptedFile_Write_Concurrent(t *testing.T) {
	factory := newTestFactory(t)
	enc := sessionEncryptor(t, factory)
	ef, path := openEncryptedForWrite(t, factory)

	const writers, perWriter = 8, 200
	var wg sync.WaitGroup
	expected := make([]string, 0, writers*perWriter)
	var expMtx sync.Mutex

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				// Vary the size so chunks of different lengths interleave.
				rec := fmt.Sprintf("writer=%d,i=%d,pad=%s", w, i, bytes.Repeat([]byte{'a' + byte(w)}, (i*37)%500))
				if _, err := ef.Write([]byte(rec)); err != nil {
					t.Errorf("concurrent write failed: %v", err)
					return
				}
				expMtx.Lock()
				expected = append(expected, rec)
				expMtx.Unlock()
			}
		}(w)
	}
	wg.Wait()
	require.NoError(t, ef.Close())

	plaintexts, _ := parseRawChunks(t, path, enc)
	got := make([]string, len(plaintexts))
	for i, p := range plaintexts {
		got[i] = string(p)
	}
	sort.Strings(got)
	sort.Strings(expected)
	assert.Equal(t, expected, got)
}

// TestEncryptedFile_Write_MixedWithLegacyFraming appends a chunk written the old way
// (length prefix and Encrypt output as two separate writes) between chunks written by the
// new Write. All three must read back in order, proving the framing is byte-compatible.
func TestEncryptedFile_Write_MixedWithLegacyFraming(t *testing.T) {
	factory := newTestFactory(t)
	enc := sessionEncryptor(t, factory)
	ef, path := openEncryptedForWrite(t, factory)

	_, err := ef.Write([]byte("new-1;"))
	require.NoError(t, err)

	// Old-style framing, as Write did before this change.
	legacy, err := enc.Encrypt(nil, []byte("legacy;"))
	require.NoError(t, err)
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(legacy)))
	_, err = ef.file.Write(lenBuf[:])
	require.NoError(t, err)
	_, err = ef.file.Write(legacy)
	require.NoError(t, err)

	_, err = ef.Write([]byte("new-2"))
	require.NoError(t, err)
	require.NoError(t, ef.Close())

	assert.Equal(t, "new-1;legacy;new-2", string(readAllDecrypted(t, factory, path)))
}

// TestEncryptedFile_Read_RejectsShortChunk writes a chunk whose length is below the
// nonce+tag minimum. The reader must return an error rather than panic.
func TestEncryptedFile_Read_RejectsShortChunk(t *testing.T) {
	factory := newTestFactory(t)
	ef, path := openEncryptedForWrite(t, factory)

	short := make([]byte, 10)
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(short)))
	_, err := ef.file.Write(append(lenBuf[:], short...))
	require.NoError(t, err)
	require.NoError(t, ef.Close())

	r, err := factory.OpenFile(path, os.O_RDONLY, 0, ReadMode)
	require.NoError(t, err)
	defer r.Close()
	_, err = r.ReadAll()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "too short")
}

// TestEncryptedFile_Read_RejectsOversizedChunk writes a valid chunk followed by a length
// prefix that points past the end of the file, as a corrupted or truncated file would. The
// reader must return an error without allocating for the bogus length.
func TestEncryptedFile_Read_RejectsOversizedChunk(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prefix  uint32
		trailer int // bytes of data after the prefix
	}{
		{"max_uint32", math.MaxUint32, 64},
		{"truncated_by_one", 100, 99},
	} {
		t.Run(tc.name, func(t *testing.T) {
			factory := newTestFactory(t)
			ef, path := openEncryptedForWrite(t, factory)

			_, err := ef.Write([]byte("valid chunk;"))
			require.NoError(t, err)
			var lenBuf [4]byte
			binary.BigEndian.PutUint32(lenBuf[:], tc.prefix)
			_, err = ef.file.Write(append(lenBuf[:], make([]byte, tc.trailer)...))
			require.NoError(t, err)
			require.NoError(t, ef.Close())

			r, err := factory.OpenFile(path, os.O_RDONLY, 0, ReadMode)
			require.NoError(t, err)
			defer r.Close()

			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err = r.ReadAll()
			runtime.ReadMemStats(&after)

			require.Error(t, err)
			assert.Contains(t, err.Error(), "exceeds remaining file size")
			// Allocating for the bogus length would show up here as up to 4 GiB.
			assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20))
		})
	}
}

// TestEncryptedFile_Write_Allocations checks that a write allocates at most one buffer
// (prefix and chunk together), i.e. that Encrypt does not reallocate it. The bound is "at
// most" so that a Go release that removes an allocation inside the crypto module does not
// fail this test.
func TestEncryptedFile_Write_Allocations(t *testing.T) {
	factory := newTestFactory(t)
	ef, _ := openEncryptedForWrite(t, factory)
	defer ef.Close()

	data := randomBytes(t, 4096)
	allocs := testing.AllocsPerRun(200, func() {
		if _, err := ef.Write(data); err != nil {
			t.Fatal(err)
		}
	})
	assert.LessOrEqual(t, allocs, float64(1), "Write should allocate at most one buffer per call")
}

// BenchmarkEncryptedFile_Write compares writing a chunk as one buffer in one write call
// against writing the prefix and the Encrypt output as two separate writes. Both use the
// same encryptor, so this measures only the framing difference. It is not the pre-MB-75327
// code, which also created a new AES cipher and GCM on every Encrypt call.
func BenchmarkEncryptedFile_Write(b *testing.B) {
	passphrase := []byte("benchmark passphrase")
	factory := NewFactory(true, encryption.PBKDF2, nil)
	if err := factory.InitEncryption(false, passphrase); err != nil {
		b.Fatal(err)
	}
	enc := factory.encryptorCache[hex.EncodeToString(factory.sessionConfig.Salt)]

	for _, size := range []int{256, 4096, 65536} {
		data := bytes.Repeat([]byte{'d'}, size)

		b.Run(fmt.Sprintf("single-buffer/%d", size), func(b *testing.B) {
			f, err := factory.OpenFile(filepath.Join(b.TempDir(), "bench.enc"), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0600, WriteMode)
			if err != nil {
				b.Fatal(err)
			}
			defer f.Close()
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := f.Write(data); err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(fmt.Sprintf("two-writes/%d", size), func(b *testing.B) {
			f, err := factory.OpenFile(filepath.Join(b.TempDir(), "bench.enc"), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0600, WriteMode)
			if err != nil {
				b.Fatal(err)
			}
			defer f.Close()
			fd := f.(*EncryptedFile).file
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				ct, err := enc.Encrypt(nil, data)
				if err != nil {
					b.Fatal(err)
				}
				var lenBuf [4]byte
				binary.BigEndian.PutUint32(lenBuf[:], uint32(len(ct)))
				if _, err := fd.Write(lenBuf[:]); err != nil {
					b.Fatal(err)
				}
				if _, err := fd.Write(ct); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
