// Package encrypt hides file contents from whoever can read the Telegram
// channel. It is AES-256 in counter mode: the ciphertext is exactly as long as
// the plaintext, so part alignment, range reads and seeking work unchanged.
// Each file has its own random 128-bit nonce; the keystream position of a byte
// is its offset in the file, so any block can be decrypted on its own.
//
// CTR does not authenticate. Integrity is the SHA-256 of every segment kept in
// the database (checked by `download`); someone who can rewrite messages in the
// channel could flip bits of a file that is only streamed. File names and the
// folder tree never leave the local database, so they need no encryption.
package encrypt

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

// KeyLen is the key size in bytes (AES-256).
const KeyLen = 32

// NonceLen is the per-file nonce size, one AES block.
const NonceLen = aes.BlockSize

var (
	// ErrNoKey means a file is encrypted but no encryption_key is configured.
	ErrNoKey = errors.New("file is encrypted but the config has no encryption_key")
	// ErrWrongKey means the configured key is not the one the file was written with.
	ErrWrongKey = errors.New("file was encrypted with a different encryption_key")
)

// ParseKey reads a key written as 64 hex characters. The error never repeats it.
func ParseKey(s string) ([]byte, error) {
	k, err := hex.DecodeString(strings.TrimSpace(s))
	if err != nil || len(k) != KeyLen {
		return nil, fmt.Errorf("encryption_key must be %d hex characters (for example from `openssl rand -hex %d`)", 2*KeyLen, KeyLen)
	}
	return k, nil
}

// KeyID is a short fingerprint of the key, stored with each encrypted file so a
// wrong key is reported instead of producing garbage. It does not reveal the key.
func KeyID(key []byte) []byte {
	h := sha256.Sum256(append([]byte("tgfuse key id\x00"), key...))
	return h[:8]
}

// NewNonce returns a fresh random nonce.
func NewNonce() ([]byte, error) {
	n := make([]byte, NonceLen)
	_, err := rand.Read(n)
	return n, err
}

// Stream returns the keystream for a file's bytes starting at off. Offsets
// that are not a multiple of the AES block size work too (the stream starts at
// the block before and skips ahead); real segment and block offsets are always
// multiples, so that costs nothing.
func Stream(key, nonce []byte, off int64) (cipher.Stream, error) {
	if len(key) != KeyLen || len(nonce) != NonceLen || off < 0 {
		return nil, fmt.Errorf("encrypt: bad key, nonce or offset %d", off)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	s := cipher.NewCTR(block, addBlocks(nonce, uint64(off/aes.BlockSize)))
	if skip := off % aes.BlockSize; skip > 0 {
		var junk [aes.BlockSize]byte
		s.XORKeyStream(junk[:skip], junk[:skip])
	}
	return s, nil
}

// addBlocks is nonce + n as one 128-bit big-endian number (wrapping), which is
// how CTR counts blocks.
func addBlocks(nonce []byte, n uint64) []byte {
	out := make([]byte, NonceLen)
	lo := binary.BigEndian.Uint64(nonce[8:]) + n
	hi := binary.BigEndian.Uint64(nonce[:8])
	if lo < n { // carry
		hi++
	}
	binary.BigEndian.PutUint64(out[:8], hi)
	binary.BigEndian.PutUint64(out[8:], lo)
	return out
}
