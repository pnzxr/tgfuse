package encrypt

import (
	"bytes"
	"crypto/rand"
	"strings"
	"testing"
)

func key(t *testing.T) []byte {
	t.Helper()
	k := make([]byte, KeyLen)
	rand.Read(k)
	return k
}

func xor(t *testing.T, k, n []byte, off int64, data []byte) []byte {
	t.Helper()
	s, err := Stream(k, n, off)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]byte, len(data))
	s.XORKeyStream(out, data)
	return out
}

// Any block can be decrypted alone: a stream started at an offset equals the
// same bytes of one run from zero. This is what makes seeking work.
func TestRandomAccessEqualsSequential(t *testing.T) {
	k := key(t)
	n, _ := NewNonce()
	plain := make([]byte, 10_000)
	rand.Read(plain)
	whole := xor(t, k, n, 0, plain)
	for _, off := range []int64{1, 15, 16, 17, 512, 5000, 4096, 9984} { // odd offsets too
		got := xor(t, k, n, off, plain[off:])
		if !bytes.Equal(got, whole[off:]) {
			t.Fatalf("stream at offset %d differs from the sequential one", off)
		}
	}
	if bytes.Equal(whole, plain) {
		t.Fatal("ciphertext equals plaintext")
	}
	if !bytes.Equal(xor(t, k, n, 0, whole), plain) {
		t.Fatal("decrypting did not give the plaintext back")
	}
}

func TestCounterCarries(t *testing.T) {
	n := bytes.Repeat([]byte{0xff}, 8)
	n = append(n, bytes.Repeat([]byte{0xff}, 8)...)
	if got := addBlocks(n, 1); !bytes.Equal(got, make([]byte, 16)) {
		t.Fatalf("all-ones + 1 = %x, want zeros", got)
	}
	low := append(make([]byte, 8), 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff)
	if got := addBlocks(low, 1); !bytes.Equal(got, append([]byte{0, 0, 0, 0, 0, 0, 0, 1}, make([]byte, 8)...)) {
		t.Fatalf("carry into the high half: %x", got)
	}
}

func TestDifferentFilesDifferentStreams(t *testing.T) {
	k := key(t)
	a, _ := NewNonce()
	b, _ := NewNonce()
	zero := make([]byte, 64)
	if bytes.Equal(xor(t, k, a, 0, zero), xor(t, k, b, 0, zero)) {
		t.Fatal("two files share a keystream")
	}
}

func TestParseKeyAndKeyID(t *testing.T) {
	good := strings.Repeat("ab", KeyLen)
	k, err := ParseKey(" " + good + "\n")
	if err != nil || len(k) != KeyLen {
		t.Fatalf("good key rejected: %v", err)
	}
	for _, bad := range []string{"", "xyz", good[:62], good + "00", strings.Repeat("zz", KeyLen)} {
		if _, err := ParseKey(bad); err == nil {
			t.Errorf("accepted %q", bad)
		} else if bad != "" && strings.Contains(err.Error(), bad) {
			t.Errorf("the error repeats the key: %v", err)
		}
	}
	other := append([]byte{}, k...)
	other[0] ^= 1
	if bytes.Equal(KeyID(k), KeyID(other)) || len(KeyID(k)) != 8 {
		t.Fatal("key ids do not tell keys apart")
	}
	if _, err := Stream(k, make([]byte, NonceLen), -1); err == nil {
		t.Fatal("a negative offset was accepted")
	}
	if _, err := Stream(k[:5], make([]byte, NonceLen), 0); err == nil {
		t.Fatal("a short key was accepted")
	}
}
