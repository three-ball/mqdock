// Package secret encrypts what mqdock has to keep and read back, such as broker passwords.
package secret

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strings"
)

// Key is the master key.
type Key struct{ aead cipher.AEAD }

// Load reads 32 random bytes, written in base64, from a file.
func Load(file string) (*Key, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(data)))
	if err != nil || len(raw) != 32 {
		// The content is never quoted: it may be a key with one character wrong.
		return nil, fmt.Errorf("%s: want 32 bytes in base64, as \"head -c 32 /dev/urandom | base64\" writes them", file)
	}
	block, err := aes.NewCipher(raw)
	if err != nil {
		return nil, err
	}
	// Every Seal draws a random nonce and prepends it.
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return &Key{aead}, nil
}

// Seal encrypts plain. Opening it needs the same context, which ties it to its place.
func (k *Key) Seal(plain, context []byte) []byte { return k.aead.Seal(nil, nil, plain, context) }

// Open reverses Seal.
func (k *Key) Open(sealed, context []byte) ([]byte, error) {
	plain, err := k.aead.Open(nil, nil, sealed, context)
	if err != nil {
		return nil, errors.New("cannot decrypt: wrong master key, or the data was changed")
	}
	return plain, nil
}
