package broker

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/three-ball/mqdock/internal/config"
)

// serveCert listens with a new self-signed certificate and returns it as PEM.
func serveCert(t *testing.T, cn string, sans ...string) (addr, ca string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: cn}, DNSNames: sans,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { _ = c.(*tls.Conn).Handshake(); c.Close() }()
		}
	}()
	return ln.Addr().String(), string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func TestAcceptCommonName(t *testing.T) {
	cnAddr, cnCA := serveCert(t, "*.example.test")
	sanAddr, sanCA := serveCert(t, "*.example.test", "other.test")
	_, otherCA := serveCert(t, "*.example.test")

	for name, c := range map[string]struct {
		addr, ca, host string
		ok             bool
	}{
		"common name":            {cnAddr, cnCA, "mq.example.test", true},
		"wrong name":             {cnAddr, cnCA, "mq.example.org", false},
		"two labels":             {cnAddr, cnCA, "a.mq.example.test", false},
		"an address":             {cnAddr, cnCA, "127.0.0.1", false},
		"another CA":             {cnAddr, otherCA, "mq.example.test", false},
		"SANs win over the name": {sanAddr, sanCA, "mq.example.test", false},
		"SANs as usual":          {sanAddr, sanCA, "other.test", true},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := tlsConfig(&config.TLS{CAPEM: c.ca})
			if err != nil {
				t.Fatal(err)
			}
			acceptCommonName(cfg, c.host)
			cfg.ServerName = c.host
			conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", c.addr, cfg)
			if err == nil {
				conn.Close()
			}
			if (err == nil) != c.ok {
				t.Errorf("err = %v, want ok=%v", err, c.ok)
			}
		})
	}
}
