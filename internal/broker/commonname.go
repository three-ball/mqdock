package broker

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/asn1"
	"errors"
	"net"
	"strings"
)

var oidSubjectAltName = asn1.ObjectIdentifier{2, 5, 29, 17}

// acceptCommonName lets a server certificate with no subject alternative name be checked by
// its common name, as mosquitto and OpenSSL do, when the connection names its own CA. The
// chain is still verified against that CA only, and a certificate with names is held to them.
// shortcut: MQTT and Redis, whose one host is known; Kafka brokers need SANs until someone asks.
func acceptCommonName(cfg *tls.Config, host string) {
	if cfg == nil || cfg.RootCAs == nil {
		return // with the system's CAs, Go's own rules apply
	}
	roots := cfg.RootCAs
	cfg.InsecureSkipVerify = true // VerifyConnection does all of it
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		leaf := cs.PeerCertificates[0]
		opts := x509.VerifyOptions{Roots: roots, Intermediates: x509.NewCertPool()}
		for _, c := range cs.PeerCertificates[1:] {
			opts.Intermediates.AddCert(c)
		}
		if _, err := leaf.Verify(opts); err != nil {
			return &tls.CertificateVerificationError{UnverifiedCertificates: cs.PeerCertificates, Err: err}
		}
		for _, e := range leaf.Extensions {
			if e.Id.Equal(oidSubjectAltName) {
				return leaf.VerifyHostname(host)
			}
		}
		if matchCommonName(leaf.Subject.CommonName, host) {
			return nil
		}
		return errors.New("tls: the certificate's common name " + leaf.Subject.CommonName + " does not match " + host)
	}
}

// matchCommonName allows "*." to stand for exactly one label of a name, never of an address.
func matchCommonName(cn, host string) bool {
	cn, host = strings.ToLower(cn), strings.ToLower(strings.TrimSuffix(host, "."))
	if cn == "" || host == "" {
		return false
	}
	if cn == host {
		return true
	}
	label, rest, found := strings.Cut(host, ".")
	return net.ParseIP(host) == nil && found && label != "" && cn == "*."+rest
}
