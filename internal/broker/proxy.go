package broker

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"time"

	netproxy "golang.org/x/net/proxy"
)

// MQTT goes through the proxy of ALL_PROXY, socks5:// or http://, unless NO_PROXY lists the
// broker. HTTP_PROXY and HTTPS_PROXY are left alone: they are for web requests, and are often
// set on machines whose brokers must be reached directly.
func init() {
	netproxy.RegisterDialerType("http", func(u *url.URL, forward netproxy.Dialer) (netproxy.Dialer, error) {
		return httpConnect{u, forward}, nil
	})
}

// dialMQTT opens the network connection to a broker, with TLS when t is set.
func dialMQTT(ctx context.Context, via netproxy.Dialer, u *url.URL, t *tls.Config) (net.Conn, error) {
	conn, err := dialThrough(ctx, via, u.Host)
	if err != nil || t == nil {
		return conn, err
	}
	cfg := t.Clone()
	if cfg.ServerName == "" {
		cfg.ServerName = u.Hostname()
	}
	secure := tls.Client(conn, cfg)
	if err := secure.HandshakeContext(ctx); err != nil {
		conn.Close()
		return nil, err
	}
	return secure, nil
}

// environmentProxy is a direct dialer when no proxy is set.
func environmentProxy() netproxy.Dialer { return netproxy.FromEnvironmentUsing(&net.Dialer{}) }

func dialThrough(ctx context.Context, d netproxy.Dialer, address string) (net.Conn, error) {
	if cd, ok := d.(netproxy.ContextDialer); ok {
		return cd.DialContext(ctx, "tcp", address)
	}
	return d.Dial("tcp", address)
}

// httpConnect asks an HTTP proxy for a tunnel.
type httpConnect struct {
	proxy   *url.URL
	forward netproxy.Dialer
}

func (h httpConnect) Dial(network, address string) (net.Conn, error) {
	return h.DialContext(context.Background(), network, address)
}

func (h httpConnect) DialContext(ctx context.Context, _, address string) (net.Conn, error) {
	conn, err := dialThrough(ctx, h.forward, h.proxy.Host)
	if err != nil {
		return nil, fmt.Errorf("proxy: %w", err)
	}
	// The proxy's answer is bound by ctx too.
	stop := context.AfterFunc(ctx, func() { conn.SetDeadline(time.Unix(1, 0)) })
	err = h.tunnel(conn, address)
	if !stop() && err == nil {
		err = ctx.Err()
	}
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("proxy: %w", err)
	}
	return conn, nil
}

func (h httpConnect) tunnel(conn net.Conn, address string) error {
	req := &http.Request{Method: http.MethodConnect, URL: &url.URL{Opaque: address}, Host: address, Header: http.Header{}}
	if user := h.proxy.User; user != nil {
		password, _ := user.Password()
		req.Header.Set("Proxy-Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(user.Username()+":"+password)))
	}
	if err := req.Write(conn); err != nil {
		return err
	}
	r := bufio.NewReader(conn)
	res, err := http.ReadResponse(r, req)
	if err != nil {
		return err
	}
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("refused the tunnel: %s", res.Status)
	}
	if r.Buffered() > 0 {
		return errors.New("sent data before the client did") // an MQTT broker waits to be spoken to
	}
	return nil
}
