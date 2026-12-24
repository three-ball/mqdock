package broker

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/three-ball/mqdock/internal/config"
)

// connectProxy tunnels CONNECT requests that carry the login, and counts them.
func connectProxy(t *testing.T) (address string, asked chan string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	asked = make(chan string, 8)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				req, err := http.ReadRequest(bufio.NewReader(c))
				if err != nil {
					return
				}
				if req.Method != http.MethodConnect || req.Header.Get("Proxy-Authorization") != "Basic dXNlcjpwYXNz" {
					io.WriteString(c, "HTTP/1.1 407 Proxy Authentication Required\r\n\r\n")
					return
				}
				to, err := net.Dial("tcp", req.Host)
				if err != nil {
					return
				}
				defer to.Close()
				asked <- req.Host
				io.WriteString(c, "HTTP/1.1 200 Connection established\r\n\r\n")
				go io.Copy(to, c)
				io.Copy(c, to)
			}()
		}
	}()
	return ln.Addr().String(), asked
}

func TestDialMQTTThroughProxy(t *testing.T) {
	broker, ca := serveCert(t, "localhost", "localhost")
	_, port, _ := net.SplitHostPort(broker)
	proxyAddr, asked := connectProxy(t)
	cfg, err := tlsConfig(&config.TLS{CAPEM: ca})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	target := &url.URL{Scheme: "mqtts", Host: "localhost:" + port}

	via := func(user *url.Userinfo) httpConnect {
		return httpConnect{&url.URL{Host: proxyAddr, User: user}, &net.Dialer{}}
	}
	conn, err := dialMQTT(ctx, via(url.UserPassword("user", "pass")), target, cfg)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	if got := <-asked; got != target.Host {
		t.Error("tunnelled to", got)
	}
	if _, err := dialMQTT(ctx, via(nil), target, cfg); err == nil {
		t.Error("connected although the proxy refused")
	}
}
