package dns

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/metacubex/http"
)

func TestDoHTransportDoesNotRetainSelfReference(t *testing.T) {
	finalized := make(chan struct{})
	var rt http.RoundTripper

	func() {
		r := NewResolver(Config{
			Main: []NameServer{{Net: "udp", Addr: "1.1.1.1:53"}},
		})
		doh := newDoHClient("https://1.1.1.1/dns-query", r.Resolver, false, nil, nil, "").(*dnsOverHTTPS)
		runtime.SetFinalizer(doh, nil)
		runtime.SetFinalizer(doh, func(d *dnsOverHTTPS) {
			_ = d.Close()
			close(finalized)
		})

		var err error
		rt, err = doh.createTransport(context.Background())
		if err != nil {
			t.Fatalf("createTransport failed: %v", err)
		}
		_ = doh
	}()

	// Hold onto rt (simulating an idle HTTP/2 goroutine holding Transport).
	// Under the bug, rt.DialContext captures doh, preventing doh from being collected.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		runtime.Gosched()
		select {
		case <-finalized:
			runtime.KeepAlive(rt)
			return
		case <-time.After(20 * time.Millisecond):
		}
	}

	runtime.KeepAlive(rt)
	t.Fatal("dnsOverHTTPS was pinned by Transport.DialContext closure")
}

func TestDoHAndDoQShouldRetryClosedPooledErrors(t *testing.T) {
	doh := &dnsOverHTTPS{}
	doq := &dnsOverQUIC{}

	for _, err := range []error{
		io.EOF,
		io.ErrUnexpectedEOF,
		net.ErrClosed,
		syscall.ECONNRESET,
		errors.New("http2: client conn is closed"),
		errors.New("read tcp: connection reset by peer"),
	} {
		if !doh.shouldRetry(err) {
			t.Fatalf("DoH shouldRetry(%v) = false, want true", err)
		}
		if !doq.shouldRetry(err) {
			t.Fatalf("DoQ shouldRetry(%v) = false, want true", err)
		}
	}

	for _, err := range []error{context.Canceled, errors.New("dns rcode format error")} {
		if doh.shouldRetry(err) {
			t.Fatalf("DoH shouldRetry(%v) = true, want false", err)
		}
		if doq.shouldRetry(err) {
			t.Fatalf("DoQ shouldRetry(%v) = true, want false", err)
		}
	}
}
