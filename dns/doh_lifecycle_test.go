package dns

import (
	"context"
	"runtime"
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
