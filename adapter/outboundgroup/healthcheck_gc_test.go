package outboundgroup

import (
	"context"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type gcTestAdapter struct {
	*outbound.Base
}

func (a *gcTestAdapter) DialContext(context.Context, *C.Metadata) (C.Conn, error) {
	return nil, context.Canceled
}

func (a *gcTestAdapter) ListenPacketContext(context.Context, *C.Metadata) (C.PacketConn, error) {
	return nil, context.Canceled
}

func (a *gcTestAdapter) SupportUDP() bool { return false }

func (a *gcTestAdapter) Unwrap(*C.Metadata, bool) C.Proxy { return nil }

func (a *gcTestAdapter) DialContextWithDialer(context.Context, C.Dialer, *C.Metadata) (C.Conn, error) {
	return nil, context.Canceled
}

func (a *gcTestAdapter) ListenPacketContextWithDialer(context.Context, C.Dialer, *C.Metadata) (C.PacketConn, error) {
	return nil, context.Canceled
}

func (a *gcTestAdapter) StreamConnContext(context.Context, net.Conn, *C.Metadata) (net.Conn, error) {
	return nil, context.Canceled
}

func TestGroupHealthCheckCallbackDoesNotPinProvider(t *testing.T) {
	groupFinalized := make(chan struct{})

	func() {
		leaf := adapter.NewProxy(&gcTestAdapter{
			Base: outbound.NewBase(outbound.BaseOption{Name: "leaf-node", Type: C.Direct}),
		})
		proxiesMap := map[string]C.Proxy{"leaf-node": leaf}
		providersMap := map[string]P.ProxyProvider{}

		groupAdapter, err := ParseProxyGroup(map[string]any{
			"name":              "test-fallback-gc",
			"type":              "fallback",
			"proxies":           []string{"leaf-node"},
			"url":               "http://127.0.0.1:1/generate_204",
			"interval":          60,
			"lazy":              true,
			"max-connect-times": 5,
		}, proxiesMap, providersMap, []string{"leaf-node"}, nil)
		if err != nil {
			t.Fatalf("ParseProxyGroup failed: %v", err)
		}

		// Attach finalizer to the parsed group adapter (Fallback has no existing finalizer).
		runtime.SetFinalizer(groupAdapter, func(_ any) {
			close(groupFinalized)
		})

		// Simulate executor.loadProvider(cfg.Providers) starting the embedded CompatibleProvider's HealthCheck goroutine.
		for _, pd := range providersMap {
			if err := pd.Initial(); err != nil {
				t.Fatalf("provider.Initial failed: %v", err)
			}
		}

		// Keep providersMap/groupAdapter scoped only inside this closure.
		_ = groupAdapter
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		runtime.Gosched()
		select {
		case <-groupFinalized:
			return
		case <-time.After(20 * time.Millisecond):
		}
	}

	t.Fatal("ProxyGroup and CompatibleProvider were not garbage-collected because HealthCheck callback pinned GroupBase -> providers -> wrapper")
}
