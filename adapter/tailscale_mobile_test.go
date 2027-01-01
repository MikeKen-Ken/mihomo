//go:build cmfa && with_gvisor && !no_tailscale

package adapter

import (
	"testing"

	C "github.com/metacubex/mihomo/constant"
)

func TestParsedMobileTailnetReceivesRouteReset(t *testing.T) {
	proxy, err := ParseProxy(map[string]any{"type": "tailscale", "name": "TAILSCALE", "hostname": "test-mobile", "udp": true})
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Adapter().Close()
	reset, ok := proxy.Adapter().(C.NetworkStateResetter)
	if !ok {
		t.Fatal("parsed proxy does not expose the route recovery hook")
	}
	if err := reset.ResetNetworkState(); err != nil {
		t.Fatal(err)
	}
	if !proxy.SupportUDP() || proxy.Type() != C.Tailscale || !proxy.IsL3Protocol(&C.Metadata{}) {
		t.Fatal("mobile wrapper changed adapter capabilities")
	}
}
