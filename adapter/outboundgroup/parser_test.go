package outboundgroup

import (
	"testing"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

func TestParseProxyGroupMultipleFiltersNoDuplicate(t *testing.T) {
	proxyMap := map[string]C.Proxy{
		"HK-HongKong": &groupMemberProxy{name: "HK-HongKong"},
		"JP-Tokyo":    &groupMemberProxy{name: "JP-Tokyo"},
		"US-LA":       &groupMemberProxy{name: "US-LA"},
	}
	allProxies := []string{"HK-HongKong", "JP-Tokyo", "US-LA"}

	group, err := ParseProxyGroup(map[string]any{
		"name":                "Filtered",
		"type":                "select",
		"include-all-proxies": true,
		"filter":              "HK`Hong`Tokyo",
	}, proxyMap, map[string]P.ProxyProvider{}, allProxies, nil)
	if err != nil {
		t.Fatalf("ParseProxyGroup failed: %v", err)
	}

	selector, ok := group.(*Selector)
	if !ok {
		t.Fatalf("expected *Selector, got %T", group)
	}

	got := selector.Proxies()
	if len(got) != 2 {
		t.Fatalf("expected 2 unique proxies, got %d (%v)", len(got), got)
	}
	if got[0].Name() != "HK-HongKong" || got[1].Name() != "JP-Tokyo" {
		t.Fatalf("unexpected proxies order/content: [%s, %s]", got[0].Name(), got[1].Name())
	}
}
