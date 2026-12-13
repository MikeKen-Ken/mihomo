package outboundgroup

import (
	"testing"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/adapter/provider"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

func TestDownloadAutoFallsBackToUntestedNestedAutoGroupWhenLeavesDie(t *testing.T) {
	deadDl := adapter.NewProxy(outbound.NewDirect())
	// Mark deadDl as dead/timed-out for Download-Auto's test URL
	deadDlProxy := &groupMemberProxy{name: "dl-dead", delay: 0xffff}
	deadDlProxy.alive.Store(false)
	_ = deadDl

	healthyAutoLeaf := adapter.NewProxy(outbound.NewDirect())
	healthyAutoLeaf.RememberPassedDelay("https://www.gstatic.com/generate_204", 85)

	autoHC := provider.NewHealthCheck([]C.Proxy{healthyAutoLeaf}, "Auto", "https://www.gstatic.com/generate_204", 2000, 0, true, nil)
	autoPD, err := provider.NewCompatibleProvider("Auto", []C.Proxy{healthyAutoLeaf}, autoHC)
	if err != nil {
		t.Fatal(err)
	}
	autoGroup := NewFallback(&GroupCommonOption{
		Name:        "Auto",
		URL:         "https://www.gstatic.com/generate_204",
		TestTimeout: 2000,
		Lazy:        false,
	}, []P.ProxyProvider{autoPD})
	wrappedAuto := adapter.NewProxy(autoGroup)

	// Note: wrappedAuto itself has NEVER run URLTest directly (lazy Download-Auto).
	if !wrappedAuto.AliveForTestUrl("https://www.gstatic.com/generate_204") {
		t.Fatal("wrapped nested Auto group should delegate AliveForTestUrl to its healthy leaf")
	}
	if got := wrappedAuto.LastDelayForTestUrl("https://www.gstatic.com/generate_204"); got != 85 {
		t.Fatalf("wrapped nested Auto group delay = %d, want delegated 85ms", got)
	}

	dlHC := provider.NewHealthCheck([]C.Proxy{deadDlProxy, wrappedAuto}, "Download-Auto", "https://www.gstatic.com/generate_204", 1500, 0, true, nil)
	dlPD, err := provider.NewCompatibleProvider("Download-Auto", []C.Proxy{deadDlProxy, wrappedAuto}, dlHC)
	if err != nil {
		t.Fatal(err)
	}
	dlAutoGroup := NewFallback(&GroupCommonOption{
		Name:        "Download-Auto",
		URL:         "https://www.gstatic.com/generate_204",
		TestTimeout: 1500,
		Lazy:        true,
	}, []P.ProxyProvider{dlPD})
	dlAutoGroup.ReorderCachedProxies([]string{"dl-dead", "Auto"})

	if got := dlAutoGroup.Now(); got != "Auto" {
		t.Fatalf("Download-Auto selected %q when all download leaves were dead, want nested escape group \"Auto\"", got)
	}
}

func TestReorderCachedProxiesSyncsCompatibleProviderOrder(t *testing.T) {
	p1 := &groupMemberProxy{name: "low-score-yaml-first", delay: 60}
	p2 := &groupMemberProxy{name: "high-score-yaml-second", delay: 60}
	p1.alive.Store(true)
	p2.alive.Store(true)

	hc := provider.NewHealthCheck([]C.Proxy{p1, p2}, "Auto", "https://www.gstatic.com/generate_204", 2000, 0, true, nil)
	pd, err := provider.NewCompatibleProvider("Auto", []C.Proxy{p1, p2}, hc)
	if err != nil {
		t.Fatal(err)
	}
	group := NewFallback(&GroupCommonOption{
		Name:        "Auto",
		URL:         "https://www.gstatic.com/generate_204",
		TestTimeout: 2000,
	}, []P.ProxyProvider{pd})

	group.ReorderCachedProxies([]string{"high-score-yaml-second", "low-score-yaml-first"})

	gotProviderOrder := pd.Proxies()
	if len(gotProviderOrder) != 2 || gotProviderOrder[0].Name() != "high-score-yaml-second" {
		t.Fatalf("CompatibleProvider order was not synced with ReorderCachedProxies: [%s, %s]",
			gotProviderOrder[0].Name(), gotProviderOrder[1].Name())
	}
}
