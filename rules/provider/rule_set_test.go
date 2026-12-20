package provider

import (
	"fmt"
	"net/netip"
	"testing"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type stubRuleProvider struct {
	name    string
	calls   int
	matchFn func(metadata *C.Metadata, helper C.RuleMatchHelper) (bool, string)
}

func (s *stubRuleProvider) Name() string               { return s.name }
func (s *stubRuleProvider) VehicleType() P.VehicleType { return P.Inline }
func (s *stubRuleProvider) Type() P.ProviderType       { return P.Rule }
func (s *stubRuleProvider) Initial() error             { return nil }
func (s *stubRuleProvider) Update() error              { return nil }
func (s *stubRuleProvider) Behavior() P.RuleBehavior   { return P.Classical }
func (s *stubRuleProvider) Count() int                 { return 1 }
func (s *stubRuleProvider) Strategy() any              { return nil }
func (s *stubRuleProvider) Match(metadata *C.Metadata, helper C.RuleMatchHelper) (bool, string) {
	s.calls++
	return s.matchFn(metadata, helper)
}

type stubTunnel struct {
	rps map[string]P.RuleProvider
	cb  *utils.Callback[P.RuleProvider]
}

func (s *stubTunnel) Providers() map[string]P.ProxyProvider          { return nil }
func (s *stubTunnel) RuleProviders() map[string]P.RuleProvider       { return s.rps }
func (s *stubTunnel) RuleUpdateCallback() *utils.Callback[P.RuleProvider] { return s.cb }

func withStubRuleProviders(t *testing.T, rps map[string]P.RuleProvider) {
	t.Helper()
	prev := tunnel
	SetTunnel(&stubTunnel{rps: rps, cb: utils.NewCallback[P.RuleProvider]()})
	t.Cleanup(func() { SetTunnel(prev) })
}

func TestRuleSetMemoizationAndInvalidation(t *testing.T) {
	ipProv := &stubRuleProvider{
		name: "ip-set",
		matchFn: func(metadata *C.Metadata, helper C.RuleMatchHelper) (bool, string) {
			if metadata.DstIP.IsValid() && metadata.DstIP == netip.MustParseAddr("1.2.3.4") {
				return true, "IP-CIDR,1.2.3.4/32"
			}
			return false, ""
		},
	}
	procProv := &stubRuleProvider{
		name: "proc-set",
		matchFn: func(metadata *C.Metadata, helper C.RuleMatchHelper) (bool, string) {
			if metadata.Process == "chrome.exe" {
				return true, "PROCESS-NAME,chrome.exe"
			}
			return false, ""
		},
	}
	resolvingProv := &stubRuleProvider{
		name: "resolving-set",
		matchFn: func(metadata *C.Metadata, helper C.RuleMatchHelper) (bool, string) {
			if !metadata.DstIP.IsValid() && helper.ResolveIP != nil {
				helper.ResolveIP()
				// Simulate an earlier no-resolve rule that would match on the next pass.
				return false, ""
			}
			return metadata.DstIP == netip.MustParseAddr("5.6.7.8"), "IP-CIDR,5.6.7.8/32"
		},
	}
	withStubRuleProviders(t, map[string]P.RuleProvider{
		ipProv.name:        ipProv,
		procProv.name:      procProv,
		resolvingProv.name: resolvingProv,
	})

	var cache C.RuleSetMatchCache
	meta := &C.Metadata{Host: "example.com"}
	helper := C.RuleMatchHelper{
		RuleSetCache: &cache,
		ResolveIP: func() {
			next := netip.MustParseAddr("1.2.3.4")
			if meta.DstIP != next {
				meta.DstIP = next
				cache.BumpMetaGen()
			}
		},
		FindProcess: func() {
			if meta.Process != "chrome.exe" {
				meta.Process = "chrome.exe"
				cache.BumpMetaGen()
			}
		},
	}

	rsIP, _ := NewRuleSet("ip-set", "PROXY", false, false)
	// First evaluation misses and memoizes.
	if ok, _ := rsIP.Match(meta, helper); ok || ipProv.calls != 1 {
		t.Fatalf("first match got ok=%v calls=%d, want false/1", ok, ipProv.calls)
	}
	// Second evaluation hits memo without re-invoking provider.
	if ok, _ := rsIP.Match(meta, helper); ok || ipProv.calls != 1 {
		t.Fatalf("second match got ok=%v calls=%d, want false/1", ok, ipProv.calls)
	}

	// ResolveIP mutates DstIP and bumps MetaGen -> memo invalidates.
	helper.ResolveIP()
	if ok, ada := rsIP.Match(meta, helper); !ok || ada != "PROXY" || ipProv.calls != 2 || meta.RuleDetail != "IP-CIDR,1.2.3.4/32" {
		t.Fatalf("post-resolve match got ok=%v ada=%q calls=%d detail=%q", ok, ada, ipProv.calls, meta.RuleDetail)
	}
	// Overwrite RuleDetail and verify memo hit restores it.
	meta.RuleDetail = "other-rule"
	if ok, _ := rsIP.Match(meta, helper); !ok || ipProv.calls != 2 || meta.RuleDetail != "IP-CIDR,1.2.3.4/32" {
		t.Fatalf("memoized hit did not restore detail: ok=%v calls=%d detail=%q", ok, ipProv.calls, meta.RuleDetail)
	}

	// Distinct isSrc / noResolveIP keys do not collide.
	rsIPNoRes, _ := NewRuleSet("ip-set", "DIRECT", false, true)
	rsIPSrc, _ := NewRuleSet("ip-set", "SRC", true, false)
	if ok, _ := rsIPNoRes.Match(meta, helper); !ok || ipProv.calls != 3 {
		t.Fatalf("no-resolve key collided: ok=%v calls=%d", ok, ipProv.calls)
	}
	if ok, _ := rsIPSrc.Match(meta, helper); ok || ipProv.calls != 4 {
		t.Fatalf("src key collided: ok=%v calls=%d", ok, ipProv.calls)
	}
	// Outer helper.ResolveIP == nil shares the effective no-resolve key.
	noResolveHelper := helper
	noResolveHelper.ResolveIP = nil
	if ok, _ := rsIP.Match(meta, noResolveHelper); !ok || ipProv.calls != 4 {
		t.Fatalf("expected effective no-resolve key hit, got ok=%v calls=%d", ok, ipProv.calls)
	}

	// FindProcess invalidation.
	rsProc, _ := NewRuleSet("proc-set", "PROC", false, false)
	if ok, _ := rsProc.Match(meta, helper); ok || procProv.calls != 1 {
		t.Fatalf("proc miss got ok=%v calls=%d", ok, procProv.calls)
	}
	if ok, _ := rsProc.Match(meta, helper); ok || procProv.calls != 1 {
		t.Fatalf("proc memo miss got ok=%v calls=%d", ok, procProv.calls)
	}
	helper.FindProcess()
	if ok, _ := rsProc.Match(meta, helper); !ok || procProv.calls != 2 || meta.RuleDetail != "PROCESS-NAME,chrome.exe" {
		t.Fatalf("proc post-find got ok=%v calls=%d detail=%q", ok, procProv.calls, meta.RuleDetail)
	}

	// Provider mutating metadata via ResolveIP mid-call must NOT cache stale intermediate result.
	var cache2 C.RuleSetMatchCache
	meta2 := &C.Metadata{Host: "example.org"}
	helper2 := C.RuleMatchHelper{
		RuleSetCache: &cache2,
		ResolveIP: func() {
			next := netip.MustParseAddr("5.6.7.8")
			if meta2.DstIP != next {
				meta2.DstIP = next
				cache2.BumpMetaGen()
			}
		},
	}
	rsResolving, _ := NewRuleSet("resolving-set", "PROXY", false, false)
	if ok, _ := rsResolving.Match(meta2, helper2); ok || resolvingProv.calls != 1 {
		t.Fatalf("first resolving match got ok=%v calls=%d", ok, resolvingProv.calls)
	}
	if ok, _ := rsResolving.Match(meta2, helper2); !ok || resolvingProv.calls != 2 || meta2.RuleDetail != "IP-CIDR,5.6.7.8/32" {
		t.Fatalf("second resolving match got ok=%v calls=%d detail=%q", ok, resolvingProv.calls, meta2.RuleDetail)
	}
	if ok, _ := rsResolving.Match(meta2, helper2); !ok || resolvingProv.calls != 2 {
		t.Fatalf("third resolving match should hit memo: ok=%v calls=%d", ok, resolvingProv.calls)
	}
}

func TestRuleSetMatchCacheOverflowAndWrap(t *testing.T) {
	var cache C.RuleSetMatchCache
	for i := 0; i < 12; i++ {
		key := C.RuleSetMatchKey{ProviderName: fmt.Sprintf("p-%d", i), MetaGen: cache.MetaGen}
		cache.Store(key, i%2 == 0, fmt.Sprintf("detail-%d", i))
	}
	for i := 0; i < 12; i++ {
		key := C.RuleSetMatchKey{ProviderName: fmt.Sprintf("p-%d", i), MetaGen: cache.MetaGen}
		matched, detail, ok := cache.Lookup(key)
		if !ok || matched != (i%2 == 0) || detail != fmt.Sprintf("detail-%d", i) {
			t.Fatalf("overflow entry %d mismatch: ok=%v matched=%v detail=%q", i, ok, matched, detail)
		}
	}
	// Wrap around uint8 must clear stale entries rather than aliasing gen 0.
	for i := 0; i < 256; i++ {
		cache.BumpMetaGen()
	}
	key := C.RuleSetMatchKey{ProviderName: "p-0", MetaGen: 0}
	if _, _, ok := cache.Lookup(key); ok {
		t.Fatal("expected cache reset after uint8 MetaGen wrap")
	}
}
