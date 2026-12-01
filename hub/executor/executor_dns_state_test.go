package executor

import (
	"net/netip"
	"testing"

	"github.com/metacubex/mihomo/component/fakeip"
	"github.com/metacubex/mihomo/config"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/dns"
	"github.com/metacubex/mihomo/rules"
)

func TestMakeDNSStateKey(t *testing.T) {
	cfg := &config.DNS{
		Enable:         true,
		EnhancedMode:   C.DNSFakeIP,
		FakeIPRange:    netip.MustParsePrefix("198.18.0.1/16"),
		FakeIPRange6:   netip.MustParsePrefix("fdfe:dcba:9876::1/64"),
		FakeIPTTL:      1,
		NameServer: []dns.NameServer{{
			Net:    "https",
			Addr:   "1.1.1.1",
			Params: map[string]string{"b": "2", "a": "1"},
		}},
		DefaultNameserver: []dns.NameServer{
			{Net: "udp", Addr: "1.1.1.1:53"},
		},
	}

	before := makeDNSStateKey(cfg, true)
	if after := makeDNSStateKey(cfg, true); after != before {
		t.Fatalf("unchanged DNS config produced different state keys: %q != %q", before, after)
	}

	cfg.FakeIPRange = netip.MustParsePrefix("198.19.0.1/16")
	if after := makeDNSStateKey(cfg, true); after == before {
		t.Fatal("changed fake-ip range did not change DNS state key")
	}

	if nameServerStateKey([]dns.NameServer{{Params: map[string]string{"b": "2", "a": "1"}}}) !=
		nameServerStateKey([]dns.NameServer{{Params: map[string]string{"a": "1", "b": "2"}}}) {
		t.Fatal("DNS state key changed with only parameter map iteration order")
	}
}

func TestMakeDNSStateKeySkipperDeterministic(t *testing.T) {
	ruleA, err := rules.ParseRule("DOMAIN-SUFFIX", "example.com", "real-ip", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ruleB, err := rules.ParseRule("DOMAIN-SUFFIX", "example.com", "real-ip", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ruleC, err := rules.ParseRule("DOMAIN-KEYWORD", "steamcloud", "real-ip", nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	base1 := &config.DNS{
		Enable:        true,
		EnhancedMode:  C.DNSFakeIP,
		FakeIPRange:   netip.MustParsePrefix("198.18.0.1/16"),
		FakeIPSkipper: &fakeip.Skipper{Mode: C.FilterRule, Rules: []C.Rule{ruleA}},
	}
	base2 := &config.DNS{
		Enable:        true,
		EnhancedMode:  C.DNSFakeIP,
		FakeIPRange:   netip.MustParsePrefix("198.18.0.1/16"),
		FakeIPSkipper: &fakeip.Skipper{Mode: C.FilterRule, Rules: []C.Rule{ruleB}},
	}

	k1 := makeDNSStateKey(base1, true)
	k2 := makeDNSStateKey(base2, true)
	if k1 != k2 {
		t.Fatalf("distinct Skipper/Rule pointers with identical config produced different keys: %q != %q", k1, k2)
	}

	base3 := &config.DNS{
		Enable:        true,
		EnhancedMode:  C.DNSFakeIP,
		FakeIPRange:   netip.MustParsePrefix("198.18.0.1/16"),
		FakeIPSkipper: &fakeip.Skipper{Mode: C.FilterRule, Rules: []C.Rule{ruleC}},
	}
	if k3 := makeDNSStateKey(base3, true); k3 == k1 {
		t.Fatal("changed skipper rules did not change DNS state key")
	}

	bl1 := &config.DNS{
		Enable:        true,
		EnhancedMode:  C.DNSFakeIP,
		FakeIPRange:   netip.MustParsePrefix("198.18.0.1/16"),
		FakeIPSkipper: &fakeip.Skipper{Mode: C.FilterBlackList, RawFilter: []string{"+.lan"}},
	}
	bl2 := &config.DNS{
		Enable:        true,
		EnhancedMode:  C.DNSFakeIP,
		FakeIPRange:   netip.MustParsePrefix("198.18.0.1/16"),
		FakeIPSkipper: &fakeip.Skipper{Mode: C.FilterBlackList, RawFilter: []string{"+.lan"}},
	}
	if makeDNSStateKey(bl1, true) != makeDNSStateKey(bl2, true) {
		t.Fatal("identical RawFilter produced different DNS state keys")
	}
	bl2.FakeIPSkipper = &fakeip.Skipper{Mode: C.FilterWhiteList, RawFilter: []string{"+.lan"}}
	if makeDNSStateKey(bl1, true) == makeDNSStateKey(bl2, true) {
		t.Fatal("changed skipper mode did not change DNS state key")
	}
}
