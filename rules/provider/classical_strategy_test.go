package provider

import (
	"fmt"
	"net/netip"
	"testing"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/rules/common"
)

func testClassicalParseRule(tp, payload, target string, params []string, _ map[string][]C.Rule) (C.Rule, error) {
	switch tp {
	case "DOMAIN":
		return common.NewDomain(payload, target), nil
	case "DOMAIN-SUFFIX":
		return common.NewDomainSuffix(payload, target), nil
	case "DOMAIN-KEYWORD":
		return common.NewDomainKeyword(payload, target), nil
	case "IP-CIDR", "IP-CIDR6":
		isSrc, noResolve := common.ParseParams(params)
		return common.NewIPCIDR(payload, target, common.WithIPCIDRSourceIP(isSrc), common.WithIPCIDRNoResolve(noResolve))
	default:
		return nil, fmt.Errorf("unsupported test rule type: %s", tp)
	}
}

func buildMixedClassicalStrategy(n int) *classicalStrategy {
	s := NewClassicalStrategy(testClassicalParseRule)
	for i := 0; i < n; i++ {
		switch i % 4 {
		case 0:
			s.Insert(fmt.Sprintf("DOMAIN,api-%d.example.com", i))
		case 1:
			s.Insert(fmt.Sprintf("DOMAIN-SUFFIX,svc-%d.example.net", i))
		case 2:
			s.Insert(fmt.Sprintf("DOMAIN-KEYWORD,kw-%d-cdn", i))
		case 3:
			if i%20 == 3 {
				s.Insert(fmt.Sprintf("IP-CIDR,10.0.%d.0/24,no-resolve", (i/20)%250))
			} else {
				s.Insert(fmt.Sprintf("DOMAIN,edge-%d.example.org", i))
			}
		}
	}
	s.FinishInsert()
	return s
}

func TestClassicalStrategyParity(t *testing.T) {
	s := buildMixedClassicalStrategy(200)
	cases := []struct {
		meta       *C.Metadata
		wantMatch  bool
		wantDetail string
	}{
		{&C.Metadata{Host: "API-0.Example.COM"}, true, "Domain,api-0.example.com"},
		{&C.Metadata{Host: "sub.svc-197.example.net"}, true, "DomainSuffix,svc-197.example.net"},
		{&C.Metadata{Host: "cdn.kw-198-cdn.internal"}, true, "DomainKeyword,kw-198-cdn"},
		{&C.Metadata{DstIP: netip.MustParseAddr("10.0.1.42")}, true, "IPCIDR,10.0.1.0/24"},
		{&C.Metadata{Host: "no-match.portal.org", DstIP: netip.MustParseAddr("192.0.2.1")}, false, ""},
	}
	for _, tc := range cases {
		matched, detail := s.Match(tc.meta, C.RuleMatchHelper{})
		if matched != tc.wantMatch || detail != tc.wantDetail {
			t.Fatalf("Match(%+v) = (%v, %q), want (%v, %q)", tc.meta, matched, detail, tc.wantMatch, tc.wantDetail)
		}
	}
}

func BenchmarkClassicalStrategyMatch(b *testing.B) {
	s := buildMixedClassicalStrategy(1000)
	missMeta := &C.Metadata{Host: "unmatched.portal.internal", DstIP: netip.MustParseAddr("192.0.2.1")}
	tailHitMeta := &C.Metadata{Host: "edge-999.example.org", DstIP: netip.MustParseAddr("192.0.2.1")}
	kwHitMeta := &C.Metadata{Host: "static.kw-998-cdn.example.com", DstIP: netip.MustParseAddr("192.0.2.1")}

	b.Run("Miss1000", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if ok, _ := s.Match(missMeta, C.RuleMatchHelper{}); ok {
				b.Fatal("unexpected match")
			}
		}
	})

	b.Run("TailHit1000", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if ok, _ := s.Match(tailHitMeta, C.RuleMatchHelper{}); !ok {
				b.Fatal("expected match")
			}
		}
	})

	b.Run("KeywordTailHit1000", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if ok, _ := s.Match(kwHitMeta, C.RuleMatchHelper{}); !ok {
				b.Fatal("expected match")
			}
		}
	})
}
