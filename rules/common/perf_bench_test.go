package common

import (
	"fmt"
	"testing"

	C "github.com/metacubex/mihomo/constant"
)

func BenchmarkDomainSuffixMatch(b *testing.B) {
	rule := NewDomainSuffix("googleapis.com", "PROXY")
	lowerMeta := &C.Metadata{Host: "play-fe.googleapis.com"}
	mixedMeta := &C.Metadata{Host: "Play-FE.GoogleAPIs.com"}
	missMeta := &C.Metadata{Host: "www.example.org"}

	b.Run("HitLower", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if ok, _ := rule.Match(lowerMeta, C.RuleMatchHelper{}); !ok {
				b.Fatal("expected match")
			}
		}
	})

	b.Run("HitMixedCase", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if ok, _ := rule.Match(mixedMeta, C.RuleMatchHelper{}); !ok {
				b.Fatal("expected match")
			}
		}
	})

	b.Run("Miss", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if ok, _ := rule.Match(missMeta, C.RuleMatchHelper{}); ok {
				b.Fatal("expected miss")
			}
		}
	})
}

func BenchmarkProcessWildcardMatch(b *testing.B) {
	rule, err := NewProcess("*Chrome*Helper*", "DIRECT", C.ProcessNameWildcard)
	if err != nil {
		b.Fatal(err)
	}
	meta := &C.Metadata{Process: "GoogleChromeHelper"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if ok, _ := rule.Match(meta, C.RuleMatchHelper{}); !ok {
			b.Fatal("expected match")
		}
	}
}

func buildMixedBenchmarkRules(n int) []C.Rule {
	rules := make([]C.Rule, 0, n)
	for i := 0; i < n; i++ {
		switch i % 4 {
		case 0:
			rules = append(rules, NewDomain(fmt.Sprintf("api-%d.example.com", i), "PROXY"))
		case 1:
			rules = append(rules, NewDomainSuffix(fmt.Sprintf("svc-%d.example.net", i), "PROXY"))
		case 2:
			rules = append(rules, NewDomainKeyword(fmt.Sprintf("kw-%d-cdn", i), "PROXY"))
		case 3:
			w, _ := NewDomainWildcard(fmt.Sprintf("*.edge-%d.example.org", i), "PROXY")
			rules = append(rules, w)
		}
	}
	return rules
}

func BenchmarkDomainRulesLinearScan(b *testing.B) {
	rules := buildMixedBenchmarkRules(500)
	missLower := &C.Metadata{Host: "unmatched.portal.internal"}
	missMixed := &C.Metadata{Host: "UnMatched.Portal.Internal"}
	tailHit := &C.Metadata{Host: "a.edge-499.example.org"}

	b.Run("MissLower500", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			for _, r := range rules {
				if ok, _ := r.Match(missLower, C.RuleMatchHelper{}); ok {
					b.Fatal("unexpected match")
				}
			}
		}
	})

	b.Run("MissMixed500", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			for _, r := range rules {
				if ok, _ := r.Match(missMixed, C.RuleMatchHelper{}); ok {
					b.Fatal("unexpected match")
				}
			}
		}
	})

	b.Run("TailHit500", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			matched := false
			for _, r := range rules {
				if ok, _ := r.Match(tailHit, C.RuleMatchHelper{}); ok {
					matched = true
					break
				}
			}
			if !matched {
				b.Fatal("expected tail hit")
			}
		}
	})
}

func TestRuleMatchCaseAndMutation(t *testing.T) {
	dom := NewDomain("Api.Example.COM", "PROXY")
	suf := NewDomainSuffix("GoogleAPIs.COM", "PROXY")
	kw := NewDomainKeyword("WeChat", "DIRECT")
	rx, err := NewDomainRegex(`^cdn-[0-9]+\.example\.com$`, "PROXY")
	if err != nil {
		t.Fatal(err)
	}
	wc, err := NewDomainWildcard("*.Edge.Example.ORG", "PROXY")
	if err != nil {
		t.Fatal(err)
	}
	proc, err := NewProcess("com.Android.*", "DIRECT", C.ProcessNameWildcard)
	if err != nil {
		t.Fatal(err)
	}

	meta := &C.Metadata{
		Host:    "API.EXAMPLE.COM",
		Process: "Com.Android.Vending",
	}

	if ok, _ := dom.Match(meta, C.RuleMatchHelper{}); !ok {
		t.Fatal("domain should match case-insensitively")
	}
	if ok, _ := proc.Match(meta, C.RuleMatchHelper{}); !ok {
		t.Fatal("process wildcard should match case-insensitively")
	}

	// Mutating Host on the same Metadata must invalidate any lower-case cache.
	meta.Host = "Play.GOOGLEAPIS.COM"
	if ok, _ := dom.Match(meta, C.RuleMatchHelper{}); ok {
		t.Fatal("mutated Host must not hit stale domain cache")
	}
	if ok, _ := suf.Match(meta, C.RuleMatchHelper{}); !ok {
		t.Fatal("mutated Host should match domain suffix")
	}

	// SniffHost overrides RuleHost(), but DomainWildcard must still match Host only.
	meta.Host = "sub.edge.example.org"
	meta.SniffHost = "CDN-42.Example.COM"
	if ok, _ := rx.Match(meta, C.RuleMatchHelper{}); !ok {
		t.Fatal("regex should match SniffHost via RuleHost")
	}
	if ok, _ := wc.Match(meta, C.RuleMatchHelper{}); !ok {
		t.Fatal("DomainWildcard should match Host even when SniffHost is set")
	}

	meta.Host = "other.example.net"
	if ok, _ := wc.Match(meta, C.RuleMatchHelper{}); ok {
		t.Fatal("DomainWildcard must not match SniffHost")
	}
	meta.SniffHost = "wx.WeChat.qq.com"
	if ok, _ := kw.Match(meta, C.RuleMatchHelper{}); !ok {
		t.Fatal("keyword should match updated SniffHost")
	}
}
