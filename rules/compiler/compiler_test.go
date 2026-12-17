package compiler

import (
	"fmt"
	"math/rand"
	"net/netip"
	"testing"

	C "github.com/metacubex/mihomo/constant"
	RC "github.com/metacubex/mihomo/rules/common"
	RW "github.com/metacubex/mihomo/rules/wrapper"
)

func evalLinear(rules []C.Rule, meta *C.Metadata, accept func(C.Rule, string) bool) (C.Rule, bool) {
	for _, r := range rules {
		if matched, ada := r.Match(meta, C.RuleMatchHelper{}); matched && accept(r, ada) {
			return r, true
		}
	}
	return nil, false
}

func assertMatchSame(t *testing.T, rules []C.Rule, plan *Plan, meta *C.Metadata, accept func(C.Rule, string) bool) {
	t.Helper()
	wantRule, wantOK := evalLinear(rules, meta, accept)
	gotRule, gotOK := plan.Match(meta, C.RuleMatchHelper{}, accept)
	if gotOK != wantOK {
		t.Fatalf("Match(%+v) ok=%v, want %v (got=%v want=%v)", meta.RuleHost(), gotOK, wantOK, gotRule, wantRule)
	}
	if !wantOK {
		return
	}
	if gotRule.RuleType() != wantRule.RuleType() || gotRule.Payload() != wantRule.Payload() || gotRule.Adapter() != wantRule.Adapter() {
		t.Fatalf("Match(%q) = (%v,%q,%q), want (%v,%q,%q)",
			meta.RuleHost(),
			gotRule.RuleType(), gotRule.Payload(), gotRule.Adapter(),
			wantRule.RuleType(), wantRule.Payload(), wantRule.Adapter())
	}
}

func TestCompileMatchesLinearEquivalence(t *testing.T) {
	ipRule, err := RC.NewIPCIDR("10.0.0.0/8", "DIRECT", RC.WithIPCIDRNoResolve(true))
	if err != nil {
		t.Fatal(err)
	}
	wcRule, err := RC.NewDomainWildcard("*.edge.example.org", "PROXY")
	if err != nil {
		t.Fatal(err)
	}

	// Deterministic edge-case rule list:
	// - parent suffix before child exact domain
	// - keyword before exact
	// - duplicate payloads within a run
	// - interleaved non-compilable rules (IP-CIDR, DOMAIN-WILDCARD)
	// - unicode keyword and PASS/rejected-adapter fallback
	rules := []C.Rule{
		RC.NewDomainSuffix("google.com", "PASS_ADAPTER"),
		RC.NewDomain("play.google.com", "PROXY"),
		RC.NewDomainKeyword("google", "REJECT"),
		RC.NewDomainSuffix("google.com", "BACKUP"),
		RC.NewDomain("play.google.com", "DIRECT"),
		wcRule,
		RC.NewDomainKeyword("ads", "REJECT"),
		RC.NewDomainKeyword("track", "REJECT"),
		RC.NewDomainKeyword("cdn", "PROXY"),
		RC.NewDomainKeyword("bücher", "DIRECT"),
		RC.NewDomain("cdn.example.net", "DIRECT"),
		RC.NewDomainSuffix("example.net", "PROXY"),
		ipRule,
		RC.NewMatch("FINAL"),
	}

	plan := Compile(rules)

	hosts := []string{
		"",
		"play.google.com",
		"PLAY.GOOGLE.COM",
		"mail.google.com",
		"google.com",
		"a.edge.example.org",
		"my-ads-cdn.example.net",
		"cdn.example.net",
		"BÜCHER.example.org",
		"foo..com",
		"bar.com.",
		"unknown.portal.org",
	}

	acceptAll := func(_ C.Rule, _ string) bool { return true }
	rejectPass := func(_ C.Rule, adapter string) bool { return adapter != "PASS_ADAPTER" }

	for _, h := range hosts {
		meta := &C.Metadata{Host: h, DstIP: netip.MustParseAddr("10.1.2.3")}
		assertMatchSame(t, rules, plan, meta, acceptAll)
		assertMatchSame(t, rules, plan, meta, rejectPass)

		// Also verify MatchFirst parity on a copy without MATCH or with MATCH.
		gotFirst, gotOK := plan.MatchFirst(meta, C.RuleMatchHelper{})
		wantFirst, wantOK := evalLinear(rules, meta, acceptAll)
		if gotOK != wantOK || (wantOK && (gotFirst.RuleType() != wantFirst.RuleType() || gotFirst.Payload() != wantFirst.Payload())) {
			t.Fatalf("MatchFirst(%q) = (%v,%v), want (%v,%v)", h, gotOK, gotFirst, wantOK, wantFirst)
		}
	}

	// SniffHost override test
	sniffMeta := &C.Metadata{Host: "1.2.3.4", SniffHost: "PLAY.GOOGLE.COM"}
	assertMatchSame(t, rules, plan, sniffMeta, rejectPass)

	// Randomized property test over 300 mixed rules and 200 queries.
	rng := rand.New(rand.NewSource(42))
	randRules := make([]C.Rule, 0, 300)
	adapters := []string{"PROXY", "DIRECT", "PASS_ADAPTER", "REJECT"}
	for i := 0; i < 300; i++ {
		ada := adapters[rng.Intn(len(adapters))]
		switch rng.Intn(5) {
		case 0:
			randRules = append(randRules, RC.NewDomain(fmt.Sprintf("h%d.d%d.example.com", rng.Intn(25), rng.Intn(10)), ada))
		case 1:
			randRules = append(randRules, RC.NewDomainSuffix(fmt.Sprintf("d%d.example.com", rng.Intn(15)), ada))
		case 2:
			randRules = append(randRules, RC.NewDomainKeyword(fmt.Sprintf("kw%d", rng.Intn(20)), ada))
		case 3:
			w, _ := RC.NewDomainWildcard(fmt.Sprintf("*.d%d.example.com", rng.Intn(10)), ada)
			randRules = append(randRules, w)
		case 4:
			randRules = append(randRules, RC.NewDomainSuffix(fmt.Sprintf("s%d.net", rng.Intn(10)), ada))
		}
	}
	randPlan := Compile(randRules)
	for q := 0; q < 200; q++ {
		h := fmt.Sprintf("H%d-kw%d.d%d.example.com", rng.Intn(30), rng.Intn(25), rng.Intn(20))
		if q%10 == 0 {
			h = fmt.Sprintf("sub.s%d.net", rng.Intn(12))
		}
		meta := &C.Metadata{Host: h}
		assertMatchSame(t, randRules, randPlan, meta, acceptAll)
		assertMatchSame(t, randRules, randPlan, meta, rejectPass)
	}
}

func TestRuleWrapperDisableAndHitCount(t *testing.T) {
	w0 := RW.NewRuleWrapper(RC.NewDomain("a.example.com", "PROXY"))
	w1 := RW.NewRuleWrapper(RC.NewDomainSuffix("example.com", "DIRECT"))
	w2 := RW.NewRuleWrapper(RC.NewDomainKeyword("example", "REJECT"))
	w3 := RW.NewRuleWrapper(RC.NewDomain("other.example.net", "PROXY"))

	wrapped := []C.Rule{w0, w1, w2, w3}
	plan := Compile(wrapped)
	accept := func(_ C.Rule, _ string) bool { return true }

	meta := &C.Metadata{Host: "a.example.com"}
	got, ok := plan.Match(meta, C.RuleMatchHelper{}, accept)
	if !ok || got.Adapter() != "PROXY" || w0.HitCount() != 1 || w1.HitCount() != 0 {
		t.Fatalf("enabled match = (%v, %v), hits=(%d,%d)", ok, got, w0.HitCount(), w1.HitCount())
	}

	// Disabling w0 without recompiling must immediately fall through to w1.
	w0.SetDisabled(true)
	got, ok = plan.Match(meta, C.RuleMatchHelper{}, accept)
	if !ok || got.Adapter() != "DIRECT" || w0.HitCount() != 1 || w1.HitCount() != 1 {
		t.Fatalf("disabled w0 match = (%v, %v), hits=(%d,%d)", ok, got, w0.HitCount(), w1.HitCount())
	}

	// Disabling w1 too must fall through to keyword rule w2.
	w1.SetDisabled(true)
	got, ok = plan.Match(meta, C.RuleMatchHelper{}, accept)
	if !ok || got.Adapter() != "REJECT" || w2.HitCount() != 1 {
		t.Fatalf("disabled w0+w1 match = (%v, %v), hit2=%d", ok, got, w2.HitCount())
	}

	// Re-enabling w0 restores first match.
	w0.SetDisabled(false)
	got, ok = plan.Match(meta, C.RuleMatchHelper{}, accept)
	if !ok || got.Adapter() != "PROXY" || w0.HitCount() != 2 {
		t.Fatalf("re-enabled w0 match = (%v, %v), hit0=%d", ok, got, w0.HitCount())
	}
}

func TestACAlphabetAndCapacityFallback(t *testing.T) {
	// 256 distinct bytes forces stride >= 255 -> newACAutomaton returns nil -> fallback smallKeywords works.
	var entries []keywordEntry
	var rules []C.Rule
	for b := 0; b <= 255; b++ {
		kw := string([]byte{'k', byte(b)})
		entries = append(entries, keywordEntry{keyword: kw, idx: len(rules)})
		rules = append(rules, RC.NewDomainKeyword(kw, "PROXY"))
	}
	if ac := newACAutomaton(entries); ac != nil {
		t.Fatalf("expected nil AC when alphabet reaches 256 distinct bytes")
	}
	plan := Compile(rules)
	if got, ok := plan.Match(&C.Metadata{Host: "prefix-k\x7f-suffix"}, C.RuleMatchHelper{}, func(_ C.Rule, _ string) bool { return true }); !ok || got.Payload() != "k\x7f" {
		t.Fatalf("fallback smallKeywords match = (%v, %v)", ok, got)
	}
}

func buildBenchMixedRules(n int) []C.Rule {
	rules := make([]C.Rule, 0, n)
	for i := 0; i < n; i++ {
		switch i % 3 {
		case 0:
			rules = append(rules, RC.NewDomain(fmt.Sprintf("api-%d.example.com", i), "PROXY"))
		case 1:
			rules = append(rules, RC.NewDomainSuffix(fmt.Sprintf("svc-%d.example.net", i), "PROXY"))
		case 2:
			rules = append(rules, RC.NewDomainKeyword(fmt.Sprintf("kw-%d-cdn", i), "PROXY"))
		}
	}
	return rules
}

func BenchmarkPlanVsLinear(b *testing.B) {
	rules := buildBenchMixedRules(1000)
	plan := Compile(rules)
	accept := func(_ C.Rule, _ string) bool { return true }

	miss := &C.Metadata{Host: "unmatched.portal.internal"}
	tailDomain := &C.Metadata{Host: "api-999.example.com"}
	tailKeyword := &C.Metadata{Host: "static.kw-998-cdn.example.org"}

	b.Run("Linear/Miss1000", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			for _, r := range rules {
				if ok, ada := r.Match(miss, C.RuleMatchHelper{}); ok && accept(r, ada) {
					b.Fatal("unexpected match")
				}
			}
		}
	})

	b.Run("Compiled/Miss1000", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, ok := plan.Match(miss, C.RuleMatchHelper{}, accept); ok {
				b.Fatal("unexpected match")
			}
		}
	})

	b.Run("Linear/TailHit1000", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			matched := false
			for _, r := range rules {
				if ok, ada := r.Match(tailDomain, C.RuleMatchHelper{}); ok && accept(r, ada) {
					matched = true
					break
				}
			}
			if !matched {
				b.Fatal("expected match")
			}
		}
	})

	b.Run("Compiled/TailHit1000", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, ok := plan.Match(tailDomain, C.RuleMatchHelper{}, accept); !ok {
				b.Fatal("expected match")
			}
		}
	})

	b.Run("Linear/KeywordTailHit1000", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			matched := false
			for _, r := range rules {
				if ok, ada := r.Match(tailKeyword, C.RuleMatchHelper{}); ok && accept(r, ada) {
					matched = true
					break
				}
			}
			if !matched {
				b.Fatal("expected match")
			}
		}
	})

	b.Run("Compiled/KeywordTailHit1000", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, ok := plan.Match(tailKeyword, C.RuleMatchHelper{}, accept); !ok {
				b.Fatal("expected match")
			}
		}
	})
}
