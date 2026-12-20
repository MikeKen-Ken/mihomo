package config

import (
	"testing"

	"github.com/metacubex/mihomo/common/orderedmap"
	"github.com/metacubex/mihomo/common/utils"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/dns"
	RP "github.com/metacubex/mihomo/rules/provider"
)

type stubPolicyTunnel struct {
	providers map[string]P.RuleProvider
}

func (s stubPolicyTunnel) Providers() map[string]P.ProxyProvider   { return nil }
func (s stubPolicyTunnel) RuleProviders() map[string]P.RuleProvider { return s.providers }
func (s stubPolicyTunnel) RuleUpdateCallback() *utils.Callback[P.RuleProvider] {
	return nil
}

func TestParseNameServerPolicyMultiRuleSet(t *testing.T) {
	ruleProviders := map[string]P.RuleProvider{
		"cn":      RP.NewInlineProvider("cn", P.Domain, []string{"+.baidu.com"}, nil),
		"private": RP.NewInlineProvider("private", P.Domain, []string{"+.local"}, nil),
		"c-dir":   RP.NewInlineProvider("c-dir", P.Domain, []string{"+.example.cn"}, nil),
	}
	RP.SetTunnel(stubPolicyTunnel{providers: ruleProviders})
	defer RP.SetTunnel(nil)

	nsPolicy := orderedmap.New[string, any]()
	nsPolicy.Set("rule-set:cn,private,c-dir", []string{"223.5.5.5"})
	nsPolicy.Set("rule-set:cn", []string{"119.29.29.29"})
	nsPolicy.Set("+.a.example,+.b.example", []string{"1.1.1.1"})

	got, err := parseNameServerPolicy(nsPolicy, ruleProviders, false, false)
	if err != nil {
		t.Fatalf("parseNameServerPolicy failed: %v", err)
	}
	if len(got) != 4 {
		t.Fatalf("expected 4 policy entries (1 merged multi rule-set + 1 single rule-set + 2 explicit), got %d", len(got))
	}

	multi, ok := got[0].Matcher.(dns.MultiDomainMatcher)
	if !ok {
		t.Fatalf("expected dns.MultiDomainMatcher for merged rule-set entry, got %T", got[0].Matcher)
	}
	if len(multi) != 3 {
		t.Fatalf("expected 3 matchers inside MultiDomainMatcher, got %d", len(multi))
	}
	for _, hit := range []string{"www.baidu.com", "nas.local", "sub.example.cn"} {
		if !multi.MatchDomain(hit) {
			t.Fatalf("expected %s to match MultiDomainMatcher", hit)
		}
	}
	if multi.MatchDomain("unmatched.org") {
		t.Fatalf("expected unmatched.org not to match MultiDomainMatcher")
	}

	if got[1].Matcher == nil || !got[1].Matcher.MatchDomain("tieba.baidu.com") {
		t.Fatalf("expected single rule-set:cn entry to match tieba.baidu.com")
	}
	if got[2].Domain != "+.a.example" || got[3].Domain != "+.b.example" {
		t.Fatalf("unexpected explicit domain entries: %q, %q", got[2].Domain, got[3].Domain)
	}
}
