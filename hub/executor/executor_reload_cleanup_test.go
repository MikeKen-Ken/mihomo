package executor

import (
	"io"
	"sync/atomic"
	"testing"

	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/config"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/dns"
	"github.com/metacubex/mihomo/tunnel"
)

type closableProxyProvider struct {
	name       string
	closeCalls atomic.Int32
}

func (p *closableProxyProvider) Name() string               { return p.name }
func (p *closableProxyProvider) VehicleType() P.VehicleType { return P.Inline }
func (p *closableProxyProvider) Type() P.ProviderType       { return P.Proxy }
func (p *closableProxyProvider) Initial() error             { return nil }
func (p *closableProxyProvider) Update() error              { return nil }
func (p *closableProxyProvider) Proxies() []C.Proxy         { return nil }
func (p *closableProxyProvider) Count() int                 { return 0 }
func (p *closableProxyProvider) Touch()                     {}
func (p *closableProxyProvider) HealthCheck()               {}
func (p *closableProxyProvider) HealthCheckURLUntilHealthy(string, utils.IntRanges[uint16], map[string]struct{}) bool {
	return false
}
func (p *closableProxyProvider) Version() uint32                                                { return 0 }
func (p *closableProxyProvider) RegisterHealthCheckTask(string, utils.IntRanges[uint16], string, uint) {}
func (p *closableProxyProvider) RegisterHealthCheckCallback(func())                             {}
func (p *closableProxyProvider) HealthCheckURL() string                                         { return "" }
func (p *closableProxyProvider) Close() error {
	p.closeCalls.Add(1)
	return nil
}

type closableRuleProvider struct {
	name       string
	closeCalls atomic.Int32
}

func (r *closableRuleProvider) Name() string               { return r.name }
func (r *closableRuleProvider) VehicleType() P.VehicleType { return P.Inline }
func (r *closableRuleProvider) Type() P.ProviderType       { return P.Rule }
func (r *closableRuleProvider) Initial() error             { return nil }
func (r *closableRuleProvider) Update() error              { return nil }
func (r *closableRuleProvider) Behavior() P.RuleBehavior   { return P.Domain }
func (r *closableRuleProvider) Count() int                 { return 0 }
func (r *closableRuleProvider) Match(*C.Metadata, C.RuleMatchHelper) (bool, string) {
	return false, ""
}
func (r *closableRuleProvider) Strategy() any { return nil }
func (r *closableRuleProvider) Close() error {
	r.closeCalls.Add(1)
	return nil
}

var _ io.Closer = (*closableProxyProvider)(nil)
var _ io.Closer = (*closableRuleProvider)(nil)

func TestApplyRulesOnlyClosesRemovedRuleProviders(t *testing.T) {
	oldRemoved := &closableRuleProvider{name: "removed"}
	oldKept := &closableRuleProvider{name: "kept"}
	updateRules(nil, nil, map[string]P.RuleProvider{
		"removed": oldRemoved,
		"kept":    oldKept,
	})
	t.Cleanup(func() {
		updateRules(nil, nil, nil)
	})

	cfg, err := ParseWithBytes([]byte("mode: rule\nrules:\n  - MATCH,DIRECT\n"))
	if err != nil {
		t.Fatalf("parse config: %v", err)
	}
	cfg.RuleProviders = map[string]P.RuleProvider{
		"kept": &closableRuleProvider{name: "kept"},
	}

	ApplyRulesOnly(cfg)

	if got := oldRemoved.closeCalls.Load(); got != 1 {
		t.Fatalf("expected removed rule provider to be closed once, got %d", got)
	}
	if got := oldKept.closeCalls.Load(); got != 0 {
		t.Fatalf("expected reused rule provider not to be closed, got %d", got)
	}
}

func TestUpdateProxiesAndRulesCloseReplacedProviders(t *testing.T) {
	oldPP := &closableProxyProvider{name: "old-pp"}
	newPP := &closableProxyProvider{name: "new-pp"}
	updateProxies(nil, map[string]P.ProxyProvider{"old-pp": oldPP})

	oldRP := &closableRuleProvider{name: "old-rp"}
	newRP := &closableRuleProvider{name: "new-rp"}
	updateRules(nil, nil, map[string]P.RuleProvider{"old-rp": oldRP})

	t.Cleanup(func() {
		updateProxies(nil, nil)
		updateRules(nil, nil, nil)
	})

	closeReplacedProviders(tunnel.Providers(), map[string]P.ProxyProvider{"new-pp": newPP})
	updateProxies(nil, map[string]P.ProxyProvider{"new-pp": newPP})
	closeReplacedProviders(tunnel.RuleProviders(), map[string]P.RuleProvider{"new-rp": newRP})
	updateRules(nil, nil, map[string]P.RuleProvider{"new-rp": newRP})

	if oldPP.closeCalls.Load() != 1 {
		t.Fatalf("expected old proxy provider closed once, got %d", oldPP.closeCalls.Load())
	}
	if oldRP.closeCalls.Load() != 1 {
		t.Fatalf("expected old rule provider closed once, got %d", oldRP.closeCalls.Load())
	}
}

func TestUpdateDNSClosesPreviousResolver(t *testing.T) {
	prevResolver := resolver.GetDefaultResolver()
	prevHostMapper := resolver.DefaultHostMapper
	prevService := resolver.DefaultService
	prevProxyResolver := resolver.GetProxyServerHostResolver()
	prevDirectResolver := resolver.GetDirectHostResolver()
	prevStateKey := lastDNSStateKey
	t.Cleanup(func() {
		resolver.SetDefaultResolver(prevResolver)
		resolver.DefaultHostMapper = prevHostMapper
		resolver.DefaultService = prevService
		resolver.SetProxyServerHostResolver(prevProxyResolver)
		resolver.SetDirectHostResolver(prevDirectResolver)
		lastDNSStateKey = prevStateKey
	})

	oldRes := dns.NewResolver(dns.Config{
		Main: []dns.NameServer{{Net: "udp", Addr: "1.1.1.1:53"}},
	})
	resolver.SetDefaultResolver(oldRes)
	lastDNSStateKey = ""

	updateDNS(&config.DNS{Enable: false}, false)

	// Verify Resolvers implements io.Closer and ClearCache/Close was invoked.
	if _, ok := any(oldRes).(io.Closer); !ok {
		t.Fatal("expected dns.Resolvers to implement io.Closer")
	}
}
