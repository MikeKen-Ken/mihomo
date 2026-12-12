package dns

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/lru"
	D "github.com/miekg/dns"
)

func TestHealthMonitorSuccessEndsRecoveryCycle(t *testing.T) {
	now := time.Now()
	monitor := &healthMonitor{
		failures:   []time.Time{now},
		lastHealAt: now,
	}

	monitor.recordResult(true)

	if len(monitor.failures) != 0 {
		t.Fatalf("failures were not cleared: %d remain", len(monitor.failures))
	}
	if !monitor.lastHealAt.IsZero() {
		t.Fatal("successful DNS result did not end the recovery cycle")
	}
}

func TestOneFailingDomainCannotTriggerNetworkRecovery(t *testing.T) {
	m := &healthMonitor{}
	for i := 0; i < 100; i++ {
		m.recordExchange("blocked.example.", false)
	}
	if !m.lastHealAt.IsZero() {
		t.Fatal("one failing destination triggered DNS recovery")
	}
	if len(m.failures) > healFailureThreshold || len(m.domains) > healFailureThreshold {
		t.Fatal("unbounded failure evidence")
	}
}

func TestIndependentDNSFailuresTriggerSoftRecovery(t *testing.T) {
	m := &healthMonitor{}
	for _, name := range []string{"a.example", "b.example", "c.example", "a.example", "b.example"} {
		m.recordExchange(name, false)
	}
	if m.lastHealAt.IsZero() {
		t.Fatal("broad DNS failure did not recover")
	}
}

func TestExchangeWithoutCacheFailureCountsOncePerQuery(t *testing.T) {
	dnsHealth.mu.Lock()
	dnsHealth.failures = nil
	dnsHealth.domains = nil
	dnsHealth.lastHealAt = time.Time{}
	dnsHealth.quietUntil = time.Time{}
	dnsHealth.mu.Unlock()

	r := &Resolver{
		cache: lru.New(lru.WithSize[string, *D.Msg](16)),
		main: []dnsClient{
			&mockDNSClient{
				fn: func(_ context.Context, _ *D.Msg) (*D.Msg, error) {
					return nil, errors.New("upstream failed")
				},
			},
		},
	}

	for _, dom := range []string{"a.fail.test.", "b.fail.test.", "c.fail.test."} {
		m := new(D.Msg)
		m.SetQuestion(dom, D.TypeA)
		_, _ = r.exchangeWithoutCache(context.Background(), m)
	}
	time.Sleep(30 * time.Millisecond)

	dnsHealth.mu.Lock()
	failureCount := len(dnsHealth.failures)
	lastHeal := dnsHealth.lastHealAt
	dnsHealth.failures = nil
	dnsHealth.domains = nil
	dnsHealth.lastHealAt = time.Time{}
	dnsHealth.mu.Unlock()

	if failureCount != 3 {
		t.Fatalf("dnsHealth failures for 3 failed queries = %d, want 3 (background retry must not double-count)", failureCount)
	}
	if !lastHeal.IsZero() {
		t.Fatal("3 failed queries must not trigger DNS recovery threshold 5")
	}
}
