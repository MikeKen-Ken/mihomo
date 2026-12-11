package outboundgroup

import (
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

func TestRuntimeOrderUsesFirstHealthySharedMember(t *testing.T) {
	for _, kind := range []string{"fallback", "url-test"} {
		t.Run(kind, func(t *testing.T) {
			a := &groupMemberProxy{name: "first", delay: 80}
			b := &groupMemberProxy{name: "second", delay: 10}
			b.alive.Store(true)
			var groups []interface {
				Now() string
				NowIsManual() bool
				ForceSet(string)
				ReorderCachedProxies([]string)
			}
			for range 2 {
				if kind == "fallback" {
					groups = append(groups, newTestFallback(1, a, b))
				} else {
					groups = append(groups, newFailedTimesURLTest(1, a, b))
				}
			}
			// One group observes the backup while the first shared test is pending.
			if groups[0].Now() != "second" {
				t.Fatal("expected initial backup")
			}
			a.alive.Store(true)
			for _, g := range groups {
				g.ReorderCachedProxies([]string{"first", "second"})
				if got := g.Now(); got != "first" {
					t.Fatalf("shared results selected %s instead of first", got)
				}
				if g.NowIsManual() {
					t.Fatal("ordering created a pin")
				}
				// Failing preferred member immediately switches to healthy backup.
				a.alive.Store(false)
				if got := g.Now(); got != "second" {
					t.Fatalf("failed preferred member did not fail over, got %s", got)
				}
				// A brief recovery during the 2-minute hold must not flap back immediately.
				a.alive.Store(true)
				if got := g.Now(); got != "second" {
					t.Fatalf("immediate failback to flapping preferred member: got %s", got)
				}
				// Once the 2-minute hold expires, the preferred member is restored automatically.
				switch typed := g.(type) {
				case *Fallback:
					typed.stable.mu.Lock()
					typed.stable.until = time.Now().Add(-time.Second)
					typed.stable.mu.Unlock()
				case *URLTest:
					typed.recoveryHold.mu.Lock()
					typed.recoveryHold.until = time.Now().Add(-time.Second)
					typed.recoveryHold.mu.Unlock()
				}
				if got := g.Now(); got != "first" {
					t.Fatalf("preferred member not restored after hold expiry, got %s", got)
				}
				// Failing backup during an active hold still fails over immediately.
				b.alive.Store(false)
				if got := g.Now(); got != "first" {
					t.Fatalf("failed backup did not fail over to first, got %s", got)
				}
				a.alive.Store(false)
				b.alive.Store(true)
				if got := g.Now(); got != "second" {
					t.Fatalf("did not fail over to second when first failed, got %s", got)
				}
				// Re-establishing a hold on second: explicit ReorderCachedProxies clears hold immediately.
				a.alive.Store(true)
				if got := g.Now(); got != "second" {
					t.Fatalf("expected hold on second before reorder, got %s", got)
				}
				g.ReorderCachedProxies([]string{"second", "first"})
				if got := g.Now(); got != "second" {
					t.Fatalf("new order did not take effect, got %s", got)
				}
				g.ReorderCachedProxies([]string{"first", "second"})
				if got := g.Now(); got != "first" {
					t.Fatalf("explicit reorder did not clear hold, got %s", got)
				}
				g.ForceSet("second")
				if got := g.Now(); got != "second" {
					t.Fatalf("lost explicit manual choice, got %s", got)
				}
			}
		})
	}
}

type orderedTestProvider struct {
	P.ProxyProvider
	version uint32
	members []C.Proxy
}

func (p *orderedTestProvider) Version() uint32    { return p.version }
func (p *orderedTestProvider) Proxies() []C.Proxy { return p.members }

func TestRuntimeOrderSurvivesProviderRefresh(t *testing.T) {
	a := &groupMemberProxy{name: "first", delay: 80}
	b := &groupMemberProxy{name: "second", delay: 10}
	a.alive.Store(true)
	b.alive.Store(true)
	f := newTestFallback(1, a, b)
	provider := &orderedTestProvider{version: 1, members: []C.Proxy{b, a}}
	f.providers = []P.ProxyProvider{provider}
	f.ReorderCachedProxies([]string{"first", "second"})
	provider.version++
	if got := f.Now(); got != "first" {
		t.Fatalf("provider refresh lost runtime order: %s", got)
	}
	if f.Proxies()[0].Name() != "first" {
		t.Fatal("displayed order disagrees with automatic choice")
	}
}
