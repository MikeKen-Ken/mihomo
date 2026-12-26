//go:build !cmfa

package outboundgroup

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/iface"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type localErrPrecheckProxy struct {
	groupMemberProxy
	err error
}

func (p *localErrPrecheckProxy) URLTest(context.Context, string, utils.IntRanges[uint16]) (uint16, error) {
	return 0, p.err
}

type deferredMemberProxy struct {
	groupMemberProxy
	healthy bool
	delay   uint16
}

func (p *deferredMemberProxy) URLTest(ctx context.Context, _ string, _ utils.IntRanges[uint16]) (uint16, error) {
	if p.healthy {
		if collector := C.DeferredConnectivityStats(ctx); collector != nil {
			collector.Add(p.name, int(p.delay), 5000)
		}
		return p.delay, nil
	}
	if collector := C.DeferredConnectivityStats(ctx); collector != nil {
		collector.Add(p.name, 0, 5000)
	}
	return 0, errors.New("timeout")
}

type outageProvider struct {
	P.ProxyProvider
	proxies []C.Proxy
	healthy bool
	calls   atomic.Int32
}

func (p *outageProvider) Proxies() []C.Proxy { return p.proxies }
func (p *outageProvider) Version() uint32    { return 1 }
func (p *outageProvider) HealthCheck()       { p.calls.Add(1) }
func (p *outageProvider) HealthCheckURLUntilHealthy(string, utils.IntRanges[uint16], map[string]struct{}) bool {
	p.calls.Add(1)
	return p.healthy
}

func waitPrecheckIdle(t *testing.T, gb *GroupBase) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for gb.connectTesting.Load() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if gb.connectTesting.Load() {
		t.Fatal("precheck did not finish within 2s")
	}
}

func TestHandleDialFailedSkipsLocalNetworkUnavailable(t *testing.T) {
	var triggered atomic.Int32
	gb := NewGroupBase(GroupBaseOption{
		Name:           "outage-group",
		Type:           C.Fallback,
		MaxFailedTimes: 1,
		TestTimeout:    100,
	})
	node := &endpointPrecheckProxy{allFail: true}
	gb.handleDialFailed(
		context.Background(),
		fmt.Errorf("connect: %w", iface.ErrIfaceNotFound),
		node,
		"https://example.test/204",
		"204",
		proxyPrecheckCallbacks{onFailure: func() { triggered.Add(1) }},
	)
	time.Sleep(50 * time.Millisecond)
	if triggered.Load() != 0 {
		t.Fatalf("local network error triggered precheck %d times, want 0", triggered.Load())
	}
}

func TestPrecheckSkipsRecordingOnLocalNetworkUnavailable(t *testing.T) {
	var samples atomic.Int32
	previous := recordFailedTimesConnectivity
	recordFailedTimesConnectivity = func(string, int, int) { samples.Add(1) }
	t.Cleanup(func() { recordFailedTimesConnectivity = previous })

	var onFailure atomic.Int32
	gb := NewGroupBase(GroupBaseOption{
		Name:        "precheck-local-err",
		Type:        C.Fallback,
		TestTimeout: 200,
	})
	proxy := &localErrPrecheckProxy{err: iface.ErrIfaceNotFound}
	gb.scheduleCurrentProxyPreHealthCheck(proxy, "https://example.test/204", "204", "max-failed-times", false, proxyPrecheckCallbacks{
		onFailure: func() { onFailure.Add(1) },
	})
	waitPrecheckIdle(t, gb)
	if samples.Load() != 0 {
		t.Fatalf("expected 0 samples on local network unavailable, got %d", samples.Load())
	}
	if onFailure.Load() != 0 {
		t.Fatalf("expected 0 recovery callbacks on local network unavailable, got %d", onFailure.Load())
	}
}

func TestAllDeadSkipsConclusivePrecheckAndEnforcesCooldown(t *testing.T) {
	var samples atomic.Int32
	previous := recordFailedTimesConnectivity
	recordFailedTimesConnectivity = func(string, int, int) { samples.Add(1) }
	t.Cleanup(func() { recordFailedTimesConnectivity = previous })

	now := time.Now()
	var nowMu sync.Mutex
	provider := &outageProvider{
		proxies: []C.Proxy{
			&groupMemberProxy{name: "p1"},
			&groupMemberProxy{name: "p2"},
		},
	}
	gb := NewGroupBase(GroupBaseOption{
		Name:                 "all-dead-cooldown",
		Type:                 C.Fallback,
		MaxFailedTimes:       1,
		FailureResetInterval: 5000,
		TestTimeout:          200,
		Providers:            []P.ProxyProvider{provider},
	})
	gb.nowFn = func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}

	var recoveries atomic.Int32
	cb := proxyPrecheckCallbacks{
		onFailure: func() {
			recoveries.Add(1)
			gb.healthCheckCandidate("https://example.test/204", "204")
		},
	}
	gb.scheduleCurrentProxyPreHealthCheck(&endpointPrecheckProxy{allFail: true}, "https://example.test/204", "204", "max-failed-times", false, cb)
	waitPrecheckIdle(t, gb)

	if recoveries.Load() != 1 {
		t.Fatalf("expected 1 recovery sweep, got %d", recoveries.Load())
	}
	if samples.Load() != 0 {
		t.Fatalf("expected conclusive precheck failure to be skipped when all candidates failed, got %d", samples.Load())
	}

	// Second failure burst inside cooldown window must be suppressed.
	gb.handleDialFailed(context.Background(), errors.New("dial timeout"), &endpointPrecheckProxy{allFail: true}, "https://example.test/204", "204", cb)
	waitPrecheckIdle(t, gb)
	if recoveries.Load() != 1 {
		t.Fatalf("cooldown failed to suppress recovery sweep: recoveries=%d", recoveries.Load())
	}

	// Interface cache flush (route/interface recovery) breaks cooldown immediately.
	iface.FlushCache()
	gb.handleDialFailed(context.Background(), errors.New("dial timeout"), &endpointPrecheckProxy{allFail: true}, "https://example.test/204", "204", cb)
	waitPrecheckIdle(t, gb)
	if recoveries.Load() != 2 {
		t.Fatalf("iface.FlushCache() should break all-dead cooldown: recoveries=%d", recoveries.Load())
	}
}

func TestGroupBaseURLTestAllDeadDiscardsAndPartialCommits(t *testing.T) {
	var (
		mu        sync.Mutex
		committed []C.ConnectivitySample
	)
	C.SetConnectivitySamplesRecorder(func(batch []C.ConnectivitySample) {
		mu.Lock()
		committed = append(committed, batch...)
		mu.Unlock()
	})
	t.Cleanup(func() { C.SetConnectivitySamplesRecorder(nil) })

	t.Run("all_dead_discards", func(t *testing.T) {
		mu.Lock()
		committed = nil
		mu.Unlock()
		p := &outageProvider{
			proxies: []C.Proxy{
				&deferredMemberProxy{groupMemberProxy: groupMemberProxy{name: "d1"}, healthy: false},
				&deferredMemberProxy{groupMemberProxy: groupMemberProxy{name: "d2"}, healthy: false},
			},
		}
		gb := NewGroupBase(GroupBaseOption{Name: "urltest-all-dead", Type: C.URLTest, Providers: []P.ProxyProvider{p}})
		if _, err := gb.URLTest(context.Background(), "https://example.test", nil); err == nil {
			t.Fatal("expected error when all proxies fail")
		}
		mu.Lock()
		got := len(committed)
		mu.Unlock()
		if got != 0 {
			t.Fatalf("expected 0 committed samples when all proxies timed out, got %d", got)
		}
	})

	t.Run("partial_success_commits", func(t *testing.T) {
		mu.Lock()
		committed = nil
		mu.Unlock()
		p := &outageProvider{
			proxies: []C.Proxy{
				&deferredMemberProxy{groupMemberProxy: groupMemberProxy{name: "d1"}, healthy: false},
				&deferredMemberProxy{groupMemberProxy: groupMemberProxy{name: "ok1"}, healthy: true, delay: 95},
			},
		}
		gb := NewGroupBase(GroupBaseOption{Name: "urltest-partial", Type: C.URLTest, Providers: []P.ProxyProvider{p}})
		mp, err := gb.URLTest(context.Background(), "https://example.test", nil)
		if err != nil || mp["ok1"] != 95 {
			t.Fatalf("unexpected result: mp=%v err=%v", mp, err)
		}
		mu.Lock()
		got := len(committed)
		mu.Unlock()
		if got != 2 {
			t.Fatalf("expected 2 committed samples when one proxy succeeded, got %d", got)
		}
	})
}

func TestConclusivePrecheckSkippedSymmetricallyDuringSettlingWindow(t *testing.T) {
	t.Cleanup(C.ClearConnectivityStatsSettlingWindow)
	var samples atomic.Int32
	previous := recordFailedTimesConnectivity
	recordFailedTimesConnectivity = func(string, int, int) { samples.Add(1) }
	t.Cleanup(func() { recordFailedTimesConnectivity = previous })

	C.ArmConnectivityStatsSettlingWindow(2 * time.Second)
	recordConclusivePrecheck("max-failed-times", "node-a", 20, 5000)
	recordConclusivePrecheck("max-failed-times", "node-a", 0, 5000)
	recordConclusivePrecheck("max-connect-times", "node-a", 20, 5000)
	if got := samples.Load(); got != 0 {
		t.Fatalf("expected 0 precheck stats during settling window, got %d", got)
	}

	C.ClearConnectivityStatsSettlingWindow()
	recordConclusivePrecheck("max-failed-times", "node-a", 20, 5000)
	if got := samples.Load(); got != 1 {
		t.Fatalf("expected 1 precheck stat after settling cleared, got %d", got)
	}
}

func TestPrecheckSkipsConclusiveFailureWhileConcurrentHealthCheckInProgress(t *testing.T) {
	var samples atomic.Int32
	previous := recordFailedTimesConnectivity
	recordFailedTimesConnectivity = func(string, int, int) { samples.Add(1) }
	t.Cleanup(func() { recordFailedTimesConnectivity = previous })

	gb := NewGroupBase(GroupBaseOption{
		Name:        "concurrent-health-check",
		Type:        C.Fallback,
		TestTimeout: 200,
	})
	gb.failedTesting.Store(true)
	t.Cleanup(func() { gb.failedTesting.Store(false) })

	var onFailureCalls atomic.Int32
	gb.scheduleCurrentProxyPreHealthCheck(
		&endpointPrecheckProxy{allFail: true},
		"https://example.test/204",
		"204",
		"max-failed-times",
		false,
		proxyPrecheckCallbacks{
			onFailure: func() {
				onFailureCalls.Add(1)
				// Simulate healthCheckCandidate returning (nil, false) immediately.
				gb.healthCheckCandidate("https://example.test/204", "204")
			},
		},
	)
	waitPrecheckIdle(t, gb)
	if onFailureCalls.Load() != 1 {
		t.Fatalf("expected onFailure called once, got %d", onFailureCalls.Load())
	}
	if samples.Load() != 0 {
		t.Fatalf("expected 0 conclusive failure stats while concurrent health check in progress, got %d", samples.Load())
	}
}
