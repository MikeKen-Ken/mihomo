package provider

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
)

type deferredProbeProxy struct {
	recoveryTestProxy
	name    string
	healthy bool
	delay   uint16
}

func (p *deferredProbeProxy) Name() string { return p.name }

func (p *deferredProbeProxy) URLTest(ctx context.Context, _ string, _ utils.IntRanges[uint16]) (uint16, error) {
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

func (p *deferredProbeProxy) AliveForTestUrl(string) bool { return p.healthy }

func captureCommittedSamples(t *testing.T) func() []C.ConnectivitySample {
	t.Helper()
	var (
		mu      sync.Mutex
		samples []C.ConnectivitySample
	)
	C.SetConnectivitySamplesRecorder(func(batch []C.ConnectivitySample) {
		mu.Lock()
		samples = append(samples, batch...)
		mu.Unlock()
	})
	t.Cleanup(func() { C.SetConnectivitySamplesRecorder(nil) })
	return func() []C.ConnectivitySample {
		mu.Lock()
		defer mu.Unlock()
		return append([]C.ConnectivitySample(nil), samples...)
	}
}

func TestRecoverCandidatesAllDeadDiscardsFailureSamples(t *testing.T) {
	committed := captureCommittedSamples(t)
	proxies := []C.Proxy{
		&deferredProbeProxy{name: "dead-1", healthy: false},
		&deferredProbeProxy{name: "dead-2", healthy: false},
		&deferredProbeProxy{name: "dead-3", healthy: false},
	}
	hc := NewHealthCheck(proxies, "test", "https://example.test", 5000, 0, false, nil)
	t.Cleanup(hc.close)

	if hc.checkURLUntilHealthy("https://example.test", nil, nil) {
		t.Fatal("expected no healthy proxy")
	}
	if got := committed(); len(got) != 0 {
		t.Fatalf("all-dead recovery committed %d samples (%+v), want 0", len(got), got)
	}
}

func TestRecoverCandidatesCommitsWhenBackupSucceeds(t *testing.T) {
	committed := captureCommittedSamples(t)
	prevLimit := EffectiveHealthCheckWorkerLimit()
	SetHealthCheckWorkerLimit(1)
	t.Cleanup(func() { SetHealthCheckWorkerLimit(prevLimit) })

	proxies := []C.Proxy{
		&deferredProbeProxy{name: "dead-first", healthy: false},
		&deferredProbeProxy{name: "alive-second", healthy: true, delay: 120},
	}
	hc := NewHealthCheck(proxies, "test", "https://example.test", 5000, 0, false, nil)
	t.Cleanup(hc.close)

	if !hc.checkURLUntilHealthy("https://example.test", nil, nil) {
		t.Fatal("expected healthy backup")
	}
	got := committed()
	if len(got) != 2 {
		t.Fatalf("expected 2 committed samples (1 fail + 1 ok), got %+v", got)
	}
}

func TestHealthCheckAllDeadDiscardsAndSingleNodeCommits(t *testing.T) {
	t.Run("all_dead_multi_node_discards", func(t *testing.T) {
		committed := captureCommittedSamples(t)
		proxies := []C.Proxy{
			&deferredProbeProxy{name: "a", healthy: false},
			&deferredProbeProxy{name: "b", healthy: false},
		}
		hc := NewHealthCheck(proxies, "test", "https://example.test", 5000, 0, false, nil)
		t.Cleanup(hc.close)
		hc.checkAll()
		if got := committed(); len(got) != 0 {
			t.Fatalf("all-dead checkAll committed %+v, want 0", got)
		}
	})

	t.Run("partial_failure_commits", func(t *testing.T) {
		committed := captureCommittedSamples(t)
		proxies := []C.Proxy{
			&deferredProbeProxy{name: "a", healthy: false},
			&deferredProbeProxy{name: "b", healthy: true, delay: 80},
		}
		hc := NewHealthCheck(proxies, "test", "https://example.test", 5000, 0, false, nil)
		t.Cleanup(hc.close)
		hc.checkAll()
		got := committed()
		if len(got) != 2 {
			t.Fatalf("partial checkAll committed %+v, want 2 samples", got)
		}
	})

	t.Run("single_node_failure_commits", func(t *testing.T) {
		committed := captureCommittedSamples(t)
		proxies := []C.Proxy{
			&deferredProbeProxy{name: "only", healthy: false},
		}
		hc := NewHealthCheck(proxies, "test", "https://example.test", 5000, 0, false, nil)
		t.Cleanup(hc.close)
		hc.checkAll()
		got := committed()
		if len(got) != 1 || got[0].ProxyName != "only" || got[0].Delay != 0 {
			t.Fatalf("single-node checkAll committed %+v, want 1 failure", got)
		}
	})
}
