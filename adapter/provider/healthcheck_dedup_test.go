package provider

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
)

type countingProbeProxy struct {
	recoveryTestProxy
	name   string
	calls  atomic.Int32
	delay  uint16
	waitCh chan struct{}
}

func (p *countingProbeProxy) Name() string { return p.name }

func (p *countingProbeProxy) URLTest(ctx context.Context, _ string, _ utils.IntRanges[uint16]) (uint16, error) {
	p.calls.Add(1)
	if p.waitCh != nil {
		select {
		case <-p.waitCh:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return p.delay, nil
}

func (p *countingProbeProxy) AliveForTestUrl(string) bool { return true }

func TestHealthCheckCrossGroupDedupInFlightAndTTL(t *testing.T) {
	shared := &countingProbeProxy{
		name:   "shared-node-1",
		delay:  45,
		waitCh: make(chan struct{}),
	}
	hc1 := NewHealthCheck([]C.Proxy{shared}, "Auto", "https://dedup.test/204", 2000, 0, true, nil)
	hc2 := NewHealthCheck([]C.Proxy{shared}, "Google", "https://dedup.test/204", 2000, 0, true, nil)
	hc3 := NewHealthCheck([]C.Proxy{shared}, "Download-Auto", "https://dedup.test/204", 2000, 0, true, nil)
	t.Cleanup(func() {
		hc1.close()
		hc2.close()
		hc3.close()
	})

	var wg sync.WaitGroup
	wg.Add(3)
	for _, hc := range []*HealthCheck{hc1, hc2, hc3} {
		go func(h *HealthCheck) {
			defer wg.Done()
			h.checkAll()
		}(hc)
	}
	time.Sleep(40 * time.Millisecond)
	close(shared.waitCh)
	wg.Wait()

	if got := shared.calls.Load(); got != 1 {
		t.Fatalf("concurrent cross-group URLTest calls = %d, want 1", got)
	}

	// Within 5s TTL, a follow-up check must hit dedup cache.
	hc2.checkAll()
	if got := shared.calls.Load(); got != 1 {
		t.Fatalf("TTL-cached URLTest calls = %d, want 1", got)
	}
}

func TestHealthCheckProcessRespectsLazy(t *testing.T) {
	p := &countingProbeProxy{name: "lazy-node", delay: 30}
	hc := NewHealthCheck([]C.Proxy{p}, "LazyGroup", "https://lazy.test/204", 2000, 10, true, nil)
	t.Cleanup(hc.close)

	go hc.process()
	time.Sleep(120 * time.Millisecond)
	if got := p.calls.Load(); got != 0 {
		t.Fatalf("lazy HealthCheck fired %d probes on startup, want 0", got)
	}
}

type panicOnceProxy struct {
	recoveryTestProxy
	name      string
	panicked  atomic.Bool
	recoverCh chan struct{}
}

func (p *panicOnceProxy) Name() string { return p.name }
func (p *panicOnceProxy) URLTest(context.Context, string, utils.IntRanges[uint16]) (uint16, error) {
	if p.panicked.CompareAndSwap(false, true) {
		panic("boom")
	}
	return 55, nil
}
func (p *panicOnceProxy) AliveForTestUrl(string) bool { return true }

func TestRunDedupedURLTestCleansUpOnPanic(t *testing.T) {
	p := &panicOnceProxy{name: "panic-node"}
	key := probeDedupKeyFor(p, "https://panic.test/204", nil)

	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic to propagate")
		}
		probeDedupMu.Lock()
		_, inFlight := probeDedupInFlight[key]
		_, cached := probeDedupRecent[key]
		probeDedupMu.Unlock()
		if inFlight {
			t.Fatal("in-flight entry leaked after panic")
		}
		if cached {
			t.Fatal("panic must not populate negative cache")
		}
		delay, err, alive := runDedupedURLTest(context.Background(), p, "https://panic.test/204", nil)
		if err != nil || !alive || delay != 55 {
			t.Fatalf("follow-up probe after panic failed: delay=%d alive=%v err=%v", delay, alive, err)
		}
	}()

	_, _, _ = runDedupedURLTest(context.Background(), p, "https://panic.test/204", nil)
}
