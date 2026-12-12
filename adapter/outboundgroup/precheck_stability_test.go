package outboundgroup

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
)

type endpointPrecheckProxy struct {
	C.Proxy
	mu      sync.Mutex
	urls    []string
	allFail bool
}

func (p *endpointPrecheckProxy) Name() string { return "endpoint-proxy" }
func (p *endpointPrecheckProxy) URLTest(_ context.Context, url string, _ utils.IntRanges[uint16]) (uint16, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.urls = append(p.urls, url)
	if url == "https://unavailable.example/probe" || p.allFail {
		return 0, errors.New("endpoint unavailable")
	}
	return 20, nil
}

func TestEndpointFailureDoesNotTriggerNodeFailover(t *testing.T) {
	gb := NewGroupBase(GroupBaseOption{Name: "probe-test", Type: C.Fallback, TestTimeout: 100})
	proxy := &endpointPrecheckProxy{}
	var disruptions atomic.Int32
	gb.scheduleCurrentProxyPreHealthCheck(proxy, "https://unavailable.example/probe", "204", "max-failed-times", false, proxyPrecheckCallbacks{
		onSuccess: func() { disruptions.Add(1) },
		onFailure: func() { disruptions.Add(1) },
	})
	waitForCondition(t, time.Second, func() bool { return !gb.connectTesting.Load() })
	if disruptions.Load() != 0 {
		t.Fatal("one unavailable endpoint triggered selection change/failover")
	}
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	if len(proxy.urls) < 2 || proxy.urls[0] == proxy.urls[len(proxy.urls)-1] {
		t.Fatalf("no independent confirmation: %v", proxy.urls)
	}
}

func TestIndependentFailuresStillTriggerFailover(t *testing.T) {
	gb := NewGroupBase(GroupBaseOption{Name: "probe-test", Type: C.Fallback, TestTimeout: 100})
	var failures atomic.Int32
	gb.scheduleCurrentProxyPreHealthCheck(&endpointPrecheckProxy{allFail: true}, "https://unavailable.example/probe", "204", "max-failed-times", false, proxyPrecheckCallbacks{
		onFailure: func() { failures.Add(1) },
	})
	waitForCondition(t, time.Second, func() bool { return !gb.connectTesting.Load() })
	if failures.Load() != 1 {
		t.Fatalf("failovers = %d, want 1", failures.Load())
	}
}

type doubleFailWithTrafficProxy struct {
	C.Proxy
	gb *GroupBase
	mu sync.Mutex
	n  int
}

func (p *doubleFailWithTrafficProxy) Name() string { return "traffic-proxy" }
func (p *doubleFailWithTrafficProxy) URLTest(_ context.Context, _ string, _ utils.IntRanges[uint16]) (uint16, error) {
	p.mu.Lock()
	p.n++
	call := p.n
	p.mu.Unlock()
	if call >= 2 && p.gb != nil {
		p.gb.traffic.record(p.Name())
	}
	return 0, errors.New("probe failed")
}

func TestDoubleProbeFailureNotVetoedByTrafficOnSecondProbe(t *testing.T) {
	gb := NewGroupBase(GroupBaseOption{Name: "probe-test", Type: C.Fallback, TestTimeout: 100})
	proxy := &doubleFailWithTrafficProxy{gb: gb}
	var failures atomic.Int32
	gb.scheduleCurrentProxyPreHealthCheck(proxy, "https://unavailable.example/probe", "204", "max-failed-times", false, proxyPrecheckCallbacks{
		onFailure: func() { failures.Add(1) },
	})
	waitForCondition(t, time.Second, func() bool { return !gb.connectTesting.Load() })
	if failures.Load() != 1 {
		t.Fatalf("failovers = %d, want 1 even when traffic trickled during confirmation probe", failures.Load())
	}
}

type slowConfirmPrecheckProxy struct {
	C.Proxy
	mu               sync.Mutex
	seenDeadlinesMs  []int64
}

func (p *slowConfirmPrecheckProxy) Name() string { return "ai-proxy" }
func (p *slowConfirmPrecheckProxy) URLTest(ctx context.Context, url string, _ utils.IntRanges[uint16]) (uint16, error) {
	deadline, ok := ctx.Deadline()
	if ok {
		p.mu.Lock()
		p.seenDeadlinesMs = append(p.seenDeadlinesMs, time.Until(deadline).Milliseconds())
		p.mu.Unlock()
	}
	if url == "https://primary.example/204" {
		return 0, errors.New("primary timeout")
	}
	return 25, nil
}

func TestMaxConnectTimesVetoedByRecentTrafficAndUsesFloorConfirmTimeout(t *testing.T) {
	// 1) Recent traffic within 10s before check start vetoes max-connect-times failover.
	gb := NewGroupBase(GroupBaseOption{Name: "Google", Type: C.Fallback, TestTimeout: 100})
	gb.traffic.record("endpoint-proxy")
	var failures atomic.Int32
	gb.scheduleCurrentProxyPreHealthCheck(&endpointPrecheckProxy{allFail: true}, "https://unavailable.example/probe", "204", "max-connect-times", false, proxyPrecheckCallbacks{
		onFailure: func() { failures.Add(1) },
	})
	waitForCondition(t, time.Second, func() bool { return !gb.connectTesting.Load() })
	if failures.Load() != 0 {
		t.Fatalf("max-connect-times triggered failover despite recent traffic within 10s window")
	}

	// 2) When no recent traffic exists, max-connect-times confirmation probe uses >= 5000ms timeout.
	gb2 := NewGroupBase(GroupBaseOption{Name: "Google", Type: C.Fallback, TestTimeout: 2000})
	p := &slowConfirmPrecheckProxy{}
	gb2.scheduleCurrentProxyPreHealthCheck(p, "https://primary.example/204", "204", "max-connect-times", false, proxyPrecheckCallbacks{
		onFailure: func() {},
	})
	waitForCondition(t, time.Second, func() bool { return !gb2.connectTesting.Load() })
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.seenDeadlinesMs) < 2 || p.seenDeadlinesMs[1] < 4000 {
		t.Fatalf("confirmation probe deadline = %v ms, want >= 5000ms floor for max-connect-times", p.seenDeadlinesMs)
	}
}
