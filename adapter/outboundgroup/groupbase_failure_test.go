package outboundgroup

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
)

type blockingPrecheckProxy struct {
	C.Proxy

	urlTestCalls atomic.Int32
	startedOnce  sync.Once
	started      chan struct{}
	release      chan struct{}
}

func (p *blockingPrecheckProxy) Name() string {
	return "test-proxy"
}

func (p *blockingPrecheckProxy) Type() C.AdapterType {
	return C.Shadowsocks
}

func (p *blockingPrecheckProxy) URLTest(ctx context.Context, _ string, _ utils.IntRanges[uint16]) (uint16, error) {
	p.urlTestCalls.Add(1)
	p.startedOnce.Do(func() {
		close(p.started)
	})

	select {
	case <-p.release:
		return 1, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func TestConcurrentDialFailuresStartOnePrecheck(t *testing.T) {
	gb := NewGroupBase(GroupBaseOption{
		Name:                 "test-group",
		Type:                 C.URLTest,
		TestTimeout:          1000,
		FailureResetInterval: 5000,
		MaxFailedTimes:       1,
	})
	proxy := &blockingPrecheckProxy{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	dialErr := errors.New("test dial failure")

	const initialFailures = 32
	var initial sync.WaitGroup
	initial.Add(initialFailures)
	for range initialFailures {
		go func() {
			defer initial.Done()
			gb.onDialFailed(context.Background(), C.Shadowsocks, dialErr, proxy, "https://example.com", "204", func() {})
		}()
	}
	initial.Wait()

	select {
	case <-proxy.started:
	case <-time.After(time.Second):
		t.Fatal("precheck did not start")
	}

	if got := proxy.urlTestCalls.Load(); got != 1 {
		t.Fatalf("URLTest calls = %d, want 1", got)
	}

	gb.failedTestMux.Lock()
	countWhileTesting := gb.failedTimes
	gb.failedTestMux.Unlock()
	if countWhileTesting != initialFailures {
		t.Fatalf("failure count before additional traffic = %d, want %d", countWhileTesting, initialFailures)
	}

	const failuresDuringPrecheck = 32
	var during sync.WaitGroup
	during.Add(failuresDuringPrecheck)
	for range failuresDuringPrecheck {
		go func() {
			defer during.Done()
			gb.onDialFailed(context.Background(), C.Shadowsocks, dialErr, proxy, "https://example.com", "204", func() {})
		}()
	}
	during.Wait()

	gb.failedTestMux.Lock()
	gotCount := gb.failedTimes
	gb.failedTestMux.Unlock()
	wantCount := countWhileTesting + failuresDuringPrecheck
	if gotCount != wantCount {
		t.Fatalf("live failure count during precheck = %d, want %d", gotCount, wantCount)
	}

	close(proxy.release)
	waitForCondition(t, time.Second, func() bool {
		return !gb.connectTesting.Load()
	})

	if got := proxy.urlTestCalls.Load(); got != 1 {
		t.Fatalf("URLTest calls after precheck = %d, want 1", got)
	}
	gb.failedTestMux.Lock()
	defer gb.failedTestMux.Unlock()
	if gb.failedTimes != 0 {
		t.Fatalf("failure count after successful precheck = %d, want 0", gb.failedTimes)
	}
	if !gb.failedTime.IsZero() {
		t.Fatalf("failure timestamp after successful precheck = %v, want zero", gb.failedTime)
	}
}

func TestFailureCounterConcurrentReset(t *testing.T) {
	gb := NewGroupBase(GroupBaseOption{
		Name:                 "test-group",
		Type:                 C.URLTest,
		FailureResetInterval: 5000,
		MaxFailedTimes:       100000,
	})
	dialErr := errors.New("test dial failure")

	const iterations = 100
	var wg sync.WaitGroup
	wg.Add(iterations * 2)
	for range iterations {
		go func() {
			defer wg.Done()
			gb.onDialFailed(context.Background(), C.Shadowsocks, dialErr, nil, "", "", nil)
		}()
		go func() {
			defer wg.Done()
			gb.onDialSuccess()
		}()
	}
	wg.Wait()

	gb.onDialSuccess()
	gb.failedTestMux.Lock()
	defer gb.failedTestMux.Unlock()
	if gb.failedTimes != 0 {
		t.Fatalf("failure count after final reset = %d, want 0", gb.failedTimes)
	}
	if !gb.failedTime.IsZero() {
		t.Fatalf("failure timestamp after final reset = %v, want zero", gb.failedTime)
	}
}

func TestExpiredFailureWindowCountsTheCurrentFailure(t *testing.T) {
	gb := NewGroupBase(GroupBaseOption{
		Name:                 "test-group",
		Type:                 C.Fallback,
		FailureResetInterval: 20,
		MaxFailedTimes:       2,
	})
	dialErr := errors.New("test dial failure")

	gb.onDialFailed(context.Background(), C.Shadowsocks, dialErr, nil, "", "", nil)
	time.Sleep(30 * time.Millisecond)

	var healthChecks atomic.Int32
	gb.onDialFailed(context.Background(), C.Shadowsocks, dialErr, nil, "", "", func() {
		healthChecks.Add(1)
	})

	gb.failedTestMux.Lock()
	got := gb.failedTimes
	gb.failedTestMux.Unlock()
	if got != 1 {
		t.Fatalf("failure count after window expiry = %d, want 1 for the new window's first failure", got)
	}
	if healthChecks.Load() != 0 {
		t.Fatalf("health check callbacks = %d, want 0 until the new window reaches max-failed-times", healthChecks.Load())
	}

	gb.onDialFailed(context.Background(), C.Shadowsocks, dialErr, nil, "", "", func() {
		healthChecks.Add(1)
	})
	gb.failedTestMux.Lock()
	got = gb.failedTimes
	gb.failedTestMux.Unlock()
	if got != 2 {
		t.Fatalf("failure count after second failure in new window = %d, want 2", got)
	}
	waitForCondition(t, time.Second, func() bool {
		return !gb.connectTesting.Load()
	})
	if got := healthChecks.Load(); got != 1 {
		t.Fatalf("health check callbacks at the new window threshold = %d, want 1", got)
	}
}

func TestFailureAboveThresholdDoesNotStartAnotherPrecheck(t *testing.T) {
	gb := NewGroupBase(GroupBaseOption{
		Name:                 "test-group",
		Type:                 C.Fallback,
		FailureResetInterval: 5000,
		MaxFailedTimes:       1,
	})
	dialErr := errors.New("test dial failure")

	gb.onDialFailed(context.Background(), C.Shadowsocks, dialErr, nil, "", "", nil)

	var healthChecks atomic.Int32
	gb.onDialFailed(context.Background(), C.Shadowsocks, dialErr, nil, "", "", func() {
		healthChecks.Add(1)
	})
	waitForCondition(t, time.Second, func() bool {
		return !gb.connectTesting.Load()
	})

	if got := healthChecks.Load(); got != 0 {
		t.Fatalf("health check callbacks above threshold = %d, want 0", got)
	}
}

func TestDialFailureBookkeepingCompletesBeforeReturn(t *testing.T) {
	gb := NewGroupBase(GroupBaseOption{
		Name:                 "test-group",
		Type:                 C.URLTest,
		FailureResetInterval: 5000,
		MaxFailedTimes:       100,
	})

	gb.onDialFailed(context.Background(), C.Shadowsocks, errors.New("test dial failure"), nil, "", "", nil)

	gb.failedTestMux.Lock()
	failedTimes := gb.failedTimes
	gb.failedTestMux.Unlock()
	if failedTimes != 1 {
		t.Fatalf("failure count when onDialFailed returned = %d, want 1", failedTimes)
	}

	gb.onDialSuccess()
	gb.failedTestMux.Lock()
	defer gb.failedTestMux.Unlock()
	if gb.failedTimes != 0 {
		t.Fatalf("failure count after later success = %d, want 0", gb.failedTimes)
	}
	if !gb.failedTime.IsZero() {
		t.Fatalf("failure timestamp after later success = %v, want zero", gb.failedTime)
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition was not met before timeout")
		}
		time.Sleep(time.Millisecond)
	}
}

type countingHealthyProxy struct {
	C.Proxy
	name  string
	calls atomic.Int32
}

func (p *countingHealthyProxy) Name() string        { return p.name }
func (p *countingHealthyProxy) Type() C.AdapterType { return C.Shadowsocks }
func (p *countingHealthyProxy) URLTest(_ context.Context, _ string, _ utils.IntRanges[uint16]) (uint16, error) {
	p.calls.Add(1)
	return 25, nil
}

func TestMaxFailedTimesSuccessCooldownPreventsRepeatedPrecheckStorm(t *testing.T) {
	now := time.Unix(1000, 0)
	var nowMu sync.Mutex
	gb := NewGroupBase(GroupBaseOption{
		Name:                 "Auto",
		Type:                 C.Fallback,
		TestTimeout:          500,
		FailureResetInterval: 5000,
		MaxFailedTimes:       2,
	})
	gb.nowFn = func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}

	proxyA := &countingHealthyProxy{name: "proxy-a"}
	proxyB := &countingHealthyProxy{name: "proxy-b"}
	dialErr := errors.New("dial tcp i/o timeout")

	// Trigger initial max-failed-times precheck -> succeeds once.
	gb.onDialFailed(context.Background(), C.Shadowsocks, dialErr, proxyA, "https://www.gstatic.com/generate_204", "204", func() {})
	gb.onDialFailed(context.Background(), C.Shadowsocks, dialErr, proxyA, "https://www.gstatic.com/generate_204", "204", func() {})
	waitForCondition(t, time.Second, func() bool { return !gb.connectTesting.Load() && proxyA.calls.Load() == 1 })

	// 8 more dial failures within 5s must be suppressed by maxFailedTimesSuccessCooldown.
	for i := 0; i < 8; i++ {
		nowMu.Lock()
		now = now.Add(500 * time.Millisecond)
		nowMu.Unlock()
		gb.onDialFailed(context.Background(), C.Shadowsocks, dialErr, proxyA, "https://www.gstatic.com/generate_204", "204", func() {})
	}
	waitForCondition(t, time.Second, func() bool { return !gb.connectTesting.Load() })
	if got := proxyA.calls.Load(); got != 1 {
		t.Fatalf("proxyA URLTest calls during cooldown = %d, want 1", got)
	}

	// Switching to a different proxy is not suppressed by proxy-a's cooldown.
	gb.onDialFailed(context.Background(), C.Shadowsocks, dialErr, proxyB, "https://www.gstatic.com/generate_204", "204", func() {})
	gb.onDialFailed(context.Background(), C.Shadowsocks, dialErr, proxyB, "https://www.gstatic.com/generate_204", "204", func() {})
	waitForCondition(t, time.Second, func() bool { return !gb.connectTesting.Load() && proxyB.calls.Load() == 1 })

	// After cooldown expires, proxy-a precheck triggers again normally.
	nowMu.Lock()
	now = now.Add(maxFailedTimesSuccessCooldown + time.Second)
	nowMu.Unlock()
	gb.onDialFailed(context.Background(), C.Shadowsocks, dialErr, proxyA, "https://www.gstatic.com/generate_204", "204", func() {})
	gb.onDialFailed(context.Background(), C.Shadowsocks, dialErr, proxyA, "https://www.gstatic.com/generate_204", "204", func() {})
	waitForCondition(t, time.Second, func() bool { return !gb.connectTesting.Load() && proxyA.calls.Load() == 2 })
}

type scriptedExtendedConn struct {
	N.ExtendedConn
	readChunks [][]byte
	readErr    error
	writeErr   error
	idx        int
}

func (c *scriptedExtendedConn) Read(b []byte) (int, error) {
	if c.idx < len(c.readChunks) {
		n := copy(b, c.readChunks[c.idx])
		c.idx++
		return n, nil
	}
	if c.readErr != nil {
		return 0, c.readErr
	}
	return 0, io.EOF
}

func (c *scriptedExtendedConn) Write(b []byte) (int, error) {
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	return len(b), nil
}

func (c *scriptedExtendedConn) Chains() C.Chain           { return nil }
func (c *scriptedExtendedConn) AppendToChains(C.ProxyAdapter) {}
func (c *scriptedExtendedConn) ProviderChains() C.Chain   { return nil }
func (c *scriptedExtendedConn) RemoteDestination() string { return "" }

var _ C.Conn = (*scriptedExtendedConn)(nil)

func TestPostConnectFailureDisarmsAfterDataReceived(t *testing.T) {
	gb := NewGroupBase(GroupBaseOption{Name: "test-group", Type: C.Fallback})
	proxy := &countingHealthyProxy{name: "proxy-a"}

	// Case 1: Error BEFORE receiving any byte triggers callback.
	var preDataCallbacks atomic.Int32
	preConn := gb.observePostConnectFailure(
		context.Background(),
		&scriptedExtendedConn{readErr: errors.New("read tcp: connection reset by peer")},
		C.Shadowsocks,
		proxy,
		"https://www.gstatic.com/generate_204",
		"204",
		false,
		func() { preDataCallbacks.Add(1) },
	)
	var preCheckCalls atomic.Int32
	_ = N.NeedHandshake(preConn)
	buf := make([]byte, 16)
	_, err := preConn.Read(buf)
	if err == nil {
		t.Fatal("expected pre-data reset error")
	}
	_ = preCheckCalls
	waitForCondition(t, time.Second, func() bool {
		gb.failedTestMux.Lock()
		defer gb.failedTestMux.Unlock()
		return gb.failedTimes == 1
	})

	// Case 2: Once data is received, subsequent idle RST / broken pipe is ignored.
	gb2 := NewGroupBase(GroupBaseOption{Name: "test-group-2", Type: C.Fallback})
	postConn := gb2.observePostConnectFailure(
		context.Background(),
		&scriptedExtendedConn{
			readChunks: [][]byte{[]byte("HTTP/1.1 200 OK\r\n\r\n")},
			readErr:    errors.New("read tcp: connection reset by peer"),
			writeErr:   errors.New("write tcp: broken pipe"),
		},
		C.Shadowsocks,
		proxy,
		"https://www.gstatic.com/generate_204",
		"204",
		false,
		func() {},
	)
	n, err := postConn.Read(buf)
	if err != nil || n == 0 {
		t.Fatalf("first read = (%d, %v), want data", n, err)
	}
	_, _ = postConn.Read(buf)
	_, _ = postConn.Write([]byte("ping"))

	gb2.failedTestMux.Lock()
	defer gb2.failedTestMux.Unlock()
	if gb2.failedTimes != 0 {
		t.Fatalf("failedTimes after post-data RST/broken-pipe = %d, want 0 (must disarm on received data)", gb2.failedTimes)
	}
}
