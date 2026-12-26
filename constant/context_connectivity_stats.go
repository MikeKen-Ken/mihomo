package constant

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// RouteSettlingStatsGrace suppresses persistent connectivity stats writes for a
// brief window after an OS route change, sleep/resume, or default-interface
// recovery while keeping live health checks and failover active.
const RouteSettlingStatsGrace = 5 * time.Second

var (
	routeSettlingEpoch     = time.Now()
	routeSettlingUntilMono atomic.Int64 // nanoseconds since routeSettlingEpoch; 0 means inactive
)

// ArmConnectivityStatsSettlingWindow extends the symmetric stats-settling
// window up to now + duration using a monotonic clock offset so NTP jumps
// cannot stretch or prematurely clear the grace window.
func ArmConnectivityStatsSettlingWindow(duration time.Duration) {
	if duration <= 0 {
		return
	}
	target := int64(time.Since(routeSettlingEpoch) + duration)
	if target <= 0 {
		target = 1
	}
	for {
		current := routeSettlingUntilMono.Load()
		if target <= current {
			return
		}
		if routeSettlingUntilMono.CompareAndSwap(current, target) {
			return
		}
	}
}

func IsConnectivityStatsSettling() bool {
	until := routeSettlingUntilMono.Load()
	return until > 0 && int64(time.Since(routeSettlingEpoch)) < until
}

func ClearConnectivityStatsSettlingWindow() {
	routeSettlingUntilMono.Store(0)
}

type deferredConnectivityStatsKey struct{}

// ConnectivitySample represents one completed non-diagnostic delay probe.
// Delay 0 represents a completed failure.
type ConnectivitySample struct {
	ProxyName string
	Delay     int
	TimeoutMs int
}

// ConnectivityStatsCollector buffers samples during a batch health check or
// recovery sweep so callers can discard failure penalties if every node fails
// (which indicates a local network outage rather than individual proxy faults).
type ConnectivityStatsCollector struct {
	mu      sync.Mutex
	samples []ConnectivitySample
}

func NewConnectivityStatsCollector() *ConnectivityStatsCollector {
	return &ConnectivityStatsCollector{}
}

func (c *ConnectivityStatsCollector) Add(proxyName string, delay int, timeoutMs int) {
	if c == nil || proxyName == "" {
		return
	}
	c.mu.Lock()
	c.samples = append(c.samples, ConnectivitySample{
		ProxyName: proxyName,
		Delay:     delay,
		TimeoutMs: timeoutMs,
	})
	c.mu.Unlock()
}

func (c *ConnectivityStatsCollector) Drain() []ConnectivitySample {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	out := c.samples
	c.samples = nil
	c.mu.Unlock()
	return out
}

func WithDeferredConnectivityStats(ctx context.Context, collector *ConnectivityStatsCollector) context.Context {
	if collector == nil {
		return ctx
	}
	return context.WithValue(ctx, deferredConnectivityStatsKey{}, collector)
}

func DeferredConnectivityStats(ctx context.Context) *ConnectivityStatsCollector {
	if ctx == nil {
		return nil
	}
	collector, _ := ctx.Value(deferredConnectivityStatsKey{}).(*ConnectivityStatsCollector)
	return collector
}

var connectivitySamplesRecorder atomic.Pointer[func([]ConnectivitySample)]

func SetConnectivitySamplesRecorder(fn func([]ConnectivitySample)) {
	if fn == nil {
		connectivitySamplesRecorder.Store(nil)
		return
	}
	fnCopy := fn
	connectivitySamplesRecorder.Store(&fnCopy)
}

func CommitConnectivitySamples(samples []ConnectivitySample) {
	if len(samples) == 0 || IsConnectivityStatsSettling() {
		return
	}
	ptr := connectivitySamplesRecorder.Load()
	if ptr == nil || *ptr == nil {
		return
	}
	(*ptr)(samples)
}
