package statistic

import (
	"sync"

	"github.com/metacubex/mihomo/common/atomic"
	C "github.com/metacubex/mihomo/constant"
)

const (
	throughputMinActiveBytesPerSec int64 = 64 * 1024
	throughputMinBurstBytes        int64 = 512 * 1024
	throughputMinBurstSecs         int   = 2
	throughputMaxBurstSecs         int   = 10
)

var (
	throughputObserverMu sync.RWMutex
	throughputObserverFn func(proxyName string, kbps int64)

	trafficHealthyObserverMu sync.RWMutex
	trafficHealthyObserverFn func()
)

// SetTrafficHealthyObserver registers a non-blocking callback invoked when any
// non-REJECT connection (including DIRECT and Selector) receives downstream bytes.
func SetTrafficHealthyObserver(fn func()) {
	trafficHealthyObserverMu.Lock()
	trafficHealthyObserverFn = fn
	trafficHealthyObserverMu.Unlock()
}

func getTrafficHealthyObserver() func() {
	trafficHealthyObserverMu.RLock()
	fn := trafficHealthyObserverFn
	trafficHealthyObserverMu.RUnlock()
	return fn
}

// SetThroughputObserver registers a non-blocking callback invoked when a proxy
// sustains a real download burst without sending extra probe traffic.
func SetThroughputObserver(fn func(proxyName string, kbps int64)) {
	throughputObserverMu.Lock()
	throughputObserverFn = fn
	throughputObserverMu.Unlock()
}

func getThroughputObserver() func(proxyName string, kbps int64) {
	throughputObserverMu.RLock()
	fn := throughputObserverFn
	throughputObserverMu.RUnlock()
	return fn
}

func isThroughputTrackableLeaf(name string) bool {
	switch name {
	case "", "DIRECT", "REJECT", "REJECT-DROP", "PASS", "COMPATIBLE":
		return false
	default:
		return true
	}
}

type leafBurstState struct {
	bytes int64
	secs  int
}

func (m *Manager) leafCounterFor(chain C.Chain) *atomic.Int64 {
	if m == nil || len(chain) == 0 {
		return nil
	}
	// Mihomo appends adapters from innermost outbound to outermost group,
	// so chain[0] is the actual dialed leaf proxy.
	leaf := chain[0]
	if !isThroughputTrackableLeaf(leaf) {
		return nil
	}
	if existing, ok := m.leafDownCounters.Load(leaf); ok {
		return existing
	}
	fresh := atomic.NewInt64(0)
	actual, _ := m.leafDownCounters.LoadOrStore(leaf, &fresh)
	return actual
}

func (m *Manager) sampleLeafThroughput(bursts map[string]*leafBurstState) {
	if m == nil || bursts == nil {
		return
	}
	observer := getThroughputObserver()
	m.leafDownCounters.RangeRelaxed(func(proxyName string, counter *atomic.Int64) bool {
		state := bursts[proxyName]
		if state == nil && counter.Load() == 0 {
			return true
		}
		b := counter.Swap(0)
		if b >= throughputMinActiveBytesPerSec {
			if state == nil {
				state = &leafBurstState{}
				bursts[proxyName] = state
			}
			state.bytes += b
			state.secs++
			if state.secs >= throughputMaxBurstSecs {
				if observer != nil && state.bytes >= throughputMinBurstBytes {
					kbps := state.bytes / int64(state.secs) / 1024
					if kbps > 0 {
						observer(proxyName, kbps)
					}
				}
				state.bytes = 0
				state.secs = 0
			}
			return true
		}

		if state != nil {
			if observer != nil && state.secs >= throughputMinBurstSecs && state.bytes >= throughputMinBurstBytes {
				kbps := state.bytes / int64(state.secs) / 1024
				if kbps > 0 {
					observer(proxyName, kbps)
				}
			}
			delete(bursts, proxyName)
		}
		return true
	})
}
