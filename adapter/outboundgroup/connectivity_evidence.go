package outboundgroup

import (
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/networkrecovery"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

const trafficRecordThrottleNs = int64(250 * time.Millisecond)

// Keep the latest proxy plus the proxy under investigation, regardless of provider size.
type trafficEvidence struct {
	mu             sync.Mutex
	proxy          string
	at             time.Time
	coreReportedAt time.Time
	checking       string
	checkedAt      time.Time
	checkingActive atomic.Bool
	lastRecordNs   atomic.Int64
	lastProxy      atomic.Pointer[string]
}

func (e *trafficEvidence) beginCheck(proxy string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.checking, e.checkedAt = proxy, time.Time{}
	e.checkingActive.Store(true)
}

func (e *trafficEvidence) endCheck() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.checking, e.checkedAt = "", time.Time{}
	e.checkingActive.Store(false)
}

func recordProbeHealth(proxy C.Proxy, url string, delay uint16, healthy bool) {
	if recorder, ok := proxy.(interface{ RecordProbeHealth(string, uint16, bool) }); ok {
		recorder.RecordProbeHealth(url, delay, healthy)
	}
}

func (e *trafficEvidence) record(proxy string) {
	if !e.checkingActive.Load() {
		if last := e.lastProxy.Load(); last != nil && *last == proxy {
			if statistic.DefaultManager.CoarseUnixNano()-e.lastRecordNs.Load() < trafficRecordThrottleNs {
				return
			}
		}
	}

	e.mu.Lock()
	now := time.Now()
	markCore := now.Sub(e.coreReportedAt) >= time.Second
	if markCore {
		e.coreReportedAt = now
	}
	if e.proxy != proxy || e.lastProxy.Load() == nil {
		p := proxy
		e.lastProxy.Store(&p)
	}
	e.proxy, e.at = proxy, now
	e.lastRecordNs.Store(now.UnixNano())
	if e.checking == proxy {
		e.checkedAt = now
	}
	e.mu.Unlock()
	if markCore {
		networkrecovery.MarkTrafficHealthy()
	}
}

func (e *trafficEvidence) receivedSince(proxy string, since time.Time) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return (e.proxy == proxy && !e.at.Before(since)) ||
		(e.checking == proxy && !e.checkedAt.IsZero() && !e.checkedAt.Before(since))
}

// Confirmation deliberately uses a different operator from the group endpoint.
// Both requests travel through the candidate proxy, never through DIRECT.
func independentProbeURL(primary string) string {
	parsed, err := url.Parse(primary)
	if err == nil && (strings.HasSuffix(strings.ToLower(parsed.Hostname()), ".cloudflare.com") || strings.EqualFold(parsed.Hostname(), "cloudflare.com")) {
		return "https://www.gstatic.com/generate_204"
	}
	return "https://cp.cloudflare.com/generate_204"
}

func (gb *GroupBase) verifiedRecoveryCandidate(url string, since time.Time) C.Proxy {
	for _, proxy := range gb.GetProxies(false) {
		if !proxy.AliveForTestUrl(url) {
			continue
		}
		if source, ok := proxy.(interface{ DelayHistoryForTestUrl(string) []C.DelayHistory }); ok {
			history := source.DelayHistoryForTestUrl(url)
			if len(history) > 0 {
				last := history[len(history)-1]
				if last.Delay > 0 && !last.Time.Before(since) && int(last.Delay) <= gb.TestTimeout {
					return proxy
				}
			}
		}
	}
	return nil
}
