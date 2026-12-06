package resolver

import (
	"net/netip"
	"sync"
	"time"

	"github.com/metacubex/mihomo/log"
)

const (
	fakeIPWarnCooldown      = 5 * time.Minute
	fakeIPStateRetention    = 15 * time.Minute
	fakeIPBurstWindow       = 5 * time.Second
	fakeIPBurstThreshold    = 3
	fakeIPTightLoopBackoff  = 350 * time.Millisecond
)

type fakeIPWarnState struct {
	lastWarn    time.Time
	suppressed  int
	burstStart  time.Time
	burstCount  int
}

type fakeIPRecovery struct {
	mu        sync.Mutex
	warnState map[netip.Addr]fakeIPWarnState
	nowFn     func() time.Time
	warnFn    func(format string, v ...any)
}

var fakeIPRecoveryTracker fakeIPRecovery = fakeIPRecovery{
	warnState: make(map[netip.Addr]fakeIPWarnState),
}

// OnFakeIPRecordMissing 记录 Fake-IP 反查失败并输出限流告警。
// Fake-IP 查询在 dns/middleware.go 的 withFakeIP 中直接返回，不经过 Resolver.cache，
// 因此清除全局 DNS 应答缓存不仅无助于恢复客户端进程内缓存的过期 Fake-IP，反而会导致正常域名的真实解析缓存频繁失效。
func OnFakeIPRecordMissing(ip netip.Addr) {
	OnFakeIPRecordMissingWithDetail(ip, "")
}

// OnFakeIPRecordMissingWithDetail 记录带有连接详情的 Fake-IP 反查失败，按 IP 限流输出告警。
func OnFakeIPRecordMissingWithDetail(ip netip.Addr, detail string) {
	if !IsFakeIP(ip) {
		return
	}
	fakeIPRecoveryTracker.onMiss(ip, detail)
}

// FakeIPMissBackoff 在客户端对同一过期 Fake-IP 发生高频重连风暴时返回有界退避时长，
// 避免紧循环空转打满 TUN 栈与 CPU；前几次未命中仍返回 0，不影响正常重解析。
func FakeIPMissBackoff(ip netip.Addr) time.Duration {
	if !IsFakeIP(ip) {
		return 0
	}
	return fakeIPRecoveryTracker.missBackoff(ip)
}

func (r *fakeIPRecovery) now() time.Time {
	if r.nowFn != nil {
		return r.nowFn()
	}
	return time.Now()
}

func (r *fakeIPRecovery) warn(format string, v ...any) {
	if r.warnFn != nil {
		r.warnFn(format, v...)
		return
	}
	log.Warnln(format, v...)
}

func (r *fakeIPRecovery) onMiss(ip netip.Addr, detail string) {
	now := r.now()

	r.mu.Lock()
	r.cleanupLocked(now)

	st, ok := r.warnState[ip]
	if ok && now.Sub(st.lastWarn) < fakeIPWarnCooldown {
		st.suppressed++
		r.warnState[ip] = st
		r.mu.Unlock()
		return
	}

	suppressed := 0
	if ok {
		suppressed = st.suppressed
	}
	st.lastWarn = now
	st.suppressed = 0
	r.warnState[ip] = st
	r.mu.Unlock()

	switch {
	case detail != "" && suppressed > 0:
		r.warn("[DNS] Fake-IP reverse lookup failed: %s (%s; mapping may have expired, suppressed %d similar failures; resolving again on the client will recover it)", ip, detail, suppressed)
	case detail != "":
		r.warn("[DNS] Fake-IP reverse lookup failed: %s (%s; mapping may have expired; resolving again on the client will recover it)", ip, detail)
	case suppressed > 0:
		r.warn("[DNS] Fake-IP reverse lookup failed: %s (mapping may have expired, suppressed %d similar failures; resolving again on the client will recover it)", ip, suppressed)
	default:
		r.warn("[DNS] Fake-IP reverse lookup failed: %s (mapping may have expired; resolving again on the client will recover it)", ip)
	}
}

func (r *fakeIPRecovery) missBackoff(ip netip.Addr) time.Duration {
	now := r.now()

	r.mu.Lock()
	defer r.mu.Unlock()
	r.cleanupLocked(now)

	st := r.warnState[ip]
	if st.burstStart.IsZero() || now.Sub(st.burstStart) > fakeIPBurstWindow {
		st.burstStart = now
		st.burstCount = 1
		r.warnState[ip] = st
		return 0
	}

	st.burstCount++
	r.warnState[ip] = st
	if st.burstCount <= fakeIPBurstThreshold {
		return 0
	}
	return fakeIPTightLoopBackoff
}

func (r *fakeIPRecovery) cleanupLocked(now time.Time) {
	for ip, st := range r.warnState {
		lastActivity := st.lastWarn
		if st.burstStart.After(lastActivity) {
			lastActivity = st.burstStart
		}
		if !lastActivity.IsZero() && now.Sub(lastActivity) > fakeIPStateRetention {
			delete(r.warnState, ip)
		}
	}
}
