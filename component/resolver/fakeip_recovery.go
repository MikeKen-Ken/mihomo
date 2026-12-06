package resolver

import (
	"net/netip"
	"sync"
	"time"

	"github.com/metacubex/mihomo/log"
)

const (
	fakeIPWarnCooldown   = 5 * time.Minute
	fakeIPStateRetention = 15 * time.Minute
)

type fakeIPWarnState struct {
	lastWarn   time.Time
	suppressed int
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
	r.warnState[ip] = fakeIPWarnState{lastWarn: now, suppressed: 0}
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

func (r *fakeIPRecovery) cleanupLocked(now time.Time) {
	for ip, st := range r.warnState {
		if now.Sub(st.lastWarn) > fakeIPStateRetention {
			delete(r.warnState, ip)
		}
	}
}
