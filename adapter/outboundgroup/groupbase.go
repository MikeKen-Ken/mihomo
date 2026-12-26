package outboundgroup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	stdAtomic "sync/atomic"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/buf"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/iface"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/networkrecovery"
	"github.com/metacubex/mihomo/tunnel"

	"github.com/dlclark/regexp2"
	"golang.org/x/exp/slices"
)

const (
	maxConnectTimesTestEventPrefix = "max-connect-times\t"
	proxyGroupRefreshEventPrefix   = "proxy-group-refresh\t"
)

const (
	maxConnectTimesTestCooldown   = 30 * time.Second
	maxFailedTimesSuccessCooldown = 15 * time.Second
	maxFailedTimesAllDeadCooldown = 20 * time.Second
)

type connectTimesState struct {
	groupName         string
	mu                sync.Mutex
	connectTimes      int
	lastConnectTestAt time.Time
}

func (s *connectTimesState) reset() {
	s.mu.Lock()
	s.connectTimes = 0
	s.lastConnectTestAt = time.Time{}
	s.mu.Unlock()
	notifyProxyGroupRefresh(s.groupName)
}

type GroupBase struct {
	*outbound.Base
	hidden                    bool
	icon                      string
	filterRegs                []*regexp2.Regexp
	excludeFilterRegs         []*regexp2.Regexp
	excludeTypeArray          []string
	providers                 []P.ProxyProvider
	failedTestMux             sync.Mutex
	failedTimes               int
	failedTime                time.Time
	lastFailedPrecheckOKProxy string
	lastFailedPrecheckOKAt    time.Time
	lastAllDeadAt             time.Time
	lastAllDeadGen            uint64
	allDeadSeq                uint64
	nowFn                     func() time.Time
	failedTesting             atomic.Bool
	connectStateOnce          sync.Once
	connectState              *connectTimesState
	connectTesting            atomic.Bool
	TestTimeout               int
	failureResetInterval      int
	maxFailedTimes            int
	maxConnectTimes           int
	selectionPersistence      manualSelectionPersistence
	traffic                   trafficEvidence

	// for GetProxies
	getProxiesMutex  sync.Mutex
	proxySnapshot    stdAtomic.Pointer[proxyCacheSnapshot]
	providerVersions []uint32
	providerProxies  []C.Proxy
	runtimeOrder     map[string]int // guarded by getProxiesMutex
	hasRuntimeOrder  stdAtomic.Bool
}

type proxyCacheSnapshot struct {
	versions []uint32
	proxies  []C.Proxy
}

type GroupBaseOption struct {
	Name                 string
	Type                 C.AdapterType
	Hidden               bool
	Icon                 string
	Filter               string
	ExcludeFilter        string
	ExcludeType          string
	TestTimeout          int
	FailureResetInterval int
	MaxFailedTimes       int
	MaxConnectTimes      int
	Providers            []P.ProxyProvider
}

func NewGroupBase(opt GroupBaseOption) *GroupBase {
	var excludeTypeArray []string
	if opt.ExcludeType != "" {
		excludeTypeArray = strings.Split(opt.ExcludeType, "|")
	}

	var excludeFilterRegs []*regexp2.Regexp
	if opt.ExcludeFilter != "" {
		for _, excludeFilter := range strings.Split(opt.ExcludeFilter, "`") {
			excludeFilterReg := regexp2.MustCompile(excludeFilter, regexp2.None)
			excludeFilterRegs = append(excludeFilterRegs, excludeFilterReg)
		}
	}

	var filterRegs []*regexp2.Regexp
	if opt.Filter != "" {
		for _, filter := range strings.Split(opt.Filter, "`") {
			filterReg := regexp2.MustCompile(filter, regexp2.None)
			filterRegs = append(filterRegs, filterReg)
		}
	}

	gb := &GroupBase{
		Base:                 outbound.NewBase(outbound.BaseOption{Name: opt.Name, Type: opt.Type}),
		hidden:               opt.Hidden,
		icon:                 opt.Icon,
		filterRegs:           filterRegs,
		excludeFilterRegs:    excludeFilterRegs,
		excludeTypeArray:     excludeTypeArray,
		providers:            opt.Providers,
		failedTesting:        atomic.NewBool(false),
		connectTesting:       atomic.NewBool(false),
		TestTimeout:          opt.TestTimeout,
		failureResetInterval: opt.FailureResetInterval,
		maxFailedTimes:       opt.MaxFailedTimes,
		maxConnectTimes:      opt.MaxConnectTimes,
		selectionPersistence: cacheManualSelectionPersistence{},
	}
	gb.connectStateOnce.Do(func() {
		gb.connectState = &connectTimesState{groupName: opt.Name}
	})

	if gb.TestTimeout == 0 {
		gb.TestTimeout = 5000
	}
	if gb.failureResetInterval == 0 {
		gb.failureResetInterval = 5000
	}
	if gb.maxFailedTimes == 0 {
		gb.maxFailedTimes = 5
	}

	return gb
}

func (gb *GroupBase) Hidden() bool {
	return gb.hidden
}

func (gb *GroupBase) Icon() string {
	return gb.icon
}

func (gb *GroupBase) DelayTestTimeoutMs() int {
	if gb == nil || gb.TestTimeout <= 0 {
		return 5000
	}
	return gb.TestTimeout
}

func (gb *GroupBase) Touch() {
	for _, pd := range gb.providers {
		pd.Touch()
	}
}

func (gb *GroupBase) GetProxies(touch bool) []C.Proxy {
	if snap := gb.proxySnapshot.Load(); snap != nil && len(snap.versions) == len(gb.providers) {
		upToDate := true
		for i, pd := range gb.providers {
			if touch { // touch first
				pd.Touch()
			}
			if pd.Version() != snap.versions[i] {
				upToDate = false
			}
		}
		if upToDate {
			return snap.proxies
		}
		// Ensure all providers were touched if we fell back without touching earlier ones.
		touch = false
	}

	providerVersions := make([]uint32, len(gb.providers))
	for i, pd := range gb.providers {
		if touch { // touch first
			pd.Touch()
		}
		providerVersions[i] = pd.Version()
	}

	// thread safe
	gb.getProxiesMutex.Lock()
	defer gb.getProxiesMutex.Unlock()

	// return the cached proxies if version not changed
	if slices.Equal(providerVersions, gb.providerVersions) {
		return gb.providerProxies
	}

	var proxies []C.Proxy
	if len(gb.filterRegs) == 0 {
		for _, pd := range gb.providers {
			proxies = append(proxies, pd.Proxies()...)
		}
	} else {
		for _, pd := range gb.providers {
			if pd.VehicleType() == P.Compatible { // compatible provider unneeded filter
				proxies = append(proxies, pd.Proxies()...)
				continue
			}

			var newProxies []C.Proxy
			proxiesSet := map[string]struct{}{}
			for _, filterReg := range gb.filterRegs {
				for _, p := range pd.Proxies() {
					name := p.Name()
					if mat, _ := filterReg.MatchString(name); mat {
						if _, ok := proxiesSet[name]; !ok {
							proxiesSet[name] = struct{}{}
							newProxies = append(newProxies, p)
						}
					}
				}
			}
			proxies = append(proxies, newProxies...)
		}
	}

	// Multiple filers means that proxies are sorted in the order in which the filers appear.
	// Although the filter has been performed once in the previous process,
	// when there are multiple providers, the array needs to be reordered as a whole.
	if len(gb.providers) > 1 && len(gb.filterRegs) > 1 {
		var newProxies []C.Proxy
		proxiesSet := map[string]struct{}{}
		for _, filterReg := range gb.filterRegs {
			for _, p := range proxies {
				name := p.Name()
				if mat, _ := filterReg.MatchString(name); mat {
					if _, ok := proxiesSet[name]; !ok {
						proxiesSet[name] = struct{}{}
						newProxies = append(newProxies, p)
					}
				}
			}
		}
		for _, p := range proxies { // add not matched proxies at the end
			name := p.Name()
			if _, ok := proxiesSet[name]; !ok {
				proxiesSet[name] = struct{}{}
				newProxies = append(newProxies, p)
			}
		}
		proxies = newProxies
	}

	if len(gb.excludeFilterRegs) > 0 {
		var newProxies []C.Proxy
	LOOP1:
		for _, p := range proxies {
			name := p.Name()
			for _, excludeFilterReg := range gb.excludeFilterRegs {
				if mat, _ := excludeFilterReg.MatchString(name); mat {
					continue LOOP1
				}
			}
			newProxies = append(newProxies, p)
		}
		proxies = newProxies
	}

	if gb.excludeTypeArray != nil {
		var newProxies []C.Proxy
	LOOP2:
		for _, p := range proxies {
			mType := p.Type().String()
			for _, excludeType := range gb.excludeTypeArray {
				if strings.EqualFold(mType, excludeType) {
					continue LOOP2
				}
			}
			newProxies = append(newProxies, p)
		}
		proxies = newProxies
	}

	if len(proxies) == 0 {
		return []C.Proxy{tunnel.Proxies()["COMPATIBLE"]}
	}

	// only cache when proxies not empty
	gb.sortRuntimeOrder(proxies)
	gb.providerVersions = providerVersions
	gb.providerProxies = proxies
	gb.proxySnapshot.Store(&proxyCacheSnapshot{
		versions: providerVersions,
		proxies:  proxies,
	})

	return proxies
}

type proxyPrecheckCallbacks struct {
	onSuccess func()
	onFailure func()
}

func (gb *GroupBase) onRequestAttempt(proxy C.Proxy, testURL string, expectedStatus string, fn func()) {
	if gb.maxConnectTimes <= 0 || proxy == nil || testURL == "" {
		return
	}
	// 健康检查期间不计 max-connect-times 请求计数，避免与真实流量叠加误触发
	if gb.failedTesting.Load() {
		return
	}
	// max-connect-times 内置 URL 测速期间不计数，避免测速连接抬高计数
	if gb.connectTesting.Load() {
		return
	}

	adapterType := proxy.Type()
	if adapterType == C.Direct || adapterType == C.Compatible || adapterType == C.Reject || adapterType == C.Pass || adapterType == C.RejectDrop {
		return
	}

	shouldTest := false
	currentConnectTimes := 0
	cs := gb.ensureConnectState()
	cs.mu.Lock()
	cs.connectTimes++
	currentConnectTimes = cs.connectTimes
	if cs.connectTimes >= gb.maxConnectTimes {
		cs.connectTimes = 0
		if cs.lastConnectTestAt.IsZero() || time.Since(cs.lastConnectTestAt) >= maxConnectTimesTestCooldown {
			shouldTest = true
		}
	}
	cs.mu.Unlock()
	notifyProxyGroupRefresh(gb.Name())

	if !shouldTest {
		log.Debugln("Proxy group %s: max-connect-times count has not reached the cooldown threshold, count=%d/%d", gb.Name(), currentConnectTimes, gb.maxConnectTimes)
		return
	}
	cs.mu.Lock()
	cs.lastConnectTestAt = time.Now()
	cs.mu.Unlock()

	gb.scheduleCurrentProxyPreHealthCheck(proxy, testURL, expectedStatus, "max-connect-times", true, proxyPrecheckCallbacks{onFailure: fn})
}

// Confirm failure at independent destinations before triggering group recovery.
// trigger 用于日志区分 max-connect-times / max-failed-times；notifyUI 仅 max-connect-times 通知客户端。
func (gb *GroupBase) scheduleCurrentProxyPreHealthCheck(proxy C.Proxy, testURL, expectedStatus, trigger string, notifyUI bool, callbacks proxyPrecheckCallbacks) {
	if callbacks.onFailure == nil {
		return
	}
	if !gb.connectTesting.CompareAndSwap(false, true) {
		return
	}

	proxyName := ""
	if proxy != nil {
		proxyName = proxy.Name()
	}
	log.Debugln("[App] %s precheck started\tgroup=%s\tproxy=%s", trigger, gb.Name(), proxyName)

	go func() {
		defer gb.connectTesting.Store(false)
		if proxy == nil || testURL == "" {
			callbacks.onFailure()
			return
		}

		timeoutMs := gb.TestTimeout
		if timeoutMs <= 0 {
			timeoutMs = 5000
		}

		status, err := utils.NewUnsignedRanges[uint16](expectedStatus)
		if err != nil {
			log.Debugln("Proxy group %s: skipping %s precheck: %v", gb.Name(), trigger, err)
			callbacks.onFailure()
			return
		}

		started := time.Now()
		gb.traffic.beginCheck(proxyName)
		defer gb.traffic.endCheck()
		runURLTest := func(url string, expected utils.IntRanges[uint16]) (uint16, error) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond*time.Duration(timeoutMs))
			defer cancel()
			ctx = C.WithHealthCheckSourceName(ctx, gb.Name())
			return proxy.URLTest(C.WithConnectivityProbe(ctx), url, expected)
		}

		log.Debugln("[App] %s check started\tgroup=%s\tproxy=%s\ttimeoutMs=%d", trigger, gb.Name(), proxy.Name(), timeoutMs)
		if notifyUI {
			notifyMaxConnectTimesTestTriggered(gb.Name(), proxy.Name())
		}

		delay, testErr := runURLTest(testURL, status)
		if testErr == nil {
			recordProbeHealth(proxy, testURL, delay, true)
			log.Debugln("[App] %s check result\t%s\t%s\tsuccess\t%d", trigger, gb.Name(), proxy.Name(), delay)
			if trigger == "max-failed-times" {
				gb.recordFailedPrecheckSuccess(proxyName)
			}
			if trigger != "max-failed-times" || delay < 2500 {
				recordConclusivePrecheck(trigger, proxy.Name(), delay, timeoutMs)
			}
			if callbacks.onSuccess != nil {
				callbacks.onSuccess()
			}
			gb.resetFailedTimes()
			return
		}

		log.Warnln("[App] %s check result\t%s\t%s\tfailed\t%v", trigger, gb.Name(), proxy.Name(), testErr)
		log.Warnln("[App] %s retry\tgroup=%s\tproxy=%s\treason=initial check failed", trigger, gb.Name(), proxy.Name())

		vetoSince := started
		confirmTimeoutMs := timeoutMs
		if trigger == "max-connect-times" {
			vetoSince = started.Add(-10 * time.Second)
			if confirmTimeoutMs < 5000 {
				confirmTimeoutMs = 5000
			}
		}
		if gb.traffic.receivedSince(proxyName, vetoSince) {
			networkrecovery.RecordEvent("traffic-veto", started)
			gb.resetFailedTimes()
			return
		}
		confirmationStatus, _ := utils.NewUnsignedRanges[uint16]("204")
		retryCtx, retryCancel := context.WithTimeout(context.Background(), time.Millisecond*time.Duration(confirmTimeoutMs))
		retryCtx = C.WithHealthCheckSourceName(retryCtx, gb.Name())
		retryDelay, retryErr := proxy.URLTest(C.WithConnectivityProbe(retryCtx), independentProbeURL(testURL), confirmationStatus)
		retryCancel()
		if retryErr == nil {
			log.Warnln("[App] %s check result\t%s\t%s\tsuccess\t%d", trigger, gb.Name(), proxy.Name(), retryDelay)
			if trigger == "max-failed-times" {
				gb.recordFailedPrecheckSuccess(proxyName)
			}
			// A destination-specific failure must not clear the user's selection.
			if trigger != "max-failed-times" || retryDelay < 2500 {
				recordConclusivePrecheck(trigger, proxy.Name(), retryDelay, timeoutMs)
			}
			gb.resetFailedTimes()
			return
		}

		if iface.IsLocalNetworkUnavailableError(testErr) || iface.IsLocalNetworkUnavailableError(retryErr) {
			log.Warnln("[App] %s skipping failure stats and recovery\tgroup=%s\tproxy=%s\treason=local network unavailable", trigger, gb.Name(), proxy.Name())
			gb.resetFailedTimes()
			return
		}

		log.Warnln("[App] %s check result\t%s\t%s\tfailed\t%v", trigger, gb.Name(), proxy.Name(), retryErr)
		log.Warnln("[App] %s triggered health check\tgroup=%s\tproxy=%s\treason=retry failed", trigger, gb.Name(), proxy.Name())
		log.Infoln("Proxy group %s current proxy %s failed %s precheck twice; triggering health check", gb.Name(), proxy.Name(), trigger)
		recordProbeHealth(proxy, testURL, 0, false)
		allDeadBefore := gb.allDeadSequence()
		if callbacks.onFailure != nil {
			callbacks.onFailure()
		}
		// Must load failedTesting before allDeadSequence so a concurrent sweep's
		// recordAllDead() happens-before its failedTesting.Store(false).
		inProgress := gb.failedTesting.Load()
		allDeadAfter := gb.allDeadSequence()
		if inProgress {
			log.Warnln("[App] %s skipped conclusive failure stats\tgroup=%s\tproxy=%s\treason=health check in progress", trigger, gb.Name(), proxy.Name())
		} else if allDeadAfter == allDeadBefore {
			recordConclusivePrecheck(trigger, proxy.Name(), 0, timeoutMs)
		} else {
			log.Warnln("[App] %s skipped conclusive failure stats\tgroup=%s\tproxy=%s\treason=all candidates failed", trigger, gb.Name(), proxy.Name())
		}
	}()
}

// recordConclusivePrecheck stores one finished max-failed-times or
// max-connect-times verdict. The probe itself stays out of delay history.
// Delay 0 is a finished failure; the recorder applies its fixed penalty.
func recordConclusivePrecheck(trigger, proxyName string, delay uint16, timeoutMs int) {
	if proxyName == "" {
		return
	}
	if trigger != "max-failed-times" && trigger != "max-connect-times" {
		return
	}
	if C.IsConnectivityStatsSettling() {
		return
	}
	recordFailedTimesConnectivity(proxyName, int(delay), timeoutMs)
}

func (gb *GroupBase) now() time.Time {
	if gb.nowFn != nil {
		return gb.nowFn()
	}
	return time.Now()
}

func (gb *GroupBase) recordFailedPrecheckSuccess(proxyName string) {
	if proxyName == "" {
		return
	}
	gb.failedTestMux.Lock()
	gb.lastFailedPrecheckOKProxy = proxyName
	gb.lastFailedPrecheckOKAt = gb.now()
	gb.failedTestMux.Unlock()
}

func (gb *GroupBase) recordAllDead(at time.Time) {
	gb.failedTestMux.Lock()
	gb.lastAllDeadAt = at
	gb.lastAllDeadGen = iface.CacheGeneration()
	gb.allDeadSeq++
	gb.failedTestMux.Unlock()
}

func (gb *GroupBase) clearAllDead() {
	gb.failedTestMux.Lock()
	gb.lastAllDeadAt = time.Time{}
	gb.lastAllDeadGen = 0
	gb.failedTestMux.Unlock()
}

func (gb *GroupBase) inAllDeadCooldownLocked(now time.Time) bool {
	return !gb.lastAllDeadAt.IsZero() &&
		gb.lastAllDeadGen == iface.CacheGeneration() &&
		now.Sub(gb.lastAllDeadAt) < maxFailedTimesAllDeadCooldown
}

func (gb *GroupBase) allDeadSequence() uint64 {
	gb.failedTestMux.Lock()
	defer gb.failedTestMux.Unlock()
	return gb.allDeadSeq
}

func (gb *GroupBase) resetFailedTimes() {
	gb.failedTestMux.Lock()
	gb.failedTimes = 0
	gb.failedTime = time.Time{}
	gb.failedTestMux.Unlock()
}

func (gb *GroupBase) ensureConnectState() *connectTimesState {
	gb.connectStateOnce.Do(func() {
		name := ""
		if gb.Base != nil {
			name = gb.Name()
		}
		gb.connectState = &connectTimesState{groupName: name}
	})
	return gb.connectState
}

func (gb *GroupBase) connectTimesResetFunc() func() {
	return gb.ensureConnectState().reset
}

func (gb *GroupBase) resetConnectTimes() {
	gb.ensureConnectState().reset()
}

func (gb *GroupBase) ResetConnectTimes() {
	gb.resetConnectTimes()
}

func (gb *GroupBase) ConnectTimes() int {
	cs := gb.ensureConnectState()
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.connectTimes
}

func (gb *GroupBase) MaxConnectTimes() int {
	return gb.maxConnectTimes
}

func (gb *GroupBase) URLTest(ctx context.Context, url string, expectedStatus utils.IntRanges[uint16]) (map[string]uint16, error) {
	defer gb.resetConnectTimes()

	collector := C.NewConnectivityStatsCollector()
	testCtx := C.WithDeferredConnectivityStats(C.WithHealthCheckSourceName(ctx, gb.Name()), collector)

	var wg sync.WaitGroup
	var lock sync.Mutex
	mp := map[string]uint16{}
	proxies := gb.GetProxies(false)
	for _, proxy := range proxies {
		proxy := proxy
		wg.Add(1)
		go func() {
			delay, err := proxy.URLTest(testCtx, url, expectedStatus)
			if err == nil {
				lock.Lock()
				mp[proxy.Name()] = delay
				lock.Unlock()
			}

			wg.Done()
		}()
	}
	wg.Wait()

	if len(mp) > 0 || len(proxies) < 2 {
		C.CommitConnectivitySamples(collector.Drain())
	} else {
		collector.Drain()
		log.Warnln("[%s] 测速全部 %d 个节点均超时，疑似本机网络中断，已跳过连通性扣分", gb.Name(), len(proxies))
	}

	if len(mp) == 0 {
		return mp, fmt.Errorf("get delay: all proxies timeout")
	} else {
		return mp, nil
	}
}

// shouldSuppressDialFailureStats 测速（URLTest 标记的 ctx）或本组健康检查期间不计入 max-failed-times。
func (gb *GroupBase) shouldSuppressDialFailureStats(ctx context.Context) bool {
	if gb.failedTesting.Load() {
		return true
	}
	return C.SuppressGroupOutboundFailureStats(ctx)
}

func (gb *GroupBase) onDialFailed(ctx context.Context, adapterType C.AdapterType, err error, proxy C.Proxy, testURL, expectedStatus string, fn func()) {
	gb.onDialFailedWithCallbacks(ctx, adapterType, err, proxy, testURL, expectedStatus, proxyPrecheckCallbacks{onFailure: fn})
}

func (gb *GroupBase) onDialFailedWithCallbacks(ctx context.Context, adapterType C.AdapterType, err error, proxy C.Proxy, testURL, expectedStatus string, callbacks proxyPrecheckCallbacks) {
	if adapterType == C.Direct || adapterType == C.Compatible || adapterType == C.Reject || adapterType == C.Pass || adapterType == C.RejectDrop {
		return
	}

	if errors.Is(err, C.ErrNotSupport) {
		return
	}

	gb.handleDialFailed(ctx, err, proxy, testURL, expectedStatus, callbacks)
}

func (gb *GroupBase) handleDialFailed(ctx context.Context, err error, proxy C.Proxy, testURL, expectedStatus string, callbacks proxyPrecheckCallbacks) {
	if errors.Is(err, context.Canceled) || ctx.Err() == context.Canceled {
		return
	}
	if iface.IsLocalNetworkUnavailableError(err) {
		return
	}
	if gb.shouldSuppressDialFailureStats(ctx) {
		return
	}

	shouldPreCheck := false
	if strings.Contains(err.Error(), "connection refused") {
		log.Warnln("[App] max-failed-times threshold reached\tgroup=%s\treason=connection refused", gb.Name())
		shouldPreCheck = true
	} else {
		now := gb.now()
		proxyName := ""
		if proxy != nil {
			proxyName = proxy.Name()
		}
		gb.failedTestMux.Lock()
		gb.failedTimes++
		if gb.failedTimes == 1 {
			log.Debugln("Proxy group %s first failure", gb.Name())
			gb.failedTime = now
		} else {
			if now.Sub(gb.failedTime) > time.Duration(gb.failureResetInterval)*time.Millisecond {
				log.Debugln("[App] max-failed-times reset\tgroup=%s\treason=window expired\tcount=%d", gb.Name(), gb.failedTimes)
				gb.failedTimes = 1
				gb.failedTime = now
			} else {
				log.Debugln("Proxy group %s failure count: %d", gb.Name(), gb.failedTimes)
			}
		}
		if gb.failedTimes >= gb.maxFailedTimes {
			if gb.inAllDeadCooldownLocked(now) {
				log.Debugln("[App] max-failed-times all-dead cooldown suppressed precheck\tgroup=%s\tproxy=%s\tcount=%d", gb.Name(), proxyName, gb.failedTimes)
				gb.failedTimes = 0
				gb.failedTime = time.Time{}
			} else if proxyName != "" &&
				gb.lastFailedPrecheckOKProxy == proxyName &&
				!gb.lastFailedPrecheckOKAt.IsZero() &&
				now.Sub(gb.lastFailedPrecheckOKAt) < maxFailedTimesSuccessCooldown {
				log.Debugln("[App] max-failed-times cooldown suppressed precheck\tgroup=%s\tproxy=%s\tcount=%d", gb.Name(), proxyName, gb.failedTimes)
				gb.failedTimes = 0
				gb.failedTime = time.Time{}
			} else if gb.failedTimes == gb.maxFailedTimes {
				log.Warnln("[App] max-failed-times updated\tgroup=%s\tcount=%d\tthreshold=%d\twindowMs=%d", gb.Name(), gb.failedTimes, gb.maxFailedTimes, gb.failureResetInterval)
				shouldPreCheck = true
			} else {
				log.Warnln("[App] max-failed-times updated\tgroup=%s\tcount=%d\tthreshold=%d\twindowMs=%d", gb.Name(), gb.failedTimes, gb.maxFailedTimes, gb.failureResetInterval)
			}
		} else {
			log.Debugln("[App] max-failed-times updated\tgroup=%s\tcount=%d\tthreshold=%d\twindowMs=%d", gb.Name(), gb.failedTimes, gb.maxFailedTimes, gb.failureResetInterval)
		}
		gb.failedTestMux.Unlock()
	}

	if shouldPreCheck {
		gb.scheduleCurrentProxyPreHealthCheck(proxy, testURL, expectedStatus, "max-failed-times", false, callbacks)
	}
}

func (gb *GroupBase) healthCheck(testURL string, expectedStatusText string) {
	gb.healthCheckCandidate(testURL, expectedStatusText)
}

// healthCheckCandidate reports the verified replacement for the current node.
// conclusive is false when another health check already owned this group, which
// means this call reached no verdict about the current node at all; callers must
// not read that as "no replacement exists".
func (gb *GroupBase) healthCheckCandidate(testURL string, expectedStatusText string) (candidate C.Proxy, conclusive bool) {
	if !gb.failedTesting.CompareAndSwap(false, true) {
		return nil, false
	}
	defer func() {
		gb.failedTesting.Store(false)
	}()

	// Notify health check triggered for fallback groups (CFA only)
	if gb.Type() == C.Fallback {
		log.Infoln("Fallback group %s triggered a health check", gb.Name())
		notifyHealthCheckTriggered(gb.Name())
	}

	expectedStatus, err := utils.NewUnsignedRanges[uint16](expectedStatusText)
	if err != nil {
		log.Warnln("Proxy group %s failed to parse expected-status: %s", gb.Name(), err.Error())
		expectedStatus = nil
	}
	targetNames := gb.healthCheckTargetNames()
	started := time.Now()
	var ready C.Proxy

	for _, proxyProvider := range gb.providers {
		if testURL == "" {
			// testURL 为空时无法做早停判断，退化为全量串行检查
			proxyProvider.HealthCheck()
			continue
		}
		if proxyProvider.HealthCheckURLUntilHealthy(testURL, expectedStatus, targetNames) {
			ready = gb.verifiedRecoveryCandidate(testURL, started)
			log.Infoln("Proxy group %s found a healthy proxy; ending health check early", gb.Name())
			break
		}
	}

	gb.resetFailedTimes()
	gb.resetConnectTimes()
	if ready == nil {
		if len(targetNames) >= 2 {
			gb.recordAllDead(gb.now())
		}
		networkrecovery.RecordEvent("backup-unavailable", started)
	} else {
		gb.clearAllDead()
		networkrecovery.RecordEvent("backup-verified", started)
	}
	return ready, true
}

func (gb *GroupBase) healthCheckTargetNames() map[string]struct{} {
	proxies := gb.GetProxies(false)
	names := make(map[string]struct{}, len(proxies))
	for _, proxy := range proxies {
		names[proxy.Name()] = struct{}{}
	}
	return names
}

func (gb *GroupBase) onDialSuccess() {
	if !gb.failedTesting.Load() {
		gb.clearAllDead()
		gb.resetFailedTimes()
	}
}

type postConnectFailureConn struct {
	C.Conn
	gb             *GroupBase
	proxyName      string
	callback       func(error)
	once           sync.Once
	disarmed       atomic.Bool
	written        atomic.Bool
	skipFirstWrite bool
}

func (c *postConnectFailureConn) notify(err error) {
	if c.disarmed.Load() || !isPostConnectFailure(err) {
		return
	}
	c.once.Do(func() {
		c.callback(err)
	})
}

func (c *postConnectFailureConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.disarmed.Store(true)
		if c.gb != nil && c.proxyName != "" {
			c.gb.traffic.record(c.proxyName)
		}
	}
	c.notify(err)
	return n, err
}

func (c *postConnectFailureConn) ReadBuffer(buffer *buf.Buffer) error {
	before := buffer.Len()
	err := c.Conn.ReadBuffer(buffer)
	if buffer.Len() > before {
		c.disarmed.Store(true)
		if c.gb != nil && c.proxyName != "" {
			c.gb.traffic.record(c.proxyName)
		}
	}
	c.notify(err)
	return err
}

func (c *postConnectFailureConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	c.observeWrite(err)
	return n, err
}

func (c *postConnectFailureConn) WriteBuffer(buffer *buf.Buffer) error {
	err := c.Conn.WriteBuffer(buffer)
	c.observeWrite(err)
	return err
}

func (c *postConnectFailureConn) Upstream() any {
	return c.Conn
}

func (c *postConnectFailureConn) ReaderReplaceable() bool {
	return false
}

func (c *postConnectFailureConn) WriterReplaceable() bool {
	return false
}

func (c *postConnectFailureConn) observeWrite(err error) {
	if !c.written.Load() {
		if !c.written.Swap(true) && c.skipFirstWrite {
			return
		}
	}
	if err != nil {
		c.notify(err)
	}
}

func (gb *GroupBase) observePostConnectFailure(ctx context.Context, c C.Conn, adapterType C.AdapterType, proxy C.Proxy, testURL, expectedStatus string, skipFirstWrite bool, fn func()) C.Conn {
	return gb.observePostConnectFailureWithCallbacks(ctx, c, adapterType, proxy, testURL, expectedStatus, skipFirstWrite, proxyPrecheckCallbacks{onFailure: fn})
}

func (gb *GroupBase) observePostConnectFailureWithCallbacks(ctx context.Context, c C.Conn, adapterType C.AdapterType, proxy C.Proxy, testURL, expectedStatus string, skipFirstWrite bool, callbacks proxyPrecheckCallbacks) C.Conn {
	if C.SuppressGroupOutboundFailureStats(ctx) {
		return c
	}
	if adapterType == C.Direct || adapterType == C.Compatible || adapterType == C.Reject || adapterType == C.Pass || adapterType == C.RejectDrop {
		return c
	}
	var proxyName string
	if proxy != nil {
		proxyName = proxy.Name()
	}
	return &postConnectFailureConn{
		Conn:           c,
		gb:             gb,
		proxyName:      proxyName,
		skipFirstWrite: skipFirstWrite,
		callback: func(err error) {
			// Do not retain or inspect dial-scoped ctx after DialContext returns: callers
			// like http.Transport cancel dialCtx immediately on dial completion, which
			// would silence every later mid-stream reset/timeout and pin ctx values in heap.
			gb.onDialFailedWithCallbacks(context.Background(), adapterType, err, proxy, testURL, expectedStatus, callbacks)
		},
	}
}

func isPostConnectFailure(err error) bool {
	if err == nil || errors.Is(err, io.EOF) {
		return false
	}

	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}

	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection reset by peer") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "i/o timeout") ||
		strings.Contains(msg, "forcibly closed by the remote host") ||
		strings.Contains(msg, "connection aborted")
}

var _ N.ExtendedConn = (*postConnectFailureConn)(nil)
