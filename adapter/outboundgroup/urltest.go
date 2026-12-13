package outboundgroup

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/callback"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/singledo"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/networkrecovery"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

type urlTestOption func(*URLTest)

func urlTestWithTolerance(tolerance uint16) urlTestOption {
	return func(u *URLTest) {
		u.tolerance = tolerance
	}
}

type URLTest struct {
	*GroupBase
	selection      manualSelectionState
	testUrl        string
	expectedStatus string
	tolerance      uint16
	disableUDP     bool
	fastNodeMux    sync.Mutex
	fastNode       C.Proxy
	fastSingle     *singledo.Single[C.Proxy]
	recoveryHold   fallbackStability
}

func (u *URLTest) Now() string {
	return u.fast(false).Name()
}

func (u *URLTest) Set(name string) error {
	var p C.Proxy
	for _, proxy := range u.GetProxies(false) {
		if proxy.Name() == name {
			p = proxy
			break
		}
	}
	if p == nil {
		return errors.New("proxy not exist")
	}
	u.ForceSet(name)
	return nil
}

func (u *URLTest) ForceSet(name string) {
	u.selection.set(name)
	u.fastSingle.Reset()
}

// ReorderCachedProxies reorders the cached proxy slice and clears any active
// recovery hold and fast-node cache so the new order takes effect immediately.
func (u *URLTest) ReorderCachedProxies(orderedNames []string) {
	u.GroupBase.ReorderCachedProxies(orderedNames)
	u.recoveryHold.clear()
	u.fastSingle.Reset()
}

// ClearManualSelection releases the pin and drops the cached fast node so
// the next Dial uses live auto-select instead of the previously pinned proxy.
func (u *URLTest) ClearManualSelection() {
	cleared := u.selection.clear()
	u.recoveryHold.clear()
	u.fastNodeMux.Lock()
	u.fastNode = nil
	u.fastNodeMux.Unlock()
	u.fastSingle.Reset()
	if cleared && u.GroupBase != nil {
		u.onManualSelectionCleared()
	}
}

// DialContext implements C.ProxyAdapter
func (u *URLTest) DialContext(ctx context.Context, metadata *C.Metadata) (c C.Conn, err error) {
	proxy, selection := u.fastWithSelection(true)
	callbacks := proxyPrecheckCallbacks{
		// Keep the manual selection when its diagnostic probe succeeds.
		onFailure: func() {
			u.healthCheckForProxy(proxy, selection)
		},
	}
	c, err = proxy.DialContext(ctx, metadata)
	needHandshake := err == nil && N.NeedHandshake(c)
	if err == nil {
		c.AppendToChains(u)
	} else {
		u.onDialFailedWithCallbacks(ctx, proxy.Type(), err, proxy, u.testUrl, u.expectedStatus, callbacks)
	}

	if needHandshake {
		c = callback.NewFirstWriteCallBackConn(c, func(err error) {
			if err == nil {
				u.onDialSuccess()
			} else {
				u.onDialFailedWithCallbacks(ctx, proxy.Type(), err, proxy, u.testUrl, u.expectedStatus, callbacks)
			}
		})
	}
	if err == nil {
		c = u.observePostConnectFailureWithCallbacks(ctx, c, proxy.Type(), proxy, u.testUrl, u.expectedStatus, needHandshake, callbacks)
	}

	return c, err
}

// ListenPacketContext implements C.ProxyAdapter
func (u *URLTest) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	proxy, selection := u.fastWithSelection(true)
	pc, err := proxy.ListenPacketContext(ctx, metadata)
	if err == nil {
		pc.AppendToChains(u)
		pc = u.observePacketTraffic(ctx, pc, proxy)
	} else {
		u.onDialFailedWithCallbacks(ctx, proxy.Type(), err, proxy, u.testUrl, u.expectedStatus, proxyPrecheckCallbacks{
			onFailure: func() {
				u.healthCheckForProxy(proxy, selection)
			},
		})
	}

	return pc, err
}

func (u *URLTest) CountRequest(metadata *C.Metadata) {
	proxy, selection := u.fastWithSelection(true)
	u.onRequestAttempt(proxy, u.testUrl, u.expectedStatus, func() {
		u.healthCheckForProxy(proxy, selection)
	})
}

// Unwrap implements C.ProxyAdapter
func (u *URLTest) Unwrap(metadata *C.Metadata, touch bool) C.Proxy {
	return u.fast(touch)
}

func (u *URLTest) healthCheck() {
	u.healthCheckForSelection(u.selection.snapshot())
}

func (u *URLTest) usesProxyForRecovery(proxyName string) bool {
	if sel := u.selection.snapshot().name; sel != "" {
		return sel == proxyName
	}
	if held := u.recoveryHold.rememberedName(); held != "" {
		return held == proxyName
	}
	u.fastNodeMux.Lock()
	fast := u.fastNode
	u.fastNodeMux.Unlock()
	if fast != nil {
		return fast.Name() == proxyName
	}
	if u.hasRuntimeOrder.Load() {
		for _, p := range u.GetProxies(false) {
			if p.Name() == proxyName || p.AliveForTestUrl(u.testUrl) {
				return p.Name() == proxyName
			}
		}
	}
	return false
}

// healthCheckForSelection never releases the user's pin. Only an explicit
// ClearManualSelection call from the user may do that.
func (u *URLTest) healthCheckForSelection(selection manualSelectionSnapshot) {
	u.healthCheckForProxy(nil, selection)
}

func (u *URLTest) healthCheckForProxy(failedProxy C.Proxy, selection manualSelectionSnapshot) {
	started, previous := time.Now(), selection.name
	if previous == "" && failedProxy != nil {
		previous = failedProxy.Name()
	}
	if previous == "" {
		previous = u.recoveryHold.rememberedName()
	}
	u.fastNodeMux.Lock()
	if previous == "" && u.fastNode != nil {
		previous = u.fastNode.Name()
	}
	u.fastNodeMux.Unlock()
	candidate, _ := u.GroupBase.healthCheckCandidate(u.testUrl, u.expectedStatus)
	if candidate == nil {
		return
	}
	u.recoveryHold.remember(candidate.Name())
	u.fastSingle.Reset()
	if previous != "" && candidate.Name() != previous && u.selection.snapshot().name == "" {
		networkrecovery.RecordEvent("switch", started)
		statistic.DefaultManager.CloseConnectionsUsingProxyGroupsAndProxy([]string{u.Name()}, previous)
	}
}

// NowIsManual implements NowIsManualAble.
func (u *URLTest) NowIsManual() bool {
	return u.selection.snapshot().name != ""
}

func (u *URLTest) fastWithSelection(touch bool) (C.Proxy, manualSelectionSnapshot) {
	proxy := u.fast(touch)
	return proxy, u.selection.snapshot()
}

func (u *URLTest) fast(touch bool) C.Proxy {
	// Explicit connectivity order takes precedence over latency tolerance and
	// the ten-second fastest-node cache, while retaining the user's manual pin
	// and a 2-minute anti-flap hold when failing over within the same order.
	proxies := u.GetProxies(touch)
	if u.hasRuntimeOrder.Load() {
		selection := u.selection.snapshot()
		if selection.name != "" {
			for _, proxy := range proxies {
				if proxy.Name() == selection.name {
					return proxy
				}
			}
		}
		timeoutMs := u.TestTimeout
		if timeoutMs <= 0 {
			timeoutMs = 5000
		}
		if held := u.recoveryHold.current(proxies, u.testUrl, timeoutMs); held != nil {
			return held
		}
		if first, _ := u.firstRuntimeOrderedHealthy(proxies, u.testUrl); first != nil {
			u.recoveryHold.remember(first.Name())
			return first
		}
	}
	elm, _, shared := u.fastSingle.Do(func() (C.Proxy, error) {
		u.fastNodeMux.Lock()
		proxies := u.GetProxies(touch)
		// 手动选择：立即生效，不等待该节点测速完成（与 Fallback 一致）
		selection := u.selection.snapshot()
		if selection.name != "" {
			for _, proxy := range proxies {
				if proxy.Name() == selection.name {
					u.fastNode = proxy
					u.fastNodeMux.Unlock()
					return proxy, nil
				}
			}
			// Pinned node is missing for now: keep the pin, use auto-select
			// meanwhile.
			u.fastNode = nil
		}

		timeoutMs := u.TestTimeout
		if timeoutMs <= 0 {
			timeoutMs = 5000
		}
		if recovered := u.recoveryHold.current(proxies, u.testUrl, timeoutMs); recovered != nil {
			u.fastNode = recovered
			u.fastNodeMux.Unlock()
			return recovered, nil
		}
		fast := proxies[0]
		minDelay := fast.LastDelayForTestUrl(u.testUrl)
		fastNotExist := true

		for _, proxy := range proxies[1:] {
			if u.fastNode != nil && proxy.Name() == u.fastNode.Name() {
				fastNotExist = false
			}

			if !proxy.AliveForTestUrl(u.testUrl) {
				continue
			}

			delay := proxy.LastDelayForTestUrl(u.testUrl)
			if delay < minDelay {
				fast = proxy
				minDelay = delay
			}

		}
		// tolerance (cast to int so uint16 0xffff + tolerance never wraps modulo 65536)
		if u.fastNode == nil || fastNotExist || !u.fastNode.AliveForTestUrl(u.testUrl) || int(u.fastNode.LastDelayForTestUrl(u.testUrl)) > int(fast.LastDelayForTestUrl(u.testUrl))+int(u.tolerance) {
			u.fastNode = fast
		}
		result := u.fastNode
		u.fastNodeMux.Unlock()
		return result, nil
	})
	if shared && touch { // a shared fastSingle.Do() may cause providers untouched, so we touch them again
		u.Touch()
	}

	return elm
}

// SupportUDP implements C.ProxyAdapter
func (u *URLTest) SupportUDP() bool {
	if u.disableUDP {
		return false
	}
	return u.fast(false).SupportUDP()
}

// IsL3Protocol implements C.ProxyAdapter
func (u *URLTest) IsL3Protocol(metadata *C.Metadata) bool {
	return u.fast(false).IsL3Protocol(metadata)
}

// MarshalJSON implements C.ProxyAdapter
func (u *URLTest) MarshalJSON() ([]byte, error) {
	all := []string{}
	for _, proxy := range u.GetProxies(false) {
		all = append(all, proxy.Name())
	}
	return json.Marshal(map[string]any{
		"type":            u.Type().String(),
		"now":             u.Now(),
		"all":             all,
		"testUrl":         u.testUrl,
		"expectedStatus":  u.expectedStatus,
		"fixed":           u.selection.snapshot().name,
		"hidden":          u.Hidden(),
		"icon":            u.Icon(),
		"connectTimes":    u.ConnectTimes(),
		"maxConnectTimes": u.MaxConnectTimes(),
	})
}

func (u *URLTest) Providers() []P.ProxyProvider {
	return u.providers
}

func (u *URLTest) Proxies() []C.Proxy {
	return u.GetProxies(false)
}

func (u *URLTest) DelayTestSpec() (string, string) {
	return u.testUrl, u.expectedStatus
}

func (u *URLTest) URLTest(ctx context.Context, url string, expectedStatus utils.IntRanges[uint16]) (map[string]uint16, error) {
	return u.GroupBase.URLTest(ctx, u.testUrl, expectedStatus)
}

func parseURLTestOption(config map[string]any) []urlTestOption {
	opts := []urlTestOption{}

	// tolerance
	if elm, ok := config["tolerance"]; ok {
		if tolerance, ok := elm.(int); ok {
			opts = append(opts, urlTestWithTolerance(uint16(tolerance)))
		}
	}

	return opts
}

func NewURLTest(option *GroupCommonOption, providers []P.ProxyProvider, options ...urlTestOption) *URLTest {
	urlTest := &URLTest{
		GroupBase: NewGroupBase(GroupBaseOption{
			Name:                 option.Name,
			Type:                 C.URLTest,
			Hidden:               option.Hidden,
			Icon:                 option.Icon,
			Filter:               option.Filter,
			ExcludeFilter:        option.ExcludeFilter,
			ExcludeType:          option.ExcludeType,
			TestTimeout:          option.TestTimeout,
			FailureResetInterval: option.FailureResetInterval,
			MaxFailedTimes:       option.MaxFailedTimes,
			MaxConnectTimes:      option.MaxConnectTimes,
			Providers:            providers,
		}),
		fastSingle:     singledo.NewSingle[C.Proxy](time.Second * 10),
		disableUDP:     option.DisableUDP,
		testUrl:        option.URL,
		expectedStatus: option.ExpectedStatus,
	}

	for _, option := range options {
		option(urlTest)
	}

	return urlTest
}
