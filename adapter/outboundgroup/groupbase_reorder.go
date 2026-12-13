package outboundgroup

import (
	"sort"

	C "github.com/metacubex/mihomo/constant"
)

func lessByNameOrder(a, b string, indexByName map[string]int) bool {
	ia, aok := indexByName[a]
	ib, bok := indexByName[b]
	if aok && bok {
		return ia < ib
	}
	if aok != bok {
		return aok
	}
	return false
}

type compatibleOrderSyncer interface {
	ReorderProxies(indexByName map[string]int)
}

// ReorderCachedProxies puts the GetProxies cache into orderedNames order.
// Names missing from the list keep their relative order at the end.
// The cache slice is replaced so in-flight iterators keep the previous order.
func (gb *GroupBase) ReorderCachedProxies(orderedNames []string) {
	if len(orderedNames) <= 1 {
		return
	}
	_ = gb.GetProxies(false)

	gb.getProxiesMutex.Lock()
	if len(gb.providerProxies) <= 1 {
		gb.getProxiesMutex.Unlock()
		return
	}

	indexByName := make(map[string]int, len(orderedNames))
	for i, name := range orderedNames {
		if _, exists := indexByName[name]; !exists {
			indexByName[name] = i
		}
	}
	gb.runtimeOrder = indexByName
	gb.hasRuntimeOrder.Store(true)

	reordered := make([]C.Proxy, len(gb.providerProxies))
	copy(reordered, gb.providerProxies)
	gb.sortRuntimeOrder(reordered)
	gb.providerProxies = reordered
	versionsCopy := make([]uint32, len(gb.providerVersions))
	copy(versionsCopy, gb.providerVersions)
	gb.proxySnapshot.Store(&proxyCacheSnapshot{
		versions: versionsCopy,
		proxies:  reordered,
	})
	providers := gb.providers
	gb.getProxiesMutex.Unlock()

	for _, pd := range providers {
		if syncer, ok := pd.(compatibleOrderSyncer); ok {
			syncer.ReorderProxies(indexByName)
		}
	}
}

// Caller holds getProxiesMutex. Retain the runtime order across provider updates.
func (gb *GroupBase) sortRuntimeOrder(proxies []C.Proxy) {
	if len(gb.runtimeOrder) == 0 {
		return
	}
	sort.SliceStable(proxies, func(i, j int) bool {
		return lessByNameOrder(proxies[i].Name(), proxies[j].Name(), gb.runtimeOrder)
	})
}

// Explicit runtime ordering is an automatic policy, not a manual selection.
// Read current shared health on every choice so groups converge as tests finish.
func (gb *GroupBase) firstRuntimeOrderedHealthy(proxies []C.Proxy, url string) (C.Proxy, bool) {
	if !gb.hasRuntimeOrder.Load() {
		return nil, false
	}
	timeout := gb.TestTimeout
	if timeout <= 0 {
		timeout = 5000
	}
	for _, proxy := range proxies {
		delay := int(proxy.LastDelayForTestUrl(url))
		if proxy.AliveForTestUrl(url) && delay > 0 && delay < timeout {
			return proxy, true
		}
	}
	return nil, true
}
