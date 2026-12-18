//go:build !cmfa

package adapter

import C "github.com/metacubex/mihomo/constant"

func recordProxyConnectivityTest(proxyName string, delay int, timeoutMs int) {
	recordDesktopConnectivityStats(proxyName, delay, timeoutMs)
}

func recordProxyConnectivityTestAsync(proxyName string, delay int, timeoutMs int) {
	recordDesktopConnectivityStatsAsync(proxyName, delay, timeoutMs)
}

func recordProxyConnectivityTests(samples []C.ConnectivitySample) {
	recordDesktopConnectivityStatsBatch(samples)
}

func flushProxyConnectivityStats() {
	FlushDesktopConnectivityStats()
}
