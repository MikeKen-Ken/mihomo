//go:build !cmfa

package adapter

func recordProxyConnectivityTest(proxyName string, delay int, timeoutMs int) {
	recordDesktopConnectivityStats(proxyName, delay, timeoutMs)
}

func recordProxyConnectivityTestAsync(proxyName string, delay int, timeoutMs int) {
	recordDesktopConnectivityStatsAsync(proxyName, delay, timeoutMs)
}

func flushProxyConnectivityStats() {
	FlushDesktopConnectivityStats()
}
