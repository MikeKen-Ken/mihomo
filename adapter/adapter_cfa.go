//go:build cmfa

package adapter

import (
	"cfa/native/delegate"
	C "github.com/metacubex/mihomo/constant"
)

func recordProxyConnectivityTest(proxyName string, delay int, timeoutMs int) {
	delegate.RecordProxyConnectivityTest(proxyName, delay, timeoutMs)
}

func recordProxyConnectivityTestAsync(proxyName string, delay int, timeoutMs int) {
	delegate.RecordProxyConnectivityTestAsync(proxyName, delay, timeoutMs)
}

func recordProxyConnectivityTests(samples []C.ConnectivitySample) {
	for _, s := range samples {
		delegate.RecordProxyConnectivityTestAsync(s.ProxyName, s.Delay, s.TimeoutMs)
	}
}

func flushProxyConnectivityStats() {}
