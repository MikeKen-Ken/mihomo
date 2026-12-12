//go:build cmfa

package outboundgroup

import (
	"encoding/json"
	"sync"
	"time"

	"cfa/native/delegate"
)

const (
	healthCheckEventVersion      = 1
	proxyGroupRefreshDebounceWin = 500 * time.Millisecond
)

var (
	proxyGroupRefreshMu    sync.Mutex
	proxyGroupRefreshDirty = make(map[string]struct{})
	proxyGroupRefreshTimer *time.Timer
)

func flushProxyGroupRefresh() {
	proxyGroupRefreshMu.Lock()
	if len(proxyGroupRefreshDirty) == 0 {
		proxyGroupRefreshTimer = nil
		proxyGroupRefreshMu.Unlock()
		return
	}
	names := make([]string, 0, len(proxyGroupRefreshDirty))
	for name := range proxyGroupRefreshDirty {
		names = append(names, name)
	}
	clear(proxyGroupRefreshDirty)
	proxyGroupRefreshTimer = nil
	proxyGroupRefreshMu.Unlock()

	for _, name := range names {
		delegate.NotifyHealthCheckTriggered(marshalHealthCheckEvent("proxy-group-refresh", name, ""))
	}
}

type healthCheckEvent struct {
	V     int    `json:"v"`
	Type  string `json:"type"`
	Group string `json:"group"`
	Proxy string `json:"proxy,omitempty"`
}

func marshalHealthCheckEvent(eventType, groupName, proxyName string) string {
	payload, err := json.Marshal(healthCheckEvent{
		V:     healthCheckEventVersion,
		Type:  eventType,
		Group: groupName,
		Proxy: proxyName,
	})
	if err != nil {
		// Extremely unlikely; fall back to legacy tab protocol for this notify only.
		switch eventType {
		case "max-connect-times":
			return maxConnectTimesTestEventPrefix + groupName + "\t" + proxyName
		case "proxy-group-refresh":
			return proxyGroupRefreshEventPrefix + groupName
		default:
			return groupName
		}
	}
	return string(payload)
}

func notifyHealthCheckTriggered(name string) {
	delegate.NotifyHealthCheckTriggered(marshalHealthCheckEvent("health-check", name, ""))
}

func notifyMaxConnectTimesTestTriggered(groupName string, proxyName string) {
	delegate.NotifyHealthCheckTriggered(marshalHealthCheckEvent("max-connect-times", groupName, proxyName))
}

func notifyProxyGroupRefresh(groupName string) {
	proxyGroupRefreshMu.Lock()
	proxyGroupRefreshDirty[groupName] = struct{}{}
	if proxyGroupRefreshTimer == nil {
		proxyGroupRefreshTimer = time.AfterFunc(proxyGroupRefreshDebounceWin, flushProxyGroupRefresh)
	}
	proxyGroupRefreshMu.Unlock()
}

func NotifyProxyGroupRefresh(groupName string) {
	notifyProxyGroupRefresh(groupName)
}

var recordFailedTimesConnectivity = func(proxyName string, delay int, timeoutMs int) {
	delegate.RecordProxyConnectivityTestAsync(proxyName, delay, timeoutMs)
}
