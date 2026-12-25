//go:build android && cmfa

package dns

import (
	"io"
	"sync/atomic"

	"github.com/metacubex/mihomo/component/resolver"
)

var systemResolver atomic.Pointer[[]dnsClient]

func FlushCacheWithDefaultResolver() {
	resolver.ClearCache()
	resolver.ResetConnection()
}

func UpdateSystemDNS(addr []string) {
	var next []dnsClient
	if len(addr) > 0 {
		ns := make([]NameServer, 0, len(addr))
		for _, d := range addr {
			ns = append(ns, NameServer{Addr: d})
		}
		next = transform(ns, nil)
	}

	old := systemResolver.Swap(&next)
	if old == nil {
		return
	}
	for _, r := range *old {
		if r == nil {
			continue
		}
		if closer, ok := r.(io.Closer); ok {
			_ = closer.Close()
		} else {
			r.ResetConnection()
		}
	}
}

func (c *systemClient) getDnsClients() ([]dnsClient, error) {
	if ptr := systemResolver.Load(); ptr != nil {
		return *ptr, nil
	}
	return nil, nil
}

func (c *systemClient) ResetConnection() {
	ptr := systemResolver.Load()
	if ptr == nil {
		return
	}
	for _, r := range *ptr {
		if r != nil {
			r.ResetConnection()
		}
	}
}
