package outboundgroup

import (
	C "github.com/metacubex/mihomo/constant"
	"sync"
	"time"
)

type fallbackStability struct {
	mu    sync.Mutex
	name  string
	until time.Time
}

func isHealthyWithinGroupTimeout(proxy C.Proxy, url string, timeout int) bool {
	if timeout <= 0 {
		timeout = 5000
	}
	delay := int(proxy.LastDelayForTestUrl(url))
	return delay > 0 && delay < timeout && proxy.AliveForTestUrl(url)
}

func (s *fallbackStability) current(proxies []C.Proxy, url string, timeout int) C.Proxy {
	name := s.rememberedName()
	if name == "" {
		return nil
	}
	for _, proxy := range proxies {
		if proxy.Name() == name && isHealthyWithinGroupTimeout(proxy, url, timeout) {
			return proxy
		}
	}
	return nil
}

func (s *fallbackStability) clear() {
	s.mu.Lock()
	s.name = ""
	s.until = time.Time{}
	s.mu.Unlock()
}

func (s *fallbackStability) rememberedName() string {
	s.mu.Lock()
	name, until := s.name, s.until
	s.mu.Unlock()
	if name == "" || time.Now().After(until) {
		return ""
	}
	return name
}

func (s *fallbackStability) remember(name string) {
	s.mu.Lock()
	if name == s.name {
		s.mu.Unlock()
		return
	}
	s.name = name
	s.until = time.Now().Add(2 * time.Minute)
	s.mu.Unlock()
}
