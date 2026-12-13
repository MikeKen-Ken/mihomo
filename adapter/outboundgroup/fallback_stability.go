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
	return proxy.AliveForTestUrl(url) && delay > 0 && delay < timeout
}

func (s *fallbackStability) current(proxies []C.Proxy, url string, timeout int) C.Proxy {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.name == "" || time.Now().After(s.until) {
		return nil
	}
	for _, proxy := range proxies {
		if proxy.Name() == s.name && isHealthyWithinGroupTimeout(proxy, url, timeout) {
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
	defer s.mu.Unlock()
	if s.name == "" || time.Now().After(s.until) {
		return ""
	}
	return s.name
}

func (s *fallbackStability) remember(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if name != s.name {
		s.name = name
		s.until = time.Now().Add(2 * time.Minute)
	}
}
