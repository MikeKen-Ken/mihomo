package fakeip

import (
	"net/netip"
	"runtime"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/profile/cachefile"
)

const (
	fakeIPFlushInterval = 200 * time.Millisecond
	maxPendingFakeIPOps = 16384
)

type cachefileWriter struct {
	cache *cachefile.FakeIpStore

	flushMu sync.Mutex

	mu         sync.Mutex
	pending    []cachefile.FakeIpWriteOp
	hostIdx    map[string]int
	ipIdx      map[netip.Addr]int
	droppedOps uint64
	started    bool
	stopped    bool
	notifyCh   chan struct{}
	stopCh     chan struct{}
	doneCh     chan struct{}
	stopOnce   sync.Once
}

func newCachefileWriter(cache *cachefile.FakeIpStore) *cachefileWriter {
	return &cachefileWriter{
		cache:    cache,
		hostIdx:  make(map[string]int),
		ipIdx:    make(map[netip.Addr]int),
		notifyCh: make(chan struct{}, 1),
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
}

func (w *cachefileWriter) clearIndexesLocked() {
	clear(w.hostIdx)
	clear(w.ipIdx)
}

func (w *cachefileWriter) rebuildIndexesLocked() {
	w.clearIndexesLocked()
	for i, op := range w.pending {
		switch op.Kind {
		case cachefile.FakeIpOpPutHost, cachefile.FakeIpOpDeleteHost:
			w.hostIdx[op.Host] = i
		case cachefile.FakeIpOpPutIP, cachefile.FakeIpOpDeleteIP:
			w.ipIdx[op.IP] = i
		}
	}
}

func (w *cachefileWriter) enqueue(op cachefile.FakeIpWriteOp) {
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return
	}
	switch op.Kind {
	case cachefile.FakeIpOpPutHost, cachefile.FakeIpOpDeleteHost:
		if idx, ok := w.hostIdx[op.Host]; ok {
			w.pending[idx] = op
			w.mu.Unlock()
			return
		}
	case cachefile.FakeIpOpPutIP, cachefile.FakeIpOpDeleteIP:
		if idx, ok := w.ipIdx[op.IP]; ok {
			w.pending[idx] = op
			w.mu.Unlock()
			return
		}
	}
	if len(w.pending) >= maxPendingFakeIPOps {
		// Evict the oldest half of pending ops while preserving any flush barrier.
		// Keeps memory and Close() flush time strictly bounded under DNS floods.
		drop := len(w.pending) / 2
		keepStart := drop
		for i := 0; i < drop; i++ {
			if w.pending[i].Kind == cachefile.FakeIpOpFlush {
				keepStart = i
				break
			}
		}
		if keepStart > 0 {
			w.droppedOps += uint64(keepStart)
			remaining := copy(w.pending, w.pending[keepStart:])
			w.pending = w.pending[:remaining]
			w.rebuildIndexesLocked()
		}
	}
	idx := len(w.pending)
	w.pending = append(w.pending, op)
	switch op.Kind {
	case cachefile.FakeIpOpPutHost, cachefile.FakeIpOpDeleteHost:
		w.hostIdx[op.Host] = idx
	case cachefile.FakeIpOpPutIP, cachefile.FakeIpOpDeleteIP:
		w.ipIdx[op.IP] = idx
	}
	start := !w.started
	if start {
		w.started = true
	}
	w.mu.Unlock()

	if start {
		go w.run()
	}
	select {
	case w.notifyCh <- struct{}{}:
	default:
	}
}

func (w *cachefileWriter) resetForFlush() {
	w.mu.Lock()
	w.pending = []cachefile.FakeIpWriteOp{{Kind: cachefile.FakeIpOpFlush}}
	w.clearIndexesLocked()
	w.mu.Unlock()
}

func (w *cachefileWriter) flushSync() error {
	w.flushMu.Lock()
	defer w.flushMu.Unlock()

	w.mu.Lock()
	if len(w.pending) == 0 {
		w.mu.Unlock()
		return nil
	}
	ops := w.pending
	w.pending = nil
	w.clearIndexesLocked()
	w.mu.Unlock()

	return w.cache.ApplyBatch(ops)
}

func (w *cachefileWriter) run() {
	defer close(w.doneCh)
	for {
		select {
		case <-w.notifyCh:
			timer := time.NewTimer(fakeIPFlushInterval)
			select {
			case <-timer.C:
				_ = w.flushSync()
			case <-w.stopCh:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				_ = w.flushSync()
				drainNotifyCh(w.notifyCh)
				return
			}
		case <-w.stopCh:
			_ = w.flushSync()
			drainNotifyCh(w.notifyCh)
			return
		}
	}
}

func drainNotifyCh(ch chan struct{}) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

func (w *cachefileWriter) stop(wait bool) {
	var started bool
	w.stopOnce.Do(func() {
		w.mu.Lock()
		w.stopped = true
		started = w.started
		w.mu.Unlock()
		close(w.stopCh)
		drainNotifyCh(w.notifyCh)
	})
	if wait {
		w.mu.Lock()
		started = w.started
		w.mu.Unlock()
		if started {
			<-w.doneCh
		}
	}
}

type cachefileStoreState struct {
	cache    *cachefile.FakeIpStore
	mu       sync.RWMutex
	hostToIP map[string]netip.Addr
	ipToHost map[netip.Addr]string
	writer   *cachefileWriter
}

type cachefileStore struct {
	state *cachefileStoreState
}

func finalizeCachefileStore(c *cachefileStore) {
	if c != nil && c.state != nil && c.state.writer != nil {
		c.state.writer.stop(false)
	}
}

func (c *cachefileStore) Close() error {
	runtime.SetFinalizer(c, nil)
	if c.state != nil && c.state.writer != nil {
		c.state.writer.stop(true)
	}
	return nil
}

// FlushSync persists all pending asynchronous Fake-IP mutations in a single bbolt transaction.
func (c *cachefileStore) FlushSync() error {
	return c.state.writer.flushSync()
}

// GetByHost implements store.GetByHost
func (c *cachefileStore) GetByHost(host string) (netip.Addr, bool) {
	s := c.state
	s.mu.RLock()
	ip, ok := s.hostToIP[host]
	s.mu.RUnlock()
	return ip, ok
}

// PutByHost implements store.PutByHost
func (c *cachefileStore) PutByHost(host string, ip netip.Addr) {
	s := c.state
	s.mu.Lock()
	s.hostToIP[host] = ip
	s.mu.Unlock()
	s.writer.enqueue(cachefile.FakeIpWriteOp{
		Kind: cachefile.FakeIpOpPutHost,
		Host: host,
		IP:   ip,
	})
}

// GetByIP implements store.GetByIP
func (c *cachefileStore) GetByIP(ip netip.Addr) (string, bool) {
	s := c.state
	s.mu.RLock()
	host, ok := s.ipToHost[ip]
	s.mu.RUnlock()
	return host, ok
}

// PutByIP implements store.PutByIP
func (c *cachefileStore) PutByIP(ip netip.Addr, host string) {
	s := c.state
	s.mu.Lock()
	s.ipToHost[ip] = host
	s.mu.Unlock()
	s.writer.enqueue(cachefile.FakeIpWriteOp{
		Kind: cachefile.FakeIpOpPutIP,
		IP:   ip,
		Host: host,
	})
}

// DelByIP implements store.DelByIP
func (c *cachefileStore) DelByIP(ip netip.Addr) {
	s := c.state
	s.mu.Lock()
	if host, ok := s.ipToHost[ip]; ok {
		delete(s.ipToHost, ip)
		if mappedIP, exist := s.hostToIP[host]; exist && mappedIP == ip {
			delete(s.hostToIP, host)
		}
	}
	s.mu.Unlock()
	s.writer.enqueue(cachefile.FakeIpWriteOp{
		Kind: cachefile.FakeIpOpDeleteIP,
		IP:   ip,
	})
}

// DeleteByHost implements store.DeleteByHost
func (c *cachefileStore) DeleteByHost(host string) {
	s := c.state
	s.mu.Lock()
	delete(s.hostToIP, host)
	s.mu.Unlock()
	s.writer.enqueue(cachefile.FakeIpWriteOp{
		Kind: cachefile.FakeIpOpDeleteHost,
		Host: host,
	})
}

// Exist implements store.Exist
func (c *cachefileStore) Exist(ip netip.Addr) bool {
	s := c.state
	s.mu.RLock()
	_, exist := s.ipToHost[ip]
	s.mu.RUnlock()
	return exist
}

// CloneTo implements store.CloneTo
// already persistence
func (c *cachefileStore) CloneTo(store store) {}

// FlushFakeIP implements store.FlushFakeIP
func (c *cachefileStore) FlushFakeIP() error {
	s := c.state
	s.mu.Lock()
	clear(s.hostToIP)
	clear(s.ipToHost)
	s.writer.resetForFlush()
	s.mu.Unlock()
	return s.writer.flushSync()
}

func isASCIIHostBytes(b []byte) bool {
	if len(b) == 0 {
		return false
	}
	for _, ch := range b {
		isLower := ch >= 'a' && ch <= 'z'
		isUpper := ch >= 'A' && ch <= 'Z'
		isDigit := ch >= '0' && ch <= '9'
		if !isLower && !isUpper && !isDigit && ch != '.' && ch != '-' && ch != '_' {
			return false
		}
	}
	return true
}

func fakeIPAddrFromSlice(b []byte, expectedLen int, prefix netip.Prefix) (netip.Addr, bool) {
	if len(b) != expectedLen {
		return netip.Addr{}, false
	}
	addr, ok := netip.AddrFromSlice(b)
	if !ok {
		return netip.Addr{}, false
	}
	if prefix.IsValid() && !prefix.Contains(addr) {
		return netip.Addr{}, false
	}
	return addr, true
}

func hydrateCachefileMaps(cache *cachefile.FakeIpStore, prefix netip.Prefix) (map[string]netip.Addr, map[netip.Addr]string) {
	hostToIP := make(map[string]netip.Addr)
	ipToHost := make(map[netip.Addr]string)
	expectedLen := 4
	if prefix.Addr().Is6() {
		expectedLen = 16
	}
	cache.LoadAll(func(k, v []byte) {
		if len(k) == 0 || len(v) == 0 {
			return
		}
		if string(k) == offsetKey || string(k) == cycleKey {
			if ip, ok := netip.AddrFromSlice(v); ok {
				hostToIP[string(k)] = ip
			}
			return
		}
		kAddr, kIsIP := fakeIPAddrFromSlice(k, expectedLen, prefix)
		vAddr, vIsIP := fakeIPAddrFromSlice(v, expectedLen, prefix)
		switch {
		case kIsIP && !vIsIP:
			ipToHost[kAddr] = string(v)
		case vIsIP && !kIsIP:
			hostToIP[string(k)] = vAddr
		case kIsIP && vIsIP:
			if isASCIIHostBytes(k) && !isASCIIHostBytes(v) {
				hostToIP[string(k)] = vAddr
			} else {
				ipToHost[kAddr] = string(v)
			}
		case len(k) == expectedLen && len(v) != expectedLen:
			if addr, ok := netip.AddrFromSlice(k); ok {
				ipToHost[addr] = string(v)
			}
		case len(v) == expectedLen && len(k) != expectedLen:
			if addr, ok := netip.AddrFromSlice(v); ok {
				hostToIP[string(k)] = addr
			}
		}
	})
	return hostToIP, ipToHost
}

func newCachefileStore(cache *cachefile.CacheFile, prefix netip.Prefix) *cachefileStore {
	var raw *cachefile.FakeIpStore
	if prefix.Addr().Is6() {
		raw = cache.FakeIpStore6()
	} else {
		raw = cache.FakeIpStore()
	}
	hostToIP, ipToHost := hydrateCachefileMaps(raw, prefix)
	store := &cachefileStore{
		state: &cachefileStoreState{
			cache:    raw,
			hostToIP: hostToIP,
			ipToHost: ipToHost,
			writer:   newCachefileWriter(raw),
		},
	}
	runtime.SetFinalizer(store, finalizeCachefileStore)
	return store
}
