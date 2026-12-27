package fakeip

import (
	"errors"
	"io"
	"net/netip"
	"strings"
	"sync"

	"github.com/metacubex/mihomo/component/profile/cachefile"

	"go4.org/netipx"
)

const (
	offsetKey             = "key-offset-fake-ip"
	cycleKey              = "key-cycle-fake-ip"
	offsetPersistInterval = 32
)

type store interface {
	GetByHost(host string) (netip.Addr, bool)
	PutByHost(host string, ip netip.Addr)
	GetByIP(ip netip.Addr) (string, bool)
	PutByIP(ip netip.Addr, host string)
	DelByIP(ip netip.Addr)
	DeleteByHost(host string)
	Exist(ip netip.Addr) bool
	CloneTo(store)
	FlushFakeIP() error
}

// Pool is an implementation about fake ip generator without storage
type Pool struct {
	gateway    netip.Addr
	first      netip.Addr
	last       netip.Addr
	offset     netip.Addr
	cycle      bool
	allocCount uint32
	mux        sync.RWMutex
	ipnet      netip.Prefix
	store      store
}

// Lookup return a fake ip with host
func (p *Pool) Lookup(host string) netip.Addr {
	// RFC4343: DNS Case Insensitive, we SHOULD return result with all cases.
	host = strings.ToLower(host)

	p.mux.RLock()
	if ip, exist := p.store.GetByHost(host); exist {
		if back, ok := p.store.GetByIP(ip); ok && strings.EqualFold(back, host) {
			p.mux.RUnlock()
			return ip
		}
	}
	p.mux.RUnlock()

	p.mux.Lock()
	defer p.mux.Unlock()

	if ip, exist := p.store.GetByHost(host); exist {
		if back, ok := p.store.GetByIP(ip); ok && strings.EqualFold(back, host) {
			return ip
		}
		p.dropStaleMapping(host, ip)
	}

	ip := p.get(host)
	p.store.PutByHost(host, ip)
	return ip
}

// dropStaleMapping removes inconsistent host<->ip entries before re-allocation.
func (p *Pool) dropStaleMapping(host string, ip netip.Addr) {
	if back, ok := p.store.GetByIP(ip); ok && strings.EqualFold(back, host) {
		p.store.DelByIP(ip)
		return
	}
	p.store.DeleteByHost(host)
}

// LookBack return host with the fake ip
func (p *Pool) LookBack(ip netip.Addr) (string, bool) {
	p.mux.RLock()
	defer p.mux.RUnlock()

	return p.store.GetByIP(ip)
}

// Exist returns if given ip exists in fake-ip pool
func (p *Pool) Exist(ip netip.Addr) bool {
	p.mux.RLock()
	defer p.mux.RUnlock()

	return p.store.Exist(ip)
}

// DelIP removes the host<->ip mapping for the given address if present.
func (p *Pool) DelIP(ip netip.Addr) {
	p.mux.Lock()
	defer p.mux.Unlock()

	p.store.DelByIP(ip)
}

// Record stores a recovered host<->ip mapping so the address won't be re-allocated before wraparound.
func (p *Pool) Record(ip netip.Addr, host string) {
	if !ip.IsValid() || host == "" || !p.ipnet.Contains(ip) || ip == p.gateway || ip == p.last {
		return
	}
	host = strings.ToLower(host)
	p.mux.Lock()
	defer p.mux.Unlock()

	if oldHost, ok := p.store.GetByIP(ip); ok && !strings.EqualFold(oldHost, host) {
		if mappedIP, exist := p.store.GetByHost(oldHost); !exist || mappedIP == ip {
			p.store.DeleteByHost(oldHost)
		}
	}
	if oldIP, ok := p.store.GetByHost(host); ok && oldIP != ip {
		if back, ok := p.store.GetByIP(oldIP); ok && strings.EqualFold(back, host) {
			p.store.DelByIP(oldIP)
		} else {
			p.store.DeleteByHost(host)
		}
	}

	p.store.PutByIP(ip, host)
	p.store.PutByHost(host, ip)
}

// Gateway return gateway ip
func (p *Pool) Gateway() netip.Addr {
	return p.gateway
}

// Broadcast return the last ip
func (p *Pool) Broadcast() netip.Addr {
	return p.last
}

// IPNet return raw ipnet
func (p *Pool) IPNet() netip.Prefix {
	return p.ipnet
}

// CloneFrom clone cache from old pool
func (p *Pool) CloneFrom(o *Pool) {
	p.mux.Lock()
	defer p.mux.Unlock()

	o.mux.Lock()
	defer o.mux.Unlock()

	o.store.CloneTo(p.store)

	// the allocation state only matches the cloned entries if both pools cover the same range
	if o.first == p.first && o.last == p.last {
		p.offset, p.cycle = o.offset, o.cycle
	}
}

func (p *Pool) get(host string) netip.Addr {
	for {
		p.offset = p.offset.Next()
		if !p.offset.Less(p.last) {
			p.cycle = true
			p.offset = p.first
			break
		}
		if p.cycle || !p.store.Exist(p.offset) {
			break
		}
	}

	if p.cycle {
		p.store.DelByIP(p.offset)
	}

	p.store.PutByIP(p.offset, host)
	p.allocCount++
	if p.allocCount%offsetPersistInterval == 0 {
		p.storeStateLocked()
	}
	return p.offset
}

func (p *Pool) FlushFakeIP() error {
	p.mux.Lock()
	defer p.mux.Unlock()

	err := p.store.FlushFakeIP()
	if err == nil {
		p.cycle = false
		p.offset = p.first.Prev()
	}
	return err
}

func (p *Pool) storeStateLocked() {
	if s, ok := p.store.(*cachefileStore); ok {
		s.PutByHost(offsetKey, p.offset)
		if p.cycle {
			s.PutByHost(cycleKey, p.offset)
		}
	}
}

func (p *Pool) StoreState() {
	p.mux.Lock()
	p.storeStateLocked()
	s, _ := p.store.(*cachefileStore)
	p.mux.Unlock()

	if s != nil {
		_ = s.FlushSync()
	}
}

// Close flushes pending writes and stops any background writer held by the pool store.
func (p *Pool) Close() error {
	if p == nil {
		return nil
	}
	p.mux.Lock()
	st := p.store
	p.mux.Unlock()
	if closer, ok := st.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

func (p *Pool) restoreState() {
	if s, ok := p.store.(*cachefileStore); ok {
		if _, exist := s.GetByHost(cycleKey); exist {
			p.cycle = true
		}

		if offset, exist := s.GetByHost(offsetKey); exist {
			if p.ipnet.Contains(offset) {
				p.offset = offset
			} else {
				_ = p.FlushFakeIP()
			}
		} else if s.Exist(p.first) {
			// Preserve persisted mappings after abrupt termination; get() skips occupied slots.
			p.offset = p.first
			p.storeStateLocked()
		}
	}
}

type Options struct {
	IPNet netip.Prefix

	// Size sets the maximum number of entries in memory
	// and does not work if Persistence is true
	Size int

	// Persistence will save the data to disk.
	// Size will not work and record will be fully stored.
	Persistence bool
}

// New return Pool instance
func New(options Options) (*Pool, error) {
	var (
		hostAddr = options.IPNet.Masked().Addr()
		gateway  = hostAddr.Next()
		first    = gateway.Next().Next().Next() // default start with 198.18.0.4
		last     = netipx.PrefixLastIP(options.IPNet)
	)

	if !options.IPNet.IsValid() || !first.IsValid() || !first.Less(last) {
		return nil, errors.New("ipnet don't have valid ip")
	}

	pool := &Pool{
		gateway: gateway,
		first:   first,
		last:    last,
		offset:  first.Prev(),
		cycle:   false,
		ipnet:   options.IPNet,
	}
	if options.Persistence {
		pool.store = newCachefileStore(cachefile.Cache(), options.IPNet)
	} else {
		pool.store = newMemoryStore(options.Size)
	}

	pool.restoreState()

	return pool, nil
}
