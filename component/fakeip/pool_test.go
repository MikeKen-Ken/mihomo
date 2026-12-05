package fakeip

import (
	"fmt"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/profile/cachefile"

	"github.com/metacubex/bbolt"
	"github.com/stretchr/testify/assert"
)

func createPools(options Options) ([]*Pool, string, error) {
	pool, err := New(options)
	if err != nil {
		return nil, "", err
	}
	filePool, tempfile, err := createCachefileStore(options)
	if err != nil {
		return nil, "", err
	}

	return []*Pool{pool, filePool}, tempfile, nil
}

func createCachefileStore(options Options) (*Pool, string, error) {
	pool, err := New(options)
	if err != nil {
		return nil, "", err
	}
	f, err := os.CreateTemp("", "mihomo")
	if err != nil {
		return nil, "", err
	}

	db, err := bbolt.Open(f.Name(), 0o666, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, "", err
	}

	pool.store = newCachefileStore(&cachefile.CacheFile{DB: db}, options.IPNet)
	return pool, f.Name(), nil
}

func TestPool_Basic(t *testing.T) {
	ipnet := netip.MustParsePrefix("192.168.0.0/28")
	pools, tempfile, err := createPools(Options{
		IPNet: ipnet,
		Size:  10,
	})
	assert.Nil(t, err)
	defer os.Remove(tempfile)

	for _, pool := range pools {
		first := pool.Lookup("foo.com")
		last := pool.Lookup("bar.com")
		bar, exist := pool.LookBack(last)

		assert.Equal(t, first, netip.AddrFrom4([4]byte{192, 168, 0, 4}))
		assert.Equal(t, pool.Lookup("foo.com"), netip.AddrFrom4([4]byte{192, 168, 0, 4}))
		assert.Equal(t, last, netip.AddrFrom4([4]byte{192, 168, 0, 5}))
		assert.True(t, exist)
		assert.Equal(t, bar, "bar.com")
		assert.Equal(t, pool.Gateway(), netip.AddrFrom4([4]byte{192, 168, 0, 1}))
		assert.Equal(t, pool.Broadcast(), netip.AddrFrom4([4]byte{192, 168, 0, 15}))
		assert.Equal(t, pool.IPNet().String(), ipnet.String())
		assert.True(t, pool.Exist(netip.AddrFrom4([4]byte{192, 168, 0, 5})))
		assert.False(t, pool.Exist(netip.AddrFrom4([4]byte{192, 168, 0, 6})))
		assert.False(t, pool.Exist(netip.MustParseAddr("::1")))
	}
}

func TestPool_BasicV6(t *testing.T) {
	ipnet := netip.MustParsePrefix("2001:4860:4860::8888/118")
	pools, tempfile, err := createPools(Options{
		IPNet: ipnet,
		Size:  10,
	})
	assert.Nil(t, err)
	defer os.Remove(tempfile)

	for _, pool := range pools {
		first := pool.Lookup("foo.com")
		last := pool.Lookup("bar.com")
		bar, exist := pool.LookBack(last)

		assert.Equal(t, first, netip.MustParseAddr("2001:4860:4860:0000:0000:0000:0000:8804"))
		assert.Equal(t, pool.Lookup("foo.com"), netip.MustParseAddr("2001:4860:4860:0000:0000:0000:0000:8804"))
		assert.Equal(t, last, netip.MustParseAddr("2001:4860:4860:0000:0000:0000:0000:8805"))
		assert.True(t, exist)
		assert.Equal(t, bar, "bar.com")
		assert.Equal(t, pool.Gateway(), netip.MustParseAddr("2001:4860:4860:0000:0000:0000:0000:8801"))
		assert.Equal(t, pool.Broadcast(), netip.MustParseAddr("2001:4860:4860:0000:0000:0000:0000:8bff"))
		assert.Equal(t, pool.IPNet().String(), ipnet.String())
		assert.True(t, pool.Exist(netip.MustParseAddr("2001:4860:4860:0000:0000:0000:0000:8805")))
		assert.False(t, pool.Exist(netip.MustParseAddr("2001:4860:4860:0000:0000:0000:0000:8806")))
		assert.False(t, pool.Exist(netip.MustParseAddr("127.0.0.1")))
	}
}

func TestPool_Case_Insensitive(t *testing.T) {
	ipnet := netip.MustParsePrefix("192.168.0.1/29")
	pools, tempfile, err := createPools(Options{
		IPNet: ipnet,
		Size:  10,
	})
	assert.Nil(t, err)
	defer os.Remove(tempfile)

	for _, pool := range pools {
		first := pool.Lookup("foo.com")
		last := pool.Lookup("Foo.Com")
		foo, exist := pool.LookBack(last)

		assert.Equal(t, first, pool.Lookup("Foo.Com"))
		assert.Equal(t, pool.Lookup("fOo.cOM"), first)
		assert.True(t, exist)
		assert.Equal(t, foo, "foo.com")
	}
}

func TestPool_CycleUsed(t *testing.T) {
	ipnet := netip.MustParsePrefix("192.168.0.16/28")
	pools, tempfile, err := createPools(Options{
		IPNet: ipnet,
		Size:  10,
	})
	assert.Nil(t, err)
	defer os.Remove(tempfile)

	for _, pool := range pools {
		foo := pool.Lookup("foo.com")
		bar := pool.Lookup("bar.com")
		for i := 0; i < 9; i++ {
			pool.Lookup(fmt.Sprintf("%d.com", i))
		}
		baz := pool.Lookup("baz.com")
		next := pool.Lookup("foo.com")
		assert.Equal(t, foo, baz)
		assert.Equal(t, next, bar)
	}
}

func TestPool_MaxCacheSize(t *testing.T) {
	ipnet := netip.MustParsePrefix("192.168.0.1/24")
	pool, _ := New(Options{
		IPNet: ipnet,
		Size:  2,
	})

	first := pool.Lookup("foo.com")
	pool.Lookup("bar.com")
	pool.Lookup("baz.com")
	next := pool.Lookup("foo.com")

	assert.NotEqual(t, first, next)
}

func TestPool_DoubleMapping(t *testing.T) {
	ipnet := netip.MustParsePrefix("192.168.0.1/24")
	pool, _ := New(Options{
		IPNet: ipnet,
		Size:  2,
	})

	// fill cache
	fooIP := pool.Lookup("foo.com")
	bazIP := pool.Lookup("baz.com")

	// make foo.com hot
	pool.Lookup("foo.com")

	// should drop baz.com
	barIP := pool.Lookup("bar.com")

	_, fooExist := pool.LookBack(fooIP)
	_, bazExist := pool.LookBack(bazIP)
	_, barExist := pool.LookBack(barIP)

	newBazIP := pool.Lookup("baz.com")

	assert.True(t, fooExist)
	assert.False(t, bazExist)
	assert.True(t, barExist)

	assert.NotEqual(t, bazIP, newBazIP)
}

func TestPool_Clone(t *testing.T) {
	ipnet := netip.MustParsePrefix("192.168.0.1/24")
	pool, _ := New(Options{
		IPNet: ipnet,
		Size:  2,
	})

	first := pool.Lookup("foo.com")
	last := pool.Lookup("bar.com")
	assert.Equal(t, first, netip.AddrFrom4([4]byte{192, 168, 0, 4}))
	assert.Equal(t, last, netip.AddrFrom4([4]byte{192, 168, 0, 5}))

	newPool, _ := New(Options{
		IPNet: ipnet,
		Size:  2,
	})
	newPool.CloneFrom(pool)
	_, firstExist := newPool.LookBack(first)
	_, lastExist := newPool.LookBack(last)
	assert.True(t, firstExist)
	assert.True(t, lastExist)
}

func TestPool_CloneKeepsAllocationState(t *testing.T) {
	ipnet := netip.MustParsePrefix("192.168.0.1/24")
	pool, _ := New(Options{
		IPNet: ipnet,
		Size:  10,
	})

	foo := pool.Lookup("foo.com")
	bar := pool.Lookup("bar.com")

	newPool, _ := New(Options{
		IPNet: ipnet,
		Size:  10,
	})
	newPool.CloneFrom(pool)

	// a fresh allocation must not overwrite the retained mappings
	baz := newPool.Lookup("baz.com")
	assert.NotEqual(t, foo, baz)
	assert.NotEqual(t, bar, baz)
	assert.Equal(t, foo, newPool.Lookup("foo.com"))
	assert.Equal(t, bar, newPool.Lookup("bar.com"))
	host, ok := newPool.LookBack(foo)
	assert.True(t, ok)
	assert.Equal(t, "foo.com", host)
}

func TestPool_Error(t *testing.T) {
	ipnet := netip.MustParsePrefix("192.168.0.1/31")
	_, err := New(Options{
		IPNet: ipnet,
		Size:  10,
	})

	assert.Error(t, err)
}

func TestPool_FlushFileCache(t *testing.T) {
	ipnet := netip.MustParsePrefix("192.168.0.1/28")
	pools, tempfile, err := createPools(Options{
		IPNet: ipnet,
		Size:  10,
	})
	assert.Nil(t, err)
	defer os.Remove(tempfile)

	for _, pool := range pools {
		foo := pool.Lookup("foo.com")
		bar := pool.Lookup("baz.com")
		bax := pool.Lookup("baz.com")
		fox := pool.Lookup("foo.com")

		err = pool.FlushFakeIP()
		assert.Nil(t, err)

		next := pool.Lookup("baz.com")
		baz := pool.Lookup("foo.com")
		nero := pool.Lookup("foo.com")

		assert.Equal(t, foo, fox)
		assert.Equal(t, foo, next)
		assert.NotEqual(t, foo, baz)
		assert.Equal(t, bar, bax)
		assert.Equal(t, bar, baz)
		assert.NotEqual(t, bar, next)
		assert.Equal(t, baz, nero)
	}
}

func TestPool_FlushMemoryCache(t *testing.T) {
	ipnet := netip.MustParsePrefix("192.168.0.1/28")
	pool, _ := New(Options{
		IPNet: ipnet,
		Size:  10,
	})

	foo := pool.Lookup("foo.com")
	bar := pool.Lookup("baz.com")
	bax := pool.Lookup("baz.com")
	fox := pool.Lookup("foo.com")

	err := pool.FlushFakeIP()
	assert.Nil(t, err)

	next := pool.Lookup("baz.com")
	baz := pool.Lookup("foo.com")
	nero := pool.Lookup("foo.com")

	assert.Equal(t, foo, fox)
	assert.Equal(t, foo, next)
	assert.NotEqual(t, foo, baz)
	assert.Equal(t, bar, bax)
	assert.Equal(t, bar, baz)
	assert.NotEqual(t, bar, next)
	assert.Equal(t, baz, nero)
}

func TestPool_LookupRepairsStaleForwardMapping(t *testing.T) {
	ipnet := netip.MustParsePrefix("192.168.0.1/28")
	pool, _ := New(Options{
		IPNet: ipnet,
		Size:  10,
	})

	ip := pool.Lookup("foo.com")
	ms := pool.store.(*memoryStore)
	ms.cacheHost.Delete(ip)

	repaired := pool.Lookup("foo.com")
	back, exist := pool.LookBack(repaired)

	assert.True(t, exist)
	assert.Equal(t, "foo.com", back)
	assert.NotEqual(t, ip, repaired)
}

func TestPool_RecordNonEvictionAndBoundaryRejection(t *testing.T) {
	ipnet := netip.MustParsePrefix("192.168.0.0/28")
	pools, tempfile, err := createPools(Options{
		IPNet: ipnet,
		Size:  16,
	})
	assert.Nil(t, err)
	defer os.Remove(tempfile)

	for _, pool := range pools {
		// Gateway, broadcast, and out-of-range IPs must be rejected.
		pool.Record(pool.Gateway(), "gw.com")
		pool.Record(pool.Broadcast(), "bc.com")
		pool.Record(netip.MustParseAddr("10.0.0.1"), "outside.com")
		assert.False(t, pool.Exist(pool.Gateway()))
		assert.False(t, pool.Exist(pool.Broadcast()))
		_, okGW := pool.LookBack(pool.Gateway())
		_, okBC := pool.LookBack(pool.Broadcast())
		assert.False(t, okGW)
		assert.False(t, okBC)

		// Record the first two allocatable IPs ahead of offset; subsequent Lookup must skip them without evicting.
		first := netip.AddrFrom4([4]byte{192, 168, 0, 4})
		second := netip.AddrFrom4([4]byte{192, 168, 0, 5})
		pool.Record(first, "recorded1.com")
		pool.Record(second, "recorded2.com")

		allocated := pool.Lookup("fresh.com")
		assert.NotEqual(t, first, allocated)
		assert.NotEqual(t, second, allocated)
		assert.Equal(t, first, pool.Lookup("recorded1.com"))
		assert.Equal(t, second, pool.Lookup("recorded2.com"))

		back1, ok1 := pool.LookBack(first)
		back2, ok2 := pool.LookBack(second)
		assert.True(t, ok1)
		assert.True(t, ok2)
		assert.Equal(t, "recorded1.com", back1)
		assert.Equal(t, "recorded2.com", back2)

		// Re-recording an existing IP with a new host cleans up the prior host, and vice versa.
		pool.Record(first, "recorded2.com")
		_, oldHostExists := pool.store.GetByHost("recorded1.com")
		assert.False(t, oldHostExists)
		_, oldIPExists := pool.LookBack(second)
		assert.False(t, oldIPExists)
		assert.Equal(t, first, pool.Lookup("recorded2.com"))
		backNew, okNew := pool.LookBack(first)
		assert.True(t, okNew)
		assert.Equal(t, "recorded2.com", backNew)
	}
}

func TestPool_DropStaleMappingPreservesLiveHost(t *testing.T) {
	ipnet := netip.MustParsePrefix("192.168.0.0/28")
	pools, tempfile, err := createPools(Options{
		IPNet: ipnet,
		Size:  16,
	})
	assert.Nil(t, err)
	defer os.Remove(tempfile)

	for _, pool := range pools {
		sharedIP := pool.Lookup("live.com")
		// Simulate stale forward mapping from stale.com -> sharedIP while sharedIP belongs to live.com.
		pool.store.PutByHost("stale.com", sharedIP)

		reallocated := pool.Lookup("stale.com")
		assert.NotEqual(t, sharedIP, reallocated)

		backLive, okLive := pool.LookBack(sharedIP)
		assert.True(t, okLive)
		assert.Equal(t, "live.com", backLive)
		assert.Equal(t, sharedIP, pool.Lookup("live.com"))

		backStale, okStale := pool.LookBack(reallocated)
		assert.True(t, okStale)
		assert.Equal(t, "stale.com", backStale)
	}
}

func TestPool_RestoreStateWithoutOffsetKeyPreservesMappings(t *testing.T) {
	ipnet := netip.MustParsePrefix("192.168.0.0/28")
	pool1, tempfile, err := createCachefileStore(Options{
		IPNet:       ipnet,
		Persistence: true,
	})
	assert.Nil(t, err)
	defer os.Remove(tempfile)

	firstIP := pool1.Lookup("alpha.example")
	secondIP := pool1.Lookup("beta.example")
	assert.Equal(t, netip.AddrFrom4([4]byte{192, 168, 0, 4}), firstIP)
	assert.Equal(t, netip.AddrFrom4([4]byte{192, 168, 0, 5}), secondIP)

	// Simulate abrupt Windows termination where StoreState() never wrote offsetKey.
	rawStore := pool1.store.(*cachefileStore)
	rawStore.DeleteByHost(offsetKey)
	rawStore.DeleteByHost(cycleKey)

	pool2, err := New(Options{
		IPNet:       ipnet,
		Persistence: true,
	})
	assert.Nil(t, err)
	pool2.store = rawStore
	pool2.restoreState()

	host1, ok1 := pool2.LookBack(firstIP)
	host2, ok2 := pool2.LookBack(secondIP)
	assert.True(t, ok1)
	assert.True(t, ok2)
	assert.Equal(t, "alpha.example", host1)
	assert.Equal(t, "beta.example", host2)

	thirdIP := pool2.Lookup("gamma.example")
	assert.NotEqual(t, firstIP, thirdIP)
	assert.NotEqual(t, secondIP, thirdIP)
}
