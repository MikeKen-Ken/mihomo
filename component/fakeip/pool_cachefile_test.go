package fakeip

import (
	"fmt"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/metacubex/bbolt"
	"github.com/metacubex/mihomo/component/profile/cachefile"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func openTempBolt(t *testing.T) (*bbolt.DB, string) {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "fakeip-*.db")
	require.NoError(t, err)
	path := f.Name()
	require.NoError(t, f.Close())

	db, err := bbolt.Open(path, 0o666, &bbolt.Options{Timeout: time.Second})
	require.NoError(t, err)
	return db, path
}

func TestCachefileStorePersistenceAcrossReopen(t *testing.T) {
	ipnet := netip.MustParsePrefix("198.18.0.0/16")
	db1, path := openTempBolt(t)

	pool1, err := New(Options{IPNet: ipnet, Size: 16})
	require.NoError(t, err)
	store1 := newCachefileStore(&cachefile.CacheFile{DB: db1}, ipnet)
	pool1.store = store1

	ipA := pool1.Lookup("alpha.example")
	ipShort := pool1.Lookup("a.co") // 4-byte hostname edge case
	ipB := pool1.Lookup("beta.example")
	pool1.StoreState()

	require.NoError(t, store1.Close())
	require.NoError(t, db1.Close())

	db2, err := bbolt.Open(path, 0o666, &bbolt.Options{Timeout: time.Second})
	require.NoError(t, err)
	defer db2.Close()

	pool2, err := New(Options{IPNet: ipnet, Size: 16})
	require.NoError(t, err)
	store2 := newCachefileStore(&cachefile.CacheFile{DB: db2}, ipnet)
	defer store2.Close()
	pool2.store = store2
	pool2.restoreState()

	assert.Equal(t, ipA, pool2.Lookup("alpha.example"))
	assert.Equal(t, ipShort, pool2.Lookup("a.co"))
	assert.Equal(t, ipB, pool2.Lookup("beta.example"))

	hostShort, ok := pool2.LookBack(ipShort)
	assert.True(t, ok)
	assert.Equal(t, "a.co", hostShort)

	ipC := pool2.Lookup("gamma.example")
	assert.NotEqual(t, ipA, ipC)
	assert.NotEqual(t, ipShort, ipC)
	assert.NotEqual(t, ipB, ipC)

	// Verify FlushFakeIP removes persisted mappings atomically.
	require.NoError(t, pool2.FlushFakeIP())
	require.NoError(t, store2.Close())
	require.NoError(t, db2.Close())

	db3, err := bbolt.Open(path, 0o666, &bbolt.Options{Timeout: time.Second})
	require.NoError(t, err)
	defer db3.Close()

	store3 := newCachefileStore(&cachefile.CacheFile{DB: db3}, ipnet)
	defer store3.Close()
	_, ok = store3.GetByHost("alpha.example")
	assert.False(t, ok)
	_, ok = store3.GetByIP(ipA)
	assert.False(t, ok)
}

func TestCachefileStoreAsyncCoalescingFlush(t *testing.T) {
	ipnet := netip.MustParsePrefix("198.18.0.0/16")
	db, path := openTempBolt(t)

	pool, err := New(Options{IPNet: ipnet, Size: 16})
	require.NoError(t, err)
	store := newCachefileStore(&cachefile.CacheFile{DB: db}, ipnet)
	pool.store = store

	ip1 := pool.Lookup("one.example")
	ip2 := pool.Lookup("two.example")
	time.Sleep(fakeIPFlushInterval + 150*time.Millisecond)

	require.NoError(t, store.Close())
	require.NoError(t, db.Close())

	db2, err := bbolt.Open(path, 0o666, &bbolt.Options{Timeout: time.Second})
	require.NoError(t, err)
	defer db2.Close()

	store2 := newCachefileStore(&cachefile.CacheFile{DB: db2}, ipnet)
	defer store2.Close()
	got1, ok1 := store2.GetByHost("one.example")
	got2, ok2 := store2.GetByHost("two.example")
	assert.True(t, ok1)
	assert.True(t, ok2)
	assert.Equal(t, ip1, got1)
	assert.Equal(t, ip2, got2)
}

func BenchmarkFakeIPCachefileLookupMiss(b *testing.B) {
	f, err := os.CreateTemp(b.TempDir(), "fakeip-bench-*.db")
	if err != nil {
		b.Fatal(err)
	}
	path := f.Name()
	_ = f.Close()

	db, err := bbolt.Open(path, 0o666, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		b.Fatal(err)
	}
	ipnet := netip.MustParsePrefix("198.18.0.0/15")
	pool, err := New(Options{IPNet: ipnet, Size: 10})
	if err != nil {
		b.Fatal(err)
	}
	store := newCachefileStore(&cachefile.CacheFile{DB: db}, ipnet)
	pool.store = store
	defer func() {
		_ = store.Close()
		_ = db.Close()
	}()

	hosts := make([]string, b.N)
	for i := range hosts {
		hosts[i] = fmt.Sprintf("h%d.example.com", i)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = pool.Lookup(hosts[i])
	}
	b.StopTimer()
}
