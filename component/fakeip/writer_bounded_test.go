package fakeip

import (
	"fmt"
	"net/netip"
	"testing"

	"github.com/metacubex/mihomo/component/profile/cachefile"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCachefileWriterBoundedAndCoalesced(t *testing.T) {
	ipnet := netip.MustParsePrefix("198.18.0.0/16")
	db, _ := openTempBolt(t)
	defer db.Close()

	store := newCachefileStore(&cachefile.CacheFile{DB: db}, ipnet)
	w := store.state.writer

	// Same key writes must coalesce in place without growing pending slice.
	for i := 0; i < 500; i++ {
		w.enqueue(cachefile.FakeIpWriteOp{
			Kind: cachefile.FakeIpOpPutHost,
			Host: "dup.example",
			IP:   netip.MustParseAddr(fmt.Sprintf("198.18.0.%d", (i%200)+4)),
		})
	}
	w.mu.Lock()
	coalescedLen := len(w.pending)
	w.mu.Unlock()
	assert.Equal(t, 1, coalescedLen, "same-host writes must coalesce to 1 op")

	// Flood with distinct hosts beyond maxPendingFakeIPOps and verify bounded size.
	for i := 0; i < maxPendingFakeIPOps+5000; i++ {
		w.enqueue(cachefile.FakeIpWriteOp{
			Kind: cachefile.FakeIpOpPutHost,
			Host: fmt.Sprintf("flood-%d.example", i),
			IP:   netip.MustParseAddr(fmt.Sprintf("198.18.%d.%d", (i/250)%250, (i%250)+1)),
		})
	}
	w.mu.Lock()
	boundedLen := len(w.pending)
	dropped := w.droppedOps
	w.mu.Unlock()
	assert.LessOrEqual(t, boundedLen, maxPendingFakeIPOps, "pending queue must stay bounded")
	assert.Greater(t, dropped, uint64(0), "flood beyond cap must evict oldest ops")

	pool := &Pool{store: store}
	require.NoError(t, pool.Close(), "Pool.Close must flush and stop writer cleanly")
}
