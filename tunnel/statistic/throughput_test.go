package statistic

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mAtomic "github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/buf"
	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"
)

func TestPassiveThroughputIgnoresSmallBurstsAndDirectChains(t *testing.T) {
	var mu sync.Mutex
	var events []struct {
		name string
		kbps int64
	}
	SetThroughputObserver(func(proxyName string, kbps int64) {
		mu.Lock()
		events = append(events, struct {
			name string
			kbps int64
		}{proxyName, kbps})
		mu.Unlock()
	})
	t.Cleanup(func() { SetThroughputObserver(nil) })

	m := &Manager{
		uploadTemp:    mAtomic.NewInt64(0),
		downloadTemp:  mAtomic.NewInt64(0),
		uploadBlip:    mAtomic.NewInt64(0),
		downloadBlip:  mAtomic.NewInt64(0),
		uploadTotal:   mAtomic.NewInt64(0),
		downloadTotal: mAtomic.NewInt64(0),
	}

	if c := m.leafCounterFor(C.Chain{"DIRECT"}); c != nil {
		t.Fatal("DIRECT chain must not be tracked")
	}
	if c := m.leafCounterFor(C.Chain{"REJECT"}); c != nil {
		t.Fatal("REJECT chain must not be tracked")
	}

	c := m.leafCounterFor(C.Chain{"hk-01", "Download-Auto", "Download"})
	if c == nil {
		t.Fatal("expected counter for proxy leaf")
	}
	bursts := make(map[string]*leafBurstState)

	// 1-second spike of 2 MB followed by idle -> ignored (< 2s active).
	c.Add(2 * 1024 * 1024)
	m.sampleLeafThroughput(bursts)
	m.sampleLeafThroughput(bursts)

	// 3 active seconds totaling 300 KB (< 512 KB) -> ignored.
	for i := 0; i < 3; i++ {
		c.Add(100 * 1024)
		m.sampleLeafThroughput(bursts)
	}
	m.sampleLeafThroughput(bursts)

	mu.Lock()
	if len(events) != 0 {
		t.Fatalf("expected 0 events for short/small bursts, got %+v", events)
	}
	mu.Unlock()
}

func TestPassiveThroughputEmitsSustainedBurstAndCheckpoint(t *testing.T) {
	var mu sync.Mutex
	var events []struct {
		name string
		kbps int64
	}
	SetThroughputObserver(func(proxyName string, kbps int64) {
		mu.Lock()
		events = append(events, struct {
			name string
			kbps int64
		}{proxyName, kbps})
		mu.Unlock()
	})
	t.Cleanup(func() { SetThroughputObserver(nil) })

	m := &Manager{
		uploadTemp:    mAtomic.NewInt64(0),
		downloadTemp:  mAtomic.NewInt64(0),
		uploadBlip:    mAtomic.NewInt64(0),
		downloadBlip:  mAtomic.NewInt64(0),
		uploadTotal:   mAtomic.NewInt64(0),
		downloadTotal: mAtomic.NewInt64(0),
	}
	c := m.leafCounterFor(C.Chain{"jp-fast", "Auto"})
	bursts := make(map[string]*leafBurstState)

	// 3 active seconds at 2 MB/s -> 2048 KB/s on idle tick.
	for i := 0; i < 3; i++ {
		c.Add(2 * 1024 * 1024)
		m.sampleLeafThroughput(bursts)
	}
	m.sampleLeafThroughput(bursts) // idle tick triggers flush

	// 10 consecutive active seconds at 4 MB/s -> emits checkpoint at tick 10 without waiting for idle.
	for i := 0; i < 10; i++ {
		c.Add(4 * 1024 * 1024)
		m.sampleLeafThroughput(bursts)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(events) != 2 {
		t.Fatalf("expected 2 events (3s burst + 10s checkpoint), got %+v", events)
	}
	if events[0].name != "jp-fast" || events[0].kbps != 2048 {
		t.Fatalf("event[0]=%+v, want jp-fast 2048 KB/s", events[0])
	}
	if events[1].name != "jp-fast" || events[1].kbps != 4096 {
		t.Fatalf("event[1]=%+v, want jp-fast 4096 KB/s", events[1])
	}
}

type stubTrackConn struct {
	N.ExtendedConn
	chain C.Chain
	data  []byte
}

func (s *stubTrackConn) Read(b []byte) (int, error) {
	n := copy(b, s.data)
	return n, nil
}
func (s *stubTrackConn) ReadBuffer(buffer *buf.Buffer) error {
	_, err := buffer.Write(s.data)
	return err
}
func (s *stubTrackConn) Write(b []byte) (int, error)          { return len(b), nil }
func (s *stubTrackConn) Close() error                         { return nil }
func (s *stubTrackConn) Chains() C.Chain                      { return s.chain }
func (s *stubTrackConn) AppendToChains(C.ProxyAdapter)        {}
func (s *stubTrackConn) ProviderChains() C.Chain              { return nil }
func (s *stubTrackConn) RemoteDestination() string            { return "" }

func TestTrafficHealthyObserverCoversDirectAndSelectorButNotReject(t *testing.T) {
	var hits atomic.Int32
	SetTrafficHealthyObserver(func() {
		hits.Add(1)
	})
	t.Cleanup(func() { SetTrafficHealthyObserver(nil) })

	m := &Manager{
		uploadTemp:     mAtomic.NewInt64(0),
		downloadTemp:   mAtomic.NewInt64(0),
		uploadBlip:     mAtomic.NewInt64(0),
		downloadBlip:   mAtomic.NewInt64(0),
		uploadTotal:    mAtomic.NewInt64(0),
		downloadTotal:  mAtomic.NewInt64(0),
		coarseUnixNano: mAtomic.NewInt64(time.Now().UnixNano()),
	}

	// REJECT chain must not trigger healthy observer.
	rejectTracker := NewTCPTracker(&stubTrackConn{chain: C.Chain{"REJECT"}, data: []byte("x")}, m, &C.Metadata{}, nil, 0, 0, false)
	_, _ = rejectTracker.Read(make([]byte, 8))
	if hits.Load() != 0 {
		t.Fatalf("REJECT read triggered TrafficHealthyObserver %d times, want 0", hits.Load())
	}

	// DIRECT chain MUST trigger healthy observer.
	directTracker := NewTCPTracker(&stubTrackConn{chain: C.Chain{"DIRECT"}, data: []byte("ok")}, m, &C.Metadata{}, nil, 0, 0, true)
	_, _ = directTracker.Read(make([]byte, 8))
	if hits.Load() != 1 {
		t.Fatalf("DIRECT read hits = %d, want 1", hits.Load())
	}

	// Advance coarse clock >= 1s; Selector chain MUST trigger healthy observer.
	m.coarseUnixNano.Add(int64(2 * time.Second))
	selectorTracker := NewTCPTracker(&stubTrackConn{chain: C.Chain{"leaf", "Selector"}, data: []byte("ok")}, m, &C.Metadata{}, nil, 0, 0, true)
	_, _ = selectorTracker.Read(make([]byte, 8))
	if hits.Load() != 2 {
		t.Fatalf("Selector read hits = %d, want 2", hits.Load())
	}
}
