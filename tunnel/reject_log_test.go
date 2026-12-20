package tunnel

import (
	"fmt"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

func TestRejectLogLimiterSuppressesDuplicatesWithinWindow(t *testing.T) {
	now := time.Unix(5000, 0)
	limiter := rejectLogLimiter{
		state: make(map[rejectLogKey]rejectLogEntry),
		nowFn: func() time.Time { return now },
	}

	metaA := &C.Metadata{
		NetWork: C.TCP,
		Process: "WorkBuddy.exe",
		Host:    "galileotelemetry.tencent.com",
	}
	metaB := &C.Metadata{
		NetWork: C.TCP,
		Process: "ImeService.exe",
		Host:    "log.zijieapi.com",
	}
	rejectChain := C.Chain{"REJECT"}
	directChain := C.Chain{"DIRECT"}

	emit, sup := limiter.allow(metaA, rejectChain)
	if !emit || sup != 0 {
		t.Fatalf("first hit: emit=%v sup=%d, want true, 0", emit, sup)
	}

	for i := 0; i < 10; i++ {
		now = now.Add(time.Second)
		emit, sup = limiter.allow(metaA, rejectChain)
		if emit || sup != 0 {
			t.Fatalf("duplicate #%d: emit=%v sup=%d, want false, 0", i, emit, sup)
		}
	}

	// Distinct host/process emits independently.
	emit, sup = limiter.allow(metaB, rejectChain)
	if !emit || sup != 0 {
		t.Fatalf("distinct key: emit=%v sup=%d, want true, 0", emit, sup)
	}

	// Non-REJECT chains are never suppressed.
	for i := 0; i < 3; i++ {
		emit, sup = limiter.allow(metaA, directChain)
		if !emit || sup != 0 {
			t.Fatalf("direct chain #%d: emit=%v sup=%d, want true, 0", i, emit, sup)
		}
	}

	// After cooldown window, emits with suppressed count.
	now = now.Add(rejectLogCooldown)
	emit, sup = limiter.allow(metaA, rejectChain)
	if !emit || sup != 10 {
		t.Fatalf("post cooldown: emit=%v sup=%d, want true, 10", emit, sup)
	}
}

func TestRejectLogLimiterCapsAndLazySweeps(t *testing.T) {
	now := time.Unix(10000, 0)
	limiter := rejectLogLimiter{
		state: make(map[rejectLogKey]rejectLogEntry),
		nowFn: func() time.Time { return now },
	}
	rejectChain := C.Chain{"REJECT"}

	for i := 0; i < 10000; i++ {
		emit, _ := limiter.allow(&C.Metadata{
			NetWork: C.TCP,
			Process: "app",
			Host:    fmt.Sprintf("h%d.example", i),
		}, rejectChain)
		if i < rejectLogMaxEntries && !emit {
			t.Fatalf("entry %d under cap unexpectedly suppressed", i)
		}
		if i >= rejectLogMaxEntries && emit {
			t.Fatalf("entry %d over cap unexpectedly emitted", i)
		}
	}
	if len(limiter.state) != rejectLogMaxEntries {
		t.Fatalf("limiter state len = %d, want capped %d", len(limiter.state), rejectLogMaxEntries)
	}

	// Before sweep interval, even expired keys aren't swept unnecessarily.
	now = now.Add(rejectLogStateRetention + time.Second)
	emit, _ := limiter.allow(&C.Metadata{
		NetWork: C.TCP,
		Process: "app",
		Host:    "fresh.example",
	}, rejectChain)
	if !emit {
		t.Fatal("expected lazy sweep after retention to reclaim expired entries")
	}
	if len(limiter.state) != 1 {
		t.Fatalf("limiter state len after sweep = %d, want 1", len(limiter.state))
	}
}

func BenchmarkRejectLogLimiterHighCardinality(b *testing.B) {
	now := time.Unix(20000, 0)
	limiter := rejectLogLimiter{
		state: make(map[rejectLogKey]rejectLogEntry),
		nowFn: func() time.Time { return now },
	}
	rejectChain := C.Chain{"REJECT"}
	metas := make([]*C.Metadata, 10000)
	for i := range metas {
		metas[i] = &C.Metadata{
			NetWork: C.TCP,
			Process: "bench.exe",
			Host:    fmt.Sprintf("blocked-%d.example.com", i),
		}
		_, _ = limiter.allow(metas[i], rejectChain)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = limiter.allow(metas[i%len(metas)], rejectChain)
	}
}
