package tunnel

import (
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
