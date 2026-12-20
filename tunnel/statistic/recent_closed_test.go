package statistic

import (
	"fmt"
	"testing"
	"time"

	"github.com/gofrs/uuid/v5"
	C "github.com/metacubex/mihomo/constant"
)

func resetRecentClosedForTest() {
	recentClosed.mu.Lock()
	recentClosed.seq = 0
	recentClosed.entries = nil
	recentClosed.dedupeIndex = nil
	recentClosed.oldestClosedAt = time.Time{}
	recentClosed.mu.Unlock()
}

func testUUID(n byte) uuid.UUID {
	var id uuid.UUID
	id[15] = n
	return id
}

func TestRecentClosedDedupeIndexOverflowAndLazyPrune(t *testing.T) {
	resetRecentClosedForTest()
	t.Cleanup(resetRecentClosedForTest)

	mkInfo := func(id uuid.UUID, host string) *TrackerInfo {
		return &TrackerInfo{
			UUID:        id,
			Metadata:    &C.Metadata{Host: host},
			Chain:       C.Chain{"REJECT"},
			Rule:        "Domain",
			RulePayload: host,
			RuleDetail:  host,
		}
	}

	id1, id2, id3 := testUUID(1), testUUID(2), testUUID(3)
	recordRecentClosedIfNeeded(mkInfo(id1, "a.example.com"))
	recordRecentClosedIfNeeded(mkInfo(id2, "b.example.com"))
	recordRecentClosedIfNeeded(mkInfo(id3, "a.example.com")) // dedupe updates in place with new Seq

	items, head := cloneRecentClosedSince(0)
	if len(items) != 2 || head != 3 {
		t.Fatalf("got len=%d head=%d, want 2/3", len(items), head)
	}
	if items[0].Info.UUID != id3 || items[0].Seq != 3 {
		t.Fatalf("deduped entry got uuid=%s seq=%d, want %s/3", items[0].Info.UUID, items[0].Seq, id3)
	}
	since, head2 := cloneRecentClosedSince(2)
	if head2 != 3 || len(since) != 1 || since[0].Info.UUID != id3 {
		t.Fatalf("cloneRecentClosedSince(2) got len=%d head=%d, want 1/3", len(since), head2)
	}

	// Overflow past recentClosedMaxEntries must keep dedupeIndex accurate.
	for i := 0; i < recentClosedMaxEntries+20; i++ {
		var id uuid.UUID
		id[14] = byte(i >> 8)
		id[15] = byte(i)
		recordRecentClosedIfNeeded(mkInfo(id, fmt.Sprintf("h-%d.example.com", i)))
	}
	recentClosed.mu.Lock()
	if len(recentClosed.entries) != recentClosedMaxEntries {
		recentClosed.mu.Unlock()
		t.Fatalf("expected %d entries after overflow, got %d", recentClosedMaxEntries, len(recentClosed.entries))
	}
	// Evicted entry must not remain in dedupeIndex.
	if _, ok := recentClosed.dedupeIndex["a.example.com|Domain|a.example.com|a.example.com"]; ok {
		recentClosed.mu.Unlock()
		t.Fatal("evicted dedupe key still present in index")
	}
	// Mark oldest entry expired and verify pruneLocked clears it and reindexes.
	recentClosed.entries[0].ClosedAt = time.Now().Add(-recentClosedMaxAge - time.Minute)
	recentClosed.oldestClosedAt = recentClosed.entries[0].ClosedAt
	expiredKey := recentClosed.entries[0].dedupeKey
	survivingKey := recentClosed.entries[1].dedupeKey
	recentClosed.mu.Unlock()

	afterPrune, _ := cloneRecentClosedSince(0)
	if len(afterPrune) != recentClosedMaxEntries-1 {
		t.Fatalf("expected %d entries after prune, got %d", recentClosedMaxEntries-1, len(afterPrune))
	}
	recentClosed.mu.Lock()
	defer recentClosed.mu.Unlock()
	if _, ok := recentClosed.dedupeIndex[expiredKey]; ok {
		t.Fatal("expired key still present in dedupeIndex")
	}
	if idx, ok := recentClosed.dedupeIndex[survivingKey]; !ok || idx != 0 || recentClosed.entries[0].dedupeKey != survivingKey {
		t.Fatalf("surviving key index mismatch: ok=%v idx=%d", ok, idx)
	}
}
