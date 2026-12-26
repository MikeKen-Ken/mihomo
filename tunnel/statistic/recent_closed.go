package statistic

import (
	"sync"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/common/atomic"
)

const (
	recentClosedMaxEntries = 512
	recentClosedMaxAge     = 24 * time.Hour
)

// RecentClosedItem is a REJECT (or REJECT-DROP / PASS) connection closed before the UI poll interval could observe it.
type RecentClosedItem struct {
	Info      TrackerInfo
	ClosedAt  time.Time
	Seq       uint64
	dedupeKey string
}

type recentClosedBuffer struct {
	mu             sync.Mutex
	seq            uint64
	entries        []RecentClosedItem
	dedupeIndex    map[string]int
	oldestClosedAt time.Time
}

var recentClosed recentClosedBuffer

func chainHasRejectOutbound(chain C.Chain) bool {
	for _, name := range chain {
		switch name {
		case "REJECT", "REJECT-DROP", "PASS":
			return true
		}
	}
	return false
}

func snapshotTrackerInfo(info *TrackerInfo) TrackerInfo {
	if info == nil {
		return TrackerInfo{}
	}
	snap := TrackerInfo{
		UUID:          info.UUID,
		Metadata:      info.Metadata,
		Start:         info.Start,
		Chain:         info.Chain,
		ProviderChain: info.ProviderChain,
		Rule:          info.Rule,
		RulePayload:   info.RulePayload,
		RuleDetail:    info.RuleDetail,
	}
	snap.UploadTotal = atomic.NewInt64(info.UploadTotal.Load())
	snap.DownloadTotal = atomic.NewInt64(info.DownloadTotal.Load())
	return snap
}

func rejectDedupeKey(info *TrackerInfo) (string, bool) {
	if info == nil || !chainHasRejectOutbound(info.Chain) {
		return "", false
	}
	target := ""
	if info.Metadata != nil {
		target = info.Metadata.Host
		if target == "" {
			target = info.Metadata.SrcIP.String()
		}
		if target == "" {
			target = info.Metadata.Process
		}
	}
	if target == "" {
		return "", false
	}
	return target + "|" + info.Rule + "|" + info.RulePayload + "|" + info.RuleDetail, true
}

func recordRecentClosedIfNeeded(info *TrackerInfo) {
	if info == nil || !chainHasRejectOutbound(info.Chain) {
		return
	}
	now := time.Now()
	key, hasKey := rejectDedupeKey(info)
	item := RecentClosedItem{
		Info:      snapshotTrackerInfo(info),
		ClosedAt:  now,
		dedupeKey: key,
	}
	recentClosed.mu.Lock()
	defer recentClosed.mu.Unlock()
	recentClosed.pruneLocked(now)
	recentClosed.seq++
	item.Seq = recentClosed.seq
	if hasKey {
		if idx, ok := recentClosed.dedupeIndex[key]; ok && idx >= 0 && idx < len(recentClosed.entries) && recentClosed.entries[idx].dedupeKey == key {
			// Move refreshed entry to tail so eviction order and oldestClosedAt stay monotonic.
			lastIdx := len(recentClosed.entries) - 1
			if idx < lastIdx {
				copy(recentClosed.entries[idx:], recentClosed.entries[idx+1:])
				recentClosed.entries[lastIdx] = item
				for i := idx; i <= lastIdx; i++ {
					if dk := recentClosed.entries[i].dedupeKey; dk != "" {
						recentClosed.dedupeIndex[dk] = i
					}
				}
			} else {
				recentClosed.entries[lastIdx] = item
			}
			recentClosed.oldestClosedAt = recentClosed.entries[0].ClosedAt
			return
		}
	}
	recentClosed.entries = append(recentClosed.entries, item)
	if recentClosed.oldestClosedAt.IsZero() || item.ClosedAt.Before(recentClosed.oldestClosedAt) {
		recentClosed.oldestClosedAt = item.ClosedAt
	}
	if len(recentClosed.entries) > recentClosedMaxEntries {
		overflow := len(recentClosed.entries) - recentClosedMaxEntries
		copy(recentClosed.entries, recentClosed.entries[overflow:])
		clear(recentClosed.entries[recentClosedMaxEntries:])
		recentClosed.entries = recentClosed.entries[:recentClosedMaxEntries]
		recentClosed.rebuildIndexLocked()
		return
	}
	if hasKey {
		if recentClosed.dedupeIndex == nil {
			recentClosed.dedupeIndex = make(map[string]int)
		}
		recentClosed.dedupeIndex[key] = len(recentClosed.entries) - 1
	}
}

func (b *recentClosedBuffer) pruneLocked(now time.Time) {
	if len(b.entries) == 0 {
		b.oldestClosedAt = time.Time{}
		return
	}
	cutoff := now.Add(-recentClosedMaxAge)
	if !b.oldestClosedAt.IsZero() && b.oldestClosedAt.After(cutoff) {
		return
	}
	i := 0
	var oldest time.Time
	removed := false
	for _, e := range b.entries {
		if e.ClosedAt.After(cutoff) {
			b.entries[i] = e
			if oldest.IsZero() || e.ClosedAt.Before(oldest) {
				oldest = e.ClosedAt
			}
			i++
		} else {
			removed = true
		}
	}
	if !removed {
		b.oldestClosedAt = oldest
		return
	}
	clear(b.entries[i:])
	b.entries = b.entries[:i]
	b.rebuildIndexLocked()
}

func (b *recentClosedBuffer) rebuildIndexLocked() {
	if b.dedupeIndex == nil {
		if len(b.entries) == 0 {
			b.oldestClosedAt = time.Time{}
			return
		}
		b.dedupeIndex = make(map[string]int, len(b.entries))
	} else {
		clear(b.dedupeIndex)
	}
	var oldest time.Time
	for idx, e := range b.entries {
		if e.dedupeKey != "" {
			b.dedupeIndex[e.dedupeKey] = idx
		}
		if oldest.IsZero() || e.ClosedAt.Before(oldest) {
			oldest = e.ClosedAt
		}
	}
	b.oldestClosedAt = oldest
}

func cloneRecentClosed() []RecentClosedItem {
	items, _ := cloneRecentClosedSince(0)
	return items
}

func cloneRecentClosedSince(sinceSeq uint64) ([]RecentClosedItem, uint64) {
	recentClosed.mu.Lock()
	defer recentClosed.mu.Unlock()
	now := time.Now()
	recentClosed.pruneLocked(now)
	head := recentClosed.seq
	if len(recentClosed.entries) == 0 || sinceSeq >= head {
		return nil, head
	}
	if sinceSeq == 0 {
		out := make([]RecentClosedItem, len(recentClosed.entries))
		copy(out, recentClosed.entries)
		return out, head
	}
	var out []RecentClosedItem
	for _, e := range recentClosed.entries {
		if e.Seq > sinceSeq {
			out = append(out, e)
		}
	}
	return out, head
}
