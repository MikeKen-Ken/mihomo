//go:build !cmfa

package adapter

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

func TestDesktopStatsBatchBoundAndAcknowledgement(t *testing.T) {
	requests := make(chan desktopStatsRequest, 130)
	done := make([]chan struct{}, 130)
	for i := range done {
		done[i] = make(chan struct{})
		requests <- desktopStatsRequest{sample: desktopStatsSample{name: fmt.Sprint(i)}, done: done[i]}
	}
	close(requests)
	total, batches := 0, 0
	runDesktopStatsBatches(requests, func(samples []desktopStatsSample) {
		if len(samples) > desktopStatsBatchLimit {
			t.Fatal("unbounded batch")
		}
		for i := total; i < total+len(samples); i++ {
			select {
			case <-done[i]:
				t.Fatal("acknowledged before persistence")
			default:
			}
		}
		total += len(samples)
		batches++
	})
	if total != 130 || batches != 3 {
		t.Fatalf("total=%d batches=%d", total, batches)
	}
	for _, ch := range done {
		select {
		case <-ch:
		default:
			t.Fatal("missing acknowledgement")
		}
	}
}

func statsTestHome(t testing.TB) {
	old := C.Path.HomeDir()
	C.SetHomeDir(t.TempDir())
	t.Cleanup(func() {
		C.SetHomeDir(old)
		desktopStatsCache = nil
		desktopStatsSync = nil
	})
}

func TestDesktopStatsRecordVisibleOnReturn(t *testing.T) {
	statsTestHome(t)
	recordDesktopConnectivityStats("visible", 40, 5000)
	file := desktopLoadStatsFromDisk()
	entry := file.Data["visible"]
	if entry.Days[desktopTodayKey(time.Now())].Success != 1 {
		t.Fatal("URLTest callback returned before its result was persisted")
	}
}

func TestDesktopStatsRecordMatchesAndroidRules(t *testing.T) {
	statsTestHome(t)
	recordDesktopConnectivityStats("boundary", 1000, 1000)
	recordDesktopConnectivityStats("short", 0, 1000)
	recordDesktopConnectivityStats("short", 0, 1000)
	recordDesktopConnectivityStats("unset", 0, 0)
	data := desktopLoadStatsFromDisk().Data
	today := desktopTodayKey(time.Now())
	if got := data["boundary"].Days[today]; got.Success != 0 || got.Failure != 1 || got.DelaySum != desktopDefaultPenaltyDelayMs {
		t.Fatalf("delay equal to the deadline must fail with fixed penalty: %+v", got)
	}
	if got := data["short"].Days[today]; got.Failure != 2 || got.DelaySum != 2*desktopDefaultPenaltyDelayMs {
		t.Fatalf("repeated failures must each cost fixed penalty: %+v", got)
	}
	if got := data["unset"].Days[today]; got.DelaySum != desktopDefaultPenaltyDelayMs {
		t.Fatalf("unset deadline penalty: %+v", got)
	}
	if got := data["short"]; got.ConsecutiveFailures != 2 || got.LastFailureAt <= 0 {
		t.Fatalf("expected consecutive failures=2 and lf>0, got %+v", got)
	}
}

func TestDesktopStatsTracksJitterAndConsecutiveFailuresReset(t *testing.T) {
	statsTestHome(t)
	now := time.Now()
	today := desktopTodayKey(now)
	persistDesktopStatsBatch([]desktopStatsSample{
		{name: "node", success: false, timeout: 1500, at: now},
		{name: "node", success: false, timeout: 1500, at: now.Add(time.Second)},
	})
	entry := desktopLoadStatsFromDisk().Data["node"]
	if entry.ConsecutiveFailures != 2 || entry.LastFailureAt == 0 {
		t.Fatalf("expected cf=2 and lf>0 after failures, got %+v", entry)
	}
	if entry.Days[today].DelaySum != 2*desktopDefaultPenaltyDelayMs {
		t.Fatalf("expected unified 5000ms penalty per failure, got %+v", entry.Days[today])
	}

	persistDesktopStatsBatch([]desktopStatsSample{
		{name: "node", success: true, delay: 120, timeout: 1500, at: now.Add(2 * time.Second)},
		{name: "node", success: true, delay: 15000, timeout: 20000, at: now.Add(3 * time.Second)},
	})
	entry = desktopLoadStatsFromDisk().Data["node"]
	if entry.ConsecutiveFailures != 0 || entry.LastSuccessAt <= entry.LastFailureAt {
		t.Fatalf("expected cf=0 and ls>lf after success, got %+v", entry)
	}
	counts := entry.Days[today]
	wantJd := int64(120 + desktopJitterMaxSampleDelayMs)
	wantJd2 := int64(120*120 + desktopJitterMaxSampleDelayMs*desktopJitterMaxSampleDelayMs)
	if counts.JitterSuccess != 2 || counts.JitterDelaySum != wantJd || counts.JitterDelaySqSum != wantJd2 {
		t.Fatalf("unexpected jitter counts: %+v", counts)
	}
}

func TestDesktopStatsBatchPreservesResetAndSync(t *testing.T) {
	statsTestHome(t)
	now := time.Now()
	failure := desktopStatsSample{name: "node", timeout: 5000, at: now}
	persistDesktopStatsBatch([]desktopStatsSample{failure, failure})
	if got := desktopLoadStatsFromDisk().Data["node"].Days[desktopTodayKey(now)].Failure; got != 2 {
		t.Fatalf("every completed failure must count: %d", got)
	}
	// Simulate a UI reset/sync transaction between completed batches.
	raw := []byte(`{"v":2,"data":{"remote":{"days":{"` + desktopTodayKey(now) + `":{"s":7,"f":0}}}},"_sync":{"resetWatermarks":{"node":{"counter":2,"deviceId":"desktop"}}}}`)
	if err := os.WriteFile(desktopStatsPath(), raw, 0600); err != nil {
		t.Fatal(err)
	}
	success := desktopStatsSample{name: "node", success: true, delay: 25, at: now}
	persistDesktopStatsBatch([]desktopStatsSample{failure, success})
	file := desktopLoadStatsFromDisk()
	got := file.Data["node"].Days[desktopTodayKey(now)]
	if got.Success != 1 || got.Failure != 1 || got.DelaySum != 5025 {
		t.Fatalf("counts: %+v", got)
	}
	if file.Data["remote"].Days[desktopTodayKey(now)].Success != 7 {
		t.Fatal("lost remote counts")
	}
	var before desktopStatsFileV2
	if err := json.Unmarshal(raw, &before); err != nil {
		t.Fatal(err)
	}
	if string(file.Sync) != string(before.Sync) {
		t.Fatal("changed sync metadata")
	}
}

func BenchmarkDesktopStatsPersistence(b *testing.B) {
	for _, batchSize := range []int{1, 64} {
		b.Run(fmt.Sprintf("batch-%d", batchSize), func(b *testing.B) {
			statsTestHome(b)
			now := time.Now()
			seed := make([]desktopStatsSample, 1000)
			for i := range seed {
				seed[i] = desktopStatsSample{name: fmt.Sprint(i), success: true, delay: 25, at: now}
			}
			persistDesktopStatsBatch(seed)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for start := 0; start < 64; start += batchSize {
					persistDesktopStatsBatch(seed[start : start+batchSize])
				}
			}
		})
	}
}

func TestDesktopStatsIgnoresBuiltinPolicies(t *testing.T) {
	statsTestHome(t)
	for _, name := range []string{"", "DIRECT", "REJECT", "REJECT-DROP", "PASS", "COMPATIBLE"} {
		recordDesktopConnectivityStats(name, 20, 5000)
	}
	data := desktopLoadStatsFromDisk().Data
	if len(data) != 0 {
		t.Fatalf("expected built-in policies to be ignored, got %+v", data)
	}
}

func TestDesktopStatsPassiveThroughputAsymmetricEWMA(t *testing.T) {
	statsTestHome(t)
	now := time.Now()
	today := desktopTodayKey(now)
	persistDesktopStatsBatch([]desktopStatsSample{
		{name: "pipe", success: true, delay: 80, timeout: 5000, at: now},
		{name: "pipe", throughputKbps: 10000, at: now.Add(time.Second)},
	})
	entry := desktopLoadStatsFromDisk().Data["pipe"]
	if entry.ThroughputKbps != 10000 || entry.ThroughputSamples != 1 || entry.ThroughputUpdatedAt <= 0 {
		t.Fatalf("unexpected initial throughput: %+v", entry)
	}

	// Slow origin server (1000 KB/s < 10000): responsive downward alpha 0.30 -> 7300.
	persistDesktopStatsBatch([]desktopStatsSample{
		{name: "pipe", throughputKbps: 1000, at: now.Add(2 * time.Second)},
	})
	entry = desktopLoadStatsFromDisk().Data["pipe"]
	if entry.ThroughputKbps != 7300 || entry.ThroughputSamples != 2 {
		t.Fatalf("expected downward EWMA 7300, got %+v", entry)
	}

	// Fast burst (20000 KB/s >= 7300): fast alpha 0.45 -> round(7300*0.55 + 20000*0.45) = 13015.
	persistDesktopStatsBatch([]desktopStatsSample{
		{name: "pipe", throughputKbps: 20000, at: now.Add(3 * time.Second)},
	})
	entry = desktopLoadStatsFromDisk().Data["pipe"]
	if entry.ThroughputKbps != 13015 || entry.ThroughputSamples != 3 {
		t.Fatalf("expected fast upward EWMA 13015, got %+v", entry)
	}

	// Stale (>2d) resets EWMA cleanly, and cap enforces 500_000.
	persistDesktopStatsBatch([]desktopStatsSample{
		{name: "pipe", throughputKbps: 900_000, at: now.Add(3 * 24 * time.Hour)},
	})
	entry = desktopLoadStatsFromDisk().Data["pipe"]
	if entry.ThroughputKbps != desktopThroughputMaxKbps || entry.ThroughputSamples != 1 || entry.Days[today].Success != 1 {
		t.Fatalf("expected stale reset & cap 500000, got %+v", entry)
	}
}

func TestDesktopStatsPruneClearsStaleThroughputAndInvalidCf(t *testing.T) {
	statsTestHome(t)
	now := time.Now()
	today := desktopTodayKey(now)
	desktopStatsCache = map[string]desktopProxyEntry{
		"node": {
			Days:                map[string]desktopDayCounts{today: {Success: 2, DelaySum: 200}},
			LastSuccessAt:       500,
			LastFailureAt:       400,
			ConsecutiveFailures: 3,
			ThroughputKbps:      15_000,
			ThroughputSamples:   4,
			ThroughputUpdatedAt: now.Add(-31 * 24 * time.Hour).Unix(),
		},
	}
	desktopPruneExpiredEntries(now)
	got := desktopStatsCache["node"]
	if got.ConsecutiveFailures != 0 {
		t.Fatalf("expected cf=0 when ls>lf, got %d", got.ConsecutiveFailures)
	}
	if got.ThroughputKbps != 0 || got.ThroughputSamples != 0 || got.ThroughputUpdatedAt != 0 {
		t.Fatalf("expected stale throughput cleared, got %+v", got)
	}
}

func TestDesktopStatsPreSanitizeAndThroughputOnlyAndCorruptFileSafety(t *testing.T) {
	statsTestHome(t)
	now := time.Now()
	today := desktopTodayKey(now)
	futureDay := now.AddDate(0, 0, 5).Format("2006-01-02")

	// 1) Invalid pre-existing cf (ls>lf) + malformed/future/negative day keys before a new failure
	seed := map[string]any{
		"v": 2,
		"data": map[string]any{
			"node": map[string]any{
				"days": map[string]any{
					today:       map[string]any{"s": -3, "f": 1, "ds": 100},
					futureDay:   map[string]any{"s": 10},
					"not-a-day": map[string]any{"s": 5},
				},
				"ls": now.Unix() - 10,
				"lf": now.Unix() - 100,
				"cf": 3,
			},
		},
	}
	rawSeed, err := json.Marshal(seed)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(desktopStatsPath(), rawSeed, 0o644); err != nil {
		t.Fatal(err)
	}

	persistDesktopStatsBatch([]desktopStatsSample{
		{name: "node", delay: 0, timeout: 5000, success: false, at: now},
	})
	got := desktopStatsCache["node"]
	if got.ConsecutiveFailures != 1 {
		t.Fatalf("expected pre-sanitized cf=0 then +1 => 1, got %d", got.ConsecutiveFailures)
	}
	if _, ok := got.Days[futureDay]; ok {
		t.Fatal("future day should be pruned")
	}
	if _, ok := got.Days["not-a-day"]; ok {
		t.Fatal("malformed day key should be pruned")
	}
	if got.Days[today].Success != 0 || got.Days[today].Failure != 2 {
		t.Fatalf("expected clamped s=0, f=2, got %+v", got.Days[today])
	}

	// 2) Throughput-only node (no Days) must survive persistDesktopStatsBatch
	persistDesktopStatsBatch([]desktopStatsSample{
		{name: "tp-only", throughputKbps: 18_000, at: now},
	})
	tpOnly, ok := desktopStatsCache["tp-only"]
	if !ok || tpOnly.ThroughputKbps != 18_000 || tpOnly.ThroughputSamples != 1 {
		t.Fatalf("expected throughput-only entry to persist, got ok=%v entry=%+v", ok, tpOnly)
	}

	// 3) Corrupted stats file must NOT be overwritten on batch persist
	corrupt := []byte("{not-json")
	if err := os.WriteFile(desktopStatsPath(), corrupt, 0o644); err != nil {
		t.Fatal(err)
	}
	persistDesktopStatsBatch([]desktopStatsSample{
		{name: "node", delay: 50, timeout: 5000, success: true, at: now},
	})
	afterCorrupt, err := os.ReadFile(desktopStatsPath())
	if err != nil {
		t.Fatal(err)
	}
	if string(afterCorrupt) != string(corrupt) {
		t.Fatalf("expected corrupt file to be preserved untouched, got %q", string(afterCorrupt))
	}
}

func TestDesktopStatsThroughputOnlySerializesEmptyDaysAndMalformedV2Preserved(t *testing.T) {
	statsTestHome(t)
	now := time.Now()

	// 1) Throughput-only entry must emit "days":{} (never "days":null)
	persistDesktopStatsBatch([]desktopStatsSample{
		{name: "tp-only", throughputKbps: 12_000, at: now},
	})
	rawBytes, err := os.ReadFile(desktopStatsPath())
	if err != nil {
		t.Fatal(err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(rawBytes, &parsed); err != nil {
		t.Fatal(err)
	}
	dataMap, ok := parsed["data"].(map[string]any)
	if !ok {
		t.Fatalf("expected data object, got %T", parsed["data"])
	}
	entryMap, ok := dataMap["tp-only"].(map[string]any)
	if !ok {
		t.Fatalf("expected tp-only entry, got %T", dataMap["tp-only"])
	}
	daysVal, exists := entryMap["days"]
	if !exists || daysVal == nil {
		t.Fatalf("expected non-null days object, got exists=%v val=%v (raw=%s)", exists, daysVal, string(rawBytes))
	}
	if _, isMap := daysVal.(map[string]any); !isMap {
		t.Fatalf("expected days to be JSON object, got %T", daysVal)
	}

	// 2) Malformed v2 / envelope-like / empty-legacy JSON must return ok=false and NOT be wiped
	cases := [][]byte{
		[]byte(`{"v":2,"data":"not-a-map"}`),
		[]byte(`{"data":{"node":{"days":{}}},"_sync":{}}`),
		[]byte(`{"_sync":{"resetWatermarks":{}}}`),
		[]byte(`{}`),
	}
	for i, malformed := range cases {
		if err := os.WriteFile(desktopStatsPath(), malformed, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, ok := desktopLoadStatsFromDiskChecked(); ok {
			t.Fatalf("case %d: expected ok=false for malformed JSON %s", i, string(malformed))
		}
		persistDesktopStatsBatch([]desktopStatsSample{
			{name: "node", delay: 50, timeout: 5000, success: true, at: now},
		})
		after, err := os.ReadFile(desktopStatsPath())
		if err != nil {
			t.Fatal(err)
		}
		if string(after) != string(malformed) {
			t.Fatalf("case %d: expected malformed file %q to be preserved, got %q", i, string(malformed), string(after))
		}
	}
}

func TestDesktopStatsAsyncDoesNotBlockOnMutexAndFlushesOnDemand(t *testing.T) {
	statsTestHome(t)

	desktopStatsMu.Lock()
	done := make(chan struct{})
	go func() {
		recordDesktopConnectivityStatsAsync("async-desktop-node", 0, 5000)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		desktopStatsMu.Unlock()
		t.Fatal("recordDesktopConnectivityStatsAsync blocked while desktopStatsMu was held")
	}
	desktopStatsMu.Unlock()

	FlushDesktopConnectivityStats()
	data := desktopLoadStatsFromDisk().Data
	counts := data["async-desktop-node"].Days[desktopTodayKey(time.Now())]
	if counts.Failure != 1 || counts.DelaySum != desktopDefaultPenaltyDelayMs {
		t.Fatalf("async desktop sample after flush = %+v, want f=1 ds=%d", counts, desktopDefaultPenaltyDelayMs)
	}
}
