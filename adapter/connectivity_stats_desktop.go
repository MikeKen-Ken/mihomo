//go:build !cmfa

package adapter

import (
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

// 桌面端（非 cmfa）联通统计：与 Android connectivity.RecordDelayTestResult 同格式，
// 写入核心 home 下 proxy-connectivity-stats.json，供 verge 排序与 UI 读取。

const (
	desktopStatsRetentionDays            = 30
	desktopDefaultPenaltyDelayMs         = 5000
	desktopJitterMaxSampleDelayMs        = 10000
	desktopMaxConsecutiveFailures        = 20
	desktopThroughputMaxKbps       int64 = 500_000
	desktopThroughputMaxSamples    int64 = 200
	desktopThroughputStaleResetSecs      = 2 * 86400
	desktopThroughputRetentionSecs       = 30 * 86400
	desktopThroughputUpAlpha             = 0.45
	desktopThroughputDownAlpha           = 0.30
	desktopMaxSafeCount            int64 = 9_007_199_254_740_991
	desktopMaxFutureTimestampSkew  int64 = 300
	desktopConnectivityStatsFile         = "proxy-connectivity-stats.json"
)

func init() {
	statistic.SetThroughputObserver(recordDesktopThroughput)
}

type desktopDayCounts struct {
	Success          int64 `json:"s"`
	Failure          int64 `json:"f"`
	DelaySum         int64 `json:"ds,omitempty"`
	JitterSuccess    int64 `json:"js,omitempty"`
	JitterDelaySum   int64 `json:"jd,omitempty"`
	JitterDelaySqSum int64 `json:"jd2,omitempty"`
}

type desktopProxyEntry struct {
	Days                map[string]desktopDayCounts `json:"days"`
	LastSuccessAt       int64                       `json:"ls,omitempty"`
	LastFailureAt       int64                       `json:"lf,omitempty"`
	ConsecutiveFailures int64                       `json:"cf,omitempty"`
	ThroughputKbps      int64                       `json:"tp,omitempty"`
	ThroughputSamples   int64                       `json:"tpn,omitempty"`
	ThroughputUpdatedAt int64                       `json:"tpt,omitempty"`
}

type desktopStatsFileV2 struct {
	V    int                          `json:"v"`
	Data map[string]desktopProxyEntry `json:"data"`
	Sync json.RawMessage              `json:"_sync,omitempty"`
}

type desktopResetGen struct {
	Counter  int64  `json:"counter"`
	DeviceID string `json:"deviceId"`
}

type desktopSyncWatermarksView struct {
	ResetWatermarks map[string]desktopResetGen `json:"resetWatermarks"`
	ClearAll        desktopResetGen            `json:"clearAll"`
}

func compareDesktopResetGen(a, b desktopResetGen) int {
	if a.Counter != b.Counter {
		if a.Counter > b.Counter {
			return 1
		}
		return -1
	}
	if a.DeviceID != b.DeviceID {
		if a.DeviceID > b.DeviceID {
			return 1
		}
		return -1
	}
	return 0
}

var (
	desktopStatsMu          sync.Mutex
	desktopStatsCache       map[string]desktopProxyEntry
	desktopStatsSync        json.RawMessage
	desktopObservedPath     string
	desktopObservedClearAll desktopResetGen
	desktopObservedResets   map[string]desktopResetGen
)

func desktopStatsPath() string {
	return C.Path.Resolve(desktopConnectivityStatsFile)
}

func desktopTodayKey(now time.Time) string {
	return now.Format("2006-01-02")
}

func desktopCutoffDayKey(now time.Time) string {
	return now.AddDate(0, 0, -(desktopStatsRetentionDays - 1)).Format("2006-01-02")
}

func desktopMaxAllowedDayKey(now time.Time) string {
	return now.AddDate(0, 0, 1).Format("2006-01-02")
}

func desktopClampSafeCount(value int64) int64 {
	if value < 0 {
		return 0
	}
	if value > desktopMaxSafeCount {
		return desktopMaxSafeCount
	}
	return value
}

func desktopSafeAddCount(left, right int64) int64 {
	if left < 0 || right < 0 {
		return desktopClampSafeCount(left)
	}
	if left > desktopMaxSafeCount-right {
		return desktopMaxSafeCount
	}
	return left + right
}

func desktopClampTimestamp(ts, nowUnix int64) int64 {
	if ts <= 0 {
		return 0
	}
	if nowUnix > 0 && ts > nowUnix+desktopMaxFutureTimestampSkew {
		return nowUnix
	}
	return ts
}

func isValidDesktopDayKey(key string) bool {
	if len(key) != 10 || key[4] != '-' || key[7] != '-' {
		return false
	}
	year, ok := parseFixedDigits(key[0:4])
	if !ok {
		return false
	}
	month, ok := parseFixedDigits(key[5:7])
	if !ok || month < 1 || month > 12 {
		return false
	}
	day, ok := parseFixedDigits(key[8:10])
	if !ok || day < 1 {
		return false
	}
	return day <= daysInMonth(year, month)
}

func parseFixedDigits(s string) (int, bool) {
	v := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		v = v*10 + int(c-'0')
	}
	return v, true
}

func daysInMonth(year, month int) int {
	switch month {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	case 2:
		if year%4 == 0 && (year%100 != 0 || year%400 == 0) {
			return 29
		}
		return 28
	default:
		return 0
	}
}

func desktopPruneDays(days map[string]desktopDayCounts, cutoff, maxDay string) {
	if len(days) == 0 {
		return
	}
	for key, counts := range days {
		if !isValidDesktopDayKey(key) || key < cutoff || key > maxDay {
			delete(days, key)
			continue
		}
		sanitized := desktopDayCounts{
			Success:          desktopClampSafeCount(counts.Success),
			Failure:          desktopClampSafeCount(counts.Failure),
			DelaySum:         desktopClampSafeCount(counts.DelaySum),
			JitterSuccess:    desktopClampSafeCount(counts.JitterSuccess),
			JitterDelaySum:   desktopClampSafeCount(counts.JitterDelaySum),
			JitterDelaySqSum: desktopClampSafeCount(counts.JitterDelaySqSum),
		}
		if sanitized.Success == 0 && sanitized.Failure == 0 && sanitized.DelaySum == 0 &&
			sanitized.JitterSuccess == 0 && sanitized.JitterDelaySum == 0 && sanitized.JitterDelaySqSum == 0 {
			delete(days, key)
			continue
		}
		days[key] = sanitized
	}
}

// desktopPruneExpiredEntries 清理过期天键与非法/过期元数据；days 与有效吞吐均为空则删除 proxy 条目。
// 调用方须已持有 desktopStatsMu。
func desktopPruneExpiredEntries(now time.Time) {
	if desktopStatsCache == nil {
		return
	}
	nowUnix := now.Unix()
	cutoff := desktopCutoffDayKey(now)
	maxDay := desktopMaxAllowedDayKey(now)
	for name, entry := range desktopStatsCache {
		if entry.Days == nil {
			entry.Days = make(map[string]desktopDayCounts)
		} else {
			desktopPruneDays(entry.Days, cutoff, maxDay)
		}
		entry.ThroughputUpdatedAt = desktopClampTimestamp(entry.ThroughputUpdatedAt, nowUnix)
		if entry.ThroughputUpdatedAt <= 0 || entry.ThroughputKbps <= 0 || entry.ThroughputSamples <= 0 ||
			nowUnix-entry.ThroughputUpdatedAt >= desktopThroughputRetentionSecs {
			entry.ThroughputKbps = 0
			entry.ThroughputSamples = 0
			entry.ThroughputUpdatedAt = 0
		} else {
			if entry.ThroughputKbps > desktopThroughputMaxKbps {
				entry.ThroughputKbps = desktopThroughputMaxKbps
			}
			if entry.ThroughputSamples > desktopThroughputMaxSamples {
				entry.ThroughputSamples = desktopThroughputMaxSamples
			}
		}
		if len(entry.Days) == 0 && entry.ThroughputKbps <= 0 {
			delete(desktopStatsCache, name)
			continue
		}
		entry.LastSuccessAt = desktopClampTimestamp(entry.LastSuccessAt, nowUnix)
		entry.LastFailureAt = desktopClampTimestamp(entry.LastFailureAt, nowUnix)
		if entry.LastSuccessAt > entry.LastFailureAt || entry.ConsecutiveFailures < 0 {
			entry.ConsecutiveFailures = 0
		} else if entry.ConsecutiveFailures > desktopMaxConsecutiveFailures {
			entry.ConsecutiveFailures = desktopMaxConsecutiveFailures
		}
		desktopStatsCache[name] = entry
	}
}

type desktopLegacyEntry struct {
	Success int64 `json:"success"`
	Failure int64 `json:"failure"`
}

func desktopLoadStatsFromDisk() desktopStatsFileV2 {
	file, _ := desktopLoadStatsFromDiskChecked()
	return file
}

func desktopLoadStatsFromDiskChecked() (desktopStatsFileV2, bool) {
	empty := desktopStatsFileV2{
		V:    2,
		Data: make(map[string]desktopProxyEntry),
	}
	raw, err := os.ReadFile(desktopStatsPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return empty, true
		}
		log.Warnln("[connectivity-stats] read stats file failed: %v", err)
		return empty, false
	}
	if len(raw) == 0 {
		return empty, true
	}
	var file desktopStatsFileV2
	if jsonErr := json.Unmarshal(raw, &file); jsonErr == nil && file.V == 2 {
		if file.Data == nil {
			file.Data = make(map[string]desktopProxyEntry)
		}
		for name, entry := range file.Data {
			if entry.Days == nil {
				entry.Days = make(map[string]desktopDayCounts)
				file.Data[name] = entry
			}
		}
		return file, true
	}
	var legacy map[string]desktopLegacyEntry
	if legacyErr := json.Unmarshal(raw, &legacy); legacyErr == nil && legacy != nil {
		if _, hasV := legacy["v"]; !hasV {
			if _, hasData := legacy["data"]; !hasData {
				if _, hasSync := legacy["_sync"]; !hasSync {
					today := desktopTodayKey(time.Now())
					migrated := make(map[string]desktopProxyEntry)
					for name, entry := range legacy {
						s := desktopClampSafeCount(entry.Success)
						f := desktopClampSafeCount(entry.Failure)
						if s == 0 && f == 0 {
							continue
						}
						migrated[name] = desktopProxyEntry{
							Days: map[string]desktopDayCounts{
								today: {Success: s, Failure: f},
							},
						}
					}
					if len(migrated) > 0 {
						return desktopStatsFileV2{V: 2, Data: migrated}, true
					}
				}
			}
		}
	}
	log.Warnln("[connectivity-stats] invalid stats file JSON; skipping destructive overwrite")
	return empty, false
}

func desktopPersistStats() {
	if desktopStatsCache == nil {
		return
	}
	for name, entry := range desktopStatsCache {
		if entry.Days == nil {
			entry.Days = make(map[string]desktopDayCounts)
			desktopStatsCache[name] = entry
		}
	}
	payload := desktopStatsFileV2{
		V:    2,
		Data: desktopStatsCache,
		Sync: desktopStatsSync,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		log.Warnln("[connectivity-stats] marshal failed: %v", err)
		return
	}
	path := desktopStatsPath()
	tmp, err := os.CreateTemp(filepath.Dir(path), ".proxy-connectivity-stats-*.tmp")
	if err != nil {
		log.Warnln("[connectivity-stats] create temp file failed: %v", err)
		return
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		log.Warnln("[connectivity-stats] write temp file failed: %v", err)
		return
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		log.Warnln("[connectivity-stats] sync temp file failed: %v", err)
		return
	}
	if err := tmp.Close(); err != nil {
		log.Warnln("[connectivity-stats] close temp file failed: %v", err)
		return
	}
	_ = os.Chmod(tmpPath, 0o644)
	var renameErr error
	for attempt := 0; attempt < 3; attempt++ {
		if renameErr = os.Rename(tmpPath, path); renameErr == nil {
			cleanup = false
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	log.Warnln("[connectivity-stats] replace stats file failed: %v", renameErr)
}

// recordDesktopConnectivityStats 由 Proxy.URLTest 回调：成功记真实 delay，失败记 timeout 惩罚。
// 成功与失败对称计数：只节流失败会高估不稳定节点，且与 Android 共享的计数口径不一致。
func recordDesktopConnectivityStats(proxyName string, delay int, timeoutMs int) {
	switch proxyName {
	case "", "DIRECT", "REJECT", "REJECT-DROP", "PASS", "COMPATIBLE":
		return
	}
	if delay == -2 || delay == -1 {
		return
	}

	effectiveTimeout := timeoutMs
	if effectiveTimeout <= 0 {
		effectiveTimeout = desktopDefaultPenaltyDelayMs
	}
	isSuccess := delay > 0 && delay < effectiveTimeout

	desktopStatsWriter.record(desktopStatsSample{
		name: proxyName, delay: delay, timeout: effectiveTimeout,
		success: isSuccess, at: time.Now(),
	})
}

func recordDesktopConnectivityStatsAsync(proxyName string, delay int, timeoutMs int) {
	switch proxyName {
	case "", "DIRECT", "REJECT", "REJECT-DROP", "PASS", "COMPATIBLE":
		return
	}
	if delay == -2 || delay == -1 {
		return
	}

	effectiveTimeout := timeoutMs
	if effectiveTimeout <= 0 {
		effectiveTimeout = desktopDefaultPenaltyDelayMs
	}
	isSuccess := delay > 0 && delay < effectiveTimeout

	desktopStatsWriter.recordAsync(desktopStatsSample{
		name: proxyName, delay: delay, timeout: effectiveTimeout,
		success: isSuccess, at: time.Now(),
	})
}

func recordDesktopConnectivityStatsBatch(samples []C.ConnectivitySample) {
	if len(samples) == 0 {
		return
	}
	now := time.Now()
	batch := make([]desktopStatsSample, 0, len(samples))
	for _, s := range samples {
		switch s.ProxyName {
		case "", "DIRECT", "REJECT", "REJECT-DROP", "PASS", "COMPATIBLE":
			continue
		}
		if s.Delay == -2 || s.Delay == -1 {
			continue
		}
		effectiveTimeout := s.TimeoutMs
		if effectiveTimeout <= 0 {
			effectiveTimeout = desktopDefaultPenaltyDelayMs
		}
		isSuccess := s.Delay > 0 && s.Delay < effectiveTimeout
		batch = append(batch, desktopStatsSample{
			name: s.ProxyName, delay: s.Delay, timeout: effectiveTimeout,
			success: isSuccess, at: now,
		})
	}
	if len(batch) == 0 {
		return
	}
	desktopStatsWriter.recordBatch(batch)
}

func FlushDesktopConnectivityStats() {
	desktopStatsWriter.flush()
}

// Read the latest UI reset/sync state under the cross-process lock. Callers
// are acknowledged only after the entire batch has finished writing.
func persistDesktopStatsBatch(samples []desktopStatsSample) {
	desktopStatsMu.Lock()
	defer desktopStatsMu.Unlock()
	if !withConnectivityStatsDiskLock(func() {
		statsPath := desktopStatsPath()
		var diskModTime time.Time
		if info, statErr := os.Stat(statsPath); statErr == nil {
			diskModTime = info.ModTime()
		}
		file, ok := desktopLoadStatsFromDiskChecked()
		if !ok {
			log.Warnln("[connectivity-stats] skipped %d sample(s) to preserve unreadable stats file", len(samples))
			return
		}
		desktopStatsCache = file.Data
		desktopStatsSync = file.Sync

		if desktopObservedPath != statsPath {
			desktopObservedPath = statsPath
			desktopObservedClearAll = desktopResetGen{}
			desktopObservedResets = nil
		}
		var view desktopSyncWatermarksView
		if len(file.Sync) > 0 {
			_ = json.Unmarshal(file.Sync, &view)
		}
		clearAllAdvanced := compareDesktopResetGen(view.ClearAll, desktopObservedClearAll) > 0
		advancedNodes := make(map[string]struct{})
		for nodeName, gen := range view.ResetWatermarks {
			if prev, exists := desktopObservedResets[nodeName]; !exists || compareDesktopResetGen(gen, prev) > 0 {
				advancedNodes[nodeName] = struct{}{}
			}
		}
		desktopObservedClearAll = view.ClearAll
		if len(view.ResetWatermarks) > 0 {
			nextResets := make(map[string]desktopResetGen, len(view.ResetWatermarks))
			for k, v := range view.ResetWatermarks {
				nextResets[k] = v
			}
			desktopObservedResets = nextResets
		} else {
			desktopObservedResets = nil
		}

		if len(samples) == 0 {
			return
		}
		now := time.Now()
		// Sanitize loaded state before applying new samples so stale cf/timestamps
		// cannot leak into new consecutive-failure increments.
		desktopPruneExpiredEntries(now)
		appliedAny := false
		for _, sample := range samples {
			// Guard against cross-process wipe resurrection: if the UI process
			// advanced clearAll or a per-node resetWatermark on disk after this
			// 15s-buffered async sample was recorded, drop the pre-wipe sample.
			if sample.asyncBuffered && !diskModTime.IsZero() && sample.at.Before(diskModTime) {
				if clearAllAdvanced {
					continue
				}
				if _, nodeReset := advancedNodes[sample.name]; nodeReset {
					continue
				}
			}
			applyDesktopStatsSample(sample)
			appliedAny = true
		}
		if !appliedAny {
			return
		}
		desktopPersistStats()
	}) {
		log.Warnln("[connectivity-stats] dropped %d sample(s) due to disk lock failure", len(samples))
	}
}

func recordDesktopThroughput(proxyName string, kbps int64) {
	switch proxyName {
	case "", "DIRECT", "REJECT", "REJECT-DROP", "PASS", "COMPATIBLE":
		return
	}
	if kbps <= 0 {
		return
	}
	desktopStatsWriter.recordAsync(desktopStatsSample{
		name:           proxyName,
		throughputKbps: kbps,
		at:             time.Now(),
	})
}

func applyDesktopStatsSample(sample desktopStatsSample) {
	proxyName, now := sample.name, sample.at
	entry := desktopStatsCache[proxyName]
	if entry.Days == nil {
		entry.Days = make(map[string]desktopDayCounts)
	}
	nowUnix := now.Unix()
	if sample.throughputKbps > 0 {
		sampleKbps := sample.throughputKbps
		if sampleKbps > desktopThroughputMaxKbps {
			sampleKbps = desktopThroughputMaxKbps
		}
		if entry.ThroughputKbps <= 0 || entry.ThroughputSamples <= 0 || entry.ThroughputUpdatedAt <= 0 ||
			(nowUnix-entry.ThroughputUpdatedAt) > desktopThroughputStaleResetSecs {
			entry.ThroughputKbps = sampleKbps
			entry.ThroughputSamples = 1
		} else {
			alpha := desktopThroughputDownAlpha
			if sampleKbps >= entry.ThroughputKbps {
				alpha = desktopThroughputUpAlpha
			}
			next := int64(math.Round(float64(entry.ThroughputKbps)*(1.0-alpha) + float64(sampleKbps)*alpha))
			if next < 1 {
				next = 1
			} else if next > desktopThroughputMaxKbps {
				next = desktopThroughputMaxKbps
			}
			entry.ThroughputKbps = next
			if entry.ThroughputSamples < desktopThroughputMaxSamples {
				entry.ThroughputSamples++
			}
		}
		if nowUnix > entry.ThroughputUpdatedAt {
			entry.ThroughputUpdatedAt = nowUnix
		}
		desktopStatsCache[proxyName] = entry
		return
	}
	if entry.Days == nil {
		entry.Days = make(map[string]desktopDayCounts)
	}
	day := desktopTodayKey(now)
	counts := entry.Days[day]
	if sample.success {
		counts.Success = desktopSafeAddCount(counts.Success, 1)
		counts.DelaySum = desktopSafeAddCount(counts.DelaySum, int64(sample.delay))
		d := int64(sample.delay)
		if d > desktopJitterMaxSampleDelayMs {
			d = desktopJitterMaxSampleDelayMs
		}
		counts.JitterSuccess = desktopSafeAddCount(counts.JitterSuccess, 1)
		counts.JitterDelaySum = desktopSafeAddCount(counts.JitterDelaySum, d)
		counts.JitterDelaySqSum = desktopSafeAddCount(counts.JitterDelaySqSum, d*d)
		if nowUnix > entry.LastSuccessAt {
			entry.LastSuccessAt = nowUnix
		}
		if entry.LastFailureAt >= entry.LastSuccessAt && entry.LastSuccessAt > 0 {
			entry.LastFailureAt = entry.LastSuccessAt - 1
		}
		entry.ConsecutiveFailures = 0
	} else {
		counts.Failure = desktopSafeAddCount(counts.Failure, 1)
		// Unified fixed failure penalty regardless of group timeout (e.g. Download-Auto 1500ms).
		counts.DelaySum = desktopSafeAddCount(counts.DelaySum, int64(desktopDefaultPenaltyDelayMs))
		if nowUnix > entry.LastFailureAt {
			entry.LastFailureAt = nowUnix
		}
		if entry.LastFailureAt < entry.LastSuccessAt {
			entry.LastFailureAt = entry.LastSuccessAt
		}
		if entry.ConsecutiveFailures < 0 {
			entry.ConsecutiveFailures = 0
		}
		if entry.ConsecutiveFailures < desktopMaxConsecutiveFailures {
			entry.ConsecutiveFailures++
		}
	}
	entry.Days[day] = counts
	desktopStatsCache[proxyName] = entry
}
