package provider

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/singledo"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"github.com/dlclark/regexp2"
	"golang.org/x/sync/errgroup"
)

type HealthCheckOption struct {
	URL      string
	Interval uint
}

type extraOption struct {
	expectedStatus utils.IntRanges[uint16]
	filters        map[string]struct{}
	filterReg      *regexp2.Regexp
}

type HealthCheck struct {
	ctx            context.Context
	ctxCancel      context.CancelFunc
	name           string
	url            string
	extra          map[string]*extraOption
	mu             sync.Mutex
	callbacks      []func()
	proxies        []C.Proxy
	interval       time.Duration
	lazy           bool
	expectedStatus utils.IntRanges[uint16]
	lastTouch      atomic.TypedValue[time.Time]
	singleDo       *singledo.Single[struct{}]
	timeout        time.Duration
}

func (hc *HealthCheck) getInterval() time.Duration {
	hc.mu.Lock()
	interval := hc.interval
	hc.mu.Unlock()
	return interval
}

func (hc *HealthCheck) snapshotProxies() []C.Proxy {
	hc.mu.Lock()
	proxies := append([]C.Proxy(nil), hc.proxies...)
	hc.mu.Unlock()
	return proxies
}

const probeDedupTTL = 5 * time.Second

type probeDedupResult struct {
	delay uint16
	err   error
	alive bool
}

type probeDedupCall struct {
	done   chan struct{}
	result probeDedupResult
}

type probeDedupCacheEntry struct {
	result    probeDedupResult
	expiresAt time.Time
}

var (
	probeDedupMu       sync.Mutex
	probeDedupInFlight = make(map[string]*probeDedupCall)
	probeDedupRecent   = make(map[string]probeDedupCacheEntry)
)

func probeDedupKeyFor(p C.Proxy, url string, expectedStatus utils.IntRanges[uint16]) string {
	statusStr := expectedStatus.String()
	rv := reflect.ValueOf(p)
	if rv.IsValid() && rv.Kind() == reflect.Ptr && !rv.IsNil() {
		return fmt.Sprintf("ptr:%x|%s|%s|%s", rv.Pointer(), p.Name(), url, statusStr)
	}
	return fmt.Sprintf("name:%s|%s|%s", p.Name(), url, statusStr)
}

func runDedupedURLTest(ctx context.Context, p C.Proxy, url string, expectedStatus utils.IntRanges[uint16]) (uint16, error, bool) {
	key := probeDedupKeyFor(p, url, expectedStatus)
	now := time.Now()

	probeDedupMu.Lock()
	if len(probeDedupRecent) > 256 {
		for k, entry := range probeDedupRecent {
			if !now.Before(entry.expiresAt) {
				delete(probeDedupRecent, k)
			}
		}
	}
	if entry, ok := probeDedupRecent[key]; ok && now.Before(entry.expiresAt) {
		probeDedupMu.Unlock()
		return entry.result.delay, entry.result.err, entry.result.alive
	}
	if call, ok := probeDedupInFlight[key]; ok {
		probeDedupMu.Unlock()
		select {
		case <-call.done:
			return call.result.delay, call.result.err, call.result.alive
		case <-ctx.Done():
			return 0, ctx.Err(), false
		}
	}
	call := &probeDedupCall{done: make(chan struct{})}
	probeDedupInFlight[key] = call
	probeDedupMu.Unlock()

	completed := false
	defer func() {
		if !completed {
			probeDedupMu.Lock()
			if probeDedupInFlight[key] == call {
				delete(probeDedupInFlight, key)
			}
			close(call.done)
			probeDedupMu.Unlock()
		}
	}()

	delay, err := p.URLTest(ctx, url, expectedStatus)
	alive := err == nil && p.AliveForTestUrl(url)
	res := probeDedupResult{delay: delay, err: err, alive: alive}

	probeDedupMu.Lock()
	call.result = res
	if probeDedupInFlight[key] == call {
		delete(probeDedupInFlight, key)
	}
	if ctx.Err() == nil {
		probeDedupRecent[key] = probeDedupCacheEntry{
			result:    res,
			expiresAt: time.Now().Add(probeDedupTTL),
		}
	}
	close(call.done)
	completed = true
	probeDedupMu.Unlock()

	return delay, err, alive
}

func (hc *HealthCheck) process() {
	interval := hc.getInterval()
	if interval <= 0 {
		interval = time.Minute
	}
	ticker := time.NewTicker(interval)
	if !hc.lazy {
		go hc.check()
	}
	for {
		select {
		case <-ticker.C:
			lastTouch := hc.lastTouch.Load()
			since := time.Since(lastTouch)
			curInterval := hc.getInterval()
			if curInterval > 0 && curInterval != interval {
				interval = curInterval
				ticker.Reset(interval)
			}
			if !hc.lazy || since < interval {
				hc.check()
			} else {
				log.Infoln("[%s] 跳过本次健康检测（lazy 模式）", hc.name)
			}
		case <-hc.ctx.Done():
			ticker.Stop()
			return
		}
	}
}

func (hc *HealthCheck) setProxies(proxies []C.Proxy) {
	hc.mu.Lock()
	hc.proxies = proxies
	hc.mu.Unlock()
}

func (hc *HealthCheck) registerHealthCheckTask(url string, expectedStatus utils.IntRanges[uint16], filter string, interval uint) {
	url = strings.TrimSpace(url)
	if len(url) == 0 || url == hc.url {
		log.Infoln("[%s] 忽略无效健康检测 URL: %s", hc.name, url)
		return
	}

	hc.mu.Lock()
	defer hc.mu.Unlock()

	// if the provider has not set up health checks, then modify it to be the same as the group's interval
	if hc.interval == 0 {
		hc.interval = time.Duration(interval) * time.Second
	}

	if hc.extra == nil {
		hc.extra = make(map[string]*extraOption)
	}

	// prioritize the use of previously registered configurations, especially those from provider
	if _, ok := hc.extra[url]; ok {
		// provider default health check does not set filter
		if url != hc.url && len(filter) != 0 {
			splitAndAddFiltersToExtra(filter, hc.extra[url])
		}

		log.Infoln("[%s] 健康检测 URL 已存在: %s", hc.name, url)
		return
	}

	option := &extraOption{filters: map[string]struct{}{}, expectedStatus: expectedStatus}
	splitAndAddFiltersToExtra(filter, option)
	hc.extra[url] = option
}

func (hc *HealthCheck) registerHealthCheckCallback(callback func()) {
	if callback == nil {
		return
	}

	hc.mu.Lock()
	hc.callbacks = append(hc.callbacks, callback)
	hc.mu.Unlock()
}

func (hc *HealthCheck) notifyHealthCheckCallbacks() {
	hc.mu.Lock()
	callbacks := append([]func(){}, hc.callbacks...)
	hc.mu.Unlock()

	for _, callback := range callbacks {
		callback()
	}
}

func splitAndAddFiltersToExtra(filter string, option *extraOption) {
	filter = strings.TrimSpace(filter)
	if len(filter) != 0 {
		changed := false
		for _, regex := range strings.Split(filter, "`") {
			regex = strings.TrimSpace(regex)
			if len(regex) != 0 {
				if _, exists := option.filters[regex]; !exists {
					option.filters[regex] = struct{}{}
					changed = true
				}
			}
		}
		if changed {
			option.filterReg = nil
		}
	}
}

func compileExtraFilter(option *extraOption) *regexp2.Regexp {
	if option == nil || len(option.filters) == 0 {
		return nil
	}
	if option.filterReg != nil {
		return option.filterReg
	}
	filters := make([]string, 0, len(option.filters))
	for filter := range option.filters {
		filters = append(filters, filter)
	}
	slices.Sort(filters)
	option.filterReg = regexp2.MustCompile(strings.Join(filters, "|"), regexp2.None)
	return option.filterReg
}

func (hc *HealthCheck) auto() bool {
	return hc.getInterval() != 0
}

func (hc *HealthCheck) touch() {
	hc.lastTouch.Store(time.Now())
}

func (hc *HealthCheck) check() {
	hc.checkAll()
}

func (hc *HealthCheck) checkURLUntilHealthy(url string, expectedStatus utils.IntRanges[uint16], targetNames map[string]struct{}) bool {
	if len(hc.snapshotProxies()) == 0 {
		return false
	}
	defer hc.notifyHealthCheckCallbacks()

	id := utils.NewUUIDV4().String()
	log.Infoln("[%s] 开始健康检测（持续至健康）{%s}", hc.name, id)
	option := hc.optionForURL(url, expectedStatus)
	foundHealthy := hc.execute(url, id, option, true, targetNames, true)
	log.Infoln("[%s] 健康检测完成（持续至健康）{%s}", hc.name, id)
	return foundHealthy
}

func (hc *HealthCheck) checkAll() {
	if len(hc.snapshotProxies()) == 0 {
		return
	}
	defer hc.notifyHealthCheckCallbacks()

	_, _, _ = hc.singleDo.Do(func() (struct{}, error) {
		id := utils.NewUUIDV4().String()
		log.Infoln("[%s] 开始健康检测（命中可用节点后按批次提前结束）{%s}", hc.name, id)

		option := &extraOption{filters: nil, expectedStatus: hc.expectedStatus}
		hc.execute(hc.url, id, option, true, nil, false)

		hc.mu.Lock()
		var extras map[string]*extraOption
		if len(hc.extra) != 0 {
			extras = make(map[string]*extraOption, len(hc.extra))
			for url, opt := range hc.extra {
				extras[url] = cloneExtraOption(opt)
			}
		}
		hc.mu.Unlock()

		for url, opt := range extras {
			hc.execute(url, id, opt, true, nil, false)
		}
		log.Infoln("[%s] 健康检测完成 {%s}", hc.name, id)
		return struct{}{}, nil
	})
}

func (hc *HealthCheck) optionForURL(url string, expectedStatus utils.IntRanges[uint16]) *extraOption {
	url = strings.TrimSpace(url)
	if url == hc.url {
		return &extraOption{filters: nil, expectedStatus: hc.expectedStatus}
	}

	hc.mu.Lock()
	option, ok := hc.extra[url]
	if ok {
		option = cloneExtraOption(option)
	}
	hc.mu.Unlock()
	if ok {
		return option
	}

	return &extraOption{filters: nil, expectedStatus: expectedStatus}
}

func cloneExtraOption(option *extraOption) *extraOption {
	if option == nil {
		return nil
	}

	clone := &extraOption{
		expectedStatus: option.expectedStatus,
		filterReg:      option.filterReg,
	}
	if len(option.filters) != 0 {
		if clone.filterReg == nil {
			clone.filterReg = compileExtraFilter(option)
		}
		clone.filters = make(map[string]struct{}, len(option.filters))
		for filter := range option.filters {
			clone.filters[filter] = struct{}{}
		}
	}
	return clone
}

func (hc *HealthCheck) execute(url, uid string, option *extraOption, stopOnFirstHealthy bool, targetNames map[string]struct{}, recovery bool) bool {
	url = strings.TrimSpace(url)
	if len(url) == 0 {
		log.Infoln("[%s] 健康检测跳过，testUrl 为空 {%s}", hc.name, uid)
		return false
	}

	var filterReg *regexp2.Regexp
	var expectedStatus utils.IntRanges[uint16]
	if option != nil {
		expectedStatus = option.expectedStatus
		filterReg = option.filterReg
		if filterReg == nil && len(option.filters) != 0 {
			filterReg = compileExtraFilter(option)
		}
	}

	proxies := hc.snapshotProxies()
	targets := make([]C.Proxy, 0, len(proxies))
	for _, proxy := range proxies {
		if targetNames != nil {
			if _, ok := targetNames[proxy.Name()]; !ok {
				continue
			}
		}

		// skip proxies that do not require health check
		if filterReg != nil {
			if match, _ := filterReg.MatchString(proxy.Name()); !match {
				continue
			}
		}
		targets = append(targets, proxy)
	}

	if len(targets) == 0 {
		return false
	}
	if recovery {
		return hc.recoverCandidates(url, expectedStatus, targets)
	}

	workerLimit := EffectiveHealthCheckWorkerLimit()
	if workerLimit > len(targets) {
		workerLimit = len(targets)
	}

	anyHealthy := false
	collector := C.NewConnectivityStatsCollector()
	for start := 0; start < len(targets); start += workerLimit {
		end := start + workerLimit
		if end > len(targets) {
			end = len(targets)
		}
		batch := targets[start:end]
		foundHealthy := false
		healthyMux := sync.Mutex{}
		b := new(errgroup.Group)

		for _, proxy := range batch {
			p := proxy
			b.Go(func() error {
				base := C.WithDeferredConnectivityStats(C.WithHealthCheckSourceName(hc.ctx, hc.name), collector)
				if !AcquireHealthCheckWorker(base) {
					return nil
				}
				defer ReleaseHealthCheckWorker()
				ctx, cancel := context.WithTimeout(base, hc.timeout)
				defer cancel()
				_, _, alive := runDedupedURLTest(ctx, p, url, expectedStatus)
				if alive {
					healthyMux.Lock()
					foundHealthy = true
					healthyMux.Unlock()
				}
				return nil
			})
		}

		_ = b.Wait()
		if foundHealthy && stopOnFirstHealthy {
			C.CommitConnectivitySamples(collector.Drain())
			log.Infoln("[%s] 已测得可用节点，结束该 URL 后续批次检测，url: %s, id: {%s}", hc.name, url, uid)
			return true
		}
		if foundHealthy {
			anyHealthy = true
		}
	}
	if anyHealthy || len(targets) < 2 {
		C.CommitConnectivitySamples(collector.Drain())
	} else {
		collector.Drain()
		log.Warnln("[%s] 本轮健康检测全部 %d 个节点均失败，疑似本机网络中断，已跳过连通性扣分，url: %s, id: {%s}", hc.name, len(targets), url, uid)
	}
	if stopOnFirstHealthy && !anyHealthy {
		log.Infoln("[%s] 该 URL 全部批次均未测得可用节点，url: %s, id: {%s}", hc.name, url, uid)
	}
	return anyHealthy
}

func (hc *HealthCheck) close() {
	hc.ctxCancel()
}

func NewHealthCheck(proxies []C.Proxy, name string, url string, timeout uint, interval uint, lazy bool, expectedStatus utils.IntRanges[uint16]) *HealthCheck {
	if url == "" {
		expectedStatus = nil
		interval = 0
	}
	if timeout == 0 {
		timeout = 5000
	}
	ctx, cancel := context.WithCancel(context.Background())

	return &HealthCheck{
		ctx:            ctx,
		ctxCancel:      cancel,
		name:           name,
		proxies:        proxies,
		url:            url,
		timeout:        time.Duration(timeout) * time.Millisecond,
		extra:          map[string]*extraOption{},
		interval:       time.Duration(interval) * time.Second,
		lazy:           lazy,
		expectedStatus: expectedStatus,
		singleDo:       singledo.NewSingle[struct{}](time.Second),
	}
}
