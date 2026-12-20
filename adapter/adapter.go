package adapter

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/queue"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/common/xsync"
	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/component/iface"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/http"
)

// UnifiedDelay is kept for mihomo config apply. URLTest ignores it and always
// measures dial start through the first HTTP response.
var UnifiedDelay = atomic.NewBool(false)

const (
	defaultHistoriesNum = 10
)

type internalProxyState struct {
	alive   atomic.Bool
	history *queue.Queue[C.DelayHistory]
}

type Proxy struct {
	C.ProxyAdapter
	alive   atomic.Bool
	history *queue.Queue[C.DelayHistory]
	extra   xsync.Map[string, *internalProxyState]
}

// Adapter implements C.Proxy
func (p *Proxy) Adapter() C.ProxyAdapter {
	return p.ProxyAdapter
}

func isPolicyGroupAdapter(a C.ProxyAdapter) bool {
	if a == nil {
		return false
	}
	switch a.Type() {
	case C.Selector, C.URLTest, C.Fallback, C.LoadBalance, C.Relay:
		return true
	default:
		return false
	}
}

func isDeterministicUnwrapGroupAdapter(a C.ProxyAdapter) bool {
	if a == nil {
		return false
	}
	switch a.Type() {
	case C.Selector, C.URLTest, C.Fallback:
		return true
	default:
		return false
	}
}

func unwrapCurrentLeafProxy(a C.ProxyAdapter) C.Proxy {
	if !isDeterministicUnwrapGroupAdapter(a) {
		return nil
	}
	cur := a.Unwrap(nil, false)
	for depth := 0; depth < 8 && cur != nil; depth++ {
		nextAdapter := cur.Adapter()
		if !isPolicyGroupAdapter(nextAdapter) {
			return cur
		}
		if !isDeterministicUnwrapGroupAdapter(nextAdapter) {
			return nil
		}
		next := nextAdapter.Unwrap(nil, false)
		if next == nil || next == cur {
			return cur
		}
		cur = next
	}
	return cur
}

// AliveForTestUrl implements C.Proxy
func (p *Proxy) AliveForTestUrl(url string) bool {
	if state, ok := p.extra.Load(url); ok {
		return state.alive.Load()
	}
	if leaf := unwrapCurrentLeafProxy(p.ProxyAdapter); leaf != nil && leaf != p {
		if leaf.Type() == C.Direct {
			return true
		}
		return leaf.AliveForTestUrl(url)
	}

	return p.alive.Load()
}

// DialContext implements C.ProxyAdapter
func (p *Proxy) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	conn, err := p.ProxyAdapter.DialContext(ctx, metadata)
	return conn, err
}

// ListenPacketContext implements C.ProxyAdapter
func (p *Proxy) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	pc, err := p.ProxyAdapter.ListenPacketContext(ctx, metadata)
	return pc, err
}

// DelayHistory implements C.Proxy
func (p *Proxy) DelayHistory() []C.DelayHistory {
	queueM := p.history.Copy()
	histories := []C.DelayHistory{}
	for _, item := range queueM {
		histories = append(histories, item)
	}
	return histories
}

// DelayHistoryForTestUrl implements C.Proxy
func (p *Proxy) DelayHistoryForTestUrl(url string) []C.DelayHistory {
	var queueM []C.DelayHistory

	if state, ok := p.extra.Load(url); ok {
		queueM = state.history.Copy()
	}
	histories := []C.DelayHistory{}
	for _, item := range queueM {
		histories = append(histories, item)
	}
	return histories
}

// ExtraDelayHistories return all delay histories for each test URL
// implements C.Proxy
func (p *Proxy) ExtraDelayHistories() map[string]C.ProxyState {
	histories := map[string]C.ProxyState{}

	p.extra.Range(func(k string, v *internalProxyState) bool {
		testUrl := k
		state := v

		queueM := state.history.Copy()
		var history []C.DelayHistory

		for _, item := range queueM {
			history = append(history, item)
		}

		histories[testUrl] = C.ProxyState{
			Alive:   state.alive.Load(),
			History: history,
		}
		return true
	})
	return histories
}

// RememberPassedDelay records a delay already measured for this node under
// another group's test URL. Startup reuse must not probe the node again.
func (p *Proxy) RememberPassedDelay(url string, delay uint16) {
	if p == nil || url == "" || delay == 0 {
		return
	}
	record := C.DelayHistory{Time: time.Now(), Delay: delay}
	state, _ := p.extra.LoadOrStoreFn(url, func() *internalProxyState {
		return &internalProxyState{
			history: queue.New[C.DelayHistory](defaultHistoriesNum),
			alive:   atomic.NewBool(true),
		}
	})
	state.alive.Store(true)
	state.history.Put(record)
	if state.history.Len() > defaultHistoriesNum {
		state.history.Pop()
	}
}

// LastDelayForTestUrl return last history record of the specified URL. if proxy is not alive, return the max value of uint16.
// implements C.Proxy
func (p *Proxy) LastDelayForTestUrl(url string) (delay uint16) {
	var maxDelay uint16 = 0xffff

	if state, ok := p.extra.Load(url); ok {
		alive := state.alive.Load()
		history := state.history.Last()
		if !alive || history.Delay == 0 {
			return maxDelay
		}
		return history.Delay
	}

	if leaf := unwrapCurrentLeafProxy(p.ProxyAdapter); leaf != nil && leaf != p {
		if d := leaf.LastDelayForTestUrl(url); d > 0 && d < maxDelay {
			return d
		}
		if leaf.Type() == C.Direct {
			return 1
		}
		// Only fall back to cross-URL history if the leaf has NOT explicitly failed `url`.
		if leaf.AliveForTestUrl(url) {
			if hist := leaf.DelayHistory(); len(hist) > 0 {
				if last := hist[len(hist)-1].Delay; last > 0 && last < maxDelay {
					return last
				}
			}
		}
	}

	return maxDelay
}

// MarshalJSON implements C.ProxyAdapter
func (p *Proxy) MarshalJSON() ([]byte, error) {
	inner, err := p.ProxyAdapter.MarshalJSON()
	if err != nil {
		return inner, err
	}

	mapping := map[string]any{}
	_ = json.Unmarshal(inner, &mapping)
	mapping["history"] = p.DelayHistory()
	mapping["extra"] = p.ExtraDelayHistories()
	mapping["alive"] = p.alive.Load()
	mapping["name"] = p.Name()
	mapping["udp"] = p.SupportUDP()
	mapping["uot"] = p.SupportUOT()

	proxyInfo := p.ProxyInfo()
	mapping["xudp"] = proxyInfo.XUDP
	mapping["tfo"] = proxyInfo.TFO
	mapping["mptcp"] = proxyInfo.MPTCP
	mapping["smux"] = proxyInfo.SMUX
	mapping["interface"] = proxyInfo.Interface
	mapping["routing-mark"] = proxyInfo.RoutingMark
	mapping["provider-name"] = proxyInfo.ProviderName
	mapping["dialer-proxy"] = proxyInfo.DialerProxy

	return json.Marshal(mapping)
}

// URLTest get the delay for the specified URL
// implements C.Proxy
func init() {
	C.SetConnectivitySamplesRecorder(RecordConnectivitySamples)
}

func recordConnectivityOrDefer(ctx context.Context, proxyName string, delay int, timeoutMs int) {
	if C.IsConnectivityStatsSettling() {
		return
	}
	if collector := C.DeferredConnectivityStats(ctx); collector != nil {
		collector.Add(proxyName, delay, timeoutMs)
		return
	}
	recordProxyConnectivityTest(proxyName, delay, timeoutMs)
}

func (p *Proxy) URLTest(ctx context.Context, url string, expectedStatus utils.IntRanges[uint16]) (t uint16, err error) {
	ctx = C.WithSuppressGroupOutboundFailureStats(ctx)
	timeoutMs := 5000
	if configuredTimeoutMs, ok := C.DelayTestTimeoutMs(ctx); ok {
		timeoutMs = configuredTimeoutMs
	} else if deadline, ok := ctx.Deadline(); ok {
		if remaining := time.Until(deadline); remaining > 0 {
			timeoutMs = int(remaining.Milliseconds())
		}
	}
	// Register cleanup before result recording so our own cancel does not make
	// a completed probe look like externally canceled recovery work.
	if _, ok := C.DelayTestTimeoutMs(ctx); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
		defer cancel()
	}
	var satisfied bool
	var uid string
	if log.DebugEnabled() {
		uid = utils.NewUUIDV4().String()
		if src := C.HealthCheckSourceName(ctx); src != "" {
			log.Debugln("[%s] Health check in progress, proxy: %s, URL: %s, id: {%s}", src, p.Name(), url, uid)
		} else {
			log.Debugln("Health check in progress, proxy: %s, URL: %s, id: {%s}", p.Name(), url, uid)
		}
	}

	defer func() {
		// Recovery stops redundant probes after a usable backup is found.
		// Such cancellation says nothing about the canceled node's health.
		if ctx.Err() == context.Canceled {
			return
		}
		if C.IsConnectivityProbe(ctx) {
			if err == nil && !satisfied {
				err = fmt.Errorf("connectivity probe returned an unexpected HTTP status")
			}
			return
		}
		if iface.IsLocalNetworkUnavailableError(err) {
			return
		}
		alive := err == nil && satisfied
		record := C.DelayHistory{Time: time.Now()}
		if alive {
			record.Delay = t
		}

		p.alive.Store(alive)
		p.history.Put(record)
		if p.history.Len() > defaultHistoriesNum {
			p.history.Pop()
		}

		state, _ := p.extra.LoadOrStoreFn(url, func() *internalProxyState {
			return &internalProxyState{
				history: queue.New[C.DelayHistory](defaultHistoriesNum),
				alive:   atomic.NewBool(true),
			}
		})

		state.alive.Store(alive)
		state.history.Put(record)
		if state.history.Len() > defaultHistoriesNum {
			state.history.Pop()
		}

		if log.DebugEnabled() {
			if uid == "" {
				uid = utils.NewUUIDV4().String()
			}
			if src := C.HealthCheckSourceName(ctx); src != "" {
				log.Debugln("[%s] Health check completed, proxy: %s, URL: %s, alive: %t, delay: %d ms uid: {%s}", src, p.Name(), url, alive, p.LastDelayForTestUrl(url), uid)
			} else {
				log.Debugln("Health check completed, proxy: %s, URL: %s, alive: %t, delay: %d ms uid: {%s}", p.Name(), url, alive, p.LastDelayForTestUrl(url), uid)
			}
		}

		delayVal := int(t)
		if !alive || !satisfied {
			delayVal = 0
		}
		if !isPolicyGroupAdapter(p.ProxyAdapter) {
			recordConnectivityOrDefer(ctx, p.Name(), delayVal, timeoutMs)
		}
	}()

	addr, err := urlToMetadata(url)
	if err != nil {
		return
	}

	start := time.Now()
	instance, err := p.DialContext(ctx, &addr)
	if err != nil {
		return
	}
	defer func() {
		_ = instance.Close()
	}()

	req, err := http.NewRequest(http.MethodHead, url, nil)
	if err != nil {
		return
	}
	tlsConfig, err := ca.GetTLSConfig(ca.Option{})
	if err != nil {
		return
	}

	phaseTimeout := time.Duration(timeoutMs) * time.Millisecond
	transport := &http.Transport{
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			return instance, nil
		},
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   phaseTimeout,
		ExpectContinueTimeout: 1 * time.Second,
		TLSClientConfig:       tlsConfig,
	}

	client := http.Client{
		Timeout:   phaseTimeout,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	defer client.CloseIdleConnections()

	resp, err := client.Do(req.Clone(ctx))
	if err != nil {
		return
	}
	_ = resp.Body.Close()

	satisfied = resp != nil && (expectedStatus == nil || expectedStatus.Check(uint16(resp.StatusCode)))
	t = uint16(time.Since(start) / time.Millisecond)
	if t == 0 {
		// a zero delay means a failed test to callers, so report a test
		// that completed in under a millisecond as 1 ms
		t = 1
	}
	if delayReachedTimeout(t, timeoutMs) {
		err = fmt.Errorf("measured delay %dms reached timeout %dms", t, timeoutMs)
		satisfied = false
	}
	return
}

func delayReachedTimeout(delay uint16, timeoutMs int) bool {
	return timeoutMs > 0 && int(delay) >= timeoutMs
}

func NewProxy(adapter C.ProxyAdapter) *Proxy {
	return &Proxy{
		ProxyAdapter: adapter,
		history:      queue.New[C.DelayHistory](defaultHistoriesNum),
		alive:        atomic.NewBool(true),
	}
}

// RecordConnectivitySample records one completed delay observation through the
// same path as Proxy.URLTest. A delay of 0 is a finished failure.
func RecordConnectivitySample(proxyName string, delay int, timeoutMs int) {
	recordProxyConnectivityTest(proxyName, delay, timeoutMs)
}

// RecordConnectivitySampleAsync enqueues a connectivity observation without
// blocking the caller on disk fsync or cross-process file locks.
func RecordConnectivitySampleAsync(proxyName string, delay int, timeoutMs int) {
	recordProxyConnectivityTestAsync(proxyName, delay, timeoutMs)
}

// RecordConnectivitySamples commits a batch of deferred observations collected
// during a health check or recovery sweep after confirming the local network is up.
func RecordConnectivitySamples(samples []C.ConnectivitySample) {
	recordProxyConnectivityTests(samples)
}

// FlushConnectivityStats flushes any debounced connectivity statistics on graceful shutdown.
func FlushConnectivityStats() {
	flushProxyConnectivityStats()
}

func urlToMetadata(rawURL string) (addr C.Metadata, err error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return
	}

	port := u.Port()
	if port == "" {
		switch u.Scheme {
		case "https":
			port = "443"
		case "http":
			port = "80"
		default:
			err = fmt.Errorf("%s scheme not Support", rawURL)
			return
		}
	}

	err = addr.SetRemoteAddress(net.JoinHostPort(u.Hostname(), port))
	return
}
