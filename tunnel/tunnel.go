package tunnel

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	syncatomic "sync/atomic"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/loopback"
	"github.com/metacubex/mihomo/component/nat"
	"github.com/metacubex/mihomo/component/process"
	"github.com/metacubex/mihomo/component/proxydialer"
	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/component/slowdown"
	"github.com/metacubex/mihomo/component/sniffer"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/constant/features"
	P "github.com/metacubex/mihomo/constant/provider"
	icontext "github.com/metacubex/mihomo/context"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/rules/compiler"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

const (
	queueCapacity  = 256 // chan capacity tcpQueue and udpQueue
	senderCapacity = 256 // chan capacity of PacketSender
)

type rulesSnapshot struct {
	rules         []C.Rule
	rulesPlan     *compiler.Plan
	subRules      map[string][]C.Rule
	subRulesPlans map[string]*compiler.Plan
	ruleProviders map[string]P.RuleProvider
}

type proxiesSnapshot struct {
	proxies   map[string]C.Proxy
	providers map[string]P.ProxyProvider
}

var (
	status        = atomic.NewInt32Enum(Suspend)
	udpInit       sync.Once
	udpQueues     []chan C.PacketAdapter
	natTable      = nat.New()
	rules         []C.Rule
	listeners     = make(map[string]C.InboundListener)
	subRules      map[string][]C.Rule
	proxies       = make(map[string]C.Proxy)
	providers     map[string]P.ProxyProvider
	ruleProviders map[string]P.RuleProvider
	rulesSnap     syncatomic.Pointer[rulesSnapshot]
	proxiesSnap   syncatomic.Pointer[proxiesSnapshot]
	listenersSnap syncatomic.Pointer[map[string]C.InboundListener]
	configMux     sync.RWMutex

	// for compatibility, lazy init
	tcpQueue  chan C.ConnContext
	tcpInOnce sync.Once
	udpQueue  chan C.PacketAdapter
	udpInOnce sync.Once

	// Outbound Rule
	mode = atomic.NewInt32Enum(Rule)

	// default timeout for UDP session
	udpTimeout = 60 * time.Second

	findProcessMode = atomic.NewInt32Enum(process.FindProcessStrict)
	lanMaxDevices   int32
	// 0 = reject, 1 = drop
	lanOverLimitAction int32
	lanDeviceLimitCache = struct {
		sync.Mutex
		expires time.Time
		limit   int
		devices map[netip.Addr]struct{}
	}{}

	snifferDispatcher *sniffer.Dispatcher
	sniffingEnable    = false
	snifferSnap       syncatomic.Pointer[snifferSnapshot]

	ruleUpdateCallback = utils.NewCallback[P.RuleProvider]()
)

type snifferSnapshot struct {
	dispatcher *sniffer.Dispatcher
	enabled    bool
}

const lanDeviceLimitCacheTTL = time.Second

type tunnel struct{}

var Tunnel = tunnel{}
var _ C.Tunnel = Tunnel
var _ P.Tunnel = Tunnel
var _ proxydialer.Tunnel = Tunnel

func init() {
	proxiesSnap.Store(&proxiesSnapshot{proxies: proxies})
	listenersSnap.Store(&listeners)
	snifferSnap.Store(&snifferSnapshot{})
}

func (t tunnel) HandleTCPConn(conn net.Conn, metadata *C.Metadata) {
	connCtx := icontext.NewConnContext(conn, metadata)
	handleTCPConn(connCtx)
}

func initUDP() {
	numUDPWorkers := 4
	if num := runtime.GOMAXPROCS(0); num > numUDPWorkers {
		numUDPWorkers = num
	}

	udpQueues = make([]chan C.PacketAdapter, numUDPWorkers)
	for i := 0; i < numUDPWorkers; i++ {
		queue := make(chan C.PacketAdapter, queueCapacity)
		udpQueues[i] = queue
		go processUDP(queue)
	}
}

func (t tunnel) HandleUDPPacket(packet C.UDPPacket, metadata *C.Metadata) {
	udpInit.Do(initUDP)

	packetAdapter := C.NewPacketAdapter(packet, metadata)
	key := packetAdapter.Key()

	hash := utils.MapHash(key)
	queueNo := uint(hash) % uint(len(udpQueues))

	select {
	case udpQueues[queueNo] <- packetAdapter:
	default:
		packet.Drop()
	}
}

func (t tunnel) NatTable() C.NatTable {
	return natTable
}

func (t tunnel) Proxies() map[string]C.Proxy {
	return Proxies()
}

func (t tunnel) Providers() map[string]P.ProxyProvider {
	return Providers()
}

func (t tunnel) RuleProviders() map[string]P.RuleProvider {
	return RuleProviders()
}

func (t tunnel) RuleUpdateCallback() *utils.Callback[P.RuleProvider] {
	return ruleUpdateCallback
}

func OnSuspend() {
	status.Store(Suspend)
}

func OnInnerLoading() {
	status.Store(Inner)
}

func OnRunning() {
	status.Store(Running)
}

func Status() TunnelStatus {
	return status.Load()
}

// CloseAllConnections 关闭所有已跟踪连接。
// DNS/Fake-IP 契约变更后应调用，避免旧连接继续使用失效映射。
func CloseAllConnections() {
	statistic.DefaultManager.Range(func(c statistic.Tracker) bool {
		_ = c.Close()
		return true
	})
}

func SetSniffing(b bool) {
	configMux.Lock()
	if snifferDispatcher.Enable() {
		sniffingEnable = b
		snifferSnap.Store(&snifferSnapshot{
			dispatcher: snifferDispatcher,
			enabled:    sniffingEnable,
		})
	}
	configMux.Unlock()
}

func IsSniffing() bool {
	if snap := snifferSnap.Load(); snap != nil {
		return snap.enabled
	}
	return false
}

// TCPIn return fan-in queue
// Deprecated: using Tunnel instead
func TCPIn() chan<- C.ConnContext {
	tcpInOnce.Do(func() {
		tcpQueue = make(chan C.ConnContext, queueCapacity)
		go func() {
			for connCtx := range tcpQueue {
				go handleTCPConn(connCtx)
			}
		}()
	})
	return tcpQueue
}

// UDPIn return fan-in udp queue
// Deprecated: using Tunnel instead
func UDPIn() chan<- C.PacketAdapter {
	udpInOnce.Do(func() {
		udpQueue = make(chan C.PacketAdapter, queueCapacity)
		go func() {
			for packet := range udpQueue {
				Tunnel.HandleUDPPacket(packet, packet.Metadata())
			}
		}()
	})
	return udpQueue
}

// NatTable return nat table
func NatTable() C.NatTable {
	return natTable
}

// Rules return all rules
func Rules() []C.Rule {
	if snap := rulesSnap.Load(); snap != nil {
		return snap.rules
	}
	return nil
}

func Listeners() map[string]C.InboundListener {
	if snap := listenersSnap.Load(); snap != nil {
		return *snap
	}
	return nil
}

// UpdateRules handle update rules
func UpdateRules(newRules []C.Rule, newSubRule map[string][]C.Rule, rp map[string]P.RuleProvider) {
	rulesPlan := compiler.Compile(newRules)
	var subPlans map[string]*compiler.Plan
	if len(newSubRule) > 0 {
		subPlans = make(map[string]*compiler.Plan, len(newSubRule))
		for k, v := range newSubRule {
			subPlans[k] = compiler.Compile(v)
		}
	}
	configMux.Lock()
	rules = newRules
	ruleProviders = rp
	subRules = newSubRule
	rulesSnap.Store(&rulesSnapshot{
		rules:         newRules,
		rulesPlan:     rulesPlan,
		subRules:      newSubRule,
		subRulesPlans: subPlans,
		ruleProviders: rp,
	})
	configMux.Unlock()
}

// Proxies return all proxies
func Proxies() map[string]C.Proxy {
	if snap := proxiesSnap.Load(); snap != nil {
		return snap.proxies
	}
	return nil
}

// Providers return all compatible providers
func Providers() map[string]P.ProxyProvider {
	if snap := proxiesSnap.Load(); snap != nil {
		return snap.providers
	}
	return nil
}

// RuleProviders return all loaded rule providers
func RuleProviders() map[string]P.RuleProvider {
	if snap := rulesSnap.Load(); snap != nil {
		return snap.ruleProviders
	}
	return nil
}

// UpdateProxies handle update proxies
func UpdateProxies(newProxies map[string]C.Proxy, newProviders map[string]P.ProxyProvider) {
	configMux.Lock()
	proxies = newProxies
	providers = newProviders
	proxiesSnap.Store(&proxiesSnapshot{
		proxies:   newProxies,
		providers: newProviders,
	})
	configMux.Unlock()
}

func UpdateListeners(newListeners map[string]C.InboundListener) {
	configMux.Lock()
	defer configMux.Unlock()
	listeners = newListeners
	listenersSnap.Store(&newListeners)
}

func UpdateSniffer(dispatcher *sniffer.Dispatcher) {
	configMux.Lock()
	snifferDispatcher = dispatcher
	sniffingEnable = dispatcher.Enable()
	snifferSnap.Store(&snifferSnapshot{
		dispatcher: dispatcher,
		enabled:    sniffingEnable,
	})
	configMux.Unlock()
}

// Mode return current mode
func Mode() TunnelMode {
	return mode.Load()
}

// SetMode change the mode of tunnel
func SetMode(m TunnelMode) {
	mode.Store(m)
}

func FindProcessMode() process.FindProcessMode {
	return findProcessMode.Load()
}

// SetFindProcessMode replace SetAlwaysFindProcess
// always find process info if legacyAlways = true or mode.Always() = true, may be increase many memory
func SetFindProcessMode(mode process.FindProcessMode) {
	findProcessMode.Store(mode)
}

func SetLanDeviceLimit(limit int, action string) {
	if limit < 0 {
		limit = 0
	}
	syncatomic.StoreInt32(&lanMaxDevices, int32(limit))
	invalidateLanDeviceLimitCache()
	if strings.EqualFold(strings.TrimSpace(action), "drop") {
		syncatomic.StoreInt32(&lanOverLimitAction, 1)
		return
	}
	syncatomic.StoreInt32(&lanOverLimitAction, 0)
}

func invalidateLanDeviceLimitCache() {
	lanDeviceLimitCache.Lock()
	lanDeviceLimitCache.expires = time.Time{}
	lanDeviceLimitCache.limit = 0
	lanDeviceLimitCache.devices = nil
	lanDeviceLimitCache.Unlock()
}

func LanMaxDevices() int {
	return int(syncatomic.LoadInt32(&lanMaxDevices))
}

func LanOverLimitAction() string {
	if syncatomic.LoadInt32(&lanOverLimitAction) == 1 {
		return "drop"
	}
	return "reject"
}

func isLanSourceIP(addr netip.Addr) bool {
	if !addr.IsValid() {
		return false
	}
	addr = addr.Unmap()
	if addr.IsLoopback() || addr.IsUnspecified() || addr.IsMulticast() {
		return false
	}
	if addr.IsPrivate() {
		return true
	}
	// IPv6 link-local can also represent LAN devices.
	return addr.Is6() && addr.IsLinkLocalUnicast()
}

func checkLanDeviceLimit(sourceIP netip.Addr) bool {
	limit := int(syncatomic.LoadInt32(&lanMaxDevices))
	if limit <= 0 || !isLanSourceIP(sourceIP) {
		return true
	}
	sourceIP = sourceIP.Unmap()

	now := time.Now()
	lanDeviceLimitCache.Lock()
	if lanDeviceLimitCache.devices != nil &&
		lanDeviceLimitCache.limit == limit &&
		now.Before(lanDeviceLimitCache.expires) {
		if _, ok := lanDeviceLimitCache.devices[sourceIP]; ok {
			lanDeviceLimitCache.Unlock()
			return true
		}
		if len(lanDeviceLimitCache.devices) < limit {
			lanDeviceLimitCache.devices[sourceIP] = struct{}{}
			lanDeviceLimitCache.Unlock()
			return true
		}
		lanDeviceLimitCache.Unlock()
		return false
	}
	lanDeviceLimitCache.Unlock()

	deviceSet := make(map[netip.Addr]struct{}, limit+1)
	alreadyTracked := false
	statistic.DefaultManager.Range(func(c statistic.Tracker) bool {
		info := c.Info()
		if info == nil || info.Metadata == nil {
			return true
		}
		ip := info.Metadata.SrcIP.Unmap()
		if !isLanSourceIP(ip) {
			return true
		}
		deviceSet[ip] = struct{}{}
		if ip == sourceIP {
			alreadyTracked = true
		}
		return true
	})
	if alreadyTracked {
		lanDeviceLimitCache.Lock()
		lanDeviceLimitCache.expires = now.Add(lanDeviceLimitCacheTTL)
		lanDeviceLimitCache.limit = limit
		lanDeviceLimitCache.devices = deviceSet
		lanDeviceLimitCache.Unlock()
		return true
	}
	allowed := len(deviceSet) < limit
	if allowed {
		deviceSet[sourceIP] = struct{}{}
	}
	lanDeviceLimitCache.Lock()
	lanDeviceLimitCache.expires = now.Add(lanDeviceLimitCacheTTL)
	lanDeviceLimitCache.limit = limit
	lanDeviceLimitCache.devices = deviceSet
	lanDeviceLimitCache.Unlock()
	return allowed
}

func logLanDeviceOverLimit(metadata *C.Metadata) {
	if syncatomic.LoadInt32(&lanOverLimitAction) == 1 {
		log.Warnln("[LAN device limit] Dropping over-limit device source=%s limit=%d", metadata.SourceAddress(), LanMaxDevices())
		return
	}
	log.Warnln("[LAN device limit] Rejecting over-limit device source=%s limit=%d", metadata.SourceAddress(), LanMaxDevices())
}

func isHandle(t C.Type) bool {
	status := status.Load()
	return status == Running || (status == Inner && t == C.INNER)
}

func fixMetadata(metadata *C.Metadata) {
	// first unmap dstIP
	metadata.DstIP = metadata.DstIP.Unmap()
	// handle IP string on host
	if ip, err := netip.ParseAddr(metadata.Host); err == nil {
		metadata.DstIP = ip.Unmap()
		metadata.Host = ""
	}
}

func needLookupIP(metadata *C.Metadata) bool {
	return resolver.MappingEnabled() && metadata.Host == "" && metadata.DstIP.IsValid()
}

func preHandleMetadata(metadata *C.Metadata) error {
	// preprocess enhanced-mode metadata
	if needLookupIP(metadata) {
		host, exist := resolver.FindHostByIP(metadata.DstIP)
		if exist {
			metadata.Host = host
			metadata.DNSMode = C.DNSMapping
			if resolver.IsFakeIP(metadata.DstIP) {
				// only clear dstIP if it is confirmed to be a fake IP
				metadata.DstIP = netip.Addr{}
				metadata.DNSMode = C.DNSFakeIP
			} else if node, ok := resolver.DefaultHosts.Search(host, false); ok {
				// redir-host should lookup the hosts
				metadata.DstIP, _ = node.RandIP()
			} else if node != nil && node.IsDomain {
				metadata.Host = node.Domain
			}
		} else if resolver.IsFakeIP(metadata.DstIP) {
			return fmt.Errorf("fake DNS record %s missing", metadata.DstIP)
		}
	} else if node, ok := resolver.DefaultHosts.Search(metadata.Host, true); ok {
		// try use domain mapping
		metadata.Host = node.Domain
	}

	return nil
}

func resolveMetadata(metadata *C.Metadata) (proxy C.Proxy, rule C.Rule, err error) {
	if metadata.SpecialProxy != "" {
		var exist bool
		proxy, exist = Proxies()[metadata.SpecialProxy]
		if !exist {
			err = fmt.Errorf("proxy %s not found", metadata.SpecialProxy)
		}
		return
	}
	var (
		resolved             bool
		attemptProcessLookup = metadata.Type != C.INNER
	)

	if node, ok := resolver.DefaultHosts.Search(metadata.Host, false); ok {
		metadata.DstIP, _ = node.RandIP()
		resolved = true
	}

	var ruleSetCache C.RuleSetMatchCache
	helper := C.RuleMatchHelper{
		RuleSetCache: &ruleSetCache,
		ResolveIP: func() {
			if !resolved && metadata.Host != "" && !metadata.Resolved() {
				ctx, cancel := context.WithTimeout(context.Background(), resolver.DefaultDNSTimeout)
				defer cancel()
				ip, err := resolver.ResolveIP(ctx, metadata.Host)
				if err != nil {
					log.Debugln("[DNS] Failed to resolve %s: %s", metadata.Host, err.Error())
				} else {
					log.Debugln("[DNS] %s --> %s", metadata.Host, ip.String())
					if metadata.DstIP != ip {
						metadata.DstIP = ip
						ruleSetCache.BumpMetaGen()
					}
				}
				resolved = true
			}
		},
		FindProcess: func() {
			if attemptProcessLookup {
				attemptProcessLookup = false
				prevProcess, prevPath, prevUid := metadata.Process, metadata.ProcessPath, metadata.Uid
				if !features.CMFA {
					// normal check for process
					uid, path, err := process.FindProcessName(metadata.NetWork.String(), metadata.SrcIP, int(metadata.SrcPort))
					if err != nil {
						log.Debugln("[Process] Failed to find process %s: %v", metadata.String(), err)
					} else {
						metadata.Process = filepath.Base(path)
						metadata.ProcessPath = path
						metadata.Uid = uid

						if pkg, err := process.FindPackageName(metadata); err == nil { // for android (not CMFA) package names
							metadata.Process = pkg
						}
					}
				} else {
					// check package names
					pkg, err := process.FindPackageName(metadata)
					if err != nil {
						log.Debugln("[Process] Failed to find process %s: %v", metadata.String(), err)
					} else {
						metadata.Process = pkg
					}
				}
				if metadata.Process != prevProcess || metadata.ProcessPath != prevPath || metadata.Uid != prevUid {
					ruleSetCache.BumpMetaGen()
				}
			}
		},
	}

	switch FindProcessMode() {
	case process.FindProcessAlways:
		helper.FindProcess()
		helper.FindProcess = nil
	case process.FindProcessOff:
		helper.FindProcess = nil
	}

	currentMode := Mode()
	currentProxies := Proxies()

	switch currentMode {
	case Direct:
		proxy = currentProxies["DIRECT"]
	case Global:
		proxy = currentProxies["GLOBAL"]
	// Rule
	default:
		proxy, rule, err = match(metadata, helper)
	}
	return
}

// processUDP starts a loop to handle udp packet
func processUDP(queue chan C.PacketAdapter) {
	for conn := range queue {
		handleUDPConn(conn)
	}
}

func countProxyRequest(proxy C.Proxy, metadata *C.Metadata) {
	var stackSeen [8]string
	stackLen := 0
	var mapSeen map[string]struct{}

	for proxy != nil {
		name := proxy.Name()
		if mapSeen != nil {
			if _, ok := mapSeen[name]; ok {
				return
			}
			mapSeen[name] = struct{}{}
		} else {
			for i := 0; i < stackLen; i++ {
				if stackSeen[i] == name {
					return
				}
			}
			if stackLen < len(stackSeen) {
				stackSeen[stackLen] = name
				stackLen++
			} else {
				mapSeen = make(map[string]struct{}, 16)
				for i := 0; i < stackLen; i++ {
					mapSeen[stackSeen[i]] = struct{}{}
				}
				mapSeen[name] = struct{}{}
			}
		}

		adapter := proxy.Adapter()
		if counter, ok := adapter.(C.RequestCounter); ok {
			counter.CountRequest(metadata)
		}
		proxy = adapter.Unwrap(metadata, false)
	}
}

func handleUDPConn(packet C.PacketAdapter) {
	if !isHandle(packet.Metadata().Type) {
		packet.Drop()
		return
	}

	metadata := packet.Metadata()
	if !metadata.Valid() {
		packet.Drop()
			log.Warnln("[Metadata] Invalid: %#v", metadata)
		return
	}
	fixMetadata(metadata) // fix some metadata not set via metadata.SetRemoteAddr or metadata.SetRemoteAddress

	key := packet.Key()
	if sender := natTable.Get(key); sender != nil {
		sender.Send(packet)
		return
	}

	fakeIP := metadata.DstIP
	fakeIPRecordMissing := false
	if err := preHandleMetadata(metadata.Clone()); err != nil { // precheck without modify metadata
		if !strings.Contains(err.Error(), "fake DNS record") {
			packet.Drop()
			log.Debugln("[Metadata preprocessing] Error: %s", err)
			return
		}
		// UDP/QUIC may carry a recoverable domain name. Let UDPSniff inspect
		// the first packets before giving up on a missing fake-IP record.
		fakeIPRecordMissing = resolver.IsFakeIP(fakeIP)
		if !fakeIPRecordMissing {
			packet.Drop()
			return
		}
	}
	var sniffEnabled bool
	var dispatcher *sniffer.Dispatcher
	if snap := snifferSnap.Load(); snap != nil {
		sniffEnabled = snap.enabled
		dispatcher = snap.dispatcher
	}

	sender, loaded := natTable.GetOrCreate(key, func() C.PacketSender {
		sender := newPacketSender()
		if sniffEnabled && dispatcher.Enable() {
			return dispatcher.UDPSniff(packet, sender)
		}
		return sender
	})
	if !loaded {
		// For UDP, check device limit only when creating a new NAT session,
		// avoiding per-packet scans under high PPS traffic.
		if !checkLanDeviceLimit(metadata.SrcIP) {
			packet.Drop()
			logLanDeviceOverLimit(metadata)
			sender.Close()
			natTable.Delete(key)
			return
		}
		dial := func() (C.PacketConn, C.WriteBackProxy, error) {
			originMetadata := metadata  // save origin metadata
			metadata = metadata.Clone() // don't modify PacketAdapter's metadata

			if err := sender.DoSniff(metadata); err != nil {
				log.Warnln("[UDP] Sniffing failed: %s", err.Error())
				return nil, nil, err
			}

			if fakeIPRecordMissing {
				if metadata.SniffHost == "" {
					resolver.OnFakeIPRecordMissingWithDetail(fakeIP, fmt.Sprintf("%s %s --> %s", strings.ToUpper(metadata.NetWork.String()), metadata.SourceDetail(), metadata.RemoteAddress()))
					return nil, nil, fmt.Errorf("fake DNS record %s missing and UDP sniff did not recover a domain", fakeIP)
				}
				metadata.Host = metadata.SniffHost
				metadata.DstIP = netip.Addr{}
				metadata.DNSMode = C.DNSFakeIP
				resolver.InsertHostByIP(fakeIP, metadata.Host)
			} else if err := preHandleMetadata(metadata); err != nil {
				return nil, nil, err
			}

			proxy, rule, err := resolveMetadata(metadata)
			if err != nil {
				log.Warnln("[UDP] Failed to parse metadata: %s", err.Error())
				return nil, nil, err
			}
			countProxyRequest(proxy, metadata)

			dialMetadata := metadata.Pure()
			ctx, cancel := context.WithTimeout(context.Background(), C.DefaultUDPTimeout)
			defer cancel()
			rawPc, err := retry(ctx, func(ctx context.Context) (C.PacketConn, error) {
				return proxy.ListenPacketContext(ctx, dialMetadata)
			}, func(err error) {
				logMetadataErr(metadata, rule, proxy, err)
			})
			if err != nil {
				return nil, nil, err
			}
			logMetadata(metadata, rule, rawPc)

			pc := statistic.NewUDPTracker(rawPc, statistic.DefaultManager, metadata, rule, 0, 0, true)

			sender.AddMapping(originMetadata, dialMetadata)
			oAddrPort := dialMetadata.AddrPort()
			writeBackProxy := nat.NewWriteBackProxy(packet)

			go handleUDPToLocal(writeBackProxy, pc, sender, key, oAddrPort)
			return pc, writeBackProxy, nil
		}

		go func() {
			pc, proxy, err := dial()
			if err != nil {
				sender.Close()
				natTable.Delete(key)
				return
			}
			sender.Process(pc, proxy)
		}()
	}
	sender.Send(packet) // nonblocking
}

func handleTCPConn(connCtx C.ConnContext) {
	if !isHandle(connCtx.Metadata().Type) {
		_ = connCtx.Conn().Close()
		return
	}

	defer func(conn net.Conn) {
		_ = conn.Close()
	}(connCtx.Conn())

	metadata := connCtx.Metadata()
	if !metadata.Valid() {
			log.Warnln("[Metadata] Invalid: %#v", metadata)
		return
	}
	fixMetadata(metadata) // fix some metadata not set via metadata.SetRemoteAddr or metadata.SetRemoteAddress
	fakeIP := metadata.DstIP

	preHandleFailed := false
	if err := preHandleMetadata(metadata); err != nil {
		if !strings.Contains(err.Error(), "fake DNS record") {
			log.Debugln("[Metadata preprocessing] Error: %s", err)
		}
		preHandleFailed = true
	}

	conn := connCtx.Conn()
	conn.ResetPeeked() // reset before sniffer
	var sniffEnabled bool
	var dispatcher *sniffer.Dispatcher
	if snap := snifferSnap.Load(); snap != nil {
		sniffEnabled = snap.enabled
		dispatcher = snap.dispatcher
	}
	if sniffEnabled && dispatcher.Enable() {
		// Try to sniff a domain when `preHandleMetadata` failed, this is usually
		// caused by a "Fake DNS record missing" error when enhanced-mode is fake-ip.
		if dispatcher.TCPSniff(conn, metadata) {
			if preHandleFailed && resolver.IsFakeIP(fakeIP) && metadata.SniffHost != "" {
				metadata.Host = metadata.SniffHost
				metadata.DstIP = netip.Addr{}
				metadata.DNSMode = C.DNSFakeIP
				resolver.InsertHostByIP(fakeIP, metadata.Host)
			}
			// we now have a domain name
			preHandleFailed = false
		}
	}

	// If both trials have failed, we can do nothing but give up
	if preHandleFailed {
		if resolver.IsFakeIP(fakeIP) {
			resolver.OnFakeIPRecordMissingWithDetail(fakeIP, fmt.Sprintf("%s %s --> %s", strings.ToUpper(metadata.NetWork.String()), metadata.SourceDetail(), metadata.RemoteAddress()))
			if backoff := resolver.FakeIPMissBackoff(fakeIP); backoff > 0 {
				timer := time.NewTimer(backoff)
				<-timer.C
			}
		}
		log.Debugln("[元数据预处理] 无法为连接嗅探到域名 %s --> %s，放弃",
			metadata.SourceDetail(), metadata.RemoteAddress())
		return
	}
	if !checkLanDeviceLimit(metadata.SrcIP) {
		logLanDeviceOverLimit(metadata)
		return
	}

	peekMutex := sync.Mutex{}
	if !conn.Peeked() {
		peekMutex.Lock()
		go func() {
			defer peekMutex.Unlock()
			_ = conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
			_, _ = conn.Peek(1)
			_ = conn.SetReadDeadline(time.Time{})
		}()
	}

	proxy, rule, err := resolveMetadata(metadata)
	if err != nil {
		log.Warnln("[Metadata] Parsing failed: %s", err.Error())
		return
	}
	countProxyRequest(proxy, metadata)

	dialMetadata := metadata
	if len(metadata.Host) > 0 {
		if node, ok := resolver.DefaultHosts.Search(metadata.Host, false); ok {
			if dstIp, _ := node.RandIP(); !resolver.IsFakeIP(dstIp) {
				dialMetadata.DstIP = dstIp
				dialMetadata.DNSMode = C.DNSHosts
				dialMetadata = dialMetadata.Pure()
			}
		}
	}

	var peekBytes []byte
	var peekLen int

	ctx, cancel := context.WithTimeout(context.Background(), C.DefaultTCPTimeout)
	defer cancel()
	remoteConn, err := retry(ctx, func(ctx context.Context) (remoteConn C.Conn, err error) {
		remoteConn, err = proxy.DialContext(ctx, dialMetadata)
		if err != nil {
			return
		}

		if N.NeedHandshake(remoteConn) {
			defer func() {
				if err != nil {
					_ = remoteConn.Close()
					for _, chain := range remoteConn.Chains() {
						if chain == "REJECT" {
							err = nil
							return
						}
					}
					remoteConn = nil
				}
			}()
			peekMutex.Lock()
			defer peekMutex.Unlock()
			peekBytes, _ = conn.Peek(conn.Buffered())
			_, err = remoteConn.Write(peekBytes)
			if err != nil {
				return
			}
			if peekLen = len(peekBytes); peekLen > 0 {
				_, _ = conn.Discard(peekLen)
			}
		}
		return
	}, func(err error) {
		logMetadataErr(metadata, rule, proxy, err)
	})
	if err != nil {
		return
	}
	logMetadata(metadata, rule, remoteConn)

	remoteConn = statistic.NewTCPTracker(remoteConn, statistic.DefaultManager, metadata, rule, int64(peekLen), 0, true)
	defer func(remoteConn C.Conn) {
		_ = remoteConn.Close()
	}(remoteConn)

	_ = conn.SetReadDeadline(time.Now()) // stop unfinished peek
	peekMutex.Lock()
	defer peekMutex.Unlock()
	_ = conn.SetReadDeadline(time.Time{}) // reset
	handleSocket(conn, remoteConn)
}

func logMetadataErr(metadata *C.Metadata, rule C.Rule, proxy C.ProxyAdapter, err error) {
	if features.CMFA {
		logMetadataErrCMFA(metadata, rule, proxy, err)
		return
	}
	if rule == nil {
		log.Warnln("[%s] Dial %s %s --> %s failed: %s", strings.ToUpper(metadata.NetWork.String()), proxy.Name(), metadata.SourceDetail(), metadata.RemoteAddress(), err.Error())
	} else {
		ruleInfo := formatRuleInfo(rule, metadata)
		log.Warnln("[%s] %s --> %s --> %s, dial %s failed: %s", strings.ToUpper(metadata.NetWork.String()), metadata.SourceDetail(), metadata.RemoteAddress(), ruleInfo, proxy.Name(), err.Error())
	}
}

const (
	rejectLogCooldown       = 60 * time.Second
	rejectLogStateRetention = 10 * time.Minute
	rejectLogSweepInterval  = 30 * time.Second
	rejectLogMaxEntries     = 2048
)

type rejectLogKey struct {
	network string
	process string
	host    string
}

type rejectLogEntry struct {
	lastAt     time.Time
	suppressed int
}

type rejectLogLimiter struct {
	mu        sync.Mutex
	state     map[rejectLogKey]rejectLogEntry
	lastSweep time.Time
	nowFn     func() time.Time
}

var defaultRejectLogLimiter = rejectLogLimiter{
	state: make(map[rejectLogKey]rejectLogEntry),
}

func (l *rejectLogLimiter) now() time.Time {
	if l.nowFn != nil {
		return l.nowFn()
	}
	return time.Now()
}

func upperNetworkName(netWork C.NetWork) string {
	switch netWork {
	case C.TCP:
		return "TCP"
	case C.UDP:
		return "UDP"
	default:
		return strings.ToUpper(netWork.String())
	}
}

func isRejectChain(chains C.Chain) bool {
	if len(chains) == 0 {
		return false
	}
	switch chains[0] {
	case "REJECT", "REJECT-DROP":
		return true
	case "DIRECT", "PASS", "COMPATIBLE":
		return false
	default:
		return strings.EqualFold(chains[0], "REJECT") || strings.EqualFold(chains[0], "REJECT-DROP")
	}
}

func (l *rejectLogLimiter) allow(metadata *C.Metadata, chains C.Chain) (emitInfo bool, suppressed int) {
	if metadata == nil || !isRejectChain(chains) {
		return true, 0
	}
	host := metadata.Host
	if host == "" {
		host = metadata.RemoteAddress()
	}
	key := rejectLogKey{
		network: upperNetworkName(metadata.NetWork),
		process: metadata.Process,
		host:    host,
	}
	now := l.now()

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lastSweep.IsZero() {
		l.lastSweep = now
	} else if now.Sub(l.lastSweep) >= rejectLogSweepInterval {
		for k, v := range l.state {
			if now.Sub(v.lastAt) > rejectLogStateRetention {
				delete(l.state, k)
			}
		}
		l.lastSweep = now
	}
	entry, ok := l.state[key]
	if ok {
		if now.Sub(entry.lastAt) < rejectLogCooldown {
			entry.suppressed++
			l.state[key] = entry
			return false, 0
		}
		suppressed = entry.suppressed
		l.state[key] = rejectLogEntry{lastAt: now, suppressed: 0}
		return true, suppressed
	}
	if len(l.state) >= rejectLogMaxEntries {
		return false, 0
	}
	l.state[key] = rejectLogEntry{lastAt: now, suppressed: 0}
	return true, 0
}

func logMetadata(metadata *C.Metadata, rule C.Rule, remoteConn C.Connection) {
	chains := remoteConn.Chains()
	emitInfo, suppressed := defaultRejectLogLimiter.allow(metadata, chains)
	if !emitInfo && !log.DebugEnabled() {
		return
	}
	suffix := ""
	if suppressed > 0 {
		suffix = fmt.Sprintf(" (suppressed %d similar REJECT logs)", suppressed)
	}
	logConn := func(format string, v ...any) {
		if emitInfo {
			log.Infoln(format+suffix, v...)
		} else {
			log.Debugln(format, v...)
		}
	}

	if features.CMFA {
		logMetadataCMFAWithLogger(metadata, rule, remoteConn, logConn)
		return
	}
	// 非 CMFA：连接日志统一为「源 --> 目的 --> …」链式箭头，便于客户端解析（与 CMFA 分支风格一致）
	currentMode := Mode()
	netName := upperNetworkName(metadata.NetWork)
	switch {
	case metadata.SpecialProxy != "":
		logConn("[%s] %s --> %s --> %s", netName, metadata.SourceDetail(), metadata.RemoteAddress(), chains.String())
	case rule != nil:
		ruleInfo := formatRuleInfo(rule, metadata)
		logConn("[%s] %s --> %s --> %s --> %s", netName, metadata.SourceDetail(), metadata.RemoteAddress(), ruleInfo, chains.String())
	case currentMode == Global:
		logConn("[%s] %s --> %s --> GLOBAL", netName, metadata.SourceDetail(), metadata.RemoteAddress())
	case currentMode == Direct:
		logConn("[%s] %s --> %s --> DIRECT", netName, metadata.SourceDetail(), metadata.RemoteAddress())
	default:
		logConn("[%s] %s --> %s --> no rule matched --> %s", netName, metadata.SourceDetail(), metadata.RemoteAddress(), chains.String())
	}
}

// formatRuleInfo formats the rule information for logging
// For RULE-SET, it includes both the rule-set name and the matched internal rule detail
func formatRuleInfo(rule C.Rule, metadata *C.Metadata) string {
	ruleType := rule.RuleType().String()
	payload := rule.Payload()
	detail := metadata.RuleDetail

	if payload == "" {
		if detail != "" {
			return fmt.Sprintf("%s[%s]", ruleType, detail)
		}
		return ruleType
	}

	if detail != "" {
		return fmt.Sprintf("%s(%s)[%s]", ruleType, payload, detail)
	}
	return fmt.Sprintf("%s(%s)", ruleType, payload)
}

// logMetadataCMFA formats log for Android (CMFA), plain text only (no ANSI; logcat shows raw codes)
// Format: [TCP] 127.0.0.1:54210 --> com.android.vending --> play-fe.googleapis.com:443 --> proxy --> DOMAIN-SUFFIX,+..googleapis.com --> 🔀[🇭🇰 01]
func logMetadataCMFA(metadata *C.Metadata, rule C.Rule, remoteConn C.Connection) {
	logMetadataCMFAWithLogger(metadata, rule, remoteConn, log.Infoln)
}

func logMetadataCMFAWithLogger(metadata *C.Metadata, rule C.Rule, remoteConn C.Connection, logFn func(string, ...any)) {
	network := strings.ToUpper(metadata.NetWork.String())
	sourceAddr := metadata.SourceAddress()
	process := metadata.Process
	remoteAddr := metadata.RemoteAddress()
	chains := remoteConn.Chains().String()

	processPart := ""
	if process != "" {
		processPart = fmt.Sprintf(" --> %s", process)
	}

	currentMode := Mode()
	switch {
	case metadata.SpecialProxy != "":
		logFn("[%s] %s%s --> %s --> %s --> %s",
			network, sourceAddr, processPart, remoteAddr, metadata.SpecialProxy, chains)
	case rule != nil:
		ruleType, ruleDetail := formatRuleInfoCMFA(rule, metadata)
		ruleDetailPart := ""
		if ruleDetail != "" {
			ruleDetailPart = fmt.Sprintf(" --> %s", ruleDetail)
		}
		logFn("[%s] %s%s --> %s --> %s%s --> %s",
			network, sourceAddr, processPart, remoteAddr, ruleType, ruleDetailPart, chains)
	case currentMode == Global:
		logFn("[%s] %s%s --> %s --> global --> %s",
			network, sourceAddr, processPart, remoteAddr, chains)
	case currentMode == Direct:
		logFn("[%s] %s%s --> %s --> direct --> %s",
			network, sourceAddr, processPart, remoteAddr, chains)
	default:
		logFn("[%s] %s%s --> %s --> no match --> %s",
			network, sourceAddr, processPart, remoteAddr, chains)
	}
}

// logMetadataErrCMFA formats error log for Android (CMFA), plain text only
func logMetadataErrCMFA(metadata *C.Metadata, rule C.Rule, proxy C.ProxyAdapter, err error) {
	network := strings.ToUpper(metadata.NetWork.String())
	sourceAddr := metadata.SourceAddress()
	process := metadata.Process
	remoteAddr := metadata.RemoteAddress()
	errMsg := err.Error()

	processPart := ""
	if process != "" {
		processPart = fmt.Sprintf(" --> %s", process)
	}

	if rule == nil {
		log.Warnln("[%s] %s%s --> %s --> %s --> error: %s",
			network, sourceAddr, processPart, remoteAddr, proxy.Name(), errMsg)
	} else {
		ruleType, ruleDetail := formatRuleInfoCMFA(rule, metadata)
		ruleDetailPart := ""
		if ruleDetail != "" {
			ruleDetailPart = fmt.Sprintf(" --> %s", ruleDetail)
		}
		log.Warnln("[%s] %s%s --> %s --> %s%s --> %s --> error: %s",
			network, sourceAddr, processPart, remoteAddr, ruleType, ruleDetailPart, proxy.Name(), errMsg)
	}
}

// formatRuleInfoCMFA returns rule type and rule detail separately for CMFA logging
func formatRuleInfoCMFA(rule C.Rule, metadata *C.Metadata) (ruleType string, ruleDetail string) {
	ruleType = rule.RuleType().String()
	payload := rule.Payload()
	detail := metadata.RuleDetail

	if payload != "" {
		ruleType = fmt.Sprintf("%s(%s)", ruleType, payload)
	}

	// Return the detail (which may include the domain suffix like +..googleapis.com)
	ruleDetail = detail
	return
}

func match(metadata *C.Metadata, helper C.RuleMatchHelper) (C.Proxy, C.Rule, error) {
	currentProxies := Proxies()
	var matchedAdapter C.Proxy

	accept := func(_ C.Rule, ada string) bool {
		adapter, ok := currentProxies[ada]
		if !ok {
			return false
		}

		// parse multi-layer nesting
		passed := false
		for a := adapter; a != nil; a = a.Unwrap(metadata, false) {
			if a.Type() == C.Pass {
				passed = true
				break
			}
		}
		if passed {
			log.Debugln("%s matched the Pass rule", adapter.Name())
			return false
		}

		if metadata.NetWork == C.UDP && !adapter.SupportUDP() {
			log.Debugln("%s does not support UDP", adapter.Name())
			return false
		}

		matchedAdapter = adapter
		return true
	}

	if plan := getRulePlan(metadata); plan != nil {
		if rule, ok := plan.Match(metadata, helper, accept); ok {
			return matchedAdapter, rule, nil
		}
		return currentProxies["DIRECT"], nil, nil
	}

	for _, rule := range getRules(metadata) {
		if matched, ada := rule.Match(metadata, helper); matched && accept(rule, ada) {
			return matchedAdapter, rule, nil
		}
	}

	return currentProxies["DIRECT"], nil, nil
}

func getRulePlan(metadata *C.Metadata) *compiler.Plan {
	snap := rulesSnap.Load()
	if snap == nil {
		return nil
	}
	if sr, ok := snap.subRulesPlans[metadata.SpecialRules]; ok {
		log.Debugln("[Rules] Using rule set %s", metadata.SpecialRules)
		return sr
	}
	log.Debugln("[Rules] Using default rules")
	return snap.rulesPlan
}

func getRules(metadata *C.Metadata) []C.Rule {
	snap := rulesSnap.Load()
	if snap == nil {
		return nil
	}
	if sr, ok := snap.subRules[metadata.SpecialRules]; ok {
		log.Debugln("[Rules] Using rule set %s", metadata.SpecialRules)
		return sr
	} else {
		log.Debugln("[Rules] Using default rules")
		return snap.rules
	}
}

func shouldStopRetry(err error) bool {
	if errors.Is(err, resolver.ErrIPNotFound) {
		return true
	}
	if errors.Is(err, resolver.ErrIPVersion) {
		return true
	}
	if errors.Is(err, resolver.ErrIPv6Disabled) {
		return true
	}
	if errors.Is(err, loopback.ErrReject) {
		return true
	}
	return false
}

func retry[T any](ctx context.Context, ft func(context.Context) (T, error), fe func(err error)) (t T, err error) {
	s := slowdown.New()
	for i := 0; i < 10; i++ {
		t, err = ft(ctx)
		if err != nil {
			if fe != nil {
				fe(err)
			}
			if shouldStopRetry(err) {
				return
			}
			if s.Wait(ctx) == nil {
				continue
			} else {
				return
			}
		} else {
			break
		}
	}
	return
}
