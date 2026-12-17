package tunnel

import (
	"context"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/nat"
	C "github.com/metacubex/mihomo/constant"
	RC "github.com/metacubex/mihomo/rules/common"
	RW "github.com/metacubex/mihomo/rules/wrapper"
)

type mockCounterProxy struct {
	name    string
	count   atomic.Int64
	next    C.Proxy
	counted bool
}

func (p *mockCounterProxy) Name() string                      { return p.name }
func (p *mockCounterProxy) Type() C.AdapterType               { return C.Direct }
func (p *mockCounterProxy) Addr() string                      { return "" }
func (p *mockCounterProxy) SupportUDP() bool                  { return true }
func (p *mockCounterProxy) ProxyInfo() C.ProxyInfo            { return C.ProxyInfo{} }
func (p *mockCounterProxy) MarshalJSON() ([]byte, error)      { return []byte(`{}`), nil }
func (p *mockCounterProxy) DialContext(context.Context, *C.Metadata) (C.Conn, error) {
	return nil, nil
}
func (p *mockCounterProxy) ListenPacketContext(context.Context, *C.Metadata) (C.PacketConn, error) {
	return nil, nil
}
func (p *mockCounterProxy) SupportUOT() bool                  { return false }
func (p *mockCounterProxy) IsL3Protocol(*C.Metadata) bool     { return false }
func (p *mockCounterProxy) Unwrap(*C.Metadata, bool) C.Proxy  { return p.next }
func (p *mockCounterProxy) Close() error                      { return nil }
func (p *mockCounterProxy) Adapter() C.ProxyAdapter           { return p }
func (p *mockCounterProxy) AliveForTestUrl(string) bool       { return true }
func (p *mockCounterProxy) DelayHistory() []C.DelayHistory    { return nil }
func (p *mockCounterProxy) ExtraDelayHistories() map[string]C.ProxyState {
	return nil
}
func (p *mockCounterProxy) LastDelayForTestUrl(string) uint16 { return 0 }
func (p *mockCounterProxy) URLTest(context.Context, string, utils.IntRanges[uint16]) (uint16, error) {
	return 0, nil
}
func (p *mockCounterProxy) CountRequest(*C.Metadata) {
	if p.counted {
		p.count.Add(1)
	}
}

func buildProxyChain(hops int) ([]*mockCounterProxy, C.Proxy) {
	nodes := make([]*mockCounterProxy, hops)
	for i := 0; i < hops; i++ {
		nodes[i] = &mockCounterProxy{
			name:    string(rune('A' + i)),
			counted: true,
		}
	}
	for i := 0; i < hops-1; i++ {
		nodes[i].next = nodes[i+1]
	}
	return nodes, nodes[0]
}

func BenchmarkCountProxyRequest(b *testing.B) {
	meta := &C.Metadata{Host: "example.com", DstPort: 443}
	for _, hops := range []int{1, 3, 6} {
		b.Run(string(rune('0'+hops))+"Hops", func(b *testing.B) {
			_, head := buildProxyChain(hops)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				countProxyRequest(head, meta)
			}
		})
	}
}

func TestCountProxyRequestChainsAndCycle(t *testing.T) {
	meta := &C.Metadata{Host: "example.com", DstPort: 443}
	// nil proxy (0 hops) must be a safe no-op.
	countProxyRequest(nil, meta)

	for _, hops := range []int{1, 3, 6, 8, 10} {
		nodes, head := buildProxyChain(hops)
		countProxyRequest(head, meta)
		for _, n := range nodes {
			if got := n.count.Load(); got != 1 {
				t.Fatalf("hops=%d node=%s count=%d, want 1", hops, n.name, got)
			}
		}
	}

	// Cycle: A -> B -> A must terminate and count each node once.
	a := &mockCounterProxy{name: "A", counted: true}
	bNode := &mockCounterProxy{name: "B", counted: true}
	a.next = bNode
	bNode.next = a
	countProxyRequest(a, meta)
	if a.count.Load() != 1 || bNode.count.Load() != 1 {
		t.Fatalf("cycle count = (%d, %d), want (1, 1)", a.count.Load(), bNode.count.Load())
	}

	// Long chain (>8 hops) with cycle back to index 3 must terminate and count each node once.
	longNodes, longHead := buildProxyChain(10)
	longNodes[9].next = longNodes[3]
	countProxyRequest(longHead, meta)
	for i, n := range longNodes {
		if got := n.count.Load(); got != 1 {
			t.Fatalf("long cycle node[%d]=%s count=%d, want 1", i, n.name, got)
		}
	}
}

func BenchmarkSnifferSnapshotRead(b *testing.B) {
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = IsSniffing()
		}
	})
}

type mockBenchUDPPacket struct {
	payload []byte
	lastWB  net.Addr
}

func (p *mockBenchUDPPacket) Data() []byte { return p.payload }
func (p *mockBenchUDPPacket) WriteBack(b []byte, addr net.Addr) (int, error) {
	p.lastWB = addr
	return len(b), nil
}
func (p *mockBenchUDPPacket) Drop() {}
func (p *mockBenchUDPPacket) LocalAddr() net.Addr {
	return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 50000}
}

type mockBenchPacketConn struct {
	deadlineCalls atomic.Int64
	writeCalls    atomic.Int64
	lastWriteAddr net.Addr
	readLimit     int
	readIdx       int
	readAddr      *net.UDPAddr
	readPayload   []byte
}

func (c *mockBenchPacketConn) ReadFrom([]byte) (int, net.Addr, error) { return 0, nil, io.EOF }
func (c *mockBenchPacketConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	c.writeCalls.Add(1)
	c.lastWriteAddr = addr
	return len(b), nil
}
func (c *mockBenchPacketConn) Close() error                       { return nil }
func (c *mockBenchPacketConn) LocalAddr() net.Addr                { return &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 10000} }
func (c *mockBenchPacketConn) SetDeadline(time.Time) error        { return nil }
func (c *mockBenchPacketConn) SetWriteDeadline(time.Time) error   { return nil }
func (c *mockBenchPacketConn) SetReadDeadline(time.Time) error {
	c.deadlineCalls.Add(1)
	return nil
}
func (c *mockBenchPacketConn) WaitReadFrom() ([]byte, func(), net.Addr, error) {
	if c.readIdx >= c.readLimit {
		return nil, nil, nil, io.EOF
	}
	c.readIdx++
	return c.readPayload, nil, c.readAddr, nil
}
func (c *mockBenchPacketConn) Chains() C.Chain                     { return nil }
func (c *mockBenchPacketConn) ProviderChains() C.Chain             { return nil }
func (c *mockBenchPacketConn) AppendToChains(C.ProxyAdapter)       {}
func (c *mockBenchPacketConn) RemoteDestination() string           { return "" }
func (c *mockBenchPacketConn) ResolveUDP(context.Context, *C.Metadata) error {
	return nil
}

func BenchmarkUDPPacketSenderHotPath(b *testing.B) {
	sender := newPacketSender().(*packetSender)
	defer sender.Close()

	originIP := netip.MustParseAddr("198.18.0.5")
	targetIP := netip.MustParseAddr("1.1.1.1")
	originMeta := &C.Metadata{NetWork: C.UDP, Host: "dns.google", DstIP: originIP, DstPort: 53}
	targetMeta := &C.Metadata{NetWork: C.UDP, DstIP: targetIP, DstPort: 53}
	sender.AddMapping(originMeta, targetMeta)

	pc := &mockBenchPacketConn{}
	pkt := &mockBenchUDPPacket{payload: []byte("udp-payload")}
	adapter := C.NewPacketAdapter(pkt, originMeta)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sender.processPacket(pc, adapter)
	}
}

func BenchmarkUDPToLocalHotPath(b *testing.B) {
	const batch = 1000
	originIP := netip.MustParseAddr("198.18.0.5")
	targetIP := netip.MustParseAddr("8.8.8.8")

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		key := "bench-udp-local"
		sender := newPacketSender().(*packetSender)
		originMeta := &C.Metadata{NetWork: C.UDP, DstIP: originIP, DstPort: 53}
		targetMeta := &C.Metadata{NetWork: C.UDP, DstIP: targetIP, DstPort: 53}
		sender.AddMapping(originMeta, targetMeta)

		wb := nat.NewWriteBackProxy(&mockBenchUDPPacket{})
		pc := &mockBenchPacketConn{
			readLimit:   batch,
			readAddr:    &net.UDPAddr{IP: net.IPv4(8, 8, 8, 8), Port: 53},
			readPayload: []byte("resp"),
		}
		handleUDPToLocal(wb, pc, sender, key, netip.AddrPortFrom(targetIP, 53))
	}
}

type mockWrappedPacketSender struct {
	C.PacketSender
}

func (w *mockWrappedPacketSender) Upstream() any {
	return w.PacketSender
}

func TestUDPPacketSenderMultiTargetAndNAT(t *testing.T) {
	oldTimeout := udpTimeout
	udpTimeout = 80 * time.Millisecond
	defer func() { udpTimeout = oldTimeout }()

	sender := newPacketSender().(*packetSender)
	defer sender.Close()

	origin1 := &C.Metadata{NetWork: C.UDP, DstIP: netip.MustParseAddr("198.18.0.10"), DstPort: 53}
	target1 := &C.Metadata{NetWork: C.UDP, DstIP: netip.MustParseAddr("1.1.1.1"), DstPort: 53}
	origin1Port2 := &C.Metadata{NetWork: C.UDP, DstIP: netip.MustParseAddr("198.18.0.10"), DstPort: 853}
	originHostSameIP := &C.Metadata{NetWork: C.UDP, Host: "alt.dns.example", DstIP: netip.MustParseAddr("198.18.0.10"), DstPort: 53}
	targetHostSameIP := &C.Metadata{NetWork: C.UDP, DstIP: netip.MustParseAddr("9.9.9.9"), DstPort: 53}
	origin2 := &C.Metadata{NetWork: C.UDP, DstIP: netip.MustParseAddr("198.18.0.11"), DstPort: 443}
	target2 := &C.Metadata{NetWork: C.UDP, DstIP: netip.MustParseAddr("8.8.8.8"), DstPort: 443}
	sender.AddMapping(origin1, target1)
	sender.AddMapping(originHostSameIP, targetHostSameIP)
	sender.AddMapping(origin2, target2)

	pc := &mockBenchPacketConn{}
	pkt1 := &mockBenchUDPPacket{payload: []byte("p1")}
	pkt2 := &mockBenchUDPPacket{payload: []byte("p2")}

	// Alternating IP, port-only changes, and Host vs IP sharing the same DstIP must resolve distinctly.
	sender.processPacket(pc, C.NewPacketAdapter(pkt1, origin1))
	if got := pc.lastWriteAddr.(*net.UDPAddr).String(); got != "1.1.1.1:53" {
		t.Fatalf("target1 = %s, want 1.1.1.1:53", got)
	}
	sender.processPacket(pc, C.NewPacketAdapter(pkt1, origin1Port2))
	if got := pc.lastWriteAddr.(*net.UDPAddr).String(); got != "1.1.1.1:853" {
		t.Fatalf("origin1Port2 = %s, want 1.1.1.1:853", got)
	}
	sender.processPacket(pc, C.NewPacketAdapter(pkt1, originHostSameIP))
	if got := pc.lastWriteAddr.(*net.UDPAddr).String(); got != "9.9.9.9:53" {
		t.Fatalf("originHostSameIP = %s, want 9.9.9.9:53", got)
	}
	sender.processPacket(pc, C.NewPacketAdapter(pkt2, origin2))
	if got := pc.lastWriteAddr.(*net.UDPAddr).String(); got != "8.8.8.8:443" {
		t.Fatalf("target2 = %s, want 8.8.8.8:443", got)
	}

	// Short udpTimeout must still trigger deadline refresh over time.
	beforeCalls := pc.deadlineCalls.Load()
	time.Sleep(30 * time.Millisecond)
	sender.processPacket(pc, C.NewPacketAdapter(pkt1, origin1))
	if pc.deadlineCalls.Load() <= beforeCalls {
		t.Fatalf("expected deadline refresh after 30ms with 80ms timeout, calls=%d -> %d", beforeCalls, pc.deadlineCalls.Load())
	}

	// Verify NAT restoration on handleUDPToLocal, including wrapped Upstream() sender.
	wbPkt := &mockBenchUDPPacket{}
	wb := nat.NewWriteBackProxy(wbPkt)
	innerSender := newPacketSenderWithMapping(origin1, target1).(*packetSender)
	wrappedSender := &mockWrappedPacketSender{PacketSender: innerSender}
	localPC := &mockBenchPacketConn{
		readLimit:   2,
		readAddr:    &net.UDPAddr{IP: net.IPv4(1, 1, 1, 1), Port: 53},
		readPayload: []byte("reply"),
	}
	handleUDPToLocal(wb, localPC, wrappedSender, "test-nat-key", netip.AddrPortFrom(target1.DstIP, 53))
	if got := wbPkt.lastWB.(*net.UDPAddr).String(); got != "198.18.0.10:53" {
		t.Fatalf("restored wrapped addr = %s, want 198.18.0.10:53", got)
	}
	if got := innerSender.lastDeadlineNano.Load(); got == 0 {
		t.Fatalf("expected wrapped sender to share packetSender.lastDeadlineNano")
	}

	// Verify IPv4-in-IPv6 unmap and Zone preservation on unmapped fallback.
	v4InV6PC := &mockBenchPacketConn{
		readLimit:   1,
		readAddr:    &net.UDPAddr{IP: net.ParseIP("::ffff:1.1.1.1"), Port: 53},
		readPayload: []byte("v4inv6"),
	}
	handleUDPToLocal(wb, v4InV6PC, newPacketSenderWithMapping(origin1, target1), "test-v4inv6-key", netip.AddrPortFrom(target1.DstIP, 53))
	if got := wbPkt.lastWB.(*net.UDPAddr).String(); got != "198.18.0.10:53" {
		t.Fatalf("restored ::ffff:1.1.1.1 addr = %s, want 198.18.0.10:53", got)
	}

	zonedAddr := &net.UDPAddr{IP: net.ParseIP("fe80::1"), Port: 5353, Zone: "eth0"}
	zonedPC := &mockBenchPacketConn{
		readLimit:   1,
		readAddr:    zonedAddr,
		readPayload: []byte("zoned"),
	}
	handleUDPToLocal(wb, zonedPC, newPacketSender(), "test-zone-key", netip.MustParseAddrPort("[fe80::1]:5353"))
	if got := wbPkt.lastWB.(*net.UDPAddr).Zone; got != "eth0" {
		t.Fatalf("unmapped zoned addr lost Zone = %q, want eth0", got)
	}

	// Concurrent refreshUDPReadDeadline calls and udpTimeout <= 0 must be race-free and safe.
	udpTimeout = 0
	zeroPC := &mockBenchPacketConn{}
	var zeroDeadline atomic.Int64
	refreshUDPReadDeadline(zeroPC, &zeroDeadline)
	if calls := zeroPC.deadlineCalls.Load(); calls != 0 {
		t.Fatalf("udpTimeout=0 triggered %d SetReadDeadline calls, want 0", calls)
	}

	udpTimeout = 10 * time.Second
	concSender := newPacketSender().(*packetSender)
	defer concSender.Close()
	concPC := &mockBenchPacketConn{}
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				refreshUDPReadDeadline(concPC, &concSender.lastDeadlineNano)
			}
		}()
	}
	wg.Wait()
	if calls := concPC.deadlineCalls.Load(); calls < 1 || calls > 2 {
		t.Fatalf("concurrent 10s-timeout refresh calls = %d, want [1,2]", calls)
	}
}

func TestUDPPacketSenderDeadlineThrottle(t *testing.T) {
	oldTimeout := udpTimeout
	udpTimeout = 10 * time.Second
	defer func() { udpTimeout = oldTimeout }()

	sender := newPacketSender().(*packetSender)
	defer sender.Close()

	origin := &C.Metadata{NetWork: C.UDP, Host: "dns.google", DstIP: netip.MustParseAddr("198.18.0.5"), DstPort: 53}
	target := &C.Metadata{NetWork: C.UDP, DstIP: netip.MustParseAddr("1.1.1.1"), DstPort: 53}
	sender.AddMapping(origin, target)

	pc := &mockBenchPacketConn{}
	pkt := &mockBenchUDPPacket{payload: []byte("burst")}
	adapter := C.NewPacketAdapter(pkt, origin)
	for i := 0; i < 500; i++ {
		sender.processPacket(pc, adapter)
	}
	if calls := pc.deadlineCalls.Load(); calls < 1 || calls > 2 {
		t.Fatalf("500 burst packets triggered %d SetReadDeadline calls, want throttled [1,2]", calls)
	}
}

type mockTypeProxy struct {
	*mockCounterProxy
	typ        C.AdapterType
	supportUDP bool
}

func (p *mockTypeProxy) Type() C.AdapterType { return p.typ }
func (p *mockTypeProxy) SupportUDP() bool      { return p.supportUDP }
func (p *mockTypeProxy) Adapter() C.ProxyAdapter {
	return p
}

func TestTunnelMatchCompiledEquivalence(t *testing.T) {
	oldProxies := Proxies()
	oldProviders := Providers()
	oldRules := Rules()
	var oldSubRules map[string][]C.Rule
	if snap := rulesSnap.Load(); snap != nil {
		oldSubRules = snap.subRules
	}
	oldRuleProviders := RuleProviders()
	defer func() {
		UpdateProxies(oldProxies, oldProviders)
		UpdateRules(oldRules, oldSubRules, oldRuleProviders)
	}()

	passProxy := &mockTypeProxy{mockCounterProxy: &mockCounterProxy{name: "PASS_GRP"}, typ: C.Pass, supportUDP: true}
	tcpOnlyProxy := &mockTypeProxy{mockCounterProxy: &mockCounterProxy{name: "TCP_ONLY"}, typ: C.Shadowsocks, supportUDP: false}
	proxyOut := &mockTypeProxy{mockCounterProxy: &mockCounterProxy{name: "PROXY"}, typ: C.Shadowsocks, supportUDP: true}
	directOut := &mockTypeProxy{mockCounterProxy: &mockCounterProxy{name: "DIRECT"}, typ: C.Direct, supportUDP: true}

	UpdateProxies(map[string]C.Proxy{
		"PASS_GRP": passProxy,
		"TCP_ONLY": tcpOnlyProxy,
		"PROXY":    proxyOut,
		"DIRECT":   directOut,
	}, nil)

	mainRules := []C.Rule{
		RC.NewDomain("a.example.com", "PASS_GRP"),
		RC.NewDomainSuffix("example.com", "TCP_ONLY"),
		RC.NewDomainKeyword("example", "PROXY"),
		RC.NewDomain("fallback.example.org", "DIRECT"),
	}
	subRulesMap := map[string][]C.Rule{
		"SUB1": {
			RC.NewDomain("sub.test.com", "PROXY"),
			RC.NewDomainSuffix("test.com", "DIRECT"),
			RC.NewDomainKeyword("subkw", "PROXY"),
			RC.NewDomain("last.test.com", "PROXY"),
		},
		"EMPTY_SUB": {},
	}
	UpdateRules(mainRules, subRulesMap, nil)

	// tunnel.Rules() must remain the original slice intact for /rules API.
	if got := Rules(); len(got) != len(mainRules) {
		t.Fatalf("Rules() len = %d, want %d", len(got), len(mainRules))
	}

	// UDP to a.example.com: PASS_GRP passes -> TCP_ONLY rejects UDP -> keyword PROXY matches.
	p, r, err := match(&C.Metadata{NetWork: C.UDP, Host: "A.Example.COM"}, C.RuleMatchHelper{})
	if err != nil || p.Name() != "PROXY" || r.RuleType() != C.DomainKeyword {
		t.Fatalf("UDP match = (%v, %v, %v), want (PROXY, DomainKeyword)", p, r, err)
	}

	// TCP to a.example.com: PASS_GRP passes -> TCP_ONLY matches.
	p, r, err = match(&C.Metadata{NetWork: C.TCP, Host: "a.example.com"}, C.RuleMatchHelper{})
	if err != nil || p.Name() != "TCP_ONLY" || r.RuleType() != C.DomainSuffix {
		t.Fatalf("TCP match = (%v, %v, %v), want (TCP_ONLY, DomainSuffix)", p, r, err)
	}

	// Sub-rule routing must use compiled sub-rule plan.
	p, r, err = match(&C.Metadata{NetWork: C.TCP, Host: "sub.test.com", SpecialRules: "SUB1"}, C.RuleMatchHelper{})
	if err != nil || p.Name() != "PROXY" || r.RuleType() != C.Domain {
		t.Fatalf("sub-rule match = (%v, %v, %v), want (PROXY, Domain)", p, r, err)
	}

	// Empty sub-rule set must match nothing and fall back to DIRECT (same as linear getRules).
	p, r, err = match(&C.Metadata{NetWork: C.TCP, Host: "a.example.com", SpecialRules: "EMPTY_SUB"}, C.RuleMatchHelper{})
	if err != nil || p.Name() != "DIRECT" || r != nil {
		t.Fatalf("empty sub-rule match = (%v, %v, %v), want (DIRECT, nil)", p, r, err)
	}

	// Top-level RuleWrapper disable & HitCount integration through tunnel.match.
	w0 := RW.NewRuleWrapper(RC.NewDomain("wrapped.example.com", "PROXY"))
	w1 := RW.NewRuleWrapper(RC.NewDomainSuffix("example.com", "DIRECT"))
	w2 := RW.NewRuleWrapper(RC.NewDomainKeyword("wrapped", "PROXY"))
	w3 := RW.NewRuleWrapper(RC.NewDomain("other.example.net", "PROXY"))
	UpdateRules([]C.Rule{w0, w1, w2, w3}, nil, nil)

	p, _, err = match(&C.Metadata{NetWork: C.TCP, Host: "wrapped.example.com"}, C.RuleMatchHelper{})
	if err != nil || p.Name() != "PROXY" || w0.HitCount() != 1 {
		t.Fatalf("wrapped match = (%v, %v), hit0=%d", p, err, w0.HitCount())
	}
	w0.SetDisabled(true)
	p, _, err = match(&C.Metadata{NetWork: C.TCP, Host: "wrapped.example.com"}, C.RuleMatchHelper{})
	if err != nil || p.Name() != "DIRECT" || w1.HitCount() != 1 {
		t.Fatalf("wrapped disabled match = (%v, %v), hit1=%d", p, err, w1.HitCount())
	}
}

func newPacketSenderWithMapping(origin, target *C.Metadata) C.PacketSender {
	s := newPacketSender().(*packetSender)
	s.AddMapping(origin, target)
	return s
}
