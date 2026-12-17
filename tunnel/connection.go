package tunnel

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

type readDeadlineState interface {
	readDeadlineNano() *atomic.Int64
}

type mappedOriginRestorer interface {
	restoreReadFromMapped(addr netip.Addr) (netip.Addr, bool)
}

type packetSenderUpstream interface {
	Upstream() any
}

func unwrapPacketSender(sender C.PacketSender) C.PacketSender {
	for i := 0; i < 8 && sender != nil; i++ {
		u, ok := sender.(packetSenderUpstream)
		if !ok {
			break
		}
		next, ok := u.Upstream().(C.PacketSender)
		if !ok || next == nil || next == sender {
			break
		}
		sender = next
	}
	return sender
}

type packetSender struct {
	ctx    context.Context
	cancel context.CancelFunc
	ch     chan C.PacketAdapter

	lastDeadlineNano atomic.Int64

	// single-target fast path owned exclusively by Process goroutine
	lastOriginHost string
	lastOriginIP   netip.Addr
	lastDstPort    uint16
	lastUDPAddr    *net.UDPAddr

	// destination NAT mapping
	originIPToTarget   map[netip.Addr]netip.Addr
	originHostToTarget map[string]netip.Addr
	targetToOrigin     map[netip.Addr]netip.Addr
	mappingMutex       sync.RWMutex
}

// newPacketSender return a chan based C.PacketSender
// It ensures that packets can be sent sequentially and without blocking
func newPacketSender() C.PacketSender {
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan C.PacketAdapter, senderCapacity)
	return &packetSender{
		ctx:    ctx,
		cancel: cancel,
		ch:     ch,
	}
}

func (s *packetSender) readDeadlineNano() *atomic.Int64 {
	return &s.lastDeadlineNano
}

func (s *packetSender) AddMapping(originMetadata *C.Metadata, metadata *C.Metadata) {
	s.mappingMutex.Lock()
	defer s.mappingMutex.Unlock()
	originAddr := originMetadata.DstIP
	targetAddr := metadata.DstIP
	if originMetadata.Host == "" {
		if s.originIPToTarget == nil {
			s.originIPToTarget = make(map[netip.Addr]netip.Addr, 1)
		}
		if addr := s.originIPToTarget[originAddr]; !addr.IsValid() {
			s.originIPToTarget[originAddr] = targetAddr
		}
	} else {
		if s.originHostToTarget == nil {
			s.originHostToTarget = make(map[string]netip.Addr, 1)
		}
		originKey := originMetadata.Host
		if addr := s.originHostToTarget[originKey]; !addr.IsValid() { // overwrite only if the record is illegal
			s.originHostToTarget[originKey] = targetAddr
		}
	}
	if s.targetToOrigin == nil {
		s.targetToOrigin = make(map[netip.Addr]netip.Addr, 1)
	}
	if addr := s.targetToOrigin[targetAddr]; !addr.IsValid() { // overwrite only if the record is illegal
		s.targetToOrigin[targetAddr] = originAddr
	}
}

func (s *packetSender) RestoreReadFrom(addr netip.Addr) netip.Addr {
	originAddr, mapped := s.restoreReadFromMapped(addr)
	if mapped {
		return originAddr
	}
	return addr
}

func (s *packetSender) restoreReadFromMapped(addr netip.Addr) (netip.Addr, bool) {
	s.mappingMutex.RLock()
	originAddr := s.targetToOrigin[addr]
	s.mappingMutex.RUnlock()
	if originAddr.IsValid() {
		return originAddr, true
	}
	return addr, false
}

func (s *packetSender) processPacket(pc C.PacketConn, packet C.PacketAdapter) {
	defer packet.Drop()
	metadata := packet.Metadata()
	originHost := metadata.Host
	originIP := metadata.DstIP
	originPort := metadata.DstPort

	var addr *net.UDPAddr
	if s.lastUDPAddr != nil && originPort == s.lastDstPort &&
		((originHost == "" && s.lastOriginHost == "" && originIP == s.lastOriginIP) ||
			(originHost != "" && originHost == s.lastOriginHost)) {
		addr = s.lastUDPAddr
	} else {
		s.mappingMutex.RLock()
		var targetAddr netip.Addr
		if originHost == "" {
			targetAddr = s.originIPToTarget[originIP]
		} else {
			targetAddr = s.originHostToTarget[originHost]
		}
		s.mappingMutex.RUnlock()

		if targetAddr.IsValid() {
			addr = net.UDPAddrFromAddrPort(netip.AddrPortFrom(targetAddr, originPort))
		}

		if addr == nil {
			originMetadata := metadata  // save origin metadata
			metadata = metadata.Clone() // don't modify PacketAdapter's metadata

			if err := preHandleMetadata(metadata); err != nil {
				log.Debugln("[UDP] Metadata preprocessing failed: %s", err)
				return
			}
			metadata = metadata.Pure()
			if metadata.Host != "" {
				// TODO: ResolveUDP may take a long time to block the Process loop
				//       but we want keep sequence sending so can't open a new goroutine
				if err := pc.ResolveUDP(s.ctx, metadata); err != nil {
					log.Warnln("[UDP] 解析 IP 失败: %s", err)
					return
				}
			}

			if !metadata.DstIP.IsValid() {
				log.Warnln("[UDP] Destination ip not valid: %#v", metadata)
				return
			}
			s.AddMapping(originMetadata, metadata)
			addr = metadata.UDPAddr()
		}

		if originHost == "" {
			s.lastOriginHost = ""
			s.lastOriginIP = originIP
		} else {
			s.lastOriginHost = originHost
			s.lastOriginIP = netip.Addr{}
		}
		s.lastDstPort = originPort
		s.lastUDPAddr = addr
	}

	_ = handleUDPToRemote(packet, pc, addr, &s.lastDeadlineNano)
}

func (s *packetSender) Process(pc C.PacketConn, proxy C.WriteBackProxy) {
	for {
		select {
		case <-s.ctx.Done():
			return // sender closed
		case packet := <-s.ch:
			if proxy != nil {
				proxy.UpdateWriteBack(packet)
			}
			s.processPacket(pc, packet)
		}
	}
}

func (s *packetSender) dropAll() {
	for {
		select {
		case data := <-s.ch:
			data.Drop() // drop all data still in chan
		default:
			return // no data, exit goroutine
		}
	}
}

func (s *packetSender) Send(packet C.PacketAdapter) {
	select {
	case <-s.ctx.Done():
		packet.Drop() // sender closed before Send()
		return
	default:
	}

	select {
	case s.ch <- packet:
		// put ok, so don't drop packet, will process by other side of chan
	case <-s.ctx.Done():
		packet.Drop() // sender closed when putting data to chan
	default:
		packet.Drop() // chan is full
	}
}

func (s *packetSender) Close() {
	s.cancel()
	s.dropAll()
}

func (s *packetSender) DoSniff(metadata *C.Metadata) error { return nil }

func refreshUDPReadDeadline(pc C.PacketConn, lastNano *atomic.Int64) {
	timeout := udpTimeout
	if timeout <= 0 {
		return
	}
	interval := time.Second
	if quarter := timeout / 4; quarter < interval {
		interval = quarter
	}
	now := time.Now()
	nowNano := now.UnixNano()
	last := lastNano.Load()
	if last == 0 || nowNano-last >= interval.Nanoseconds() {
		if lastNano.CompareAndSwap(last, nowNano) {
			_ = pc.SetReadDeadline(now.Add(timeout))
		}
	}
}

func handleUDPToRemote(packet C.UDPPacket, pc C.PacketConn, addr *net.UDPAddr, lastDeadlineNano *atomic.Int64) error {
	if addr == nil {
		return errors.New("udp addr invalid")
	}

	if _, err := pc.WriteTo(packet.Data(), addr); err != nil {
		return err
	}
	refreshUDPReadDeadline(pc, lastDeadlineNano)

	return nil
}

func handleUDPToLocal(writeBack C.WriteBack, pc C.PacketConn, sender C.PacketSender, key string, oAddrPort netip.AddrPort) {
	defer func() {
		sender.Close()
		_ = pc.Close()
		closeAllLocalCoon(key)
		natTable.Delete(key)
	}()

	var fallbackDeadline atomic.Int64
	deadlineState := &fallbackDeadline
	innerSender := unwrapPacketSender(sender)
	if ds, ok := innerSender.(readDeadlineState); ok {
		deadlineState = ds.readDeadlineNano()
	}
	mapper, _ := innerSender.(mappedOriginRestorer)
	var lastRawAddrPort netip.AddrPort
	var lastRestoredUDPAddr *net.UDPAddr

	for {
		refreshUDPReadDeadline(pc, deadlineState)
		data, put, from, err := pc.WaitReadFrom()
		if err != nil {
			return
		}

		fromUDPAddr, isUDPAddr := from.(*net.UDPAddr)
		if !isUDPAddr {
			fromUDPAddr = net.UDPAddrFromAddrPort(oAddrPort) // oAddrPort was Unmapped
			log.Warnln("服务端返回 [%T](%s) 非 *net.UDPAddr，已强制替换为 (%s)，可能由服务端实现错误导致", from, from, oAddrPort)
		} else if fromUDPAddr == nil {
			fromUDPAddr = net.UDPAddrFromAddrPort(oAddrPort) // oAddrPort was Unmapped
			log.Warnln("服务端返回 nil *net.UDPAddr，已强制替换为 (%s)，可能由服务端实现错误导致", oAddrPort)
		}

		fromAddrPort := fromUDPAddr.AddrPort()
		if lastRestoredUDPAddr != nil && fromAddrPort == lastRawAddrPort {
			_, err = writeBack.WriteBack(data, lastRestoredUDPAddr)
		} else {
			rawAddr := fromAddrPort.Addr()
			fromAddr := rawAddr.Unmap()
			var mapped bool
			if mapper != nil {
				fromAddr, mapped = mapper.restoreReadFromMapped(fromAddr)
			} else {
				fromAddr = sender.RestoreReadFrom(fromAddr)
			}
			fromAddr = fromAddr.Unmap()

			var wbAddr *net.UDPAddr
			if fromAddr == rawAddr && fromUDPAddr.Zone == "" {
				wbAddr = fromUDPAddr
			} else {
				restoredAddrPort := netip.AddrPortFrom(fromAddr, fromAddrPort.Port())
				wbAddr = net.UDPAddrFromAddrPort(restoredAddrPort)
			}
			if mapped {
				lastRawAddrPort = fromAddrPort
				lastRestoredUDPAddr = wbAddr
			}
			_, err = writeBack.WriteBack(data, wbAddr)
		}
		if put != nil {
			put()
		}
		if err != nil {
			return
		}
	}
}

func closeAllLocalCoon(lAddr string) {
	natTable.RangeForLocalConn(lAddr, func(key string, value *net.UDPConn) bool {
		conn := value

		conn.Close()
		log.Debugln("正在关闭 TProxy 本地连接… lAddr=%s rAddr=%s", lAddr, key)
		return true
	})
}

func handleSocket(inbound, outbound net.Conn) {
	N.Relay(inbound, outbound)
}
