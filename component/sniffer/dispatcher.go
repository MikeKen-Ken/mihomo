package sniffer

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sort"
	"time"

	E "github.com/metacubex/sing/common/exceptions"
	"github.com/metacubex/sing/common/metadata"

	"github.com/metacubex/mihomo/common/lru"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/constant/sniffer"
	"github.com/metacubex/mihomo/log"
)

var (
	ErrorUnsupportedSniffer = errors.New("unsupported sniffer")
	ErrorSniffFailed        = errors.New("all sniffer failed")
	ErrNoClue               = errors.New("not enough information for making a decision")
)

type snifferEntry struct {
	sniffer sniffer.Sniffer
	config  SnifferConfig
}

type Dispatcher struct {
	enable          bool
	sniffers        []snifferEntry
	forceDomain     []C.DomainMatcher
	skipSrcAddress  []C.IpMatcher
	skipDstAddress  []C.IpMatcher
	skipDomain      []C.DomainMatcher
	skipList        *lru.LruCache[netip.AddrPort, uint8]
	forceDnsMapping bool
	parsePureIp     bool
}

func (sd *Dispatcher) shouldOverride(metadata *C.Metadata) bool {
	override, _, _ := sd.shouldOverrideWith(metadata, resolver.IsFakeIP(metadata.DstIP))
	return override
}

func (sd *Dispatcher) shouldOverrideWith(metadata *C.Metadata, isFakeIP bool) (override bool, forceChecked bool, forceSniff bool) {
	if !isFakeIP {
		for _, matcher := range sd.skipDstAddress {
			if matcher.MatchIp(metadata.DstIP) {
				return false, false, false
			}
		}
	}
	for _, matcher := range sd.skipSrcAddress {
		if matcher.MatchIp(metadata.SrcIP) {
			return false, false, false
		}
	}
	if isFakeIP && metadata.Host == "" {
		return true, false, false
	}
	if metadata.Host == "" && sd.parsePureIp {
		return true, false, false
	}
	if metadata.DNSMode == C.DNSMapping && sd.forceDnsMapping {
		return true, false, false
	}
	forceSniff = sd.forceSniff(metadata)
	return forceSniff, true, forceSniff
}

func (sd *Dispatcher) forceSniff(metadata *C.Metadata) bool {
	for _, matcher := range sd.forceDomain {
		if matcher.MatchDomain(metadata.Host) {
			return true
		}
	}
	return false
}

// UDPSniff is called when a UDP NAT is created and passed the first initialization packet.
// It may return a wrapped packetSender if the sniffer process needs to wait for multiple packets.
// This function must be non-blocking, and any blocking operations should be done in the wrapped packetSender.
func (sd *Dispatcher) UDPSniff(packet C.PacketAdapter, packetSender C.PacketSender) C.PacketSender {
	metadata := packet.Metadata()
	if sd.shouldOverride(metadata) {
		for _, entry := range sd.sniffers {
			current := entry.sniffer
			config := entry.config
			if current.SupportNetwork() == C.UDP || current.SupportNetwork() == C.ALLNet {
				inWhitelist := current.SupportPort(metadata.DstPort)
				overrideDest := config.OverrideDest

				if inWhitelist {
					replaceDomain := func(metadata *C.Metadata, host string) {
						if sd.domainCanReplace(host) {
							replaceDomain(metadata, host, overrideDest)
						} else {
							log.Debugln("[嗅探] 跳过 SNI[%s]", host)
						}
					}

					if wrapable, ok := current.(sniffer.MultiPacketSniffer); ok {
						return wrapable.WrapperSender(packetSender, replaceDomain)
					}

					host, err := current.SniffData(packet.Data())
					if err != nil {
						continue
					}

					replaceDomain(metadata, host)
					return packetSender
				}
			}
		}
	}

	return packetSender
}

// TCPSniff returns true if the connection is sniffed to have a domain
func (sd *Dispatcher) TCPSniff(conn *N.BufferedConn, metadata *C.Metadata) bool {
	isFakeIP := resolver.IsFakeIP(metadata.DstIP)
	override, forceChecked, forceSniffer := sd.shouldOverrideWith(metadata, isFakeIP)
	if !override {
		return false
	}

	inWhitelist := false
	for _, entry := range sd.sniffers {
		s := entry.sniffer
		if s.SupportNetwork() == C.TCP || s.SupportNetwork() == C.ALLNet {
			if s.SupportPort(metadata.DstPort) {
				inWhitelist = true
				break
			}
		}
	}

	if !inWhitelist {
		return false
	}

	dst := metadata.AddrPort()
	if !isFakeIP && dst.Addr().IsValid() && !forceChecked {
		forceSniffer = sd.forceSniff(metadata)
	}
	useSkipList := !forceSniffer && dst.Addr().IsValid() && !isFakeIP
	if useSkipList {
		if count, ok := sd.skipList.Get(dst); ok && count > 5 {
			log.Debugln("[嗅探] 因多次失败跳过嗅探[%s]", dst)
			return false
		}
	}

	host, overrideDest, err := sd.sniffDomain(conn, metadata)
	if err != nil {
		if useSkipList && shouldCacheSniffFailure(conn, err) {
			sd.cacheSniffFailed(metadata)
		}
		log.Debugln("[嗅探] 全部嗅探失败，从 [%s:%d] 到 [%s:%d]", metadata.SrcIP, metadata.SrcPort, metadata.String(), metadata.DstPort)
		return false
	}

	if !sd.domainCanReplace(host) {
		log.Debugln("[嗅探] 跳过 SNI[%s]", host)
		return false
	}

	if !isFakeIP && dst.Addr().IsValid() && sd.skipList.Len() > 0 {
		sd.skipList.Delete(dst)
	}

	replaceDomain(metadata, host, overrideDest)
	return true
}

func replaceDomain(metadata *C.Metadata, host string, overrideDest bool) {
	metadata.SniffHost = host
	if overrideDest {
		log.Debugln("[嗅探] 嗅探 %s [%s]-->[%s] 成功，替换域名 [%s]-->[%s]",
			metadata.NetWork,
			metadata.SourceDetail(),
			metadata.RemoteAddress(),
			metadata.Host, host)
		metadata.Host = host
		metadata.DstIP = netip.Addr{}
	}
	metadata.DNSMode = C.DNSNormal
}

func (sd *Dispatcher) domainCanReplace(host string) bool {
	if host == "." || !metadata.IsDomainName(host) {
		return false
	}
	for _, matcher := range sd.skipDomain {
		if matcher.MatchDomain(host) {
			return false
		}
	}
	return true
}

func (sd *Dispatcher) Enable() bool {
	return sd != nil && sd.enable
}

func (sd *Dispatcher) sniffDomain(conn *N.BufferedConn, metadata *C.Metadata) (string, bool, error) {
	// Lift SetReadDeadline + Peek(1) outside the sniffer loop so overlapping ports (e.g. 8443)
	// peek once and route TLS ClientHello (0x16) to TLS sniffer before HTTP.
	peeked := false
	var firstByte byte
	var peekBytes []byte
	triedTLS := false

	matchesTCP := func(s sniffer.Sniffer) bool {
		return (s.SupportNetwork() == C.TCP || s.SupportNetwork() == C.ALLNet) && s.SupportPort(metadata.DstPort)
	}

	tryEntry := func(entry snifferEntry) (string, bool, bool) {
		s := entry.sniffer
		if len(peekBytes) == 0 {
			bufferedLen := conn.Buffered()
			b, err := conn.Peek(bufferedLen)
			if err != nil {
				log.Debugln("[嗅探] [%s] [%s] 数据长度不足，错误: %v", metadata.DstIP, s.Protocol(), err)
				return "", false, false
			}
			peekBytes = b
		}

		host, err := s.SniffData(peekBytes)
		var e *errNeedAtLeastData
		if errors.As(err, &e) {
			// Reject an unmet oversized request before SetReadDeadline/Peek so
			// Peek does not block filling the bounded buffer first.
			if r := conn.Reader(); r != nil && e.length > r.Size() && e.length > conn.Buffered() {
				log.Debugln("[嗅探] [%s] [%s] 请求长度(%d)超出缓冲区上限(%d)，跳过", metadata.DstIP, s.Protocol(), e.length, r.Size())
				return "", false, false
			}
			_ = conn.SetReadDeadline(time.Now().Add(1 * time.Second))
			b, peekErr := conn.Peek(e.length)
			_ = conn.SetReadDeadline(time.Time{})
			if peekErr != nil {
				log.Debugln("[嗅探] [%s] [%s] 数据长度不足，错误: %v", metadata.DstIP, s.Protocol(), peekErr)
				return "", false, false
			}
			peekBytes = b
			host, err = s.SniffData(peekBytes)
		}
		if err != nil {
			return "", false, false
		}
		if _, err = netip.ParseAddr(host); err == nil {
			return "", false, false
		}
		return host, entry.config.OverrideDest, true
	}

	for _, entry := range sd.sniffers {
		s := entry.sniffer
		if !matchesTCP(s) {
			continue
		}
		if !peeked {
			_ = conn.SetReadDeadline(time.Now().Add(1 * time.Second))
			b, err := conn.Peek(1)
			_ = conn.SetReadDeadline(time.Time{})
			if err != nil {
				var opErr *net.OpError
				if errors.As(err, &opErr) {
					log.Debugln("[嗅探] [%s] [%s] 首包超时或未就绪，回退直通路由: %v", metadata.DstIP, s.Protocol(), err)
				}
				return "", false, err
			}
			firstByte = b[0]
			peeked = true
			if firstByte == 0x16 {
				triedTLS = true
				for _, tlsEntry := range sd.sniffers {
					if tlsEntry.sniffer.Protocol() == "tls" && matchesTCP(tlsEntry.sniffer) {
						if host, overrideDest, ok := tryEntry(tlsEntry); ok {
							return host, overrideDest, nil
						}
					}
				}
			}
		}
		if triedTLS && s.Protocol() == "tls" {
			continue
		}
		if host, overrideDest, ok := tryEntry(entry); ok {
			return host, overrideDest, nil
		}
	}

	return "", false, ErrorSniffFailed
}

// shouldCacheSniffFailure reports whether a sniffing failure provides evidence
// that the destination is unsniffable (such as a server-first timeout or an
// unrecognized payload). Connections that close or are canceled before sending
// any bytes (e.g., speculative pre-connects) carry no protocol evidence and
// must not poison skipList for a shared destination IP:port.
func shouldCacheSniffFailure(conn *N.BufferedConn, err error) bool {
	if conn.Buffered() == 0 && (E.IsClosed(err) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.Canceled)) {
		return false
	}
	return true
}

func (sd *Dispatcher) cacheSniffFailed(metadata *C.Metadata) {
	dst := metadata.AddrPort()
	if !dst.Addr().IsValid() {
		return
	}
	sd.skipList.Compute(dst, func(oldValue uint8, loaded bool) (newValue uint8, delete bool) {
		if oldValue <= 5 {
			oldValue++
		}
		return oldValue, false
	})
}

type Config struct {
	Enable          bool
	Sniffers        map[sniffer.Type]SnifferConfig
	ForceDomain     []C.DomainMatcher
	SkipSrcAddress  []C.IpMatcher
	SkipDstAddress  []C.IpMatcher
	SkipDomain      []C.DomainMatcher
	ForceDnsMapping bool
	ParsePureIp     bool
}

func NewDispatcher(snifferConfig *Config) (*Dispatcher, error) {
	dispatcher := Dispatcher{
		enable:          snifferConfig.Enable,
		forceDomain:     snifferConfig.ForceDomain,
		skipSrcAddress:  snifferConfig.SkipSrcAddress,
		skipDstAddress:  snifferConfig.SkipDstAddress,
		skipDomain:      snifferConfig.SkipDomain,
		skipList:        lru.New(lru.WithSize[netip.AddrPort, uint8](128), lru.WithAge[netip.AddrPort, uint8](600)),
		forceDnsMapping: snifferConfig.ForceDnsMapping,
		parsePureIp:     snifferConfig.ParsePureIp,
		sniffers:        make([]snifferEntry, 0, len(snifferConfig.Sniffers)),
	}

	for snifferName, config := range snifferConfig.Sniffers {
		s, err := NewSniffer(snifferName, config)
		if err != nil {
			log.Errorln("嗅探器名称[%s] 无效", snifferName)
			return &Dispatcher{enable: false}, err
		}
		dispatcher.sniffers = append(dispatcher.sniffers, snifferEntry{sniffer: s, config: config})
	}
	sort.Slice(dispatcher.sniffers, func(i, j int) bool {
		return dispatcher.sniffers[i].sniffer.Protocol() < dispatcher.sniffers[j].sniffer.Protocol()
	})

	return &dispatcher, nil
}

func NewSniffer(name sniffer.Type, snifferConfig SnifferConfig) (sniffer.Sniffer, error) {
	switch name {
	case sniffer.TLS:
		return NewTLSSniffer(snifferConfig)
	case sniffer.HTTP:
		return NewHTTPSniffer(snifferConfig)
	case sniffer.QUIC:
		return NewQuicSniffer(snifferConfig)
	default:
		return nil, ErrorUnsupportedSniffer
	}
}
