package outbound

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/transport/tuic/common"
	webrtcobfs "github.com/metacubex/mihomo/transport/webrtc-obfs"

	"github.com/metacubex/http"
	"github.com/metacubex/quic-go"
	qtls "github.com/metacubex/sing-quic"
	"github.com/metacubex/sing-quic/hysteria2"
	"github.com/metacubex/sing-quic/hysteria2/realm"
	M "github.com/metacubex/sing/common/metadata"
	"github.com/metacubex/tls"
)

const minHopInterval = 5
const defaultHopInterval = 30

type Hysteria2 struct {
	*Base

	option *Hysteria2Option

	clientMu      sync.RWMutex
	client        *hysteria2.Client
	clientOptions hysteria2.ClientOptions
	closed        bool
}

type Hysteria2Option struct {
	BasicOption
	Name              string     `proxy:"name"`
	Server            string     `proxy:"server"`
	Port              int        `proxy:"port,omitempty"`
	Ports             string     `proxy:"ports,omitempty"`
	HopInterval       string     `proxy:"hop-interval,omitempty"`
	Up                string     `proxy:"up,omitempty"`
	Down              string     `proxy:"down,omitempty"`
	Password          string     `proxy:"password,omitempty"`
	Obfs              string     `proxy:"obfs,omitempty"`
	ObfsPassword      string     `proxy:"obfs-password,omitempty"`
	ObfsMinPacketSize int        `proxy:"obfs-min-packet-size,omitempty"`
	ObfsMaxPacketSize int        `proxy:"obfs-max-packet-size,omitempty"`
	SNI               string     `proxy:"sni,omitempty"`
	ECHOpts           ECHOptions `proxy:"ech-opts,omitempty"`
	SkipCertVerify    bool       `proxy:"skip-cert-verify,omitempty"`
	Fingerprint       string     `proxy:"fingerprint,omitempty"`
	Certificate       string     `proxy:"certificate,omitempty"`
	PrivateKey        string     `proxy:"private-key,omitempty"`
	ALPN              []string   `proxy:"alpn,omitempty"`
	CWND              int        `proxy:"cwnd,omitempty"`
	BBRProfile        string     `proxy:"bbr-profile,omitempty"`
	UdpMTU            int        `proxy:"udp-mtu,omitempty"`

	RealmOpts Hysteria2RealmOption `proxy:"realm-opts,omitempty"`

	// quic-go special config
	InitialStreamReceiveWindow     uint64 `proxy:"initial-stream-receive-window,omitempty"`
	MaxStreamReceiveWindow         uint64 `proxy:"max-stream-receive-window,omitempty"`
	InitialConnectionReceiveWindow uint64 `proxy:"initial-connection-receive-window,omitempty"`
	MaxConnectionReceiveWindow     uint64 `proxy:"max-connection-receive-window,omitempty"`
}

type Hysteria2RealmOption struct {
	Enable      bool     `proxy:"enable,omitempty"`
	ServerURL   string   `proxy:"server-url,omitempty"`
	Token       string   `proxy:"token,omitempty"`
	RealmID     string   `proxy:"realm-id,omitempty"`
	STUNServers []string `proxy:"stun-servers,omitempty"`

	// for ServerURL
	SNI            string   `proxy:"sni,omitempty"`
	SkipCertVerify bool     `proxy:"skip-cert-verify,omitempty"`
	Fingerprint    string   `proxy:"fingerprint,omitempty"`
	Certificate    string   `proxy:"certificate,omitempty"`
	PrivateKey     string   `proxy:"private-key,omitempty"`
	ALPN           []string `proxy:"alpn,omitempty"`
}

func (h *Hysteria2) DialContext(ctx context.Context, metadata *C.Metadata) (_ C.Conn, err error) {
	client, err := h.currentClient()
	if err != nil {
		return nil, err
	}
	c, err := client.DialConn(ctx, M.ParseSocksaddrHostPort(metadata.String(), metadata.DstPort))
	if err != nil {
		return nil, err
	}
	return NewConn(c, h), nil
}

func (h *Hysteria2) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (_ C.PacketConn, err error) {
	if err = h.ResolveUDP(ctx, metadata); err != nil {
		return nil, err
	}
	client, err := h.currentClient()
	if err != nil {
		return nil, err
	}
	pc, err := client.ListenPacket(ctx)
	if err != nil {
		return nil, err
	}
	if pc == nil {
		return nil, errors.New("packetConn is nil")
	}
	return newPacketConn(N.NewThreadSafePacketConn(pc), h), nil
}

// Close implements C.ProxyAdapter
func (h *Hysteria2) Close() error {
	h.clientMu.Lock()
	h.closed = true
	client := h.client
	h.client = nil
	h.clientMu.Unlock()
	if client != nil {
		return client.CloseWithError(errors.New("proxy removed"))
	}
	return nil
}

func (h *Hysteria2) currentClient() (*hysteria2.Client, error) {
	h.clientMu.RLock()
	defer h.clientMu.RUnlock()
	if h.client == nil || h.closed {
		return nil, errors.New("hysteria2 client is closed")
	}
	return h.client, nil
}

func (h *Hysteria2) ResetNetworkState() error {
	if options := h.clientOptions.RealmOptions; options != nil && options.HTTPClient != nil {
		options.HTTPClient.CloseIdleConnections()
	}
	client, err := hysteria2.NewClient(h.clientOptions)
	if err != nil {
		return err
	}

	h.clientMu.Lock()
	if h.closed {
		h.clientMu.Unlock()
		_ = client.CloseWithError(errors.New("proxy removed"))
		return nil
	}
	oldClient := h.client
	h.client = client
	h.clientMu.Unlock()

	if oldClient != nil {
		_ = oldClient.CloseWithError(errors.New("network changed"))
	}
	return nil
}

// ProxyInfo implements C.ProxyAdapter
func (h *Hysteria2) ProxyInfo() C.ProxyInfo {
	info := h.Base.ProxyInfo()
	info.DialerProxy = h.option.DialerProxy
	return info
}

func NewHysteria2(option Hysteria2Option) (*Hysteria2, error) {
	addr := net.JoinHostPort(option.Server, strconv.Itoa(option.Port))
	outbound := &Hysteria2{
		Base: NewBase(BaseOption{
			Name:         option.Name,
			Addr:         addr,
			Type:         C.Hysteria2,
			ProviderName: option.ProviderName,
			UDP:          true,
			Interface:    option.Interface,
			RoutingMark:  option.RoutingMark,
			Prefer:       option.IPVersion,
		}),
		option: &option,
	}
	outbound.dialer = option.NewDialer(outbound.DialOptions())

	var salamanderPassword string
	var geckoPassword string
	var geckoMinPacketSize, geckoMaxPacketSize int
	var webrtcSecret string
	if len(option.Obfs) > 0 {
		if option.ObfsPassword == "" {
			return nil, errors.New("missing obfs password")
		}
		switch option.Obfs {
		case hysteria2.ObfsTypeSalamander:
			salamanderPassword = option.ObfsPassword
		case hysteria2.ObfsTypeGecko:
			geckoPassword = option.ObfsPassword
			geckoMinPacketSize = option.ObfsMinPacketSize
			geckoMaxPacketSize = option.ObfsMaxPacketSize
		case "webrtc":
			webrtcSecret = webrtcobfs.DeriveSTUNSecret(option.ObfsPassword)
		default:
			return nil, fmt.Errorf("unknown obfs type: %s", option.Obfs)
		}
	}

	serverName := option.Server
	if option.SNI != "" {
		serverName = option.SNI
	}

	tlsConfig, err := ca.GetTLSConfig(ca.Option{
		TLSConfig: &tls.Config{
			ServerName:         serverName,
			InsecureSkipVerify: option.SkipCertVerify,
			MinVersion:         tls.VersionTLS13,
		},
		Fingerprint: option.Fingerprint,
		Certificate: option.Certificate,
		PrivateKey:  option.PrivateKey,
	})
	if err != nil {
		return nil, err
	}

	if option.ALPN != nil { // structure's Decode will ensure value not nil when input has value even it was set an empty array
		tlsConfig.NextProtos = option.ALPN
	}

	tlsClientConfig := tlsConfig
	echConfig, err := option.ECHOpts.Parse()
	if err != nil {
		return nil, err
	}

	if option.UdpMTU == 0 {
		// "1200" from quic-go's MaxDatagramSize
		// "-3" from quic-go's DatagramFrame.MaxDataLen
		option.UdpMTU = 1200 - 3
	}

	quicConfig := &quic.Config{
		InitialStreamReceiveWindow:     option.InitialStreamReceiveWindow,
		MaxStreamReceiveWindow:         option.MaxStreamReceiveWindow,
		InitialConnectionReceiveWindow: option.InitialConnectionReceiveWindow,
		MaxConnectionReceiveWindow:     option.MaxConnectionReceiveWindow,
	}

	clientOptions := hysteria2.ClientOptions{
		Context:            context.TODO(),
		Logger:             log.SingLogger,
		SendBPS:            utils.StringToBps(option.Up),
		ReceiveBPS:         utils.StringToBps(option.Down),
		SalamanderPassword: salamanderPassword,
		GeckoPassword:      geckoPassword,
		GeckoMinPacketSize: geckoMinPacketSize,
		GeckoMaxPacketSize: geckoMaxPacketSize,
		Password:           option.Password,
		TLSConfig:          tlsClientConfig,
		QUICConfig:         quicConfig,
		UDPDisabled:        false,
		UdpMTU:             option.UdpMTU,
		ServerAddress:      M.ParseSocksaddr(addr),
		PacketListener:     outbound.dialer,
		QuicDialer: qtls.QuicDialerFunc(func(ctx context.Context, addr string, dialer qtls.PacketDialer, tlsCfg *tls.Config, cfg *quic.Config, early bool) (net.PacketConn, *quic.Conn, error) {
			err := echConfig.ClientHandle(ctx, tlsCfg)
			if err != nil {
				return nil, nil, err
			}
			if webrtcSecret != "" {
				baseDialer := dialer
				dialer = qtls.PacketDialerFunc(func(ctx context.Context, network, address string, rAddrPort netip.AddrPort) (net.PacketConn, error) {
					pc, lerr := baseDialer.ListenPacket(ctx, network, address, rAddrPort)
					if lerr != nil {
						return nil, lerr
					}
					return webrtcobfs.WrapClientPacketConnWithConfig(pc, webrtcobfs.ClientConfig{
						STUNSecret: webrtcSecret,
					}), nil
				})
			}
			return common.DialQuic(ctx, addr, outbound.DialOptions(), dialer, tlsCfg, cfg, early)
		}),
		SetBBRCongestion: func(quicConn *quic.Conn) {
			common.SetCongestionController(quicConn, "bbr", option.CWND, option.BBRProfile)
		},
	}

	var serverPorts []uint16
	if option.Ports != "" {
		ranges, err := utils.NewUnsignedRanges[uint16](option.Ports)
		if err != nil {
			return nil, err
		}
		ranges.Range(func(port uint16) bool {
			serverPorts = append(serverPorts, port)
			return true
		})
		if len(serverPorts) > 0 {
			hopRange, err := utils.NewUnsignedRange[uint64](option.HopInterval)
			if err != nil {
				return nil, err
			}
			start, end := hopRange.Start(), hopRange.End()
			if start == 0 {
				start = defaultHopInterval
			} else if start < minHopInterval {
				start = minHopInterval
			}
			if end < start {
				end = start
			}
			clientOptions.HopInterval = time.Duration(start) * time.Second
			clientOptions.HopIntervalMax = time.Duration(end) * time.Second
			clientOptions.ServerPorts = serverPorts
		}
	}
	if option.Port == 0 && len(serverPorts) == 0 {
		return nil, errors.New("invalid port")
	}

	if option.RealmOpts.Enable {
		httpTLSClientConfig, err := ca.GetTLSConfig(ca.Option{
			TLSConfig: &tls.Config{
				ServerName:         option.RealmOpts.SNI,
				InsecureSkipVerify: option.RealmOpts.SkipCertVerify,
				NextProtos:         option.RealmOpts.ALPN,
			},
			Fingerprint: option.RealmOpts.Fingerprint,
			Certificate: option.RealmOpts.Certificate,
			PrivateKey:  option.RealmOpts.PrivateKey,
		})
		if err != nil {
			return nil, err
		}
		clientOptions.RealmOptions = &realm.Options{
			ServerURL:   option.RealmOpts.ServerURL,
			Token:       option.RealmOpts.Token,
			RealmID:     option.RealmOpts.RealmID,
			STUNServers: option.RealmOpts.STUNServers,
			HTTPClient: &http.Client{
				Transport: &http.Transport{
					DialContext:     outbound.dialer.DialContext,
					TLSClientConfig: httpTLSClientConfig,
					// from http.DefaultTransport
					ForceAttemptHTTP2:     true,
					MaxIdleConns:          100,
					IdleConnTimeout:       90 * time.Second,
					TLSHandshakeTimeout:   10 * time.Second,
					ExpectContinueTimeout: 1 * time.Second,
				},
			},
			Resolver: func(ctx context.Context, host string, ipv4, ipv6 bool) ([]netip.Addr, error) {
				if ipv4 && !ipv6 {
					return resolver.LookupIPv4WithResolver(ctx, host, resolver.GetProxyServerHostResolver())
				} else if ipv6 && !ipv4 {
					return resolver.LookupIPv6WithResolver(ctx, host, resolver.GetProxyServerHostResolver())
				}
				return resolver.LookupIPWithResolver(ctx, host, resolver.GetProxyServerHostResolver())
			},
			Logger: log.SingLogger,
		}
	}

	client, err := hysteria2.NewClient(clientOptions)
	if err != nil {
		return nil, err
	}
	outbound.client = client
	outbound.clientOptions = clientOptions

	return outbound, nil
}
