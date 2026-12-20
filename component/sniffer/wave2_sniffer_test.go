package sniffer

import (
	"bytes"
	"net/netip"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/constant"
	snifferTypes "github.com/metacubex/mihomo/constant/sniffer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDispatcherOverlappingPort8443PeeksOnceAndRunsTLSFirst(t *testing.T) {
	ports, err := utils.NewUnsignedRangesFromList[uint16]([]string{"8443"})
	require.NoError(t, err)

	d, err := NewDispatcher(&Config{
		Enable: true,
		Sniffers: map[snifferTypes.Type]SnifferConfig{
			snifferTypes.HTTP: {Ports: ports, OverrideDest: true},
			snifferTypes.TLS:  {Ports: ports, OverrideDest: true},
		},
	})
	require.NoError(t, err)

	// Minimal TLS ClientHello for c.s-microsoft.com from TestTLSHeaders.
	clientHello := []byte{
		0x16, 0x03, 0x01, 0x00, 0xc8, 0x01, 0x00, 0x00,
		0xc4, 0x03, 0x03, 0x1a, 0xac, 0xb2, 0xa8, 0xfe,
		0xb4, 0x96, 0x04, 0x5b, 0xca, 0xf7, 0xc1, 0xf4,
		0x2e, 0x53, 0x24, 0x6e, 0x34, 0x0c, 0x58, 0x36,
		0x71, 0x97, 0x59, 0xe9, 0x41, 0x66, 0xe2, 0x43,
		0xa0, 0x13, 0xb6, 0x00, 0x00, 0x20, 0x1a, 0x1a,
		0xc0, 0x2b, 0xc0, 0x2f, 0xc0, 0x2c, 0xc0, 0x30,
		0xcc, 0xa9, 0xcc, 0xa8, 0xcc, 0x14, 0xcc, 0x13,
		0xc0, 0x13, 0xc0, 0x14, 0x00, 0x9c, 0x00, 0x9d,
		0x00, 0x2f, 0x00, 0x35, 0x00, 0x0a, 0x01, 0x00,
		0x00, 0x7b, 0xba, 0xba, 0x00, 0x00, 0xff, 0x01,
		0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x16, 0x00,
		0x14, 0x00, 0x00, 0x11, 0x63, 0x2e, 0x73, 0x2d,
		0x6d, 0x69, 0x63, 0x72, 0x6f, 0x73, 0x6f, 0x66,
		0x74, 0x2e, 0x63, 0x6f, 0x6d, 0x00, 0x17, 0x00,
		0x00, 0x00, 0x23, 0x00, 0x00, 0x00, 0x0d, 0x00,
		0x14, 0x00, 0x12, 0x04, 0x03, 0x08, 0x04, 0x04,
		0x01, 0x05, 0x03, 0x08, 0x05, 0x05, 0x01, 0x08,
		0x06, 0x06, 0x01, 0x02, 0x01, 0x00, 0x05, 0x00,
		0x05, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x12,
		0x00, 0x00, 0x00, 0x10, 0x00, 0x0e, 0x00, 0x0c,
		0x02, 0x68, 0x32, 0x08, 0x68, 0x74, 0x74, 0x70,
		0x2f, 0x31, 0x2e, 0x31, 0x00, 0x0b, 0x00, 0x02,
		0x01, 0x00, 0x00, 0x0a, 0x00, 0x0a, 0x00, 0x08,
		0xaa, 0xaa, 0x00, 0x1d, 0x00, 0x17, 0x00, 0x18,
		0xaa, 0xaa, 0x00, 0x01, 0x00,
	}
	raw := &chunkedStubConn{chunks: [][]byte{clientHello}}
	bc := N.NewBufferedConn(raw)
	meta := &constant.Metadata{
		NetWork: constant.TCP,
		DstIP:   netip.MustParseAddr("1.2.3.4"),
		DstPort: 8443,
	}

	host, override, err := d.sniffDomain(bc, meta)
	require.NoError(t, err)
	assert.Equal(t, "c.s-microsoft.com", host)
	assert.True(t, override)
	// Single Peek(1) => exactly 2 SetReadDeadline calls (set + clear).
	assert.Len(t, raw.deadlines, 2)
}

func TestSniffHTTPZeroAllocParsingCases(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
		ok   bool
	}{
		{"basic", "GET / HTTP/1.1\r\nHost: example.com\r\n\r\n", "example.com", true},
		{"upper_and_port", "POST /api HTTP/1.1\r\nHOST:  Example.COM:8080 \r\n\r\n", "example.com", true},
		{"lf_only", "HEAD / HTTP/1.1\nUser-Agent: curl\nhost: foo.bar\n\n", "foo.bar", true},
		{"ip_rejected", "GET / HTTP/1.1\r\nHost: 127.0.0.1:8080\r\n\r\n", "", false},
		{"ipv6_rejected", "GET / HTTP/1.1\r\nHost: [::1]:443\r\n\r\n", "", false},
		{"not_http", "\x16\x03\x01\x00\x20hello", "", false},
		{"missing_host", "GET / HTTP/1.1\r\nUser-Agent: x\r\n\r\n", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := SniffHTTP([]byte(tc.raw))
			if tc.ok {
				require.NoError(t, err)
				require.NotNil(t, got)
				assert.Equal(t, tc.want, *got)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestQuicSnifferClosesEarlyOnHandshakePacket(t *testing.T) {
	q, err := NewQuicSniffer(SnifferConfig{})
	require.NoError(t, err)
	sender := q.WrapperSender(&fakeSender{}, func(*constant.Metadata, string) {})

	// Long header (0x80) + Fixed bit (0x40) + Handshake type (0x20) = 0xe0, QUIC v1, connIDLen=8.
	pkt := append([]byte{0xe0, 0x00, 0x00, 0x00, 0x01, 0x08}, bytes.Repeat([]byte{0xaa}, 16)...)
	done := make(chan struct{})
	go func() {
		defer close(done)
		meta := &constant.Metadata{}
		_ = sender.DoSniff(meta)
	}()

	sender.Send(constant.NewPacketAdapter(&fakeUDPPacket{data: pkt, data2: bytes.Clone(pkt)}, &constant.Metadata{}))

	select {
	case <-done:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("QUIC sniffer stalled instead of closing early on non-Initial/non-0-RTT packet")
	}
}

func BenchmarkSniffHTTP(b *testing.B) {
	req := []byte("GET /path/to/resource HTTP/1.1\r\nUser-Agent: Mozilla/5.0\r\nAccept: */*\r\nHost: example.com:8443\r\nConnection: keep-alive\r\n\r\n")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := sniffHTTPDomain(req); err != nil {
			b.Fatal(err)
		}
	}
}
