package sniffer

import (
	"bytes"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/constant"
	snifferTypes "github.com/metacubex/mihomo/constant/sniffer"
)

type oversizedStubSniffer struct {
	*BaseSniffer
	needLen int
	seen    []int
}

func (s *oversizedStubSniffer) Protocol() string { return "oversized-stub" }

func (s *oversizedStubSniffer) SniffData(b []byte) (string, error) {
	s.seen = append(s.seen, len(b))
	return "", &errNeedAtLeastData{length: s.needLen}
}

var _ snifferTypes.Sniffer = (*oversizedStubSniffer)(nil)

type chunkedStubConn struct {
	chunks    [][]byte
	deadlines []time.Time
	deadline  time.Time
}

func (c *chunkedStubConn) Read(p []byte) (int, error) {
	if len(c.chunks) == 0 {
		return 0, io.EOF
	}
	n := copy(p, c.chunks[0])
	if n == len(c.chunks[0]) {
		c.chunks = c.chunks[1:]
	} else {
		c.chunks[0] = c.chunks[0][n:]
	}
	return n, nil
}
func (c *chunkedStubConn) Write(p []byte) (int, error)        { return len(p), nil }
func (c *chunkedStubConn) Close() error                       { return nil }
func (c *chunkedStubConn) LocalAddr() net.Addr                { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1234} }
func (c *chunkedStubConn) RemoteAddr() net.Addr               { return &net.TCPAddr{IP: net.IPv4(1, 2, 3, 4), Port: 443} }
func (c *chunkedStubConn) SetDeadline(t time.Time) error      { return c.SetReadDeadline(t) }
func (c *chunkedStubConn) SetWriteDeadline(time.Time) error   { return nil }
func (c *chunkedStubConn) SetReadDeadline(t time.Time) error {
	c.deadline = t
	c.deadlines = append(c.deadlines, t)
	return nil
}

func TestDispatcherRejectsOversizedSniffReadBeforeFillingBuffer(t *testing.T) {
	portRange, err := utils.NewUnsignedRangesFromList[uint16]([]string{"443"})
	if err != nil {
		t.Fatal(err)
	}
	stub := &oversizedStubSniffer{
		BaseSniffer: NewBaseSniffer(portRange, constant.TCP),
		needLen:     1 << 20, // 1 MiB >> 4096 default bufio.Reader size
	}
	d := &Dispatcher{
		enable: true,
		sniffers: []snifferEntry{
			{sniffer: stub, config: SnifferConfig{Ports: portRange}},
		},
	}

	raw := &chunkedStubConn{
		chunks: [][]byte{
			bytes.Repeat([]byte{'a'}, 10),
			bytes.Repeat([]byte{'b'}, 100),
			bytes.Repeat([]byte{'c'}, 100),
		},
	}
	bc := N.NewBufferedConn(raw)
	meta := &constant.Metadata{
		NetWork: constant.TCP,
		DstIP:   netip.MustParseAddr("1.2.3.4"),
		DstPort: 443,
	}

	host, _, err := d.sniffDomain(bc, meta)
	if err == nil || host != "" {
		t.Fatalf("expected sniff error, got host=%q err=%v", host, err)
	}
	if len(stub.seen) != 1 || stub.seen[0] != 10 {
		t.Fatalf("sniffer seen lengths = %v, want [10]", stub.seen)
	}
	if bc.Reader().Size() != 4096 {
		t.Fatalf("reader buffer size = %d, want untouched 4096", bc.Reader().Size())
	}
	if bc.Buffered() != 10 {
		t.Fatalf("buffered bytes = %d, want 10 (must not drain follow-up chunks)", bc.Buffered())
	}
	if len(raw.chunks) != 2 {
		t.Fatalf("remaining unread chunks = %d, want 2", len(raw.chunks))
	}
	if !raw.deadline.IsZero() {
		t.Fatalf("read deadline was not cleared: %v", raw.deadline)
	}
}

type passThroughStubSniffer struct {
	*BaseSniffer
	host string
}

func (s *passThroughStubSniffer) Protocol() string { return "passthrough-stub" }

func (s *passThroughStubSniffer) SniffData([]byte) (string, error) {
	return s.host, nil
}

func TestDispatcherOversizedSnifferFallsThroughAndPreservesStream(t *testing.T) {
	portRange, err := utils.NewUnsignedRangesFromList[uint16]([]string{"443"})
	if err != nil {
		t.Fatal(err)
	}
	oversized := &oversizedStubSniffer{
		BaseSniffer: NewBaseSniffer(portRange, constant.TCP),
		needLen:     1 << 20,
	}
	passThrough := &passThroughStubSniffer{
		BaseSniffer: NewBaseSniffer(portRange, constant.TCP),
		host:        "example.com",
	}
	d := &Dispatcher{
		enable: true,
		sniffers: []snifferEntry{
			{sniffer: oversized, config: SnifferConfig{Ports: portRange}},
			{sniffer: passThrough, config: SnifferConfig{Ports: portRange}},
		},
	}

	c1 := bytes.Repeat([]byte{'a'}, 10)
	c2 := bytes.Repeat([]byte{'b'}, 100)
	c3 := bytes.Repeat([]byte{'c'}, 100)
	raw := &chunkedStubConn{chunks: [][]byte{c1, c2, c3}}
	bc := N.NewBufferedConn(raw)
	meta := &constant.Metadata{
		NetWork: constant.TCP,
		DstIP:   netip.MustParseAddr("1.2.3.4"),
		DstPort: 443,
	}

	host, _, err := d.sniffDomain(bc, meta)
	if err != nil {
		t.Fatalf("sniffDomain error = %v, want nil", err)
	}
	if host != "example.com" {
		t.Fatalf("sniffDomain host = %q, want example.com", host)
	}
	if len(raw.chunks) != 2 {
		t.Fatalf("remaining unread chunks = %d, want 2", len(raw.chunks))
	}

	gotStream, err := io.ReadAll(bc)
	if err != nil {
		t.Fatalf("io.ReadAll error = %v", err)
	}
	wantStream := append(append(append([]byte{}, c1...), c2...), c3...)
	if !bytes.Equal(gotStream, wantStream) {
		t.Fatalf("stream mismatch: got %d bytes, want %d bytes", len(gotStream), len(wantStream))
	}
}

func TestDispatcherSniffReadSizeBoundary(t *testing.T) {
	portRange, err := utils.NewUnsignedRangesFromList[uint16]([]string{"443"})
	if err != nil {
		t.Fatal(err)
	}
	meta := &constant.Metadata{
		NetWork: constant.TCP,
		DstIP:   netip.MustParseAddr("1.2.3.4"),
		DstPort: 443,
	}

	for _, tc := range []struct {
		name              string
		delta             int
		wantUnreadChunks  int
		wantDeadlineCalls int
	}{
		{name: "exact_limit_allows_peek", delta: 0, wantUnreadChunks: 0, wantDeadlineCalls: 4},
		{name: "over_limit_by_one_rejects_before_peek", delta: 1, wantUnreadChunks: 1, wantDeadlineCalls: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := &chunkedStubConn{
				chunks: [][]byte{
					bytes.Repeat([]byte{'a'}, 10),
					bytes.Repeat([]byte{'b'}, 100),
				},
			}
			bc := N.NewBufferedConn(raw)
			stub := &oversizedStubSniffer{
				BaseSniffer: NewBaseSniffer(portRange, constant.TCP),
				needLen:     bc.Reader().Size() + tc.delta,
			}
			d := &Dispatcher{
				enable: true,
				sniffers: []snifferEntry{
					{sniffer: stub, config: SnifferConfig{Ports: portRange}},
				},
			}

			_, _, _ = d.sniffDomain(bc, meta)
			if len(raw.chunks) != tc.wantUnreadChunks {
				t.Fatalf("remaining unread chunks = %d, want %d", len(raw.chunks), tc.wantUnreadChunks)
			}
			if len(raw.deadlines) != tc.wantDeadlineCalls {
				t.Fatalf("deadline calls = %d, want %d", len(raw.deadlines), tc.wantDeadlineCalls)
			}
			if !raw.deadline.IsZero() {
				t.Fatalf("read deadline was not cleared: %v", raw.deadline)
			}
		})
	}
}

func TestDispatcherRejectsOversizedTLSRecordBeforeFillingBuffer(t *testing.T) {
	portRange, err := utils.NewUnsignedRangesFromList[uint16]([]string{"443"})
	if err != nil {
		t.Fatal(err)
	}
	tlsSniffer, err := NewTLSSniffer(SnifferConfig{Ports: portRange})
	if err != nil {
		t.Fatal(err)
	}
	d := &Dispatcher{
		enable: true,
		sniffers: []snifferEntry{
			{sniffer: tlsSniffer, config: SnifferConfig{Ports: portRange}},
		},
	}

	raw := &chunkedStubConn{
		chunks: [][]byte{
			// TLS Handshake record claiming 0xffff (65535) payload bytes -> 65540 > 4096
			{0x16, 0x03, 0x01, 0xff, 0xff, 0x01, 0x00, 0x00, 0x00, 0x00},
			bytes.Repeat([]byte{'b'}, 100),
			bytes.Repeat([]byte{'c'}, 100),
		},
	}
	bc := N.NewBufferedConn(raw)
	meta := &constant.Metadata{
		NetWork: constant.TCP,
		DstIP:   netip.MustParseAddr("1.2.3.4"),
		DstPort: 443,
	}

	host, _, err := d.sniffDomain(bc, meta)
	if err == nil || host != "" {
		t.Fatalf("expected sniff error, got host=%q err=%v", host, err)
	}
	if bc.Reader().Size() != 4096 {
		t.Fatalf("reader buffer size = %d, want untouched 4096", bc.Reader().Size())
	}
	if bc.Buffered() != 10 {
		t.Fatalf("buffered bytes = %d, want 10", bc.Buffered())
	}
	if len(raw.chunks) != 2 {
		t.Fatalf("remaining unread chunks = %d, want 2", len(raw.chunks))
	}
	if !raw.deadline.IsZero() {
		t.Fatalf("read deadline was not cleared: %v", raw.deadline)
	}
}
