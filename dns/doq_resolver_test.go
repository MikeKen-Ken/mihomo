package dns

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"net/url"
	"testing"
	"time"

	"github.com/metacubex/http"
	"github.com/metacubex/mihomo/common/lru"
	"github.com/metacubex/quic-go"
	D "github.com/miekg/dns"
)

type chunkedReader struct {
	chunks [][]byte
	idx    int
}

func (r *chunkedReader) Read(p []byte) (int, error) {
	if r.idx >= len(r.chunks) {
		return 0, io.EOF
	}
	n := copy(p, r.chunks[r.idx])
	if n < len(r.chunks[r.idx]) {
		r.chunks[r.idx] = r.chunks[r.idx][n:]
	} else {
		r.idx++
	}
	return n, nil
}

func TestDoQReadMsgFromReaderChunkedFraming(t *testing.T) {
	msg := new(D.Msg)
	msg.SetQuestion("example.com.", D.TypeA)
	msg.Response = true
	msg.Answer = append(msg.Answer, &D.A{
		Hdr: D.RR_Header{Name: "example.com.", Rrtype: D.TypeA, Class: D.ClassINET, Ttl: 60},
		A:   net.ParseIP("93.184.216.34").To4(),
	})
	wire, err := msg.Pack()
	if err != nil {
		t.Fatalf("pack failed: %v", err)
	}

	framed := AddPrefix(wire)
	// Split right inside the 2-byte length header and mid-payload.
	r := &chunkedReader{
		chunks: [][]byte{
			framed[:1],
			framed[1:2],
			framed[2 : 2+len(wire)/2],
			framed[2+len(wire)/2:],
		},
	}

	doq := &dnsOverQUIC{addr: "127.0.0.1:853"}
	got, err := doq.readMsgFromReader(r)
	if err != nil {
		t.Fatalf("readMsgFromReader failed: %v", err)
	}
	if len(got.Answer) != 1 {
		t.Fatalf("expected 1 answer, got %d", len(got.Answer))
	}
}

type mockDNSClient struct {
	fn func(ctx context.Context, m *D.Msg) (*D.Msg, error)
}

func (c *mockDNSClient) ExchangeContext(ctx context.Context, m *D.Msg) (*D.Msg, error) {
	return c.fn(ctx, m)
}

func (c *mockDNSClient) Address() string  { return "mock://dns" }
func (c *mockDNSClient) ResetConnection() {}

func TestResolverLookupIPWaitsForAAAAWhenAFails(t *testing.T) {
	r := &Resolver{
		ipv6:        true,
		ipv6Timeout: 20 * time.Millisecond,
		cache:       lru.New(lru.WithSize[string, *D.Msg](64)),
		main: []dnsClient{
			&mockDNSClient{
				fn: func(ctx context.Context, m *D.Msg) (*D.Msg, error) {
					q := m.Question[0]
					if q.Qtype == D.TypeA {
						return nil, errors.New("no A record")
					}
					// Delay AAAA past ipv6Timeout to verify LookupIP waits instead of returning empty nil, nil.
					time.Sleep(50 * time.Millisecond)
					resp := new(D.Msg)
					resp.SetReply(m)
					resp.Answer = append(resp.Answer, &D.AAAA{
						Hdr:  D.RR_Header{Name: q.Name, Rrtype: D.TypeAAAA, Class: D.ClassINET, Ttl: 60},
						AAAA: net.ParseIP("2001:db8::42"),
					})
					return resp, nil
				},
			},
		},
	}

	ips, err := r.LookupIP(context.Background(), "ipv6only.example")
	if err != nil {
		t.Fatalf("expected IPv6 fallback when TypeA fails, got err=%v", err)
	}
	want := netip.MustParseAddr("2001:db8::42")
	if len(ips) != 1 || ips[0] != want {
		t.Fatalf("expected [%v], got %v", want, ips)
	}
}

func TestDoHGetClientDoesNotBlockCanceledCaller(t *testing.T) {
	u, _ := url.Parse("https://dns.example/dns-query")
	started := make(chan struct{})
	release := make(chan struct{})
	doh := &dnsOverHTTPS{
		url:  u,
		addr: u.String(),
		createClientFn: func(ctx context.Context) (*http.Client, error) {
			select {
			case <-started:
			default:
				close(started)
			}
			select {
			case <-release:
				return &http.Client{}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}
	defer func() {
		close(release)
		_ = doh.Close()
	}()

	errCh1 := make(chan error, 1)
	go func() {
		_, _, err := doh.getClient(context.Background())
		errCh1 <- err
	}()
	<-started

	ctx2, cancel2 := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel2()
	t0 := time.Now()
	_, _, err2 := doh.getClient(ctx2)
	elapsed := time.Since(t0)
	if !errors.Is(err2, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded for second caller, got %v", err2)
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("getClient blocked canceled caller for %v", elapsed)
	}
}

func TestDoQGetConnectionDoesNotBlockCanceledCaller(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	doq := &dnsOverQUIC{
		addr: "127.0.0.1:853",
		openConnFn: func(ctx context.Context) (*quic.Conn, error) {
			select {
			case <-started:
			default:
				close(started)
			}
			select {
			case <-release:
				return nil, errors.New("stub done")
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}
	defer func() {
		close(release)
		_ = doq.Close()
	}()

	go func() {
		_, _ = doq.getConnection(context.Background(), true)
	}()
	<-started

	ctx2, cancel2 := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel2()
	t0 := time.Now()
	_, err2 := doq.getConnection(ctx2, true)
	elapsed := time.Since(t0)
	if !errors.Is(err2, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err2)
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("getConnection blocked canceled caller for %v", elapsed)
	}
}

func TestResolverIPExchangeFallbackGetsFreshTimeout(t *testing.T) {
	r := &Resolver{
		cache: lru.New(lru.WithSize[string, *D.Msg](16)),
		main: []dnsClient{
			&mockDNSClient{
				fn: func(ctx context.Context, _ *D.Msg) (*D.Msg, error) {
					<-ctx.Done()
					return nil, ctx.Err()
				},
			},
		},
		fallback: []dnsClient{
			&mockDNSClient{
				fn: func(ctx context.Context, m *D.Msg) (*D.Msg, error) {
					if ctx.Err() != nil {
						return nil, ctx.Err()
					}
					resp := new(D.Msg)
					resp.SetReply(m)
					resp.Answer = append(resp.Answer, &D.A{
						Hdr: D.RR_Header{Name: m.Question[0].Name, Rrtype: D.TypeA, Class: D.ClassINET, Ttl: 60},
						A:   net.ParseIP("1.1.1.1").To4(),
					})
					return resp, nil
				},
			},
		},
	}

	req := new(D.Msg)
	req.SetQuestion("example.com.", D.TypeA)
	expiredCtx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()
	msg, err := r.ipExchange(expiredCtx, req)
	if err != nil {
		t.Fatalf("expected fallback to succeed with fresh timeout, got err=%v", err)
	}
	if msg == nil || len(msg.Answer) != 1 {
		t.Fatalf("expected 1 answer from fallback, got %v", msg)
	}
}
