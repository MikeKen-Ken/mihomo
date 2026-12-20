package dns

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	D "github.com/miekg/dns"
)

type hedgedMockClient struct {
	addr  string
	calls atomic.Int32
	fn    func(context.Context, *D.Msg) (*D.Msg, error)
}

func (c *hedgedMockClient) ExchangeContext(ctx context.Context, m *D.Msg) (*D.Msg, error) {
	c.calls.Add(1)
	return c.fn(ctx, m)
}

func (c *hedgedMockClient) Address() string  { return c.addr }
func (c *hedgedMockClient) ResetConnection() {}

func makeDNSQuery(name string) *D.Msg {
	m := new(D.Msg)
	m.SetQuestion(D.Fqdn(name), D.TypeA)
	return m
}

func makeDNSOKResp(m *D.Msg) *D.Msg {
	resp := new(D.Msg)
	resp.SetReply(m)
	resp.Answer = append(resp.Answer, &D.A{
		Hdr: D.RR_Header{Name: m.Question[0].Name, Rrtype: D.TypeA, Class: D.ClassINET, Ttl: 60},
		A:   net.IPv4(1, 2, 3, 4),
	})
	return resp
}

func TestBatchExchangePrimaryFastSkipsSecondary(t *testing.T) {
	primary := &hedgedMockClient{
		addr: "primary",
		fn: func(_ context.Context, m *D.Msg) (*D.Msg, error) {
			return makeDNSOKResp(m), nil
		},
	}
	secondary := &hedgedMockClient{
		addr: "secondary",
		fn: func(_ context.Context, m *D.Msg) (*D.Msg, error) {
			return makeDNSOKResp(m), nil
		},
	}

	resp, cache, err := batchExchange(context.Background(), []dnsClient{primary, secondary}, makeDNSQuery("fast.example"))
	if err != nil || resp == nil || !cache {
		t.Fatalf("batchExchange failed: resp=%v cache=%v err=%v", resp, cache, err)
	}
	if primary.calls.Load() != 1 || secondary.calls.Load() != 0 {
		t.Fatalf("calls: primary=%d secondary=%d, want 1, 0", primary.calls.Load(), secondary.calls.Load())
	}
}

func TestBatchExchangePrimaryErrorFiresSecondaryImmediately(t *testing.T) {
	primary := &hedgedMockClient{
		addr: "primary",
		fn: func(_ context.Context, _ *D.Msg) (*D.Msg, error) {
			return nil, errors.New("boom")
		},
	}
	secondary := &hedgedMockClient{
		addr: "secondary",
		fn: func(_ context.Context, m *D.Msg) (*D.Msg, error) {
			return makeDNSOKResp(m), nil
		},
	}

	start := time.Now()
	resp, _, err := batchExchange(context.Background(), []dnsClient{primary, secondary}, makeDNSQuery("fallback.example"))
	elapsed := time.Since(start)
	if err != nil || resp == nil {
		t.Fatalf("batchExchange failed: resp=%v err=%v", resp, err)
	}
	if elapsed >= dnsHedgeDelay/2 {
		t.Fatalf("secondary was delayed (%v) despite immediate primary error", elapsed)
	}
	if secondary.calls.Load() != 1 {
		t.Fatalf("secondary calls = %d, want 1", secondary.calls.Load())
	}
}

func TestBatchExchangePrimarySlowHedgesSecondary(t *testing.T) {
	primary := &hedgedMockClient{
		addr: "primary",
		fn: func(ctx context.Context, m *D.Msg) (*D.Msg, error) {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Second):
				return makeDNSOKResp(m), nil
			}
		},
	}
	secondary := &hedgedMockClient{
		addr: "secondary",
		fn: func(_ context.Context, m *D.Msg) (*D.Msg, error) {
			return makeDNSOKResp(m), nil
		},
	}

	start := time.Now()
	resp, _, err := batchExchange(context.Background(), []dnsClient{primary, secondary}, makeDNSQuery("slow.example"))
	elapsed := time.Since(start)
	if err != nil || resp == nil {
		t.Fatalf("batchExchange failed: resp=%v err=%v", resp, err)
	}
	if elapsed < dnsHedgeDelay-30*time.Millisecond || elapsed > time.Second {
		t.Fatalf("unexpected hedge timing: %v", elapsed)
	}
	if secondary.calls.Load() != 1 {
		t.Fatalf("secondary calls = %d, want 1", secondary.calls.Load())
	}
}

func TestDoTCancelKeepsHealthyPooledConnection(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	defer serverConn.Close()

	// Respond to the DNS query slightly after caller cancels context.
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		var lenBuf [2]byte
		if _, err := serverConn.Read(lenBuf[:]); err != nil {
			return
		}
		qLen := int(binary.BigEndian.Uint16(lenBuf[:]))
		qBuf := make([]byte, qLen)
		read := 0
		for read < qLen {
			n, err := serverConn.Read(qBuf[read:])
			if err != nil {
				return
			}
			read += n
		}
		var q D.Msg
		if err := q.Unpack(qBuf); err != nil {
			return
		}
		time.Sleep(60 * time.Millisecond)
		respBytes, err := makeDNSOKResp(&q).Pack()
		if err != nil {
			return
		}
		pkt := make([]byte, 2+len(respBytes))
		binary.BigEndian.PutUint16(pkt[:2], uint16(len(respBytes)))
		copy(pkt[2:], respBytes)
		_, _ = serverConn.Write(pkt)
	}()

	dot := &dnsOverTLS{host: "127.0.0.1", port: "853"}
	dot.connections.SetBaseCap(maxOldDotConns)
	dot.connections.PushBack(clientConn)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := dot.ExchangeContext(ctx, makeDNSQuery("pooled.example"))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded on caller ctx, got %v", err)
	}

	<-serverDone
	deadline := time.Now().Add(400 * time.Millisecond)
	for time.Now().Before(deadline) {
		dot.access.Lock()
		n := dot.connections.Len()
		dot.access.Unlock()
		if n == 1 {
			_ = dot.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("healthy DoT connection was dropped instead of drained back into pool")
}

func TestNewResolverReusesDefaultResolverClients(t *testing.T) {
	shared := NameServer{Net: "udp", Addr: "1.1.1.1:53"}
	rs := NewResolver(Config{
		Default: []NameServer{shared},
		Main:    []NameServer{shared},
	})
	defer func() { _ = rs.Close() }()

	if len(rs.main) != 1 || len(rs.defaultResolver.main) != 1 {
		t.Fatalf("unexpected client counts: main=%d default=%d", len(rs.main), len(rs.defaultResolver.main))
	}
	if rs.main[0] != rs.defaultResolver.main[0] {
		t.Fatal("expected main resolver to reuse defaultResolver client instance from nameServerCache")
	}
}
