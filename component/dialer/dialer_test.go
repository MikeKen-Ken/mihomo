package dialer

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"
)

type stubConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *stubConn) Close() error {
	c.closed.Store(true)
	return nil
}

func TestDualStackDialContextClosesFallbackAndCancelsLoser(t *testing.T) {
	v4 := netip.MustParseAddr("192.0.2.1")
	v6 := netip.MustParseAddr("2001:db8::1")

	fallbackConn := &stubConn{}
	primaryConn := &stubConn{}
	var v6Canceled atomic.Bool

	dialFn := func(ctx context.Context, network string, ips []netip.Addr, port string, opt option) (net.Conn, error) {
		if ips[0].Is6() {
			return fallbackConn, nil
		}
		// Primary succeeds quickly, before dualStackFallbackTimeout (300ms).
		time.Sleep(20 * time.Millisecond)
		return primaryConn, nil
	}

	conn, err := dualStackDialContext(
		context.Background(),
		dialFn,
		"tcp",
		[]netip.Addr{v4, v6},
		"443",
		option{prefer: 4},
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if conn != primaryConn {
		t.Fatalf("expected primaryConn, got %v", conn)
	}
	if !fallbackConn.closed.Load() {
		t.Fatal("fallbackConn leaked: was not closed when primary succeeded")
	}

	// Verify losing racer receives cancellation when primary wins first.
	racerDone := make(chan struct{})
	dialFnCancel := func(ctx context.Context, network string, ips []netip.Addr, port string, opt option) (net.Conn, error) {
		if ips[0].Is4() {
			return &stubConn{}, nil
		}
		<-ctx.Done()
		v6Canceled.Store(true)
		close(racerDone)
		return nil, ctx.Err()
	}

	conn2, err := dualStackDialContext(
		context.Background(),
		dialFnCancel,
		"tcp",
		[]netip.Addr{v4, v6},
		"443",
		option{prefer: 4},
	)
	if err != nil || conn2 == nil {
		t.Fatalf("expected success, got conn=%v err=%v", conn2, err)
	}
	select {
	case <-racerDone:
	case <-time.After(time.Second):
		t.Fatal("losing racer context was not canceled")
	}
	if !v6Canceled.Load() {
		t.Fatal("expected v6 racer to observe cancellation")
	}
	_ = errors.New("keep import clean")
}

func TestParallelDialContextCancelsLosingRacers(t *testing.T) {
	winner := netip.MustParseAddr("192.0.2.1")
	loser := netip.MustParseAddr("192.0.2.2")
	winnerConn := &stubConn{}
	loserCanceled := make(chan struct{})

	dialFn := func(ctx context.Context, network string, ip netip.Addr, port string, opt option) (net.Conn, error) {
		if ip == winner {
			return winnerConn, nil
		}
		<-ctx.Done()
		close(loserCanceled)
		return nil, ctx.Err()
	}

	conn, err := parallelDialContextWith(
		context.Background(),
		dialFn,
		"tcp",
		[]netip.Addr{winner, loser},
		"443",
		option{},
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if conn != winnerConn {
		t.Fatalf("expected winnerConn, got %v", conn)
	}
	select {
	case <-loserCanceled:
	case <-time.After(time.Second):
		t.Fatal("losing parallel racer context was not canceled")
	}
}
