package dns

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	D "github.com/miekg/dns"
)

type countingFailDNSClient struct {
	calls atomic.Int32
}

func (c *countingFailDNSClient) ExchangeContext(context.Context, *D.Msg) (*D.Msg, error) {
	c.calls.Add(1)
	return nil, errors.New("upstream error")
}

func (c *countingFailDNSClient) Address() string  { return "udp://127.0.0.1:53" }
func (c *countingFailDNSClient) ResetConnection() {}

func TestResolverCloseCancelsScheduledRetry(t *testing.T) {
	client := &countingFailDNSClient{}
	r := NewResolverFromClient(client)

	msg := &D.Msg{}
	msg.SetQuestion("retry-cancel.example.", D.TypeA)
	_, err := r.ExchangeContext(context.Background(), msg)
	if err == nil {
		t.Fatal("expected error from failing client")
	}
	if got := client.calls.Load(); got != 1 {
		t.Fatalf("expected 1 initial call, got %d", got)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	time.Sleep(220 * time.Millisecond)
	if got := client.calls.Load(); got != 1 {
		t.Fatalf("expected retry canceled after Close, got %d calls", got)
	}
}

func TestDoTClientClosedRejectsBeforeDial(t *testing.T) {
	c := newDoTClient("127.0.0.1:853", nil, nil, nil, "")
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	msg := &D.Msg{}
	msg.SetQuestion("dot-closed.example.", D.TypeA)
	_, err := c.ExchangeContext(context.Background(), msg)
	if !errors.Is(err, errDoTClientClosed) {
		t.Fatalf("expected errDoTClientClosed, got %v", err)
	}
}
