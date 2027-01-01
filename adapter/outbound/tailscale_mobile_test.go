//go:build cmfa && with_gvisor && !no_tailscale

package outbound

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

func TestTailnetEscalation(t *testing.T) {
	var p tailnetPolicy
	now := time.Now()
	for _, tc := range []struct {
		sec  int
		want string
	}{
		{0, "refresh"}, {1, ""}, {2, ""}, {6, "rebuild"}, {12, "refresh"}, {21, ""}, {25, "refresh"}, {100, "refresh"}, {130, "refresh"}, {140, "rebuild"},
	} {
		if got := p.failure(now.Add(time.Duration(tc.sec)*time.Second), true); got != tc.want {
			t.Fatalf("at %ds got %q want %q", tc.sec, got, tc.want)
		}
	}
	var ephemeral tailnetPolicy
	for i := 0; i < 10; i++ {
		if ephemeral.failure(now.Add(time.Duration(i)*time.Minute), false) == "rebuild" {
			t.Fatal("ephemeral node replaced")
		}
	}
}

func TestTailnetWrapperLifecycle(t *testing.T) {
	raw, err := NewTailscale(TailscaleOption{Name: "test-tailnet-lifecycle"})
	if err != nil {
		t.Fatal(err)
	}
	adapter := NewAutoCloseProxyAdapter(raw)
	defer adapter.Close()
	resetter, ok := adapter.(C.NetworkStateResetter)
	if !ok {
		t.Fatal("finalizer wrapper hid reset")
	}
	if err := resetter.ResetNetworkState(); err != nil || raw.serverStarted {
		t.Fatal("dormant node started")
	}
	owner := adapter.(*mobileTailnet).owner
	if err := owner.replace(raw); err != nil {
		t.Fatal(err)
	}
	next := owner.snapshot()
	if next == raw || next.serverStarted || raw.ctx.Err() == nil || next.option.StateDir != raw.option.StateDir {
		t.Fatal("replacement did not preserve lazy identity")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() { defer wg.Done(); _ = resetter.ResetNetworkState(); _ = adapter.Close() }()
	}
	wg.Wait()
	if next.ctx.Err() == nil {
		t.Fatal("replacement leaked")
	}
	if _, err := adapter.DialContext(context.Background(), &C.Metadata{}); !errors.Is(err, net.ErrClosed) {
		t.Fatal("closed node dialed")
	}
}
