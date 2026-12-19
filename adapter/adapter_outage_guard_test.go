//go:build !cmfa

package adapter

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/component/iface"
	C "github.com/metacubex/mihomo/constant"
)

type errDelayAdapter struct {
	*outbound.Base
	err error
}

func (a *errDelayAdapter) DialContext(context.Context, *C.Metadata) (C.Conn, error) {
	return nil, a.err
}

func TestURLTestLocalNetworkUnavailableDoesNotMutateHealthOrStats(t *testing.T) {
	previous := C.Path.HomeDir()
	home := t.TempDir()
	C.SetHomeDir(home)
	t.Cleanup(func() { C.SetHomeDir(previous) })

	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "wrapped_err_iface_not_found", err: fmt.Errorf("dial: %w", iface.ErrIfaceNotFound)},
		{name: "stringified_dns_iface_not_found", err: errors.New("dns resolve failed: all DNS requests failed, first error: interface not found")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := NewProxy(&errDelayAdapter{
				Base: outbound.NewBase(outbound.BaseOption{Name: tc.name, Type: C.Direct}),
				err:  tc.err,
			})
			ctx := C.WithDelayTestTimeoutMs(context.Background(), 1000)
			if _, err := p.URLTest(ctx, "http://example.test", nil); err == nil {
				t.Fatal("expected error")
			}
			if !p.alive.Load() || len(p.DelayHistory()) != 0 {
				t.Fatalf("local network error mutated health: alive=%t history=%d", p.alive.Load(), len(p.DelayHistory()))
			}
			if _, err := os.Stat(filepath.Join(home, desktopConnectivityStatsFile)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected no stats file written for local network error, stat err=%v", err)
			}
		})
	}
}

func TestURLTestDeferredConnectivityStatsDiscardAndCommit(t *testing.T) {
	previous := C.Path.HomeDir()
	home := t.TempDir()
	C.SetHomeDir(home)
	t.Cleanup(func() { C.SetHomeDir(previous) })

	server := startTwoShotHEADServer(t, 5*time.Millisecond, 5*time.Millisecond)
	okProxy := NewProxy(&delayedDialAdapter{Base: outbound.NewBase(outbound.BaseOption{Name: "deferred-ok", Type: C.Direct})})
	failProxy := NewProxy(&failingDelayAdapter{Base: outbound.NewBase(outbound.BaseOption{Name: "deferred-fail", Type: C.Direct})})

	// Discard path: buffered samples never touch disk.
	discardCollector := C.NewConnectivityStatsCollector()
	discardCtx := C.WithDeferredConnectivityStats(C.WithDelayTestTimeoutMs(context.Background(), 1000), discardCollector)
	_, _ = failProxy.URLTest(discardCtx, server.URL, nil)
	if _, err := os.Stat(filepath.Join(home, desktopConnectivityStatsFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("deferred sample wrote to disk before commit: %v", err)
	}
	discarded := discardCollector.Drain()
	if len(discarded) != 1 || discarded[0].ProxyName != "deferred-fail" || discarded[0].Delay != 0 {
		t.Fatalf("unexpected discarded samples: %+v", discarded)
	}

	// Commit path: all buffered samples persist atomically via C.CommitConnectivitySamples.
	commitCollector := C.NewConnectivityStatsCollector()
	commitCtx := C.WithDeferredConnectivityStats(C.WithDelayTestTimeoutMs(context.Background(), 1000), commitCollector)
	_, err := okProxy.URLTest(commitCtx, server.URL, nil)
	if err != nil {
		t.Fatalf("expected okProxy success, got %v", err)
	}
	_, _ = failProxy.URLTest(commitCtx, server.URL, nil)
	if _, err := os.Stat(filepath.Join(home, desktopConnectivityStatsFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("deferred samples wrote to disk before commit: %v", err)
	}
	C.CommitConnectivitySamples(commitCollector.Drain())

	file, ok := desktopLoadStatsFromDiskChecked()
	if !ok {
		t.Fatal("failed to read committed stats file")
	}
	today := desktopTodayKey(time.Now())
	if got := file.Data["deferred-ok"].Days[today].Success; got != 1 {
		t.Fatalf("deferred-ok success = %d, want 1", got)
	}
	if got := file.Data["deferred-fail"].Days[today].Failure; got != 1 {
		t.Fatalf("deferred-fail failure = %d, want 1", got)
	}
}

func TestURLTestSettlingWindowSkipsStatsSymmetricallyButUpdatesHealth(t *testing.T) {
	t.Cleanup(C.ClearConnectivityStatsSettlingWindow)
	previous := C.Path.HomeDir()
	home := t.TempDir()
	C.SetHomeDir(home)
	t.Cleanup(func() { C.SetHomeDir(previous) })

	server := startTwoShotHEADServer(t, 5*time.Millisecond, 5*time.Millisecond)
	okProxy := NewProxy(&delayedDialAdapter{Base: outbound.NewBase(outbound.BaseOption{Name: "settle-ok", Type: C.Direct})})
	failProxy := NewProxy(&failingDelayAdapter{Base: outbound.NewBase(outbound.BaseOption{Name: "settle-fail", Type: C.Direct})})

	C.ArmConnectivityStatsSettlingWindow(2 * time.Second)
	collector := C.NewConnectivityStatsCollector()
	ctx := C.WithDeferredConnectivityStats(C.WithDelayTestTimeoutMs(context.Background(), 1000), collector)

	if _, err := okProxy.URLTest(ctx, server.URL, nil); err != nil {
		t.Fatalf("expected okProxy success, got %v", err)
	}
	if _, err := failProxy.URLTest(ctx, server.URL, nil); err == nil {
		t.Fatal("expected failProxy failure")
	}

	// Live health/history must still update for failover responsiveness.
	if !okProxy.alive.Load() || len(okProxy.DelayHistory()) != 1 {
		t.Fatalf("okProxy live health not updated during settling: alive=%t history=%d", okProxy.alive.Load(), len(okProxy.DelayHistory()))
	}
	if failProxy.alive.Load() || len(failProxy.DelayHistory()) != 1 {
		t.Fatalf("failProxy live health not updated during settling: alive=%t history=%d", failProxy.alive.Load(), len(failProxy.DelayHistory()))
	}

	// Persistent connectivity stats must stay symmetrically empty (neither success nor failure).
	if buffered := collector.Drain(); len(buffered) != 0 {
		t.Fatalf("expected 0 buffered samples during settling window, got %+v", buffered)
	}
	if _, err := os.Stat(filepath.Join(home, desktopConnectivityStatsFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no stats file written during settling window, stat err=%v", err)
	}
}
