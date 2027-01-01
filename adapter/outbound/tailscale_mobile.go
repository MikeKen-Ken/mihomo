//go:build cmfa && with_gvisor && !no_tailscale

package outbound

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

// Keep the finalizer on the owning adapter, never on the replaceable tsnet instance.
type mobileTailnet struct {
	ProxyAdapter
	owner *tailnetOwner
}

func (t *Tailscale) withAutoClose() ProxyAdapter {
	o := &tailnetOwner{Base: t.Base, info: t.ProxyInfo(), current: t}
	return &mobileTailnet{newAutoCloseProxyAdapter(o), o}
}

type tailnetOwner struct {
	*Base
	info    C.ProxyInfo
	mu      sync.Mutex
	current *Tailscale
	busy    bool
	policy  tailnetPolicy
	// Serialize local API operations, replacement and shutdown, never hold mu across I/O.
	lifecycle sync.Mutex
}

func (o *tailnetOwner) ProxyInfo() C.ProxyInfo        { return o.info }
func (o *tailnetOwner) IsL3Protocol(*C.Metadata) bool { return true }

type tailnetPolicy struct {
	failures                              int
	lastFailure, lastRefresh, lastRebuild time.Time
}

func (p *tailnetPolicy) failure(now time.Time, persistent bool) string {
	if now.Sub(p.lastFailure) > time.Minute {
		p.failures = 0
	}
	p.lastFailure = now
	p.failures++
	if p.failures >= 3 && persistent && now.Sub(p.lastRefresh) >= 5*time.Second && now.Sub(p.lastRebuild) >= 2*time.Minute {
		p.lastRebuild = now
		p.failures = 0
		return "rebuild"
	}
	if now.Sub(p.lastRefresh) >= 10*time.Second {
		p.lastRefresh = now
		return "refresh"
	}
	return ""
}

func (m *mobileTailnet) ResetNetworkState() error {
	o := m.owner
	o.mu.Lock()
	defer o.mu.Unlock()
	t := o.current
	if t == nil || o.busy {
		return nil
	}
	// A route notification must never start a dormant VPN or wait for login.
	select {
	case <-t.backendInitCh:
	default:
		return nil
	}
	o.policy = tailnetPolicy{lastRefresh: time.Now(), lastRebuild: o.policy.lastRebuild}
	o.schedule(t, "refresh", "route")
	return nil
}

func (o *tailnetOwner) snapshot() *Tailscale {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.current
}

func (o *tailnetOwner) DialContext(ctx context.Context, md *C.Metadata) (C.Conn, error) {
	t := o.snapshot()
	if t == nil {
		return nil, net.ErrClosed
	}
	start := time.Now()
	c, err := t.DialContext(ctx, md)
	o.mu.Lock()
	if o.current != t {
		o.mu.Unlock()
		if c != nil {
			c.Close()
		}
		return nil, net.ErrClosed
	}
	defer o.mu.Unlock()
	if err == nil {
		o.policy.failures = 0
		return c, nil
	}
	// A caller cancellation or a refused application port is not evidence of a broken tunnel.
	var ne net.Error
	if o.busy || errors.Is(err, context.Canceled) || !(errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout())) {
		return nil, err
	}
	action := o.policy.failure(time.Now(), !t.option.Ephemeral)
	if action != "" {
		log.Warnln("[Tailnet] TCP timeout elapsed=%dms action=%s", time.Since(start).Milliseconds(), action)
		o.schedule(t, action, "timeout")
	}
	return nil, err
}

func (o *tailnetOwner) ListenPacketContext(ctx context.Context, md *C.Metadata) (C.PacketConn, error) {
	t := o.snapshot()
	if t == nil {
		return nil, net.ErrClosed
	}
	return t.ListenPacketContext(ctx, md)
}

func (o *tailnetOwner) ResolveUDP(ctx context.Context, md *C.Metadata) error {
	t := o.snapshot()
	if t == nil {
		return net.ErrClosed
	}
	return t.ResolveUDP(ctx, md)
}

// Caller holds mu. Coalesce concurrent failures and keep Android network callbacks nonblocking.
func (o *tailnetOwner) schedule(t *Tailscale, action, reason string) {
	o.busy = true
	go func() {
		o.lifecycle.Lock()
		defer o.lifecycle.Unlock()
		defer func() { o.mu.Lock(); o.busy = false; o.mu.Unlock() }()
		if o.snapshot() != t {
			return
		}
		started := time.Now()
		var err error
		if action == "rebuild" {
			err = o.replace(t)
		} else {
			err = refreshTailnet(t)
		}
		if err != nil {
			log.Warnln("[Tailnet] reason=%s action=%s failed cause=%T elapsed=%dms", reason, action, err, time.Since(started).Milliseconds())
		} else {
			log.Infoln("[Tailnet] reason=%s action=%s completed elapsed=%dms", reason, action, time.Since(started).Milliseconds())
		}
	}()
}

func refreshTailnet(t *Tailscale) error {
	if err := t.start(); err != nil {
		return err
	}
	lc, err := t.server.LocalClient()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(t.ctx, 4*time.Second)
	defer cancel()
	if err = lc.DebugAction(ctx, "rebind"); err != nil {
		return err
	}
	return lc.DebugAction(ctx, "restun")
}

func (o *tailnetOwner) replace(old *Tailscale) error {
	// NewTailscale is lazy. Validate before closing, then release the state directory
	// before the next dial starts the replacement. DNS unregister checks registration IDs.
	next, err := NewTailscale(old.option)
	if err != nil {
		return err
	}
	o.mu.Lock()
	o.current = nil
	o.mu.Unlock()
	err = old.Close()
	o.mu.Lock()
	o.current = next
	o.mu.Unlock()
	return err
}

func (o *tailnetOwner) Close() error {
	o.lifecycle.Lock()
	defer o.lifecycle.Unlock()
	o.mu.Lock()
	t := o.current
	o.current = nil
	o.mu.Unlock()
	if t != nil {
		return t.Close()
	}
	return nil
}
