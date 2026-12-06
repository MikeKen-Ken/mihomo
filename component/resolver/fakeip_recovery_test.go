package resolver

import (
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

type fakeIPMapperStub struct{}

func (f *fakeIPMapperStub) FakeIPEnabled() bool              { return true }
func (f *fakeIPMapperStub) MappingEnabled() bool             { return true }
func (f *fakeIPMapperStub) IsFakeIP(ip netip.Addr) bool      { return ip == netip.MustParseAddr("198.18.0.98") }
func (f *fakeIPMapperStub) IsFakeBroadcastIP(netip.Addr) bool { return false }
func (f *fakeIPMapperStub) IsExistFakeIP(ip netip.Addr) bool   { return f.IsFakeIP(ip) }
func (f *fakeIPMapperStub) FindHostByIP(netip.Addr) (string, bool) {
	return "", false
}
func (f *fakeIPMapperStub) FlushFakeIP() error               { return nil }
func (f *fakeIPMapperStub) DeleteFakeIPMapping(netip.Addr)    {}
func (f *fakeIPMapperStub) InsertHostByIP(netip.Addr, string) {}
func (f *fakeIPMapperStub) StoreFakePoolState()               {}

type fakeResolverStub struct {
	Resolver
	cleared bool
}

func (f *fakeResolverStub) ClearCache() {
	f.cleared = true
}

func TestFakeIPRecoveryDoesNotClearGlobalCacheAndRateLimits(t *testing.T) {
	ip := netip.MustParseAddr("198.18.0.98")
	stub := &fakeIPMapperStub{}
	resStub := &fakeResolverStub{}

	oldMapper := DefaultHostMapper
	oldResolver := DefaultResolver
	DefaultHostMapper = stub
	DefaultResolver = resStub
	defer func() {
		DefaultHostMapper = oldMapper
		DefaultResolver = oldResolver
	}()

	now := time.Unix(1000, 0)
	var logs []string
	tracker := fakeIPRecovery{
		warnState: make(map[netip.Addr]fakeIPWarnState),
		nowFn:     func() time.Time { return now },
		warnFn: func(format string, v ...any) {
			logs = append(logs, fmt.Sprintf(format, v...))
		},
	}

	for i := 0; i < 20; i++ {
		tracker.onMiss(ip, "TCP 198.18.0.1:1234(app.exe) --> 198.18.0.98:443")
		now = now.Add(10 * time.Second)
	}

	assert.False(t, resStub.cleared, "repeated Fake-IP reverse-lookup misses must not clear global DNS cache")
	assert.Len(t, logs, 1, "warnings within fakeIPWarnCooldown must be rate-limited to 1")
	assert.Contains(t, logs[0], "TCP 198.18.0.1:1234(app.exe) --> 198.18.0.98:443")
	assert.Equal(t, 19, tracker.warnState[ip].suppressed)
}

func TestFakeIPRecoveryReportsSuppressedCountAfterCooldown(t *testing.T) {
	ip := netip.MustParseAddr("198.18.0.98")
	now := time.Unix(2000, 0)
	var logs []string
	tracker := fakeIPRecovery{
		warnState: make(map[netip.Addr]fakeIPWarnState),
		nowFn:     func() time.Time { return now },
		warnFn: func(format string, v ...any) {
			logs = append(logs, fmt.Sprintf(format, v...))
		},
	}

	tracker.onMiss(ip, "UDP 198.18.0.1:5000(foo.exe) --> 198.18.0.98:443")
	now = now.Add(time.Minute)
	tracker.onMiss(ip, "UDP 198.18.0.1:5001(foo.exe) --> 198.18.0.98:443")
	tracker.onMiss(ip, "UDP 198.18.0.1:5002(foo.exe) --> 198.18.0.98:443")

	assert.Len(t, logs, 1)
	assert.Equal(t, 2, tracker.warnState[ip].suppressed)

	now = now.Add(fakeIPWarnCooldown)
	tracker.onMiss(ip, "UDP 198.18.0.1:5003(foo.exe) --> 198.18.0.98:443")

	assert.Len(t, logs, 2)
	assert.Contains(t, logs[1], "suppressed 2 similar failures")
	assert.Contains(t, logs[1], "UDP 198.18.0.1:5003(foo.exe) --> 198.18.0.98:443")
	assert.Equal(t, 0, tracker.warnState[ip].suppressed)
}

func TestFakeIPRecoveryCleansUpExpiredState(t *testing.T) {
	ip1 := netip.MustParseAddr("198.18.0.98")
	ip2 := netip.MustParseAddr("198.18.0.99")
	now := time.Unix(3000, 0)
	tracker := fakeIPRecovery{
		warnState: make(map[netip.Addr]fakeIPWarnState),
		nowFn:     func() time.Time { return now },
		warnFn:    func(string, ...any) {},
	}

	tracker.onMiss(ip1, "")
	assert.Contains(t, tracker.warnState, ip1)

	now = now.Add(fakeIPStateRetention + time.Second)
	tracker.onMiss(ip2, "")
	assert.NotContains(t, tracker.warnState, ip1)
	assert.Contains(t, tracker.warnState, ip2)
}

func TestFakeIPMissBackoffThrottlesTightLoopOnlyAfterBurst(t *testing.T) {
	ip := netip.MustParseAddr("198.18.0.98")
	now := time.Unix(4000, 0)
	tracker := fakeIPRecovery{
		warnState: make(map[netip.Addr]fakeIPWarnState),
		nowFn:     func() time.Time { return now },
		warnFn:    func(string, ...any) {},
	}

	// First fakeIPBurstThreshold misses return 0 backoff so normal re-resolution is unaffected.
	for i := 0; i < fakeIPBurstThreshold; i++ {
		assert.Equal(t, time.Duration(0), tracker.missBackoff(ip))
		now = now.Add(20 * time.Millisecond)
	}

	// Subsequent tight-loop misses inside fakeIPBurstWindow are throttled, capped at <= 500ms.
	backoff := tracker.missBackoff(ip)
	assert.Greater(t, backoff, time.Duration(0))
	assert.LessOrEqual(t, backoff, 500*time.Millisecond)

	// After the burst window expires, counter resets and first miss returns 0 again.
	now = now.Add(fakeIPBurstWindow + time.Second)
	assert.Equal(t, time.Duration(0), tracker.missBackoff(ip))
}
