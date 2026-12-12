package outboundgroup

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/singledo"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

func newFailedTimesURLTest(maxFailedTimes int, members ...C.Proxy) *URLTest {
	gb := NewGroupBase(GroupBaseOption{
		Name:                 "Auto",
		Type:                 C.URLTest,
		TestTimeout:          1000,
		FailureResetInterval: 5000,
		MaxFailedTimes:       maxFailedTimes,
	})
	gb.selectionPersistence = nil
	gb.providerProxies = members
	return &URLTest{
		GroupBase:      gb,
		testUrl:        testGroupURL,
		expectedStatus: "204",
		fastSingle:     singledo.NewSingle[C.Proxy](time.Second * 10),
	}
}

func TestURLTestMaxFailedTimesKeepsReachablePin(t *testing.T) {
	current := &groupMemberProxy{name: "node-a", delay: 40, urlDelay: 40, dialErr: errors.New("dial timeout")}
	current.alive.Store(true)
	next := &groupMemberProxy{name: "node-b", delay: 80, urlDelay: 80}
	next.alive.Store(true)
	u := newFailedTimesURLTest(1, current, next)
	persistence := &recordingManualSelectionPersistence{}
	u.selectionPersistence = persistence
	u.ForceSet("node-a")

	if _, err := u.DialContext(context.Background(), nil); err == nil {
		t.Fatal("DialContext error = nil, want dial timeout")
	}
	waitForCondition(t, time.Second, func() bool {
		return !u.connectTesting.Load()
	})

	if !u.NowIsManual() {
		t.Fatal("manual selection cleared despite successful diagnostic probe")
	}
	if got := persistence.cleared.Load(); got != 0 {
		t.Fatalf("persisted selection clears = %d, want 0", got)
	}
}

func TestStaleURLTestPrecheckDoesNotClearNewerSelection(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	old := &groupMemberProxy{
		name:       "node-a",
		delay:      40,
		urlErr:     errors.New("generate_204 failed"),
		dialErr:    errors.New("dial timeout"),
		urlStarted: started,
		urlRelease: release,
	}
	old.alive.Store(true)
	newer := &groupMemberProxy{name: "node-b", delay: 80}
	newer.alive.Store(true)
	u := newFailedTimesURLTest(1, old, newer)
	persistence := &recordingManualSelectionPersistence{}
	u.selectionPersistence = persistence
	u.ForceSet("node-a")

	if _, err := u.DialContext(context.Background(), nil); err == nil {
		t.Fatal("DialContext error = nil, want dial timeout")
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("max-failed-times precheck did not start")
	}

	u.ForceSet("node-b")
	close(release)
	waitForCondition(t, time.Second, func() bool {
		return !u.connectTesting.Load()
	})

	if !u.NowIsManual() {
		t.Fatal("newer manual selection was cleared by a stale precheck")
	}
	if got := u.Now(); got != "node-b" {
		t.Fatalf("Now() = %q, want newer manual selection node-b", got)
	}
	if got := persistence.cleared.Load(); got != 0 {
		t.Fatalf("persisted selection clears = %d, want 0 for a stale precheck", got)
	}
}

func TestURLTestFailedBackupCheckKeepsSelection(t *testing.T) {
	dead := &groupMemberProxy{name: "dead", delay: 0xffff}
	u := newFailedTimesURLTest(1, dead)
	u.providers = []P.ProxyProvider{&readyTestProvider{members: []C.Proxy{dead}}}
	u.ForceSet("dead")
	u.healthCheckForSelection(u.selection.snapshot())
	if !u.NowIsManual() {
		t.Fatal("removed selection before any replacement passed")
	}
}

func TestURLTestUsesProxyForRecoveryAndFailoverClosesDeadConnections(t *testing.T) {
	dead := &groupMemberProxy{name: "dead", delay: 40, urlErr: errors.New("dead")}
	dead.alive.Store(true)
	backup := &groupMemberProxy{name: "backup", delay: 80}
	backup.alive.Store(true)
	u := newFailedTimesURLTest(1, dead, backup)
	u.providers = []P.ProxyProvider{&winningProvider{
		readyTestProvider: readyTestProvider{members: []C.Proxy{dead, backup}},
		winner:            backup,
	}}

	// Populate fastNode as "dead", then mark dead.alive=false before recovery inspection.
	if got := u.Now(); got != "dead" {
		t.Fatalf("initial Now() = %q, want dead", got)
	}
	dead.alive.Store(false)
	if !u.usesProxyForRecovery("dead") {
		t.Fatal("usesProxyForRecovery(\"dead\") = false, want true when fastNode was dead")
	}

	// healthCheckForSelection switches to backup and invokes CloseConnectionsUsingProxyGroupsAndProxy cleanly without panicking.
	u.healthCheckForSelection(u.selection.snapshot())
	if got := u.Now(); got != "backup" {
		t.Fatalf("Now() after healthCheckForSelection = %q, want backup", got)
	}

	// Runtime-ordered URLTest with fastNode=nil & expired recoveryHold still detects dead node and switches on healthCheckForProxy.
	u2 := newFailedTimesURLTest(1, dead, backup)
	u2.ReorderCachedProxies([]string{"dead", "backup"})
	u2.providers = []P.ProxyProvider{&winningProvider{
		readyTestProvider: readyTestProvider{members: []C.Proxy{dead, backup}},
		winner:            backup,
	}}
	if !u2.usesProxyForRecovery("dead") {
		t.Fatal("runtime-ordered URLTest usesProxyForRecovery(\"dead\") = false, want true")
	}
	u2.healthCheckForProxy(dead, manualSelectionSnapshot{})
	if got := u2.Now(); got != "backup" {
		t.Fatalf("runtime-ordered URLTest Now() after healthCheckForProxy = %q, want backup", got)
	}

	// LoadBalance healthCheckForProxy runs cleanly when proxy is dead.
	lb := &LoadBalance{
		GroupBase: NewGroupBase(GroupBaseOption{
			Name:        "LB",
			Type:        C.LoadBalance,
			TestTimeout: 1000,
			Providers:   []P.ProxyProvider{&winningProvider{readyTestProvider: readyTestProvider{members: []C.Proxy{dead, backup}}, winner: backup}},
		}),
		testUrl:        testGroupURL,
		expectedStatus: "204",
	}
	lb.healthCheckForProxy(dead)
}

