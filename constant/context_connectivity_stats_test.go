package constant

import (
	"testing"
	"time"
)

func TestConnectivityStatsSettlingWindow(t *testing.T) {
	t.Cleanup(ClearConnectivityStatsSettlingWindow)
	ClearConnectivityStatsSettlingWindow()

	if IsConnectivityStatsSettling() {
		t.Fatal("settling window should be inactive by default")
	}

	ArmConnectivityStatsSettlingWindow(0)
	if IsConnectivityStatsSettling() {
		t.Fatal("zero duration should not arm settling window")
	}

	ArmConnectivityStatsSettlingWindow(80 * time.Millisecond)
	if !IsConnectivityStatsSettling() {
		t.Fatal("settling window should be active after arming")
	}

	// Shorter duration must not shorten an already-armed window.
	ArmConnectivityStatsSettlingWindow(5 * time.Millisecond)
	time.Sleep(25 * time.Millisecond)
	if !IsConnectivityStatsSettling() {
		t.Fatal("shorter arm call truncated existing settling window")
	}

	// Wait for expiration.
	time.Sleep(70 * time.Millisecond)
	if IsConnectivityStatsSettling() {
		t.Fatal("settling window should have expired")
	}

	ArmConnectivityStatsSettlingWindow(time.Second)
	ClearConnectivityStatsSettlingWindow()
	if IsConnectivityStatsSettling() {
		t.Fatal("clear should immediately deactivate settling window")
	}
}

func TestCommitConnectivitySamplesSuppressedDuringSettlingWindow(t *testing.T) {
	var received []ConnectivitySample
	SetConnectivitySamplesRecorder(func(batch []ConnectivitySample) {
		received = append(received, batch...)
	})
	t.Cleanup(func() {
		SetConnectivitySamplesRecorder(nil)
		ClearConnectivityStatsSettlingWindow()
	})

	samples := []ConnectivitySample{{ProxyName: "node-a", Delay: 0, TimeoutMs: 2000}}

	ArmConnectivityStatsSettlingWindow(2 * time.Second)
	CommitConnectivitySamples(samples)
	if len(received) != 0 {
		t.Fatalf("expected 0 committed samples during settling window, got %d", len(received))
	}

	ClearConnectivityStatsSettlingWindow()
	CommitConnectivitySamples(samples)
	if len(received) != 1 || received[0].ProxyName != "node-a" {
		t.Fatalf("expected 1 committed sample after clearing settling window, got %+v", received)
	}
}
