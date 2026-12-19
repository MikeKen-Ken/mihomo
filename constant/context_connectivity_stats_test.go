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
