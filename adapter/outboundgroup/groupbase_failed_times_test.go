//go:build !cmfa

package outboundgroup

import (
	"testing"
	"time"
)

func TestConclusivePrechecksAreRecorded(t *testing.T) {
	var samples []int
	previous := recordFailedTimesConnectivity
	recordFailedTimesConnectivity = func(_ string, delay int, _ int) {
		samples = append(samples, delay)
	}
	t.Cleanup(func() { recordFailedTimesConnectivity = previous })

	recordConclusivePrecheck("max-connect-times", "node", 20, 5000)
	recordConclusivePrecheck("max-connect-times", "", 20, 5000)
	recordConclusivePrecheck("other", "node", 20, 5000)
	recordConclusivePrecheck("max-failed-times", "node", 20, 5000)
	recordConclusivePrecheck("max-failed-times", "node", 0, 1000)

	if len(samples) != 3 || samples[0] != 20 || samples[1] != 20 || samples[2] != 0 {
		t.Fatalf("samples = %v, want both checks and one failure", samples)
	}
}

func TestTrafficFailureBurstRecordsConnectivityPenalty(t *testing.T) {
	gb := &GroupBase{}
	nodeA := &groupMemberProxy{name: "node-a"}
	nodeB := &groupMemberProxy{name: "node-b"}
	base := time.Unix(1_700_000_000, 0)

	// 1st & 2nd failures do not trigger burst penalty.
	if gb.recordTrafficFailureBurst(nodeA, base) {
		t.Fatal("1st failure must not trigger")
	}
	if gb.recordTrafficFailureBurst(nodeA, base.Add(10*time.Second)) {
		t.Fatal("2nd failure must not trigger")
	}
	// 3rd failure within 60s triggers once.
	if !gb.recordTrafficFailureBurst(nodeA, base.Add(20*time.Second)) {
		t.Fatal("3rd failure within 60s should trigger penalty")
	}

	// Another 3 failures inside 30s cooldown must not trigger a second penalty.
	for i := 1; i <= 3; i++ {
		if gb.recordTrafficFailureBurst(nodeA, base.Add(time.Duration(20+i)*time.Second)) {
			t.Fatalf("failure %d within cooldown must not trigger", i)
		}
	}

	// After 30s cooldown, 3 more failures within 60s trigger again.
	afterCooldown := base.Add(55 * time.Second)
	if gb.recordTrafficFailureBurst(nodeA, afterCooldown) {
		t.Fatal("1st post-cooldown failure must not trigger")
	}
	if gb.recordTrafficFailureBurst(nodeA, afterCooldown.Add(5*time.Second)) {
		t.Fatal("2nd post-cooldown failure must not trigger")
	}
	if !gb.recordTrafficFailureBurst(nodeA, afterCooldown.Add(10*time.Second)) {
		t.Fatal("3rd post-cooldown failure should trigger")
	}

	// Switching to another proxy resets cooldown for the new proxy.
	if gb.recordTrafficFailureBurst(nodeB, afterCooldown.Add(11*time.Second)) {
		t.Fatal("1st failure on nodeB must not trigger")
	}
	if gb.recordTrafficFailureBurst(nodeB, afterCooldown.Add(12*time.Second)) {
		t.Fatal("2nd failure on nodeB must not trigger")
	}
	if !gb.recordTrafficFailureBurst(nodeB, afterCooldown.Add(13*time.Second)) {
		t.Fatal("3rd failure on nodeB should trigger immediately")
	}

	// Failures separated by > 60s reset the window.
	later := afterCooldown.Add(90 * time.Second)
	if gb.recordTrafficFailureBurst(nodeB, later) {
		t.Fatal("1st separated failure must not trigger")
	}
	if gb.recordTrafficFailureBurst(nodeB, later.Add(65*time.Second)) {
		t.Fatal("window expired; should reset to count=1")
	}
	if gb.recordTrafficFailureBurst(nodeB, later.Add(70*time.Second)) {
		t.Fatal("count=2 after reset; must not trigger")
	}
	if !gb.recordTrafficFailureBurst(nodeB, later.Add(75*time.Second)) {
		t.Fatal("count=3 after reset; should trigger")
	}
}
