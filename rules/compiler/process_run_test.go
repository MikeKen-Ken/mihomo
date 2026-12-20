package compiler

import (
	"testing"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/rules/common"
)

func newProcRule(t *testing.T, rt C.RuleType, pattern, adapter string) C.Rule {
	t.Helper()
	r, err := common.NewProcess(pattern, adapter, rt)
	if err != nil {
		t.Fatalf("NewProcess(%s): %v", pattern, err)
	}
	return r
}

func TestCompileProcessRunParityAndSingleLookup(t *testing.T) {
	rules := []C.Rule{
		newProcRule(t, C.ProcessNameWildcard, "*BaiduNetdisk*", "DIRECT"),
		newProcRule(t, C.ProcessNameWildcard, "com.wuba*", "DIRECT"),
		newProcRule(t, C.ProcessNameWildcard, "*.helper", "DIRECT"),
		newProcRule(t, C.ProcessName, "ExactApp.exe", "PROXY"),
		newProcRule(t, C.ProcessNameWildcard, "com.exact.nowild", "DIRECT"),
		newProcRule(t, C.ProcessName, "exactapp.exe", "REJECT"), // duplicate breaks run
		newProcRule(t, C.ProcessNameWildcard, "com.xiaomi.*", "DIRECT"),
	}

	plan := Compile(rules)
	if len(plan.steps) == 0 || plan.steps[0].kind != stepProcessRun {
		t.Fatalf("expected leading stepProcessRun, got %+v", plan.steps)
	}

	cases := []struct {
		proc string
		want string
	}{
		{"MyBaiduNetdiskApp.exe", "DIRECT"},
		{"com.wuba.town", "DIRECT"},
		{"foo.Helper", "DIRECT"},
		{"exactapp.exe", "PROXY"},
		{"com.exact.nowild", "DIRECT"},
		{"com.xiaomi.market", "DIRECT"},
		{"UnmatchedApp.exe", ""},
	}

	for _, tc := range cases {
		calls := 0
		attempted := false
		meta := &C.Metadata{Process: tc.proc}
		helper := C.RuleMatchHelper{
			FindProcess: func() {
				if !attempted {
					attempted = true
					calls++
				}
			},
		}
		gotRule, ok := plan.MatchFirst(meta, helper)
		gotAdapter := ""
		if ok {
			gotAdapter = gotRule.Adapter()
		}
		if gotAdapter != tc.want {
			t.Fatalf("proc=%s got=%q want=%q", tc.proc, gotAdapter, tc.want)
		}
		if calls != 1 {
			t.Fatalf("proc=%s FindProcess called %d times, want 1", tc.proc, calls)
		}
	}

	// Verify a single stepProcessRun invokes FindProcess exactly once even without attempted guard.
	rawCalls := 0
	noBreak := rules[:5]
	planNoBreak := Compile(noBreak)
	if len(planNoBreak.steps) != 1 || planNoBreak.steps[0].kind != stepProcessRun {
		t.Fatalf("expected single stepProcessRun, got %d steps", len(planNoBreak.steps))
	}
	planNoBreak.MatchFirst(&C.Metadata{Process: "UnmatchedApp.exe"}, C.RuleMatchHelper{
		FindProcess: func() { rawCalls++ },
	})
	if rawCalls != 1 {
		t.Fatalf("single stepProcessRun FindProcess called %d times, want 1", rawCalls)
	}
}
