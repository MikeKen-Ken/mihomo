package provider

import (
	"testing"

	"github.com/metacubex/mihomo/common/utils"
)

func TestHealthCheckCachesCompiledFilterRegexp(t *testing.T) {
	hc := NewHealthCheck(nil, "test", "https://example.com/204", 1000, 0, true, utils.IntRanges[uint16]{})
	t.Cleanup(hc.close)

	hc.registerHealthCheckTask("https://extra.example.com", utils.IntRanges[uint16]{}, "HK|JP", 60)

	opt1 := hc.optionForURL("https://extra.example.com", utils.IntRanges[uint16]{})
	opt2 := hc.optionForURL("https://extra.example.com", utils.IntRanges[uint16]{})
	if opt1.filterReg == nil {
		t.Fatal("expected compiled filterReg on first optionForURL")
	}
	if opt1.filterReg != opt2.filterReg {
		t.Fatal("expected compiled filterReg pointer to be reused across executions")
	}

	// Registering the same filter again must preserve the cached regexp.
	hc.registerHealthCheckTask("https://extra.example.com", utils.IntRanges[uint16]{}, "HK|JP", 60)
	opt3 := hc.optionForURL("https://extra.example.com", utils.IntRanges[uint16]{})
	if opt3.filterReg != opt1.filterReg {
		t.Fatal("expected duplicate filter registration to keep cached filterReg")
	}

	// Adding a new filter must invalidate and recompile.
	hc.registerHealthCheckTask("https://extra.example.com", utils.IntRanges[uint16]{}, "SG", 60)
	opt4 := hc.optionForURL("https://extra.example.com", utils.IntRanges[uint16]{})
	if opt4.filterReg == nil || opt4.filterReg == opt1.filterReg {
		t.Fatal("expected new filter to recompile filterReg")
	}
	if match, _ := opt4.filterReg.MatchString("SG-01"); !match {
		t.Fatal("expected recompiled filterReg to match SG-01")
	}
	if match, _ := opt4.filterReg.MatchString("US-01"); match {
		t.Fatal("expected recompiled filterReg not to match US-01")
	}
}
