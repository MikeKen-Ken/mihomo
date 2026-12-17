package memory

import (
	"runtime/debug"
	"testing"
)

func TestApplyDefaultMemoryLimitWith(t *testing.T) {
	var setCalled int64
	setter := func(limit int64) int64 {
		setCalled = limit
		return 0
	}

	for _, env := range []string{"off", "128MiB", " 512MiB "} {
		setCalled = -1
		if limit, applied := applyDefaultMemoryLimitWith(env, DefaultDesktopMemoryLimit, setter); applied || limit != 0 || setCalled != -1 {
			t.Fatalf("env=%q expected skip, got (%d, %v, setCalled=%d)", env, limit, applied, setCalled)
		}
	}

	for _, limitVal := range []int64{0, -1} {
		setCalled = -1
		if limit, applied := applyDefaultMemoryLimitWith("", limitVal, setter); applied || limit != 0 || setCalled != -1 {
			t.Fatalf("limit=%d expected skip, got (%d, %v, setCalled=%d)", limitVal, limit, applied, setCalled)
		}
	}

	setCalled = -1
	limit, applied := applyDefaultMemoryLimitWith("", DefaultDesktopMemoryLimit, setter)
	if !applied || limit != DefaultDesktopMemoryLimit || setCalled != DefaultDesktopMemoryLimit {
		t.Fatalf("expected %d applied, got (%d, %v, setCalled=%d)", DefaultDesktopMemoryLimit, limit, applied, setCalled)
	}
}

func TestApplyDefaultMemoryLimitEnvIntegration(t *testing.T) {
	prev := debug.SetMemoryLimit(-1)
	defer debug.SetMemoryLimit(prev)

	t.Setenv("GOMEMLIMIT", "512MiB")
	if limit, applied := ApplyDefaultMemoryLimit(); applied || limit != 0 {
		t.Fatalf("expected explicit GOMEMLIMIT to skip, got (%d, %v)", limit, applied)
	}

	t.Setenv("GOMEMLIMIT", "")
	limit, applied := ApplyDefaultMemoryLimit()
	if !applied || limit != DefaultDesktopMemoryLimit {
		t.Fatalf("expected %d applied, got (%d, %v)", DefaultDesktopMemoryLimit, limit, applied)
	}
	if got := debug.SetMemoryLimit(-1); got != DefaultDesktopMemoryLimit {
		t.Fatalf("runtime memory limit = %d, want %d", got, DefaultDesktopMemoryLimit)
	}
}
