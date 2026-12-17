package memory

import (
	"os"
	"runtime/debug"
	"strings"
)

// DefaultDesktopMemoryLimit caps Go heap retention at 256 MiB for standalone
// desktop/service core processes unless GOMEMLIMIT is explicitly configured.
const DefaultDesktopMemoryLimit int64 = 256 << 20

func applyDefaultMemoryLimitWith(envVal string, limit int64, setter func(int64) int64) (int64, bool) {
	if limit <= 0 || strings.TrimSpace(envVal) != "" {
		return 0, false
	}
	setter(limit)
	return limit, true
}

// ApplyDefaultMemoryLimit applies DefaultDesktopMemoryLimit via debug.SetMemoryLimit
// when GOMEMLIMIT is unset in the process environment.
func ApplyDefaultMemoryLimit() (int64, bool) {
	return applyDefaultMemoryLimitWith(os.Getenv("GOMEMLIMIT"), DefaultDesktopMemoryLimit, debug.SetMemoryLimit)
}
