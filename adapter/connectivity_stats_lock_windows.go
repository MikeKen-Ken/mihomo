//go:build !cmfa && windows

package adapter

import (
	"os"
	"time"

	"github.com/metacubex/mihomo/log"
	"golang.org/x/sys/windows"
)

func withConnectivityStatsDiskLock(fn func()) bool {
	lockPath := desktopStatsPath() + ".lock"
	deadline := time.Now().Add(5 * time.Second)
	for {
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
		if err != nil {
			log.Warnln("[connectivity-stats] open lock file failed: %v", err)
			return false
		}
		var ol windows.Overlapped
		err = windows.LockFileEx(
			windows.Handle(f.Fd()),
			windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
			0,
			1,
			0,
			&ol,
		)
		if err == nil {
			defer func() {
				var uol windows.Overlapped
				_ = windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, &uol)
				_ = f.Close()
			}()
			fn()
			return true
		}
		_ = f.Close()
		if time.Now().After(deadline) {
			log.Warnln("[connectivity-stats] timed out waiting for disk lock: %v", err)
			return false
		}
		time.Sleep(15 * time.Millisecond)
	}
}
