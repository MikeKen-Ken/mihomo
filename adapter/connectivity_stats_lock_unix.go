//go:build !cmfa && !windows

package adapter

import (
	"os"
	"time"

	"github.com/metacubex/mihomo/log"
	"golang.org/x/sys/unix"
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
		err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			defer func() {
				_ = unix.Flock(int(f.Fd()), unix.LOCK_UN)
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
