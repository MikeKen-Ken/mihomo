//go:build !windows

package iface

import (
	"errors"
	"syscall"
)

func isLocalNetworkUnavailableErrno(err error) bool {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	switch errno {
	case syscall.ENETDOWN, syscall.ENETUNREACH, syscall.EHOSTUNREACH:
		return true
	default:
		return false
	}
}
