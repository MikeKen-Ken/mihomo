//go:build windows

package iface

import (
	"errors"
	"syscall"
)

const (
	wsaENetDown     = syscall.Errno(10050)
	wsaENetUnreach  = syscall.Errno(10051)
	wsaEHostUnreach = syscall.Errno(10065)
)

func isLocalNetworkUnavailableErrno(err error) bool {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	switch errno {
	case wsaENetDown, wsaENetUnreach, wsaEHostUnreach:
		return true
	default:
		return false
	}
}
