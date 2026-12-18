package iface

import (
	"errors"
	"strings"
)

// IsLocalNetworkUnavailableError reports errors caused by a missing default
// network interface or unreachable local route rather than a remote proxy fault.
func IsLocalNetworkUnavailableError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrIfaceNotFound) {
		return true
	}
	if isLocalNetworkUnavailableErrno(err) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "interface not found") ||
		strings.Contains(msg, "network is unreachable") ||
		strings.Contains(msg, "no route to host") ||
		strings.Contains(msg, "network is down")
}
