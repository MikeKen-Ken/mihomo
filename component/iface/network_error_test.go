package iface

import (
	"errors"
	"fmt"
	"syscall"
	"testing"
)

func TestIsLocalNetworkUnavailableError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "direct ErrIfaceNotFound", err: ErrIfaceNotFound, want: true},
		{name: "wrapped ErrIfaceNotFound", err: fmt.Errorf("dial failed: %w", ErrIfaceNotFound), want: true},
		{name: "stringified dns interface not found", err: errors.New("dns resolve failed: all DNS requests failed, first error: interface not found"), want: true},
		{name: "stringified network is unreachable", err: errors.New("dial tcp 8.8.8.8:443: connect: network is unreachable"), want: true},
		{name: "stringified no route to host", err: errors.New("dial tcp 1.1.1.1:443: connect: no route to host"), want: true},
		{name: "stringified network is down", err: errors.New("network is down"), want: true},
		{name: "connection refused is remote fault", err: errors.New("dial tcp 1.2.3.4:443: connect: connection refused"), want: false},
		{name: "deadline exceeded is timeout", err: errors.New("context deadline exceeded"), want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsLocalNetworkUnavailableError(tc.err); got != tc.want {
				t.Fatalf("IsLocalNetworkUnavailableError(%v) = %t, want %t", tc.err, got, tc.want)
			}
		})
	}
}

func TestIsLocalNetworkUnavailableErrorErrno(t *testing.T) {
	if !IsLocalNetworkUnavailableError(syscall.ENETUNREACH) {
		t.Fatal("ENETUNREACH should be treated as local network unavailable")
	}
	if IsLocalNetworkUnavailableError(syscall.ECONNREFUSED) {
		t.Fatal("ECONNREFUSED should not be treated as local network unavailable")
	}
}

func TestFlushCacheAdvancesCacheGeneration(t *testing.T) {
	before := CacheGeneration()
	FlushCache()
	after := CacheGeneration()
	if after <= before {
		t.Fatalf("CacheGeneration did not advance: before=%d after=%d", before, after)
	}
}
