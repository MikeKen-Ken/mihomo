package pool

import (
	"testing"

	"github.com/metacubex/mihomo/constant/features"
)

func TestPoolBufferSizes(t *testing.T) {
	wantRelay := 32 * 1024
	wantUDP := 16 * 1024

	if features.WithLowMemory {
		wantRelay = 16 * 1024
		wantUDP = 8 * 1024
	}

	if RelayBufferSize != wantRelay || UDPBufferSize != wantUDP {
		t.Fatalf("RelayBufferSize=%d UDPBufferSize=%d, want (%d, %d) (lowMem=%v)",
			RelayBufferSize, UDPBufferSize, wantRelay, wantUDP, features.WithLowMemory)
	}
}
