package route

import (
	"testing"

	LC "github.com/metacubex/mihomo/listener/config"
)

func TestPointerOrDefaultTunProcessorsPerChannel(t *testing.T) {
	intPtr := func(v int) *int { return &v }
	def := LC.Tun{ProcessorsPerChannel: 1}

	gotNil := pointerOrDefaultTun(&tunSchema{ProcessorsPerChannel: nil}, def)
	if gotNil.ProcessorsPerChannel != 1 {
		t.Fatalf("nil ProcessorsPerChannel = %d, want 1", gotNil.ProcessorsPerChannel)
	}

	gotZero := pointerOrDefaultTun(&tunSchema{ProcessorsPerChannel: intPtr(0)}, def)
	if gotZero.ProcessorsPerChannel != 0 {
		t.Fatalf("explicit 0 ProcessorsPerChannel = %d, want 0", gotZero.ProcessorsPerChannel)
	}

	gotFour := pointerOrDefaultTun(&tunSchema{ProcessorsPerChannel: intPtr(4)}, def)
	if gotFour.ProcessorsPerChannel != 4 {
		t.Fatalf("explicit 4 ProcessorsPerChannel = %d, want 4", gotFour.ProcessorsPerChannel)
	}
}
