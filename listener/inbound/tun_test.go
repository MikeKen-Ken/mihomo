package inbound

import "testing"

func TestTunOptionProcessorsPerChannel(t *testing.T) {
	for _, want := range []int{1, 0, 3} {
		tunInbound, err := NewTun(&TunOption{
			BaseOption:           BaseOption{NameStr: "tun-test"},
			ProcessorsPerChannel: want,
		})
		if err != nil {
			t.Fatalf("NewTun(%d) error = %v", want, err)
		}
		if tunInbound.tun.ProcessorsPerChannel != want {
			t.Fatalf("tun.ProcessorsPerChannel = %d, want %d", tunInbound.tun.ProcessorsPerChannel, want)
		}
	}
}
