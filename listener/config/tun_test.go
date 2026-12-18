package config

import "testing"

func TestTunEqualProcessorsPerChannel(t *testing.T) {
	a := Tun{Enable: true, Stack: 0, ProcessorsPerChannel: 1}
	b := Tun{Enable: true, Stack: 0, ProcessorsPerChannel: 1}
	if !a.Equal(b) {
		t.Fatal("identical Tun configs with ProcessorsPerChannel=1 should be equal")
	}

	b.ProcessorsPerChannel = 4
	if a.Equal(b) {
		t.Fatal("Tun configs differing only in ProcessorsPerChannel must not be equal")
	}
}
