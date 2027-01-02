package outbound

import (
	"testing"

	"github.com/metacubex/sing-quic/hysteria2"
)

func TestNewHysteria2ObfsModes(t *testing.T) {
	for _, tc := range []struct {
		name string
		obfs string
	}{
		{name: "webrtc", obfs: "webrtc"},
		{name: "salamander", obfs: hysteria2.ObfsTypeSalamander},
		{name: "gecko", obfs: hysteria2.ObfsTypeGecko},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hy, err := NewHysteria2(Hysteria2Option{
				BasicOption:  BasicOption{},
				Name:         "hy2-" + tc.name,
				Server:       "127.0.0.1",
				Port:         443,
				Password:     "secret",
				Obfs:         tc.obfs,
				ObfsPassword: "obfs-password",
			})
			if err != nil {
				t.Fatalf("NewHysteria2(%s) failed: %v", tc.obfs, err)
			}
			if err := hy.Close(); err != nil {
				t.Fatalf("Close(%s) failed: %v", tc.obfs, err)
			}
		})
	}

	if _, err := NewHysteria2(Hysteria2Option{
		Name:     "hy2-missing-pw",
		Server:   "127.0.0.1",
		Port:     443,
		Password: "secret",
		Obfs:     "webrtc",
	}); err == nil {
		t.Fatal("expected error when obfs-password is empty")
	}

	if _, err := NewHysteria2(Hysteria2Option{
		Name:         "hy2-unknown",
		Server:       "127.0.0.1",
		Port:         443,
		Password:     "secret",
		Obfs:         "unknown-obfs",
		ObfsPassword: "obfs-password",
	}); err == nil {
		t.Fatal("expected error for unknown obfs type")
	}
}
