package sing_hysteria2

import (
	"testing"

	LC "github.com/metacubex/mihomo/listener/config"

	"github.com/metacubex/sing-quic/hysteria2"
)

func TestNewHysteria2ListenerObfsModes(t *testing.T) {
	for _, tc := range []struct {
		name string
		obfs string
	}{
		{name: "webrtc", obfs: "webrtc"},
		{name: "salamander", obfs: hysteria2.ObfsTypeSalamander},
		{name: "gecko", obfs: hysteria2.ObfsTypeGecko},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lis, err := New(LC.Hysteria2Server{
				Enable:       true,
				Listen:       "127.0.0.1:0",
				Users:        map[string]string{"u": "p"},
				Obfs:         tc.obfs,
				ObfsPassword: "obfs-password",
			}, nil)
			if err != nil {
				t.Fatalf("New(%s) failed: %v", tc.obfs, err)
			}
			if err := lis.Close(); err != nil {
				t.Fatalf("Close(%s) failed: %v", tc.obfs, err)
			}
		})
	}

	if _, err := New(LC.Hysteria2Server{
		Enable: true,
		Listen: "127.0.0.1:0",
		Obfs:   "webrtc",
	}, nil); err == nil {
		t.Fatal("expected error when obfs-password is empty")
	}

	if _, err := New(LC.Hysteria2Server{
		Enable:       true,
		Listen:       "127.0.0.1:0",
		Obfs:         "unknown-obfs",
		ObfsPassword: "obfs-password",
	}, nil); err == nil {
		t.Fatal("expected error for unknown obfs type")
	}
}
