package config

import "testing"

func TestDefaultTunProcessorsPerChannel(t *testing.T) {
	cfg := DefaultRawConfig()
	if cfg.Tun.ProcessorsPerChannel != 1 {
		t.Fatalf("DefaultRawConfig().Tun.ProcessorsPerChannel = %d, want 1", cfg.Tun.ProcessorsPerChannel)
	}

	general := &General{}
	if err := parseTun(cfg.Tun, &DNS{}, general); err != nil {
		t.Fatalf("parseTun error = %v", err)
	}
	if general.Tun.ProcessorsPerChannel != 1 {
		t.Fatalf("parsed Tun.ProcessorsPerChannel = %d, want 1", general.Tun.ProcessorsPerChannel)
	}
}

func TestUnmarshalRawConfigTunProcessorsPerChannel(t *testing.T) {
	tests := []struct {
		name string
		yaml string
		want int
	}{
		{
			name: "omitted keeps default",
			yaml: "tun:\n  enable: true\n",
			want: 1,
		},
		{
			name: "explicit zero overrides default",
			yaml: "tun:\n  enable: true\n  processors-per-channel: 0\n",
			want: 0,
		},
		{
			name: "explicit positive value",
			yaml: "tun:\n  enable: true\n  processors-per-channel: 2\n",
			want: 2,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rawCfg, err := UnmarshalRawConfig([]byte(tc.yaml))
			if err != nil {
				t.Fatalf("UnmarshalRawConfig error = %v", err)
			}
			if rawCfg.Tun.ProcessorsPerChannel != tc.want {
				t.Fatalf("rawCfg.Tun.ProcessorsPerChannel = %d, want %d", rawCfg.Tun.ProcessorsPerChannel, tc.want)
			}
		})
	}
}
