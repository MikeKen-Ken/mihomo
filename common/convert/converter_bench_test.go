package convert_test

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"testing"

	. "github.com/metacubex/mihomo/common/convert"
)

func buildV2RaySubPayload(n int) []byte {
	var raw bytes.Buffer
	for i := 0; i < n; i++ {
		switch i % 2 {
		case 0:
			fmt.Fprintf(&raw, "trojan://pass-%d@node-%d.example.com:443?sni=sni.example.com#Node%%20%d\n", i, i, i)
		case 1:
			fmt.Fprintf(&raw, "ss://YWVzLTEyOC1nY206cGFzc3dvcmQ=@node-%d.example.net:8388#SS%%20%d\n", i, i)
		}
	}
	encoded := base64.StdEncoding.EncodeToString(raw.Bytes())
	return []byte(encoded)
}

func BenchmarkConvertsV2Ray(b *testing.B) {
	payload := buildV2RaySubPayload(200)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		proxies, err := ConvertsV2Ray(payload)
		if err != nil || len(proxies) != 200 {
			b.Fatalf("ConvertsV2Ray got (%d, %v)", len(proxies), err)
		}
	}
}
