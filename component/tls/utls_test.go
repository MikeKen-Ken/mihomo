package tls

import (
	"net"
	"testing"

	utls "github.com/metacubex/utls"
)

func TestBuildWebsocketHandshakeStateStripsALPS(t *testing.T) {
	for _, tc := range []struct {
		name string
		fp   UClientHelloID
	}{
		{name: "Chrome_120_ALPS", fp: utls.HelloChrome_120},
		{name: "Chrome_133_ALPSNew", fp: utls.HelloChrome_133},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clientConn, serverConn := net.Pipe()
			defer clientConn.Close()
			defer serverConn.Close()

			uconn := UClient(clientConn, &Config{ServerName: "example.com"}, tc.fp)
			if err := BuildWebsocketHandshakeState(uconn); err != nil {
				t.Fatalf("BuildWebsocketHandshakeState failed: %v", err)
			}

			var alpnProtocols []string
			for _, ext := range uconn.Extensions {
				switch e := ext.(type) {
				case *utls.ApplicationSettingsExtension:
					t.Fatalf("unexpected ApplicationSettingsExtension left in ClientHello: %+v", e)
				case *utls.ApplicationSettingsExtensionNew:
					t.Fatalf("unexpected ApplicationSettingsExtensionNew left in ClientHello: %+v", e)
				case *utls.ALPNExtension:
					alpnProtocols = e.AlpnProtocols
				}
			}

			if len(alpnProtocols) != 1 || alpnProtocols[0] != "http/1.1" {
				t.Fatalf("expected ALPN [http/1.1], got %v", alpnProtocols)
			}
		})
	}
}
