package route

import (
	"net"
	"testing"
	"time"

	"github.com/metacubex/http"
)

func TestGetConnectionsInvalidIntervalReturns400WithoutPanic(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &http.Server{Handler: connectionRouter()}
	defer srv.Close()
	go func() {
		_ = srv.Serve(ln)
	}()

	client := &http.Client{Timeout: 2 * time.Second}
	baseURL := "http://" + ln.Addr().String()

	for _, interval := range []string{"0", "-1", "abc"} {
		t.Run("interval="+interval, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, baseURL+"/?interval="+interval, nil)
			if err != nil {
				t.Fatalf("new request: %v", err)
			}
			req.Header.Set("Upgrade", "websocket")
			req.Header.Set("Connection", "Upgrade")
			req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
			req.Header.Set("Sec-WebSocket-Version", "13")

			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("interval=%s: request failed: %v", interval, err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("interval=%s: expected 400 Bad Request, got %d", interval, resp.StatusCode)
			}
		})
	}
}
