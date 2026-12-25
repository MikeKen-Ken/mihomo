//go:build android && cmfa

package dns

import (
	"sync"
	"testing"
)

func TestUpdateSystemDNSConcurrent(t *testing.T) {
	client := newSystemClient()
	var wg sync.WaitGroup

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				if j%3 == 0 {
					UpdateSystemDNS(nil)
				} else {
					UpdateSystemDNS([]string{"1.1.1.1:53", "8.8.8.8:53"})
				}
			}
		}()
	}

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				_, _ = client.getDnsClients()
				client.ResetConnection()
			}
		}()
	}

	wg.Wait()

	UpdateSystemDNS(nil)
	clients, err := client.getDnsClients()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(clients) != 0 {
		t.Fatalf("expected 0 clients after clearing, got %d", len(clients))
	}
}
