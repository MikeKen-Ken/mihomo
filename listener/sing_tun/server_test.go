package sing_tun

import (
	"fmt"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/metacubex/sing/common/control"
)

func TestDialerInterfaceFinderRateLimitsInvalidWarnings(t *testing.T) {
	oldFinder := DefaultInterfaceFinder
	DefaultInterfaceFinder = fakeInterfaceFinder{}
	t.Cleanup(func() { DefaultInterfaceFinder = oldFinder })

	now := time.Unix(1000, 0)
	var logs []string
	finder := &cDialerInterfaceFinder{
		tunName: "utun0",
		nowFn:   func() time.Time { return now },
		warnFn: func(format string, v ...any) {
			logs = append(logs, fmt.Sprintf(format, v...))
		},
	}

	dest := netip.MustParseAddr("1.0.0.1")
	for i := 0; i < 50; i++ {
		got := finder.FindInterfaceName(dest)
		if got != "<invalid>" {
			t.Fatalf("FindInterfaceName() = %q, want <invalid>", got)
		}
		now = now.Add(100 * time.Millisecond)
	}

	if len(logs) != 1 {
		t.Fatalf("logs count = %d, want 1 inside cooldown window; logs=%v", len(logs), logs)
	}

	now = now.Add(tunInterfaceWarnCooldown)
	finder.FindInterfaceName(dest)
	if len(logs) != 2 {
		t.Fatalf("logs count after cooldown = %d, want 2; logs=%v", len(logs), logs)
	}
	if !strings.Contains(logs[1], "49") {
		t.Fatalf("second log = %q, want suppressed count 49", logs[1])
	}
}

type fakeInterfaceFinder struct{}

func (fakeInterfaceFinder) Update() error                                  { return nil }
func (fakeInterfaceFinder) Interfaces() []control.Interface                { return nil }
func (fakeInterfaceFinder) ByName(string) (*control.Interface, error)      { return nil, nil }
func (fakeInterfaceFinder) ByAddr(netip.Addr) (*control.Interface, error)  { return nil, nil }
func (fakeInterfaceFinder) ByIndex(int) (*control.Interface, error)        { return nil, nil }

func TestSanitizeProcessorsPerChannel(t *testing.T) {
	tests := []struct {
		in   int
		want int
	}{
		{in: -1, want: 0},
		{in: 0, want: 0},
		{in: 1, want: 1},
		{in: 4, want: 4},
	}
	for _, tc := range tests {
		if got := sanitizeProcessorsPerChannel(tc.in); got != tc.want {
			t.Fatalf("sanitizeProcessorsPerChannel(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}
}
