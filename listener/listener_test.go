package listener

import "testing"

func TestGenAddrFormatsLoopbackWildcardAndIPv6(t *testing.T) {
	cases := []struct {
		host     string
		port     int
		allowLan bool
		want     string
	}{
		{"*", 7890, false, "127.0.0.1:7890"},
		{"192.168.1.5", 7890, false, "127.0.0.1:7890"},
		{"*", 7890, true, ":7890"},
		{"", 7890, true, ":7890"},
		{"192.168.1.5", 7890, true, "192.168.1.5:7890"},
		{"::1", 7890, true, "[::1]:7890"},
		{"[::1]", 7890, true, "[::1]:7890"},
	}
	for _, tc := range cases {
		if got := genAddr(tc.host, tc.port, tc.allowLan); got != tc.want {
			t.Fatalf("genAddr(%q, %d, %v) = %q, want %q", tc.host, tc.port, tc.allowLan, got, tc.want)
		}
	}
}
